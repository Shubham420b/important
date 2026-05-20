package shasta.telemetry.datapipeline
package core.services.aggregations

import org.slf4j.Logger
import org.apache.spark.sql.DataFrame
import scala.concurrent.{Await, Future}
import scala.concurrent.duration._
import scala.util.{Try, Success, Failure}

import di.ConfigModule
import utils.logging.Slf4jLogger._
import utils.logging.PipelineLoggerExtensions.RichLogger

trait AggregationEngine {
  def executeAggregationsInParallel(
      aggregations: Map[
        String,
        () => (DataFrame, AggregationEngine.AggregationMetrics)
      ]
  ): Map[String, (DataFrame, AggregationEngine.AggregationMetrics)]
}

final class AggregationEngineImpl(configModule: ConfigModule)
    extends AggregationEngine {
  val log: Logger = configModule.log.forName("[AggregationEngine]")

  override def executeAggregationsInParallel(
      aggregations: Map[
        String,
        () => (DataFrame, AggregationEngine.AggregationMetrics)
      ]
  ): Map[String, (DataFrame, AggregationEngine.AggregationMetrics)] = {
    log.logInfo(
      """Starting parallel aggregation execution
        |  >> totalAggregations: {}
        |  >> threadPoolOptimized: true""".stripMargin,
      aggregations.size.asInstanceOf[AnyRef]
    )

    val startTime = System.currentTimeMillis()

    // Use custom thread pool optimized for CPU-bound Spark operations
    implicit val ec = scala.concurrent.ExecutionContext.fromExecutor(
      java.util.concurrent.Executors.newFixedThreadPool(
        Math.min(aggregations.size, Runtime.getRuntime.availableProcessors())
      )
    )

    // Execute all aggregations as Futures
    val futures = aggregations.map { case (key, aggFunc) =>
      key -> Future {
        val aggStartTime = System.currentTimeMillis()
        log.logDebug("Starting parallel aggregation: aggregation={}", key)

        Try(aggFunc()) match {
          case Success(result) =>
            val duration = (System.currentTimeMillis() - aggStartTime) / 1000.0
            log.logInfo(
              """Parallel aggregation completed
                |  >> aggregation: {}
                |  >> duration: {} sec
                |  >> status: success""".stripMargin,
              key,
              duration.asInstanceOf[AnyRef]
            )
            Some(result)
          case Failure(ex) =>
            val duration = (System.currentTimeMillis() - aggStartTime) / 1000.0
            log.logError(
              """Parallel aggregation failed
                |  >> aggregation: {}
                |  >> duration: {} sec
                |  >> status: failed
                |  >> errorType: {}
                |  >> error: {}""".stripMargin,
              key,
              duration.asInstanceOf[AnyRef],
              ex.getClass.getSimpleName,
              ex.getMessage,
              ex
            )
            None
        }
      }(ec)
    }

    // Wait for all to complete with timeout and collect results
    val results = futures.flatMap { case (key, future) =>
      Try(Await.result(future, 30.minutes)) match {
        case Success(Some(result)) => Some(key -> result)
        case Success(None) =>
          log.logWarn("Skipping failed aggregation: aggregation={}", key)
          None
        case Failure(ex) =>
          log.logError(
            "Timeout waiting for aggregation: aggregation={}, error={}",
            key,
            ex.getMessage,
            ex
          )
          None
      }
    }

    val endTime = System.currentTimeMillis()
    val successCount = results.size
    val failureCount = aggregations.size - successCount
    val totalTime = (endTime - startTime) / 1000.0

    // Build metrics summary
    val metricsLines = if (results.nonEmpty) {
      val sortedResults = results.toSeq.sortBy(_._2._2.processingTimeMs).reverse.take(3)
      val top3 = sortedResults.map { case (name, (_, metrics)) =>
        f"    • ${name}%-25s >> ${metrics.processingTimeMs / 1000.0}%6.2f sec (${metrics.partitionsUsed}%3d partitions)"
      }.mkString("\n")
      
      s"""|
          | Aggregation Performance:
          |    Total successful: ${results.size}
          |
          |  Top 3 slowest:
          |$top3
          |
          |  All aggregations:""".stripMargin + "\n" + 
      results.map { case (name, (_, metrics)) =>
        f"    • ${name}%-25s >> ${metrics.processingTimeMs / 1000.0}%6.2f sec (${metrics.partitionsUsed}%3d partitions)"
      }.mkString("\n")
    } else {
      ""
    }

    log.logInfo(
      """Parallel aggregation execution completed
        |  >> totalDuration: {} sec
        |  >> successful: {} | failed: {} | total: {}
        |  >> effectiveSpeedup: ~{}x{}""".stripMargin,
      totalTime.asInstanceOf[AnyRef],
      successCount.asInstanceOf[AnyRef],
      failureCount.asInstanceOf[AnyRef],
      aggregations.size.asInstanceOf[AnyRef],
      aggregations.size,
      metricsLines
    )

    // Shutdown executor and custom thread pool
    ec match {
      case executor: scala.concurrent.ExecutionContextExecutor =>
        Try(
          executor.asInstanceOf[java.util.concurrent.ExecutorService].shutdown()
        )
      case _ => // Default executor, no shutdown needed
    }

    results
  }

  private def calculateOptimalPartitions(recordCount: Long): Int = {
    val bytesPerRecord = 1024 // Assume 1KB per record
    val targetPartitionSizeMB = 128 // Target 128MB per partition
    val estimatedSizeMB = (recordCount * bytesPerRecord) / (1024 * 1024)
    val calculatedPartitions = (estimatedSizeMB / targetPartitionSizeMB).toInt

    // Bounds: min 10, max 1000
    Math.max(10, Math.min(1000, calculatedPartitions))
  }
}

object AggregationEngine {
  case class AggregationMetrics(
      name: String,
      processingTimeMs: Long,
      partitionsUsed: Int
  ) {
    def log(logger: Logger): Unit = {
      logger.info(
        "Aggregation metrics: aggregation={}, processingTimeMs={}, processingTimeSec={}, partitions={}",
        name,
        processingTimeMs.asInstanceOf[AnyRef],
        (processingTimeMs / 1000.0).asInstanceOf[AnyRef],
        partitionsUsed.asInstanceOf[AnyRef]
      )
    }
  }

  def apply(configModule: ConfigModule): AggregationEngine =
    new AggregationEngineImpl(configModule)
}
