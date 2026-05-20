package shasta.telemetry.datapipeline
package core.services

import org.slf4j.Logger
import scala.util.{Failure, Success, Try}
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.concurrent.duration._
import java.util.concurrent.Executors

import di.ConfigModule
import utils.logging.Slf4jLogger._
import utils.logging.PipelineLoggerExtensions.{LoggerOps, RichLogger}

trait ParallelExecutor {
  def executeParallel(
      operations: List[() => Try[Unit]],
      maxParallelism: Int = 20,
      batchSize: Int = 10,
      timeout: Duration = 30.minutes
  ): ParallelExecutor.ExecutionSummary
}

final class ParallelExecutorImpl(configModule: ConfigModule)
    extends ParallelExecutor {
  val log: Logger = configModule.log.forName("[ParallelExecutor]")

  override def executeParallel(
      operations: List[() => Try[Unit]],
      maxParallelism: Int = 20,
      batchSize: Int = 10,
      timeout: Duration = 30.minutes
  ): ParallelExecutor.ExecutionSummary = {
    if (operations.isEmpty) {
      return ParallelExecutor.ExecutionSummary(0, 0, 0, List.empty)
    }

    val threadPoolSize = Math.min(30, maxParallelism + 10)
    val executorService = Executors.newFixedThreadPool(threadPoolSize)
    implicit val ec: ExecutionContext =
      ExecutionContext.fromExecutorService(executorService)

    try {
      val parallelTimer = log.startTimer("parallel-execution")

      log.logInfo(
        """Starting parallel execution
          |  >> totalOperations: {}
          |  >> batchSize: {}
          |  >> maxParallelism: {}
          |  >> threadPoolSize: {}""".stripMargin,
        operations.length.asInstanceOf[AnyRef],
        batchSize.asInstanceOf[AnyRef],
        maxParallelism.asInstanceOf[AnyRef],
        threadPoolSize.asInstanceOf[AnyRef]
      )
      val startTime = System.currentTimeMillis()

      // Execute in controlled batches to avoid resource throttling
      val allResults = operations
        .grouped(batchSize)
        .zipWithIndex
        .flatMap { case (batch, batchIndex) =>
          val totalBatches = (operations.length + batchSize - 1) / batchSize
          if (batchIndex == 0 || totalBatches > 1) {
            log.logDebug(
              "Processing batch {}/{} ({} operations)",
              (batchIndex + 1).toString,
              totalBatches.toString,
              batch.size.toString
            )
          }
          val batchStart = System.currentTimeMillis()

          val futures = batch.zipWithIndex.map { case (operation, opIdx) =>
            Future {
              val opStart = System.currentTimeMillis()
              val result = try {
                val res = operation()
                if (res.isFailure) {
                  log.logDebug(
                    "Operation failed: batch {}, op {}",
                    (batchIndex + 1).toString,
                    opIdx.toString
                  )
                }
                res
              } catch {
                case e: Exception =>
                  log.logError(
                    "Operation exception: batch {}, op {} - {} ({})",
                    (batchIndex + 1).toString,
                    opIdx.toString,
                    e.getMessage,
                    e.getClass.getSimpleName
                  )
                  Failure(e)
              }
              val opDuration = System.currentTimeMillis() - opStart
              (result, opDuration)
            }
          }

          val batchResultsWithTimings =
            Await.result(Future.sequence(futures), timeout)
          val batchResults = batchResultsWithTimings.map(_._1)
          val timings = batchResultsWithTimings.map(_._2)

          val batchDuration = System.currentTimeMillis() - batchStart
          val batchSuccess = batchResults.count(_.isSuccess)
          val batchFailed = batchResults.count(_.isFailure)

          // Log any batch failures immediately
          if (batchFailed > 0) {
            batchResults.zipWithIndex.foreach {
              case (Failure(e), idx) =>
                log.logError(
                  "Batch operation failed: batch {}, op {} - {} ({})",
                  (batchIndex + 1).toString,
                  idx.toString,
                  e.getMessage,
                  e.getClass.getSimpleName
                )
              case _ => // Success, ignore
            }
          }

          val successMark = if (batchFailed == 0) "[OK]" else "[WARN]"
          log.logInfo(
            """Batch {}/{} complete {}
              |  >> succeeded: {} | failed: {}
              |  >> duration: {} ms""".stripMargin,
            (batchIndex + 1).toString,
            totalBatches.toString,
            successMark,
            batchSuccess.toString,
            batchFailed.toString,
            batchDuration.toString
          )

          batchResults
        }
        .toList

      val duration = System.currentTimeMillis() - startTime
      val successful = allResults.count(_.isSuccess)
      val failed = allResults.count(_.isFailure)
      val failures = allResults.collect { case Failure(e) => e }
      val opsPerSec = if (duration > 0) f"${allResults.length.toDouble / (duration / 1000.0)}%.2f" else "N/A"

      log.logInfo(
        """Parallel execution completed
          |  >> succeeded: {}/{}
          |  >> failed: {}
          |  >> duration: {} ms ({} ops/sec)
          |  >> successRate: {}%""".stripMargin,
        successful.asInstanceOf[AnyRef],
        allResults.length.asInstanceOf[AnyRef],
        failed.asInstanceOf[AnyRef],
        duration.asInstanceOf[AnyRef],
        opsPerSec,
        if (allResults.length > 0) f"${(successful.toDouble / allResults.length) * 100}%.1f" else "N/A"
      )

      parallelTimer.stop()

      ParallelExecutor.ExecutionSummary(
        totalOperations = allResults.length,
        successfulOperations = successful,
        failedOperations = failed,
        failures = failures
      )
    } catch {
      case e: Exception =>
        log.logError(
          """Parallel execution fatal error
            |  >> error: {}
            |  >> type: {}
            |  >> totalOperations: {}""".stripMargin,
          e.getMessage,
          e.getClass.getSimpleName,
          operations.length.asInstanceOf[AnyRef]
        )
        ParallelExecutor.ExecutionSummary(
          totalOperations = operations.length,
          successfulOperations = 0,
          failedOperations = operations.length,
          failures = List(e)
        )
    } finally {
      executorService.shutdown()
      try {
        if (
          !executorService.awaitTermination(
            10,
            java.util.concurrent.TimeUnit.SECONDS
          )
        ) {
          executorService.shutdownNow()
        }
      } catch {
        case _: InterruptedException =>
          executorService.shutdownNow()
      }
    }
  }
}

object ParallelExecutor {
  case class ExecutionSummary(
      totalOperations: Int,
      successfulOperations: Int,
      failedOperations: Int,
      failures: List[Throwable]
  ) {

    def printSummary(log: Logger): Unit = {
      val successRate =
        if (totalOperations > 0)
          f"${(successfulOperations.toDouble / totalOperations) * 100}%.1f%%"
        else "N/A"

      log.logInfo(
        """Parallel execution summary
          |  >> succeeded: {}/{}
          |  >> failed: {}
          |  >> successRate: {}""".stripMargin,
        successfulOperations.asInstanceOf[AnyRef],
        totalOperations.asInstanceOf[AnyRef],
        failedOperations.asInstanceOf[AnyRef],
        successRate
      )

      if (failures.nonEmpty) {
        failures.zipWithIndex.foreach { case (e, idx) =>
          log.logError(
            """Failed operation #{}
              |  >> type: {}
              |  >> error: {}
              |  >> stacktrace:
              |{}""".stripMargin,
            (idx + 1).toString,
            e.getClass.getSimpleName,
            e.getMessage,
            e.getStackTrace.take(10).map(s => s"    at $s").mkString("\n")
          )
        }
      }
    }

    def isFullSuccess: Boolean = failedOperations == 0
    def hasAnySuccess: Boolean = successfulOperations > 0
    def successRatePercentage: Double = {
      if (totalOperations > 0)
        (successfulOperations.toDouble / totalOperations) * 100.0
      else 0.0
    }
  }

  def apply(configModule: ConfigModule): ParallelExecutor =
    new ParallelExecutorImpl(configModule)
}
