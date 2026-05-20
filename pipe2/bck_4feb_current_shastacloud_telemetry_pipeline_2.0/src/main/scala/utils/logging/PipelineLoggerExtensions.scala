package shasta.telemetry.datapipeline
package utils.logging

import org.slf4j.Logger
import org.apache.spark.sql.SparkSession

import utils.logging.Slf4jLogger._
object PipelineLoggerExtensions {
  implicit class RichLogger(parent: Logger) {
    def forClass(any: AnyRef): Logger = PipelineLogger(
      s"${parent.getName}.${any.getClass.getSimpleName.stripSuffix("$")}"
    )

    def forName(name: String): Logger = PipelineLogger(
      s"${parent.getName}.$name"
    )
  }
  implicit class LoggerOps(private val log: Logger) extends AnyVal {
    def logJobStart(jobName: String, window: String): Unit =
      PipelineLogHelpers.jobStart(log, jobName, window)

    def logJobComplete(
        jobName: String,
        durationMs: Long,
        records: Long = 0L
    ): Unit = {
      val durationSec = durationMs / 1000.0
      PipelineLogHelpers.jobComplete(log, jobName, durationSec, records)
    }

    // ========================================================================
    // DELTA LAKE EXTENSIONS
    // ========================================================================

    def logDeltaRead(
        table: String,
        path: String,
        records: Long,
        durationSec: Double
    ): Unit =
      PipelineLogHelpers.deltaRead(
        log,
        table,
        path,
        records,
        durationSec
      )

    def logDeltaWrite(
        table: String,
        path: String,
        records: Long,
        mode: String,
        durationSec: Double,
        success: Boolean = true
    ): Unit =
      PipelineLogHelpers.deltaWrite(
        log,
        table,
        path,
        records,
        mode,
        durationSec,
        success
      )

    // ========================================================================
    // KAFKA EXTENSIONS
    // ========================================================================

    def logKafkaBatch(
        topic: String,
        batchId: Long,
        records: Long,
        durationSec: Double
    ): Unit =
      PipelineLogHelpers.kafkaBatch(
        log,
        topic,
        batchId,
        records,
        durationSec
      )

    // ========================================================================
    // AGGREGATION EXTENSIONS
    // ========================================================================

    def logAggregation(
        name: String,
        inputRecords: Long,
        outputRecords: Long,
        partitions: Int,
        durationSec: Double
    ): Unit =
      PipelineLogHelpers.aggregation(
        log,
        name,
        inputRecords,
        outputRecords,
        partitions,
        durationSec
      )

    // ========================================================================
    // MEMORY MONITORING EXTENSIONS
    // ========================================================================

    def logMemoryUsage(stage: String = "current"): Unit =
      PipelineLogHelpers.memoryUsage(log, stage)

    def logSparkMemory(spark: SparkSession): Unit =
      PipelineLogHelpers.sparkMemory(log, spark)

    // ========================================================================
    // DATABASE EXTENSIONS
    // ========================================================================

    def logDatabaseWrite(
        table: String,
        records: Long,
        durationSec: Double,
        success: Boolean = true
    ): Unit =
      PipelineLogHelpers.databaseWrite(
        log,
        table,
        records,
        durationSec,
        success
      )

    def logDatabaseOperations(
        operation: String,
        tableName: String,
        recordCount: Long,
        durationMs: Long,
        success: Boolean
    ): Unit =
      PipelineLogHelpers.databaseOperations(
        log,
        operation,
        tableName,
        recordCount,
        durationMs,
        success
      )
    // ========================================================================
    // TIMER EXTENSIONS
    // ========================================================================

    def startTimer(operationName: String): OperationTimer = {
      // Removed verbose timer logs - duration logged by caller at INFO level
      // log.logDebug("Timer started: operation={}", operationName)
      new OperationTimer(operationName, log)
    }

    def logTotalExecutionTime(
        label: String = "Total Execution"
    )(startTimeNano: Long): Unit = {
      val endTimeNano = System.nanoTime()
      val durationMs = (endTimeNano - startTimeNano) / 1000000
      val durationSec = durationMs / 1000.0
      LogSep.section()
      log.logInfo("{}: duration_sec={}", f"$label", f"$durationSec%.2f")
      LogSep.section()
    }

    def printTimingBreakdown(
        categories: Map[String, Long],
        totalMs: Long
    ): Unit = {
      LogSep.section("TIMING BREAKDOWN")
      categories.toSeq.sortBy(-_._2).foreach { case (category, durationMs) =>
        val durationSec = durationMs / 1000.0
        val percentage =
          if (totalMs > 0) (durationMs.toDouble / totalMs) * 100 else 0.0
        log.logInfo(
          "{}: duration_sec={}, percentage={}%",
          f"$category%-30s",
          f"$durationSec%.2f",
          f"$percentage%.1f"
        )
      }
      LogSep.section()
    }
  }

  class OperationTimer(operationName: String, log: Logger) {
    private val startTime: Long = System.currentTimeMillis()
    private var stopped: Boolean = false

    def stop(): Long = {
      if (!stopped) {
        stopped = true
        val duration = System.currentTimeMillis() - startTime
        // Removed verbose timer logs - duration logged by caller at INFO level
        // log.logDebug(
        //   "Timer stopped: operation={}, duration_ms={}",
        //   operationName,
        //   duration.asInstanceOf[AnyRef]
        // )
        duration
      } else {
        0L
      }
    }

    def elapsed(): Long = {
      System.currentTimeMillis() - startTime
    }
  }
}
