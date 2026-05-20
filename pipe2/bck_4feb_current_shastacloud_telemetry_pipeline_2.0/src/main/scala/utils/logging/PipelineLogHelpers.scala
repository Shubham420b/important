package shasta.telemetry.datapipeline
package utils.logging

import org.apache.spark.sql.SparkSession
import org.slf4j.{Logger, MDC}
import scala.util.{Try, Success, Failure}

import utils.logging.Slf4jLogger._

object PipelineLogHelpers {
  def initJobContext(jobId: String, batchId: String, traceId: String): Unit = {
    MDC.put("job_id", jobId)
    MDC.put("batch_id", batchId)
    MDC.put("trace_id", traceId)
  }

  def clearJobContext(): Unit = {
    MDC.clear()
  }

  def jobStart(log: Logger, jobName: String, window: String): Unit = {
//    LogSep.section(s"$jobName START – $window")
    log.logInfo("Job started: name={}, window={}", jobName, window)
  }

  def jobComplete(
      log: Logger,
      jobName: String,
      durationSec: Double,
      records: Long
  ): Unit = {
    val throughput = if (durationSec > 0) (records / durationSec).toLong else 0L
    log.logInfo(
      "Job completed: name={}, duration_sec={}, records={}, throughput={} rec/s",
      jobName,
      f"$durationSec%.2f",
      records.asInstanceOf[AnyRef],
      throughput.asInstanceOf[AnyRef]
    )
    LogSep.section(f"$jobName COMPLETE – $durationSec%.1fs")
  }

  def deltaRead(
      log: Logger,
      table: String,
      path: String,
      records: Long,
      durationSec: Double
  ): Unit = {
    val throughput = if (durationSec > 0) (records / durationSec).toLong else 0L
    log.logInfo(
      "Delta read: table={}, path={}, records={}, duration_sec={}, throughput={} rec/s",
      table,
      path,
      records.asInstanceOf[AnyRef],
      f"$durationSec%.3f",
      throughput.asInstanceOf[AnyRef]
    )
  }

  def deltaWrite(
      log: Logger,
      table: String,
      path: String,
      records: Long,
      mode: String,
      durationSec: Double,
      success: Boolean = true
  ): Unit = {
    val throughput = if (durationSec > 0 && success) (records / durationSec).toLong else 0L

    if (success) {
      log.logInfo(
        """[OK] Delta write success
          |   >> Table: {}
          |   >> Path: {}
          |   >> Records: {}
          |   >> Mode: {}
          |   >> Duration: {} sec
          |   >> Throughput: {} rec/s""".stripMargin,
        table,
        path,
        records.asInstanceOf[AnyRef],
        mode,
        f"$durationSec%.3f",
        throughput.asInstanceOf[AnyRef]
      )
    } else {
      log.logError(
        """[FAIL] Delta write FAILED
          |   >> Table: {}
          |   >> Path: {}
          |   >> Records: {}
          |   >> Mode: {}
          |   >> Duration: {} sec""".stripMargin,
        table,
        path,
        records.asInstanceOf[AnyRef],
        mode,
        f"$durationSec%.3f"
      )
    }
  }

  def kafkaBatch(
      log: Logger,
      topic: String,
      batchId: Long,
      records: Long,
      durationSec: Double
  ): Unit = {
    val throughput = if (durationSec > 0) (records / durationSec).toLong else 0L
    log.logInfo(
      """[OK] Kafka batch processed
        |   >> Topic: {}
        |   >> Batch ID: {}
        |   >> Records: {}
        |   >> Duration: {} sec
        |   >> Throughput: {} rec/s""".stripMargin,
      topic,
      batchId.asInstanceOf[AnyRef],
      records.asInstanceOf[AnyRef],
      f"$durationSec%.3f",
      throughput.asInstanceOf[AnyRef]
    )
  }

  def aggregation(
      log: Logger,
      name: String,
      inputRecords: Long,
      outputRecords: Long,
      partitions: Int,
      durationSec: Double
  ): Unit = {
    val reductionPct =
      if (inputRecords > 0) (1.0 - outputRecords.toDouble / inputRecords) * 100
      else 0.0
    log.logInfo(
      """[OK] Aggregation complete
        |   >> Name: {}
        |   >> Input records: {}
        |   >> Output records: {}
        |   >> Reduction: {}%
        |   >> Partitions: {}
        |   >> Duration: {} sec""".stripMargin,
      name,
      inputRecords.asInstanceOf[AnyRef],
      outputRecords.asInstanceOf[AnyRef],
      f"$reductionPct%.1f",
      partitions.asInstanceOf[AnyRef],
      f"$durationSec%.3f"
    )
  }

  def memoryUsage(log: Logger, stage: String = "current"): Unit = {
    val rt = Runtime.getRuntime
    val usedMb = (rt.totalMemory() - rt.freeMemory()) / 1024 / 1024
    val maxMb = rt.maxMemory() / 1024 / 1024
    val usagePct = if (maxMb > 0) (usedMb.toDouble / maxMb * 100) else 0.0

    if (usagePct > 85) {
      log.logWarn(
        """[WARN] High JVM memory [{}]
          |   >> Used: {} MB
          |   >> Max: {} MB
          |   >> Usage: {}%""".stripMargin,
        stage,
        usedMb.asInstanceOf[AnyRef],
        maxMb.asInstanceOf[AnyRef],
        f"$usagePct%.1f"
      )
    } else {
      log.logInfo(
        """JVM memory [{}]
          |   >> Used: {} MB
          |   >> Max: {} MB
          |   >> Usage: {}%""".stripMargin,
        stage,
        usedMb.asInstanceOf[AnyRef],
        maxMb.asInstanceOf[AnyRef],
        f"$usagePct%.1f"
      )
    }
  }

  def sparkMemory(log: Logger, spark: SparkSession): Unit = {
    Try {
      val sc = spark.sparkContext
      val memStatus = sc.getExecutorMemoryStatus
      val totalMb = memStatus.values.map(_._1).sum / 1024 / 1024
      val usedMb = memStatus.values.map(m => m._1 - m._2).sum / 1024 / 1024

      log.logInfo(
        """Spark executor memory
          |   >> Executors: {}
          |   >> Total: {} MB
          |   >> Used: {} MB""".stripMargin,
        memStatus.size.asInstanceOf[AnyRef],
        totalMb.asInstanceOf[AnyRef],
        usedMb.asInstanceOf[AnyRef]
      )
    } match {
      case Success(_) => // Logged successfully
      case Failure(e) =>
        log.logDebug("Unable to fetch Spark memory status: {}", e.getMessage)
    }
  }

  def databaseWrite(
      log: Logger,
      table: String,
      records: Long,
      durationSec: Double,
      success: Boolean = true
  ): Unit = {
    val throughput =
      if (durationSec > 0 && success) (records / durationSec).toLong else 0L

    if (success) {
      log.logInfo(
        """[OK] Database write success
          |   >> Table: {}
          |   >> Records: {}
          |   >> Duration: {} sec
          |   >> Throughput: {} rec/s""".stripMargin,
        table,
        records.asInstanceOf[AnyRef],
        f"$durationSec%.3f",
        throughput.asInstanceOf[AnyRef]
      )
    } else {
      log.logError(
        """[FAIL] Database write FAILED
          |   >> Table: {}
          |   >> Records: {}
          |   >> Duration: {} sec""".stripMargin,
        table,
        records.asInstanceOf[AnyRef],
        f"$durationSec%.3f"
      )
    }
  }

  def databaseOperations(
      log: Logger,
      operation: String,
      tableName: String,
      recordCount: Long,
      durationMs: Long,
      success: Boolean
  ): Unit = {
    val durationSec = durationMs / 1000.0
    val status = if (success) "Success" else "Failed"

    log.logInfo(
      """[OK] Database Operations
        |   >> Operation: {}
        |   >> Table: {}
        |   >> Status: {}
        |   >> Total records: {}
        |   >> Duration: {} sec
        |   >> Throughput: {} records/sec""".stripMargin,
      operation.asInstanceOf[AnyRef],
      tableName.asInstanceOf[AnyRef],
      status.asInstanceOf[AnyRef],
      recordCount.asInstanceOf[AnyRef],
      f"${durationSec}%.3f".asInstanceOf[AnyRef],
      f"${recordCount / durationSec}%.0f".asInstanceOf[AnyRef]
    )
  }
}
