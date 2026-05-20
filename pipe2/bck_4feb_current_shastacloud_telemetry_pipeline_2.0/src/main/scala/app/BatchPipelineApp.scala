package shasta.telemetry.datapipeline
package app

import java.util.UUID
import org.slf4j.Logger

import scala.util.{Failure, Success, Try}
import java.time.{LocalDateTime, ZoneOffset}
import di.Container
import utils.logging.Slf4jLogger._
import utils.logging.PipelineLoggerExtensions._
import utils.logging.{LogSep, PipelineLogHelpers}
import utils.common.JobSchedulingUtils.shouldRun
import utils.monitoring.{PerformanceMonitor, PerformanceReport}
import jobs.batch.{BatchDbWriter30Minute, BatchDeltaWriter30Minute, BatchDeltaWriter5Minute, BatchKafkaSource5Minute, BatchNotification}

import org.apache.spark.sql.SparkSession

object BatchPipelineApp {
  // ========================================================================
  // DEBUG MODE ENABLED: Infra Traffic Aggregation Debugging
  // ========================================================================
  // This pipeline is configured to ONLY run the 30-minute BatchDbWriter job
  // to debug the infra traffic aggregation issue for MAC: 885a23508134
  //
  // Disabled:
  //  - 5-minute Kafka source job
  //  - 5-minute Delta writer job
  //  - 15-minute jobs
  //  - 30-minute Delta writer job
  //
  // Active:
  //  - 30-minute Database writer (with debug logging for MAC 885a23508134)
  // ========================================================================

  def run(container: Container): Unit = {
    val log: Logger = container.log.forName("[BatchJob]")
    val result = executePipeline(container)
//    result match {
//      case Success(execResult) =>
//        printMetrics(execResult.metrics, container.log)
//        log.logInfo("Performance report generated: {}", execResult.performanceReport.summary)
//      case Failure(exception) =>
//        log.logError(
//          "Pipeline execution failed: errorMessage={} | errorClass={} | error={}",
//          exception.getMessage,
//          exception.getClass.getName,
//          exception.toString
//        )
//        exception.printStackTrace()
//        throw exception
//    }
  }

  private def executePipeline(container: Container): Try[PipelineExecutionResult] =
    Try {
      val log = container.log.forName("[BatchJob]")
      val spark: SparkSession = container.spark
      val jvmStartTime: Long = System.nanoTime()
      var kafkaSource5MinJob: BatchKafkaSource5Minute = null
//      var deltaWriter5MinuteJob: BatchDeltaWriter5Minute = null
////      var deltaWriter15MinuteJob: BatchDeltaWriter15Minute = null
//      var deltaWriter30MinuteJob: BatchDeltaWriter30Minute = null
////      var batchMQTT5MinJob: BatchMQTT = null
//
//
//      // Initialize performance monitor
////      val perfMonitor = new PerformanceMonitor(log, spark)
////      perfMonitor.start("Batch Pipeline Execution")
//
//      val jobId = s"batch-pipeline-${System.currentTimeMillis()}"
//      val batchId = System.currentTimeMillis().toString
//      val traceId = UUID.randomUUID().toString
//      PipelineLogHelpers.initJobContext(jobId, batchId, traceId)
//      val jobSubmittedAt: LocalDateTime = container.jobSubmittedAt
//      val processingStartTime: Long = System.nanoTime()
//      val initializationTimeMs: Long = (processingStartTime - jvmStartTime) / 1000000
//
////      perfMonitor.checkpoint("Context Initialized")
//
//      LogSep.section("PIPELINE INITIALIZATION")
//      log.logInfo("Batch pipeline starting:  sparkAppId:{}, jobId={}, batchId={}, traceId={}",
//        spark.sparkContext.applicationId,
//        jobId,
//        batchId,
//        traceId
//      )
//      PipelineLogHelpers.memoryUsage(log, "post-initialization")
//      perfMonitor.logSystemSnapshot("Post Initialization")
//      LogSep.section()

      val is5MinuteAggRequired: Boolean = false // DEBUG: Disabled for infra traffic debugging
      val is15MinuteAggRequired: Boolean = false // DEBUG: Disabled for infra traffic debugging
      val is30MinuteAggRequired: Boolean = true // DEBUG: Force enable for infra traffic debugging

      // COMMENTED OUT: Using hardcoded values above for debugging
      // val is5MinuteAggRequired: Boolean = shouldRun(jobSubmittedAt, 5)
      // val is15MinuteAggRequired: Boolean = shouldRun(jobSubmittedAt, 15)
      // val is30MinuteAggRequired: Boolean = shouldRun(jobSubmittedAt, 30)

//      log.logInfo(
//        "Job scheduling determined: run5Min={}, run15Min={}, run30Min={}",
//        is5MinuteAggRequired.asInstanceOf[AnyRef],
//        is15MinuteAggRequired.asInstanceOf[AnyRef],
//        is30MinuteAggRequired.asInstanceOf[AnyRef]
//      )
//
//      perfMonitor.checkpoint("Job Scheduling Determined")
//
//      if (!is5MinuteAggRequired && !is15MinuteAggRequired && !is30MinuteAggRequired) {
//        log.logError(
//          "No aggregation job scheduled: jobSubmitTimestamp={}",
//          jobSubmittedAt.toString
//        )
//        throw new Exception(
//          s"No aggregation job scheduled at $jobSubmittedAt"
//        )
//      }

//      if (is5MinuteAggRequired) {
//        perfMonitor.checkpoint("Starting 5-Minute Job")
//        val job5MinTimer = log.startTimer("5-Minute Job")
//        log.logJobStart(
//          "5-Minute Job",
//          LocalDateTime.now(ZoneOffset.UTC).toString
//        )
//
//        // ==========================================
//        // ONLY KAFKA SOURCE - NO CACHE, NO DELTA WRITES, NO DB WRITES
//        // ==========================================
//        kafkaSource5MinJob = new BatchKafkaSource5Minute(container)
//        kafkaSource5MinJob.startExecution(writeToCache = false) // Don't write to cache
//
//        val kafkaRecordsProcessed = kafkaSource5MinJob.totalConnectionPayloadProcessed +
//                                     kafkaSource5MinJob.totalStatePayloadProcessed
//        perfMonitor.recordDataVolume(kafkaRecordsProcessed.toLong)
//        perfMonitor.checkpoint("Kafka Source Completed")
//
//        log.logInfo("Kafka source processing complete")
//        log.logMemoryUsage("post-kafka-processing")
//        perfMonitor.logSystemSnapshot("Post Kafka Processing")

        // ==========================================
        // DELTA WRITER 5-MINUTE - COMMENTED OUT
        // ==========================================
        // LogSep.subsection("Delta Writer 5-Minute")
        // deltaWriter5MinuteJob = new BatchDeltaWriter5Minute(container)
        // if (cacheMetadata.isDefined) {
        //   log.logInfo("Running Delta Writer with cache")
        //   deltaWriter5MinuteJob.executeWithCache(cacheMetadata)
        // } else {
        //   log.logInfo("Running Delta Writer without cache")
        //   deltaWriter5MinuteJob.startExecution()
        // }
        // perfMonitor.checkpoint("Delta Writer 5-Min Completed")
        // log.logInfo("Delta Writer complete")
        // log.logMemoryUsage("post-delta-writer")
        // perfMonitor.logSystemSnapshot("Post Delta Writer")

        // ==========================================
        // BATCH NOTIFICATION - COMMENTED OUT
        // ==========================================
        // LogSep.subsection("Batch Notification")
        // val batchNotification = new BatchNotification(container)
        // batchNotification.startExecution()
        // log.logInfo("Batch Notification complete")
        // perfMonitor.checkpoint("Batch Notification Completed")

//        job5MinTimer.stop()
//        log.logJobComplete("5-Minute Job", job5MinTimer.elapsed())
//        perfMonitor.checkpoint("5-Minute Job Finished")
//      }
      // ==========================================
      // 15-MINUTE JOB - COMMENTED OUT
      // ==========================================
      // if (is15MinuteAggRequired) {
      //   perfMonitor.checkpoint("Starting 15-Minute Job")
      //   val job15MinTimer = log.startTimer("15-Minute Job")
      //   log.logJobStart(
      //     "15-Minute Job",
      //     LocalDateTime.now(ZoneOffset.UTC).toString
      //   )
      //   job15MinTimer.stop()
      //   log.logJobComplete("15-Minute Job", job15MinTimer.elapsed())
      //   perfMonitor.checkpoint("15-Minute Job Finished")
      // }

      // ==========================================
      // 30-MINUTE JOB - DEBUG MODE: Only run BatchDbWriter30Minute
      // ==========================================
       if (is30MinuteAggRequired) {
//         perfMonitor.checkpoint("Starting 30-Minute Job - DEBUG MODE")
//         val job30MinTimer = log.startTimer("30-Minute Job")
//         log.logJobStart(
//           "30-Minute Job - DEBUG: Infra Traffic Aggregation",
//           LocalDateTime.now(ZoneOffset.UTC).toString
//         )

         // DEBUG MODE: Only run database writer to debug infra traffic issue
         val batch30minuteDB = new BatchDbWriter30Minute(container)
         batch30minuteDB.startExecution()
//         perfMonitor.checkpoint("Database Write 30-Minute Completed")
//         log.logInfo("Database write 30 minute processing complete")
//         log.logMemoryUsage("post-db-write-30-minute")
//         perfMonitor.logSystemSnapshot("Post DB Write 30 Minute")

         // COMMENTED OUT: Delta Writer not needed for debugging
         // LogSep.subsection("Delta Writer 30-Minute")
         // val job30minuteDelta = new BatchDeltaWriter30Minute(container)
         // job30minuteDelta.startExecution()
         // perfMonitor.checkpoint("Delta Writer 30-Min Completed")
         // log.logInfo("Delta Writer complete")
         // log.logMemoryUsage("post-delta-writer")
         // perfMonitor.logSystemSnapshot("Post Delta Writer")

//         job30MinTimer.stop()
//         log.logJobComplete("30-Minute Job", job30MinTimer.elapsed())
//         perfMonitor.checkpoint("30-Minute Job Finished")
       }




      val jobEndTime: Long = System.nanoTime()
      val totalDurationMs: Long = (jobEndTime - jvmStartTime) / 1000000
//      val processingDurationMs: Long = (jobEndTime - processingStartTime) / 1000000

      log.logMemoryUsage("pipeline-end")
      log.logSparkMemory(spark)
//      perfMonitor.logSystemSnapshot("Pipeline End")

      log.logTotalExecutionTime("Pipeline Total Execution")(jobEndTime)

      // Generate comprehensive performance report for this pipeline
//      val perfReport = perfMonitor.generateReport("SUCCESS")

      PipelineExecutionResult(
        metrics = PipelineMetrics(
          totalDurationMs = totalDurationMs,
          initializationMs = 123,
          processingDurationMs = 123,
          totalConnectionPayloads =
            if (kafkaSource5MinJob != null)
              kafkaSource5MinJob.totalConnectionPayloadProcessed
            else 0,
          totalStatePayloads =
            if (kafkaSource5MinJob != null)
              kafkaSource5MinJob.totalStatePayloadProcessed
            else 0,
          isSuccess = true
        ),
//        performanceReport = perfReport
      )
    }

  private def printMetrics(metrics: PipelineMetrics, log: Logger): Unit = {
    val totalPayloads: BigInt = metrics.totalConnectionPayloads + metrics.totalStatePayloads
    val throughput: Double = if (metrics.processingDurationMs > 0) {
      totalPayloads.toDouble / (metrics.processingDurationMs / 1000.0)
    } else 0.0

    LogSep.section("PIPELINE EXECUTION SUMMARY")

    log.logInfo(
      "Pipeline Status: status={}",
      Map("status" -> (if (metrics.isSuccess) "SUCCESS" else "FAILED"))
    )

    LogSep.subsection("Timing Breakdown")
    val timingCategories = Map(
      "Spark Initialization" -> metrics.initializationMs,
      "Actual Processing" -> metrics.processingDurationMs
    )
    log.printTimingBreakdown(timingCategories, metrics.totalDurationMs)

    LogSep.subsection("Data Processed")
    log.logInfo(
      "Payload Statistics: connectionPayloads={} | statePayloads={} | totalPayloads={} | throughput={} payloads/sec",
      metrics.totalConnectionPayloads.asInstanceOf[AnyRef],
      metrics.totalStatePayloads.asInstanceOf[AnyRef],
      totalPayloads.asInstanceOf[AnyRef],
      f"$throughput%.2f payloads/sec"
    )

    LogSep.subsection("Initialization Details")
    log.logInfo(
      """Spark initialization ({} sec) includes:
        |  • Downloading JARs from S3
        |  • Starting Spark driver
        |  • Setting up Hadoop filesystem
        |  • Loading Delta Lake libraries
        |  • Initializing Kafka connectors""".stripMargin,
      f"${metrics.initializationMs / 1000.0}%.1f"
    )

    LogSep.section()
  }

  private case class PipelineMetrics(
      totalDurationMs: Long,
      initializationMs: Long,
      processingDurationMs: Long,
      totalConnectionPayloads: BigInt,
      totalStatePayloads: BigInt,
      isSuccess: Boolean
  )
  
  private case class PipelineExecutionResult(
      metrics: PipelineMetrics,
//      performanceReport: PerformanceReport
  )
}
