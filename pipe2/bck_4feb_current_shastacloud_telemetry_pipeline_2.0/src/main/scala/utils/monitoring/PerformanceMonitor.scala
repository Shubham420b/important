package shasta.telemetry.datapipeline
package utils.monitoring

import org.apache.spark.sql.SparkSession
import org.slf4j.Logger
import utils.logging.Slf4jLogger._
import utils.logging.LogSep

import java.lang.management.ManagementFactory
import scala.collection.JavaConverters._
import java.time.{Duration, LocalDateTime, ZoneOffset}

class PerformanceMonitor(log: Logger, spark: SparkSession) {
  
  private val runtime = Runtime.getRuntime
  private val memoryBean = ManagementFactory.getMemoryMXBean
  private val gcBeans = ManagementFactory.getGarbageCollectorMXBeans.asScala
  private val threadBean = ManagementFactory.getThreadMXBean
  private val osBean = ManagementFactory.getOperatingSystemMXBean
  
  private var startTimeNanos: Long = 0L
  private var startTimestamp: LocalDateTime = _
  private var lastCheckpointNanos: Long = 0L
  private var lastCheckpointName: String = "start"
  
  private var initialGcCount: Long = 0L
  private var initialGcTime: Long = 0L
  
  // Metrics storage
  private val checkpoints = scala.collection.mutable.ArrayBuffer[(String, Long, Long)]()
  private var recordsProcessed: Long = 0L
  private var bytesProcessed: Long = 0L
  
  def start(sessionName: String = "Pipeline"): Unit = {
    startTimeNanos = System.nanoTime()
    startTimestamp = LocalDateTime.now(ZoneOffset.UTC)
    lastCheckpointNanos = startTimeNanos
    
    // Capture initial GC stats
    initialGcCount = gcBeans.map(_.getCollectionCount).filter(_ > 0).sum
    initialGcTime = gcBeans.map(_.getCollectionTime).filter(_ > 0).sum
    
    LogSep.section(s"PERFORMANCE MONITORING STARTED: $sessionName")
    log.logInfo(
      """[*] Performance monitoring session started
        |  >> Session: {}
        |  >> Start time: {}
        |  >> JVM uptime: {} ms""".stripMargin,
      sessionName,
      startTimestamp.toString,
      ManagementFactory.getRuntimeMXBean.getUptime.asInstanceOf[AnyRef]
    )
    logSystemSnapshot("Initial")
  }

  def checkpoint(name: String): Long = {
    val currentNanos = System.nanoTime()
    val elapsedFromLast = currentNanos - lastCheckpointNanos
    val totalElapsed = currentNanos - startTimeNanos
    
    checkpoints += ((name, elapsedFromLast, totalElapsed))
    
    log.logInfo(
      """[#] Performance checkpoint reached
        |  >> Checkpoint: {}
        |  >> Since last: {} ms
        |  >> Total elapsed: {} ms""".stripMargin,
      name,
      (elapsedFromLast / 1000000).asInstanceOf[AnyRef],
      (totalElapsed / 1000000).asInstanceOf[AnyRef]
    )
    
    lastCheckpointNanos = currentNanos
    lastCheckpointName = name
    
    elapsedFromLast / 1000000 // Return milliseconds
  }
  
  def recordDataVolume(records: Long, bytes: Long = 0L): Unit = {
    recordsProcessed += records
    bytesProcessed += bytes
    
    log.logInfo(
      """📈 Data volume recorded
        |  >> Current batch: {} records, {} bytes
        |  >> Cumulative: {} records, {} bytes""".stripMargin,
      records.asInstanceOf[AnyRef],
      bytes.asInstanceOf[AnyRef],
      recordsProcessed.asInstanceOf[AnyRef],
      bytesProcessed.asInstanceOf[AnyRef]
    )
  }
  
  def generateReport(status: String = "COMPLETED"): PerformanceReport = {
    val endTimeNanos = System.nanoTime()
    val endTimestamp = LocalDateTime.now(ZoneOffset.UTC)
    val totalDurationMs = (endTimeNanos - startTimeNanos) / 1000000
    val totalDurationSec = totalDurationMs / 1000.0
    
    LogSep.section(s"PERFORMANCE MONITORING REPORT: $status")
    
    // 1. TIMING ANALYSIS
    LogSep.subsection("Timing Analysis")
    log.logInfo(
      """[T] Overall timing summary
        |  >> Start: {}
        |  >> End: {}
        |  >> Duration: {} s ({} ms)""".stripMargin,
      startTimestamp.toString,
      endTimestamp.toString,
      f"$totalDurationSec%.3f",
      totalDurationMs.asInstanceOf[AnyRef]
    )
    
    // Checkpoint breakdown - ATOMIC LOG (all checkpoints in single statement)
    if (checkpoints.nonEmpty) {
      val checkpointSummary = checkpoints.map { case (name, elapsed, total) =>
        val elapsedMs = elapsed / 1000000
        val totalMs = total / 1000000
        val percentage = if (totalDurationMs > 0) (elapsedMs * 100.0 / totalDurationMs) else 0.0
        f"  >> $name: ${elapsedMs}ms (cumulative: ${totalMs}ms, ${percentage}%.2f%%)"
      }.mkString("\n")
      
      log.logInfo(
        """Checkpoint performance breakdown:
          |{}""".stripMargin,
        checkpointSummary
      )
    }
    
    // 2. THROUGHPUT ANALYSIS
    LogSep.subsection("Throughput Analysis")
    val recordsPerSec = if (totalDurationSec > 0) recordsProcessed / totalDurationSec else 0.0
    val mbPerSec = if (totalDurationSec > 0) (bytesProcessed / 1048576.0) / totalDurationSec else 0.0
    
    log.logInfo(
      """[#] Data processing summary
        |  >> Total records: {}
        |  >> Total bytes: {} ({} MB)
        |  >> Throughput: {} rec/s, {} MB/s""".stripMargin,
      recordsProcessed.asInstanceOf[AnyRef],
      bytesProcessed.asInstanceOf[AnyRef],
      (bytesProcessed / 1048576.0).asInstanceOf[AnyRef],
      f"$recordsPerSec%.2f",
      f"$mbPerSec%.2f"
    )
    
    // 3. MEMORY ANALYSIS
    LogSep.subsection("Memory Analysis")
    logMemoryDetails()
    
    // 4. GC ANALYSIS
    LogSep.subsection("Garbage Collection Analysis")
    val finalGcCount = gcBeans.map(_.getCollectionCount).filter(_ > 0).sum
    val finalGcTime = gcBeans.map(_.getCollectionTime).filter(_ > 0).sum
    val gcCount = finalGcCount - initialGcCount
    val gcTimeMs = finalGcTime - initialGcTime
    val gcPercentage = if (totalDurationMs > 0) (gcTimeMs * 100.0 / totalDurationMs) else 0.0
    
    // Build GC collector summary - ATOMIC LOG
    val gcCollectorSummary = gcBeans.filter(_.getCollectionCount > 0).map { gc =>
      val count = gc.getCollectionCount
      val time = gc.getCollectionTime
      val avgTime = time.toDouble / count
      f"  >> ${gc.getName}: ${count} collections, ${time}ms total, ${avgTime}%.2fms avg"
    }.mkString("\n")
    
    val gcSummaryText = if (gcCollectorSummary.nonEmpty) {
      s"\n$gcCollectorSummary"
    } else {
      ""
    }
    
    log.logInfo(
      """Garbage collection activity
        |  >> Collections: {}
        |  >> Total GC time: {} ms
        |  >> GC percentage: {}%%{}""".stripMargin,
      gcCount.asInstanceOf[AnyRef],
      gcTimeMs.asInstanceOf[AnyRef],
      f"$gcPercentage%.2f",
      gcSummaryText
    )
    
    // 5. THREAD ANALYSIS
    LogSep.subsection("Thread Analysis")
    val threadCount = threadBean.getThreadCount
    val peakThreadCount = threadBean.getPeakThreadCount
    val daemonThreadCount = threadBean.getDaemonThreadCount
    
    log.logInfo(
      """Thread metrics
        |  >> Current threads: {}
        |  >> Peak threads: {}
        |  >> Daemon threads: {}""".stripMargin,
      threadCount.asInstanceOf[AnyRef],
      peakThreadCount.asInstanceOf[AnyRef],
      daemonThreadCount.asInstanceOf[AnyRef]
    )
    
    // 6. SPARK METRICS
    LogSep.subsection("Spark Metrics")
    logSparkMetrics()
    
    // 7. RESOURCE EFFICIENCY
    LogSep.subsection("Resource Efficiency")
    val avgRecordsPerMs = if (totalDurationMs > 0) recordsProcessed.toDouble / totalDurationMs else 0.0
    val avgBytesPerMs = if (totalDurationMs > 0) bytesProcessed.toDouble / totalDurationMs else 0.0
    
    log.logInfo(
      """Processing efficiency
        |  >> Records per ms: {}
        |  >> Bytes per ms: {}""".stripMargin,
      f"$avgRecordsPerMs%.2f",
      f"$avgBytesPerMs%.2f"
    )
    
    LogSep.section()
    
    // Return structured report
    PerformanceReport(
      startTime = startTimestamp,
      endTime = endTimestamp,
      durationMs = totalDurationMs,
      recordsProcessed = recordsProcessed,
      bytesProcessed = bytesProcessed,
      recordsPerSecond = recordsPerSec,
      mbPerSecond = mbPerSec,
      gcCollections = gcCount,
      gcTimeMs = gcTimeMs,
      gcPercentage = gcPercentage,
      threadCount = threadCount,
      peakThreadCount = peakThreadCount,
      checkpoints = checkpoints.toList,
      status = status
    )
  }
  
  def logSystemSnapshot(label: String): Unit = {
    LogSep.subsection(s"System Snapshot: $label")
    
    // Memory
    val heapUsed = memoryBean.getHeapMemoryUsage.getUsed / 1048576
    val heapMax = memoryBean.getHeapMemoryUsage.getMax / 1048576
    val heapCommitted = memoryBean.getHeapMemoryUsage.getCommitted / 1048576
    val heapUsagePercent = (heapUsed.toDouble / heapMax * 100)
    
    log.logInfo(
      """Heap memory status
        |  >> Used: {} MB
        |  >> Committed: {} MB
        |  >> Max: {} MB
        |  >> Usage: {}%%""".stripMargin,
      heapUsed.asInstanceOf[AnyRef],
      heapCommitted.asInstanceOf[AnyRef],
      heapMax.asInstanceOf[AnyRef],
      f"$heapUsagePercent%.2f"
    )
    
    val nonHeapUsed = memoryBean.getNonHeapMemoryUsage.getUsed / 1048576
    val nonHeapCommitted = memoryBean.getNonHeapMemoryUsage.getCommitted / 1048576
    
    log.logInfo(
      """Non-heap memory status
        |  >> Used: {} MB
        |  >> Committed: {} MB""".stripMargin,
      nonHeapUsed.asInstanceOf[AnyRef],
      nonHeapCommitted.asInstanceOf[AnyRef]
    )
    
    // CPU
    val systemLoad = osBean.getSystemLoadAverage
    if (systemLoad >= 0) {
      log.logInfo("System load average: {}", systemLoad.asInstanceOf[AnyRef])
    }
    
    // Threads
    log.logInfo(
      """Thread status
        |  >> Total: {}
        |  >> Daemon: {}""".stripMargin,
      threadBean.getThreadCount.asInstanceOf[AnyRef],
      threadBean.getDaemonThreadCount.asInstanceOf[AnyRef]
    )
  }
  
  private def logMemoryDetails(): Unit = {
    val heapUsage = memoryBean.getHeapMemoryUsage
    val nonHeapUsage = memoryBean.getNonHeapMemoryUsage
    
    val totalMemory = runtime.totalMemory() / 1048576
    val freeMemory = runtime.freeMemory() / 1048576
    val maxMemory = runtime.maxMemory() / 1048576
    val usedMemory = totalMemory - freeMemory
    
    log.logInfo(
      """Memory details snapshot
        |  >> Heap: {} MB used, {} MB committed, {} MB max
        |  >> Non-heap: {} MB used, {} MB committed
        |  >> Runtime: {} MB used, {} MB free, {} MB total, {} MB max""".stripMargin,
      (heapUsage.getUsed / 1048576).asInstanceOf[AnyRef],
      (heapUsage.getCommitted / 1048576).asInstanceOf[AnyRef],
      (heapUsage.getMax / 1048576).asInstanceOf[AnyRef],
      (nonHeapUsage.getUsed / 1048576).asInstanceOf[AnyRef],
      (nonHeapUsage.getCommitted / 1048576).asInstanceOf[AnyRef],
      usedMemory.asInstanceOf[AnyRef],
      freeMemory.asInstanceOf[AnyRef],
      totalMemory.asInstanceOf[AnyRef],
      maxMemory.asInstanceOf[AnyRef]
    )
  }
  
  private def logSparkMetrics(): Unit = {
    try {
      val sc = spark.sparkContext
      val appId = sc.applicationId
      val appName = sc.appName
      val master = sc.master
      val deployMode = sc.deployMode
      
      // Executor metrics
      val executorMemory = sc.getConf.get("spark.executor.memory", "N/A")
      val driverMemory = sc.getConf.get("spark.driver.memory", "N/A")
      val executorCores = sc.getConf.get("spark.executor.cores", "N/A")
      
      // Job metrics
      val totalJobs = sc.statusTracker.getJobIdsForGroup(null).length
      
      log.logInfo(
        """Spark cluster metrics
          |  >> Application ID: {}
          |  >> Application name: {}
          |  >> Master: {}
          |  >> Deploy mode: {}
          |  >> Executor memory: {}
          |  >> Driver memory: {}
          |  >> Executor cores: {}
          |  >> Total jobs executed: {}""".stripMargin,
        appId,
        appName,
        master,
        deployMode,
        executorMemory,
        driverMemory,
        executorCores,
        totalJobs.asInstanceOf[AnyRef]
      )
      
    } catch {
      case e: Exception =>
        log.logWarn("Could not retrieve Spark metrics >> Error: {}", e.getMessage)
    }
  }
}

case class PerformanceReport(
  startTime: LocalDateTime,
  endTime: LocalDateTime,
  durationMs: Long,
  recordsProcessed: Long,
  bytesProcessed: Long,
  recordsPerSecond: Double,
  mbPerSecond: Double,
  gcCollections: Long,
  gcTimeMs: Long,
  gcPercentage: Double,
  threadCount: Int,
  peakThreadCount: Int,
  checkpoints: List[(String, Long, Long)],
  status: String
) {
  
  def toMap: Map[String, Any] = Map(
    "startTime" -> startTime.toString,
    "endTime" -> endTime.toString,
    "durationMs" -> durationMs,
    "durationSeconds" -> (durationMs / 1000.0),
    "recordsProcessed" -> recordsProcessed,
    "bytesProcessed" -> bytesProcessed,
    "recordsPerSecond" -> recordsPerSecond,
    "mbPerSecond" -> mbPerSecond,
    "gcCollections" -> gcCollections,
    "gcTimeMs" -> gcTimeMs,
    "gcPercentage" -> gcPercentage,
    "threadCount" -> threadCount,
    "peakThreadCount" -> peakThreadCount,
    "checkpointCount" -> checkpoints.size,
    "status" -> status
  )
  
  /**
   * Get summary string
   */
  def summary: String = {
    s"Performance: duration=${durationMs}ms, records=$recordsProcessed, " +
    f"throughput=$recordsPerSecond%.2f rec/s, gc=${gcPercentage}%.2f%%, status=$status"
  }
}

object PerformanceMonitor {
  def apply(log: Logger, spark: SparkSession): PerformanceMonitor = {
    new PerformanceMonitor(log, spark)
  }
}
