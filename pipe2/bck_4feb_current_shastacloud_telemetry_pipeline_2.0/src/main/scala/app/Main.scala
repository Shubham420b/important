package shasta.telemetry.datapipeline
package app

import java.time.{LocalDateTime, ZoneOffset}
import scala.util.{Failure, Success, Try}

import di.Container
import utils.logging.PipelineLogger
import utils.logging.Slf4jLogger._
import utils.monitoring.{PerformanceMonitor, PerformanceReport}
import utils.logging.LogSep

object Main {
  // ========================================================================
  // DEBUG MODE: Infra Traffic Aggregation Issue Investigation
  // ========================================================================
  // Running ONLY the 30-minute BatchDbWriter job to debug traffic aggregation
  // for MAC address: 885a23508134 (date: 2026-05-11, hour: 11)
  // ========================================================================

  private val log = PipelineLogger("[Main]")
  def main(args: Array[String]): Unit = {
    val appStartTimeNanos = System.nanoTime()
    val jobStartedAt: LocalDateTime = LocalDateTime.now(ZoneOffset.UTC)
    
    log.logInfo(
      """Application starting
        |  >> version: 3.5.0 | mode: ephemeral | started: {}
        |  >> args: {}""".stripMargin,
      jobStartedAt.toString,
      args.mkString("[", ", ", "]")
    )
    
    // Create DI container - manages all dependencies and lifecycle
    val containerStartTime = System.nanoTime()
    val container = Container.build(jobStartedAt)
    val containerInitMs = (System.nanoTime() - containerStartTime) / 1000000
    
    // Initialize performance monitor
    var perfMonitor: PerformanceMonitor = null
    var perfReport: PerformanceReport = null
    
    try {
      log.logInfo(
        """Container initialized [OK]
          |  >> sparkAppId: {}
          |  >> sparkMaster: {}
          |  >> initDuration: {} ms""".stripMargin,
        container.spark.sparkContext.applicationId,
        container.spark.sparkContext.master,
        containerInitMs.asInstanceOf[AnyRef]
      )
      
      // Start performance monitoring
//      perfMonitor = new PerformanceMonitor(log, container.spark)
//      perfMonitor.start("Main Application")
      // Removed duplicate perfMonitor.start("Main Application") call
//      perfMonitor.checkpoint("Container Initialized")
      
      val result = Try {
        val mode = Mode.fromEnv
//        perfMonitor.checkpoint(s"Mode Determined: $mode")
        
        mode match {
          case Mode.Batch =>
            log.logInfo(
              """Starting batch pipeline
                |  >> jobs: 5-minute, 15-minute, 30-minute aggregations""".stripMargin
            )
//            perfMonitor.checkpoint("Starting Batch Pipeline")
            BatchPipelineApp.run(container)
//            perfMonitor.checkpoint("Batch Pipeline Completed")

//          case Mode.ApClients =>
//            log.logInfo("Starting AP clients streaming pipeline")
//            APClientsStreamingApp.run(container)
//
//          case Mode.SwitchClients =>
//            log.logInfo("Starting switch clients streaming pipeline")
//            SwitchClientsStreamingApp.run(container)
//
//          case Mode.Test =>
//            log.logInfo("Starting test pipeline")
//            TestPipelineApp.run(container)
        }
      }

      // Determine exit code but don't exit yet - cleanup must happen first
      val exitCode = result match {
        case Success(_) =>
          log.logInfo("Application finished successfully")
          0
        case Failure(exception) =>
          log.logError(
            """Application failed 
              |  >> error: {}
              |  >> type: {}""".stripMargin,
            exception,
            exception.getClass.getName,
          )
          exception.printStackTrace()
          printUsage()
          1
      }

      val cleanupStart = System.nanoTime()
      log.logInfo(
        """Shutting down container
          |  >> cleaning: Spark, database, Kafka, caches""".stripMargin
      )
      try {
        Container.shutdown(container)
        val cleanupMs = (System.nanoTime() - cleanupStart) / 1000000
        
        // Log final performance summary
        val totalAppDurationMs = (System.nanoTime() - appStartTimeNanos) / 1000000
        
//        val perfMetrics = if (perfReport != null) {
//          s"\n  >> performance_metrics: ${perfReport.toMap}"
//        } else {
//          ""
//        }
        
//        log.logInfo(
//          """Container shutdown complete [OK]
//            |  >> cleanupDuration: {} ms
//            |
//            |Application execution summary:
//            |  >> totalTime: {} ms ({} sec)
//            |  >> containerInit: {} ms
//            |  >> cleanup: {} ms{}""".stripMargin,
//          cleanupMs.asInstanceOf[AnyRef],
//          totalAppDurationMs.asInstanceOf[AnyRef],
//          (totalAppDurationMs / 1000.0).asInstanceOf[AnyRef],
//          containerInitMs.asInstanceOf[AnyRef],
//          cleanupMs.asInstanceOf[AnyRef],
//          perfMetrics
//        )
      } catch {
        case e: Throwable =>
          log.logError(
            """Error during container shutdown 
              |  >> error: {}""".stripMargin,
            e.getMessage,
            e
          )
          e.printStackTrace()
      }

      sys.exit(exitCode)
    } catch {
      case fatal: Throwable =>
        log.logError(
          """Fatal error in main 
            |  >> error: {}
            |  >> type: {}""".stripMargin,
          fatal.getMessage,
          fatal.getClass.getName,
          fatal
        )
        fatal.printStackTrace()
        sys.exit(2)
    }
  }

// —————————————————————————————————————————————————————
  private sealed trait Mode
  private object Mode {
    case object Batch extends Mode
    case object ApClients extends Mode
    case object SwitchClients extends Mode
    case object Test extends Mode

    def fromEnv: Mode = {
      val raw = sys.env.getOrElse("PIPELINE_MODE", "batch").toLowerCase
      raw match {
        case "batch"          => Batch
        case "ap-clients"     => ApClients
        case "switch-clients" => SwitchClients
        case "test"           => Test
        case unknown =>
          log.logError("Invalid PIPELINE_MODE: provided={}", unknown)
          printUsage()
          System.exit(1)
          throw new IllegalStateException() // never reached
      }
    }
  }

  private def printUsage(): Unit = {
    println(
      """Usage: Set PIPELINE_MODE environment variable
        |  export PIPELINE_MODE=batch
        |  export PIPELINE_MODE=ap_clients
        |  export PIPELINE_MODE=switch_clients
        |Default: batch""".stripMargin
    )
  }
}
