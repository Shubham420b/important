package shasta.telemetry.datapipeline
package app

import org.slf4j.Logger
import org.apache.spark.sql.SparkSession
import scala.util.{Failure, Success, Try}

import di.Container
import utils.logging.LogSep
import utils.logging.Slf4jLogger._
import utils.logging.PipelineLoggerExtensions.LoggerOps
import jobs.streaming.UserdeviceAP

object APClientsStreamingApp {
  def run(container: Container): Unit = {
    val log: Logger = container.log
    log.logInfo("Starting AP clients streaming pipeline")
    val result = executeStreamingPipeline(container)
    result match {
      case Success(_) =>
        log.logInfo("AP clients streaming pipeline terminated successfully")
        sys.exit(0)
      case Failure(exception) =>
        log.logError(
          "AP clients streaming pipeline execution failed: error={}, errorClass={}",
          exception.getMessage,
          exception.getClass.getName,
          exception
        )
        exception.printStackTrace()
        sys.exit(1)
    }
  }

  private def executeStreamingPipeline(container: Container): Try[Unit] = Try {
    val log: Logger = container.log
    val spark: SparkSession = container.spark
    LogSep.section("AP CLIENTS STREAMING PIPELINE INITIALIZATION")

    log.logInfo("Spark session initialized for AP clients streaming")
    log.logMemoryUsage("post-initialization")

    sys.addShutdownHook {
      log.logInfo("Shutdown hook triggered - stopping AP streaming queries")
      spark.streams.active.foreach { query =>
        log.logInfo(s"Stopping query: ${query.name}")
        query.stop()
      }
    }

    LogSep.section()
    log.logInfo("Starting user device AP tracking streaming job")
    val userDeviceJob = new UserdeviceAP(container)
    userDeviceJob.startExecution()

    log.logInfo("AP streaming job started - awaiting termination")
    spark.streams.awaitAnyTermination()
    log.logInfo("AP streaming job terminated")
  }
}
