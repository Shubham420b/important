package shasta.telemetry.datapipeline
package app

import org.slf4j.Logger
import org.apache.spark.sql.SparkSession
import scala.util.{Failure, Success, Try}

import di.Container
import utils.logging.LogSep
import utils.logging.Slf4jLogger._
import utils.logging.PipelineLoggerExtensions._

object SwitchClientsStreamingApp {
  def run(container: Container): Unit = {
    val log: Logger = container.log.forName("[SwitchClientsStreamingApp]")
    log.logInfo("Starting switch clients streaming pipeline")
    val result = executeStreamingPipeline(container)

    result match {
      case Success(_) =>
        log.logInfo("Switch clients streaming pipeline terminated successfully")
        sys.exit(0)

      case Failure(exception) =>
        log.logError(
          "Switch clients streaming pipeline execution failed: error={}, errorClass={}",
          exception.getMessage,
          exception.getClass.getName,
          exception
        )
        exception.printStackTrace()
        sys.exit(1)
    }
  }

  private def executeStreamingPipeline(container: Container): Try[Unit] = Try {
    val log: Logger = container.log.forName("[SwitchClientsStreamingApp]")
    val spark: SparkSession = container.spark
    LogSep.section("SWITCH CLIENTS STREAMING PIPELINE INITIALIZATION")

    log.logInfo("Spark session initialized for switch clients streaming")
    log.logMemoryUsage("post-initialization")

    sys.addShutdownHook {
      log.logInfo("Shutdown hook triggered - stopping switch streaming queries")
      spark.streams.active.foreach { query =>
        log.logInfo(s"Stopping query: ${query.name}")
        query.stop()
      }
    }

    LogSep.section()

    log.logInfo("Starting switch clients streaming job")
    log.logInfo("Switch streaming job implementation pending")

    log.logInfo("Switch streaming job started - awaiting termination")
    spark.streams.awaitAnyTermination()

    log.logInfo("Switch streaming job terminated")
  }
}
