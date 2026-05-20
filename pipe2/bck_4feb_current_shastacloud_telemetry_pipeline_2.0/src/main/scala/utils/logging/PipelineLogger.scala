package shasta.telemetry.datapipeline
package utils.logging

import org.slf4j.{Logger, LoggerFactory}

object PipelineLogger {
  private val root = "shasta.telemetry.datapipeline"

  def apply(component: String): Logger = LoggerFactory.getLogger(s"$root.$component")
}
