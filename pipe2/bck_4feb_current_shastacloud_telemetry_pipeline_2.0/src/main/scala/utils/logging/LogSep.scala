package shasta.telemetry.datapipeline
package utils.logging

object LogSep {
  private val logger = org.slf4j.LoggerFactory.getLogger("shasta.telemetry.datapipeline.separator")
  private val width = 100

  def section(title: String = ""): Unit = {
    val line =
      if (title.isEmpty) "=" * width
      else {
        val pad = math.max(0, (width - title.length - 2) / 2)
        "=" * pad + s" $title " + "=" * (width - pad - title.length - 2)
      }
    logger.info(line)
  }

  def subsection(title: String): Unit = {
    val line = s"--- $title " + "-" * math.max(0, width - title.length - 6)
    logger.info(line)
  }
  
  def phase(title: String): Unit = {
    logger.info("")
    logger.info("█" * width)
    val pad = math.max(0, (width - title.length - 4) / 2)
    val line = "█" + " " * pad + s"  $title  " + " " * (width - pad - title.length - 4) + "█"
    logger.info(line)
    logger.info("█" * width)
    logger.info("")
  }
}
