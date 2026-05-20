package shasta.telemetry.datapipeline
package utils.common

import java.time.LocalDateTime
import java.time.format.DateTimeFormatter

import utils.logging.PipelineLogger
import utils.logging.Slf4jLogger._
case class TimeBucket(
    currentTimestamp: LocalDateTime,
    lowerBoundString: String,
    upperBoundString: String,
    dateToCheck: String,
    hourToCheck: Integer
)

object TimeBucket {
  private val log = PipelineLogger("TimeUtils")

  def timeBoundaries(
      currentTimestamp: java.time.LocalDateTime,
      jobType: String,
      windowMinutes: Int
  ): TimeBucket = {
    val now = currentTimestamp
    val upperBound = currentTimestamp
      .withSecond(0)
      .withNano(0)
      .minusMinutes(currentTimestamp.getMinute % windowMinutes.toLong)

    val lowerBound = upperBound.minusMinutes(windowMinutes)
    val tsFormatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")
    val dateFormatter = DateTimeFormatter.ofPattern("yyyy-MM-dd")

    val upperBoundString = upperBound.format(tsFormatter)
    val lowerBoundString = lowerBound.format(tsFormatter)
    val dateToCheck = lowerBound.format(dateFormatter)
    val hourToCheck = lowerBound.getHour

    log.logInfo(
      """Time window calculated
        |  >> Current: {}
        |  >> Lower bound: {}
        |  >> Upper bound: {}
        |  >> Date: {}
        |  >> Hour: {}
        |  >> Job type: {}""".stripMargin,
      now.format(tsFormatter),
      lowerBoundString,
      upperBoundString,
      dateToCheck,
      hourToCheck,
      jobType
    )

    TimeBucket(
      currentTimestamp = now,
      lowerBoundString = lowerBoundString,
      upperBoundString = upperBoundString,
      dateToCheck = dateToCheck,
      hourToCheck = hourToCheck
    )
  }
}
