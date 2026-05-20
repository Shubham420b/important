package shasta.telemetry.datapipeline
package utils.common

import java.time.LocalDateTime

object JobSchedulingUtils {
  def shouldRun(jobStartedAt: LocalDateTime, jobMinute: Int): Boolean = {
    val minute: Int = jobStartedAt.getMinute
    (minute % jobMinute) < 5
  }
}
