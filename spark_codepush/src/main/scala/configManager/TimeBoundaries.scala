package shasta.telemetry.datapipeline
package configManager

import java.time.LocalDateTime

case class TimeBoundaries(
                           currentTimestamp: LocalDateTime,
                           lowerBoundString: String,
                           upperBoundString: String,
                           dateToCheck: String,
                           hourToCheck: Integer,
                           is15MinuteAggRequired: Boolean = false,
                           is30MinuteAggRequired: Boolean = false
                         )