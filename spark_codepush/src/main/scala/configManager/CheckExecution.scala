package shasta.telemetry.datapipeline
package configManager

case class CheckExecution(
                           is15MinuteAggRequired: Boolean = false,
                           is30MinuteAggRequired: Boolean = false
                         )