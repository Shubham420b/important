package shasta.telemetry.datapipeline
package core.constant

object AlertDefinitions {
  val alert_code_map: Map[String, Map[String, String]] = Map(
    "venue_alr_1" -> Map(
      "display_name" -> "Cloud has lost connection to more than 30% of the venue infrastructures",
      "alert_impact" -> "Major"
    ),
    "venue_alr_6" -> Map(
      "display_name" -> "AAA server not responding",
      "alert_impact" -> "Major"
    ),
    "venue_alr_7" -> Map(
      "display_name" -> "AAA server slow response",
      "alert_impact" -> "Major"
    ),
    "venue_alr_8" -> Map(
      "display_name" -> "DNS server is unreachable",
      "alert_impact" -> "Major"
    ),
    "venue_alr_9" -> Map(
      "display_name_1" -> "Rogue Wireless AP Detected",
      "display_name_2" -> "AP disconnected from Cloud and still transmitting SSID",
      "alert_impact" -> "Major"
    ),
    "venue_alr_14" -> Map(
      "display_name" -> "Cloud has more than 10 reboots for venue infrastructure",
      "alert_impact" -> "Critical"
    ),
    "alr_14" -> Map(
      "display_name" -> "Infrastructure Reboot",
      "alert_impact" -> "Critical"
    )
  )
}
