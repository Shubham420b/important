package shasta.telemetry.datapipeline
package infrastructure.repositories.database

object DatabaseTableCatalog {

  // PostgreSQL Database Table Names - 5 Minute Aggregations
  object Database5Min {
    val INFRA_STATUS = "infra_status_5_m"
    val UNIT = "unit_5_m"
    val RADIOS = "radios_5_m"
    val SSID = "ssid_5_m"
    val INTERFACE = "interface_5_m"
    val LINK_STATE = "link_state_5_m"
    val CLIENT = "client_5_m"
    val RADIO_SURVEY = "radio_survey_5_m"
    val VENUE_TRAFFIC = "venue_traffic_5_m"
    val ORG_TRAFFIC = "org_traffic_5_m"
    val VSTACK_VENUE_TRAFFIC = "vstack_venue_traffic_5_m"
  }

  // PostgreSQL Database Table Names - 15 Minute Aggregations
  object Database15Min {
    val INFRA_STATUS = "infra_status_15_m"
    val UNIT = "unit_15_m"
    val RADIOS = "radios_15_m"
    val SSID = "ssid_15_m"
    val INTERFACE = "interface_15_m"
    val LINK_STATE = "link_state_15_m"
    val CLIENT = "client_15_m"
    val RADIO_SURVEY = "radio_survey_15_m"
    val VENUE_TRAFFIC = "venue_traffic_15_m"
    val ORG_TRAFFIC = "org_traffic_15_m"
  }

  // PostgreSQL Database Table Names - 30 Minute Aggregations
  object Database30Min {
    val INFRA_STATUS = "infra_status_30_m"
    val UNIT = "unit_30_m"
    val RADIOS = "radios_30_m"
    val SSID = "ssid_30_m"
    val INTERFACE = "interface_15_m"
    val LINK_STATE = "link_state_30_m"
    val CLIENT = "client_30_m"
    val RADIO_SURVEY = "radio_survey_30_m"
    val VENUE_TRAFFIC = "venue_traffic_30_m"
    val ORG_TRAFFIC = "org_traffic_30_m"
  }
}
