package shasta.telemetry.datapipeline
package infrastructure.repositories.delta

import shasta.telemetry.datapipeline.infrastructure.repositories.database.DatabaseTableCatalog.Database5Min

case class DeltaLocation(
    bucketName: String,
    timePrefix: String,
    tablePrefix: String
)

object DeltaTableCatalog {
  def deltaPrefix(deploymentEnv: String): String = {
    val prefix: String = deploymentEnv match {
      case "dev"     => "dev_aps1_red_"
      case "test"    => "test_aps1_red_"
      case "dogfood" => "dog_aps1_red_"
      case "staging" => "stage_usw2_red_"
      case "prod"    => "prod_usw2_red_"
      case _         => "dev_aps1_red_"
    }
    prefix
  }

  def deltaTable(
      bucketName: String,
      timePrefix: String,
      tablePrefix: String,
      tableSuffix: String
  ): String = {
    "s3a://" + bucketName + timePrefix + tablePrefix + tableSuffix
  }

  def deltaPath(
      deltaLocation: DeltaLocation,
      tableSuffix: String
  ): String = deltaTable(
    deltaLocation.bucketName,
    deltaLocation.timePrefix,
    deltaLocation.tablePrefix,
    tableSuffix
  )

  object DeltaLake5MinInternal {
    val INFRA_CONNECTION_STATS = "infra_connection_stats"
    val INFRA_UNIT_STATS = "infra_unit_stats"
    val INFRA_RADIO_STATS = "infra_radio_stats"
    val INFRA_INTERFACES_STATS = "infra_interfaces_stats"
    val INFRA_SSIDS_STATS = "infra_ssids_stats"
    val INFRA_LINK_STATE_STATS = "infra_link_state_stats"
    val INFRA_CLIENT_STATS = "infra_client_stats"
    val INFRA_NEIGHBOUR_STATS = "infra_neighbour_stats"
    val INFRA_RADIO_SURVEY_STATS = "infra_radio_survey_stats"
    val VENUE_TRAFFIC_STATS = "new_venue_traffic_stats"
    val ORG_TRAFFIC_STATS = "new_org_traffic_stats"
    val VSTACK_VENUE_TRAFFIC_STATS = "vstack_venue_traffic_stats"
    val INFRA_REBOOT_STATS = "infra_reboot_stats"
  }

  object DeltaLake5Min {
    val ORG_STATE: String = "org_state"
    val VENUE_STATE: String = "venue_state"
    val INFRA_STATE: String = "infra_state"
    val ORG_STATS: String = "org_stats"
    val VENUE_STATS: String = "venue_stats"
    val INFRA_STATS: String = "infra_stats"
    val INFRA_RADIO_STATS: String = "infra_radio_stats"
    val INFRA_BSSID_STATS: String = "infra_bssid_stats"
    val NETWORK_STATS: String = "network_stats"
    val NETWORK_STATS_BY_BAND: String = "network_stats_by_band"
    val NETWORK_STATS_BY_INFRA_BAND: String = "network_stats_by_infra_band"
    val NETWORK_STATS_BY_VENUE: String = "network_stats_by_venue"
    val CLIENT_STATE: String = "client_state"
    val CLIENT_STATS: String = "client_stats"
    val INFRA_NEIGHBOUR_STATS: String = "infra_neighbor_stats"
  }

  // Delta Lake / S3 Table Names - 15 Minute Aggregations
  object DeltaLake15Min {
    val ORG_STATE: String = "org_state" // Fixed typo: was ORG_SATE
    val VENUE_STATE: String = "venue_state"
    val INFRA_STATE: String = "infra_state"
    val ORG_STATS: String = "org_stats"
    val VENUE_STATS: String = "venue_stats"
    val INFRA_STATS: String = "infra_stats"
    val INFRA_RADIO_STATS: String = "infra_radio_stats"
    val INFRA_BSSID_STATS: String = "infra_bssid_stats"
    val NETWORK_STATS: String = "network_stats"
    val NETWORK_STATS_BY_BAND: String = "network_stats_by_band"
    val NETWORK_STATS_BY_INFRA_BAND: String = "network_stats_by_infra_band"
    val NETWORK_STATS_BY_VENUE: String = "network_stats_by_venue"
    val CLIENT_STATE: String = "client_state"
    val CLIENT_STATS: String = "client_stats"
    val INFRA_NEIGHBOUR_STATS: String = "infra_neighbor_stats"
  }

  // Delta Lake / S3 Table Names - 30 Minute Aggregations
  object DeltaLake30Min {
    val ORG_STATE: String = "org_state" // Fixed typo: was ORG_SATE
    val VENUE_STATE: String = "venue_state"
    val INFRA_STATE: String = "infra_state"
    val ORG_STATS: String = "org_stats"
    val VENUE_STATS: String = "venue_stats"
    val INFRA_STATS: String = "infra_stats"
    val INFRA_RADIO_STATS: String = "infra_radio_stats"
    val INFRA_BSSID_STATS: String = "infra_bssid_stats"
    val NETWORK_STATS: String = "network_stats"
    val NETWORK_STATS_BY_BAND: String = "network_stats_by_band"
    val NETWORK_STATS_BY_INFRA_BAND: String = "network_stats_by_infra_band"
    val NETWORK_STATS_BY_VENUE: String = "network_stats_by_venue"
    val CLIENT_STATE: String = "client_state"
    val CLIENT_STATS: String = "client_stats"
    val INFRA_NEIGHBOUR_STATS: String = "infra_neighbor_stats"
  }

  // Bronze layer delta tables
  object BronzeTables5Min {
    val connectionStats: String = DeltaLake5MinInternal.INFRA_CONNECTION_STATS
    val unitStats: String = DeltaLake5MinInternal.INFRA_UNIT_STATS
    val radioStats: String = DeltaLake5MinInternal.INFRA_RADIO_STATS
    val interfacesStats: String = DeltaLake5MinInternal.INFRA_INTERFACES_STATS
    val ssidsStats: String = DeltaLake5MinInternal.INFRA_SSIDS_STATS
    val linkstateStats: String = DeltaLake5MinInternal.INFRA_LINK_STATE_STATS
    val clientStats: String = DeltaLake5MinInternal.INFRA_CLIENT_STATS
    val neighbourStats: String = DeltaLake5MinInternal.INFRA_NEIGHBOUR_STATS
    val radioSurveyStats: String = DeltaLake5MinInternal.INFRA_RADIO_SURVEY_STATS
    val rebootStats: String = DeltaLake5MinInternal.INFRA_REBOOT_STATS
    val venueTrafficStats: String = DeltaLake5MinInternal.VENUE_TRAFFIC_STATS
    val orgTrafficStats: String = DeltaLake5MinInternal.ORG_TRAFFIC_STATS
    val vstackVenueTrafficStats: String = DeltaLake5MinInternal.VSTACK_VENUE_TRAFFIC_STATS
  }

  // Database 5 minute aggregation tables
  object DatabaseTables5Min {
    val connectionStats: String = Database5Min.INFRA_STATUS
    val unitStats: String = Database5Min.UNIT
    val radioStats: String = Database5Min.RADIOS
    val interfacesStats: String = Database5Min.INTERFACE
    val ssidsStats: String = Database5Min.SSID
    val linkstateStats: String = Database5Min.LINK_STATE
    val clientStats: String = Database5Min.CLIENT
    val radioSurveyStats: String = Database5Min.RADIO_SURVEY
    val venueTrafficStats: String = Database5Min.VENUE_TRAFFIC
    val orgTrafficStats: String = Database5Min.ORG_TRAFFIC
    val vstackVenueTrafficStats: String = Database5Min.VSTACK_VENUE_TRAFFIC
  }
}
