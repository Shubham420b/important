package shasta.telemetry.datapipeline
package infrastructure.repositories.delta

import shasta.telemetry.datapipeline.infrastructure.repositories.delta.DeltaTableCatalog._

case class DeltaPathRegistry(
  deltaLocation: DeltaLocation,
  cacheDeltaLocation: Option[DeltaLocation] = None
) {
  
  lazy val bronzePaths: BronzePathSet = BronzePathSet(
    connectionStats = deltaPath(deltaLocation, BronzeTables5Min.connectionStats),
    unitStats = deltaPath(deltaLocation, BronzeTables5Min.unitStats),
    radioStats = deltaPath(deltaLocation, BronzeTables5Min.radioStats),
    interfacesStats = deltaPath(deltaLocation, BronzeTables5Min.interfacesStats),
    ssidsStats = deltaPath(deltaLocation, BronzeTables5Min.ssidsStats),
    linkstateStats = deltaPath(deltaLocation, BronzeTables5Min.linkstateStats),
    clientStats = deltaPath(deltaLocation, BronzeTables5Min.clientStats),
    neighbourStats = deltaPath(deltaLocation, BronzeTables5Min.neighbourStats),
    radioSurveyStats = deltaPath(deltaLocation, BronzeTables5Min.radioSurveyStats),
    rebootStats = deltaPath(deltaLocation, BronzeTables5Min.rebootStats),
    venueTrafficStats = deltaPath(deltaLocation, BronzeTables5Min.venueTrafficStats),
    orgTrafficStats = deltaPath(deltaLocation, BronzeTables5Min.orgTrafficStats),
    vstackVenueTrafficStats = deltaPath(deltaLocation, BronzeTables5Min.vstackVenueTrafficStats)
  )
  
  lazy val cachePaths: Option[BronzePathSet] = cacheDeltaLocation.map { cacheLoc =>
    BronzePathSet(
      connectionStats = deltaPath(cacheLoc, BronzeTables5Min.connectionStats),
      unitStats = deltaPath(cacheLoc, BronzeTables5Min.unitStats),
      radioStats = deltaPath(cacheLoc, BronzeTables5Min.radioStats),
      interfacesStats = deltaPath(cacheLoc, BronzeTables5Min.interfacesStats),
      ssidsStats = deltaPath(cacheLoc, BronzeTables5Min.ssidsStats),
      linkstateStats = deltaPath(cacheLoc, BronzeTables5Min.linkstateStats),
      clientStats = deltaPath(cacheLoc, BronzeTables5Min.clientStats),
      neighbourStats = deltaPath(cacheLoc, BronzeTables5Min.neighbourStats),
      radioSurveyStats = deltaPath(cacheLoc, BronzeTables5Min.radioSurveyStats),
      rebootStats = deltaPath(cacheLoc, BronzeTables5Min.rebootStats),
      venueTrafficStats = deltaPath(cacheLoc, BronzeTables5Min.venueTrafficStats),
      orgTrafficStats = deltaPath(cacheLoc, BronzeTables5Min.orgTrafficStats),
      vstackVenueTrafficStats = deltaPath(cacheLoc, BronzeTables5Min.vstackVenueTrafficStats)
    )
  }
  
  lazy val silverPaths: SilverPathSet = SilverPathSet(
    orgState = deltaPath(deltaLocation, DeltaLake5Min.ORG_STATE),
    venueState = deltaPath(deltaLocation, DeltaLake5Min.VENUE_STATE),
    infraState = deltaPath(deltaLocation, DeltaLake5Min.INFRA_STATE),
    orgStats = deltaPath(deltaLocation, DeltaLake5Min.ORG_STATS),
    venueStats = deltaPath(deltaLocation, DeltaLake5Min.VENUE_STATS),
    infraStats = deltaPath(deltaLocation, DeltaLake5Min.INFRA_STATS),
    infraRadioStats = deltaPath(deltaLocation, DeltaLake5Min.INFRA_RADIO_STATS),
    infraBssidStats = deltaPath(deltaLocation, DeltaLake5Min.INFRA_BSSID_STATS),
    networkStats = deltaPath(deltaLocation, DeltaLake5Min.NETWORK_STATS),
    networkStatsByBand = deltaPath(deltaLocation, DeltaLake5Min.NETWORK_STATS_BY_BAND),
    networkStatsByInfraBand = deltaPath(deltaLocation, DeltaLake5Min.NETWORK_STATS_BY_INFRA_BAND),
    networkStatsByVenue = deltaPath(deltaLocation, DeltaLake5Min.NETWORK_STATS_BY_VENUE),
    clientState = deltaPath(deltaLocation, DeltaLake5Min.CLIENT_STATE),
    clientStats = deltaPath(deltaLocation, DeltaLake5Min.CLIENT_STATS),
    infraNeighbourStats = deltaPath(deltaLocation, DeltaLake5Min.INFRA_NEIGHBOUR_STATS)
  )
}

case class BronzePathSet(
  connectionStats: String,
  unitStats: String,
  radioStats: String,
  interfacesStats: String,
  ssidsStats: String,
  linkstateStats: String,
  clientStats: String,
  neighbourStats: String,
  radioSurveyStats: String,
  rebootStats: String,
  venueTrafficStats: String,
  orgTrafficStats: String,
  vstackVenueTrafficStats: String
) {
  def allPaths: List[String] = List(
    connectionStats,
    unitStats,
    radioStats,
    interfacesStats,
    ssidsStats,
    linkstateStats,
    clientStats,
    neighbourStats,
    radioSurveyStats,
    rebootStats,
    venueTrafficStats,
    orgTrafficStats,
    vstackVenueTrafficStats
  )
  
  def toMap: Map[String, String] = Map(
    "connectionStats" -> connectionStats,
    "unitStats" -> unitStats,
    "radioStats" -> radioStats,
    "interfacesStats" -> interfacesStats,
    "ssidsStats" -> ssidsStats,
    "linkstateStats" -> linkstateStats,
    "clientStats" -> clientStats,
    "neighbourStats" -> neighbourStats,
    "radioSurveyStats" -> radioSurveyStats,
    "rebootStats" -> rebootStats,
    "venueTrafficStats" -> venueTrafficStats,
    "orgTrafficStats" -> orgTrafficStats,
    "vstackVenueTrafficStats" -> vstackVenueTrafficStats
  )
}

case class SilverPathSet(
  orgState: String,
  venueState: String,
  infraState: String,
  orgStats: String,
  venueStats: String,
  infraStats: String,
  infraRadioStats: String,
  infraBssidStats: String,
  networkStats: String,
  networkStatsByBand: String,
  networkStatsByInfraBand: String,
  networkStatsByVenue: String,
  clientState: String,
  clientStats: String,
  infraNeighbourStats: String
) {
  def allPaths: List[String] = List(
    orgState,
    venueState,
    infraState,
    orgStats,
    venueStats,
    infraStats,
    infraRadioStats,
    infraBssidStats,
    networkStats,
    networkStatsByBand,
    networkStatsByInfraBand,
    networkStatsByVenue,
    clientState,
    clientStats,
    infraNeighbourStats
  )
  
  def toMap: Map[String, String] = Map(
    "orgState" -> orgState,
    "venueState" -> venueState,
    "infraState" -> infraState,
    "orgStats" -> orgStats,
    "venueStats" -> venueStats,
    "infraStats" -> infraStats,
    "infraRadioStats" -> infraRadioStats,
    "infraBssidStats" -> infraBssidStats,
    "networkStats" -> networkStats,
    "networkStatsByBand" -> networkStatsByBand,
    "networkStatsByInfraBand" -> networkStatsByInfraBand,
    "networkStatsByVenue" -> networkStatsByVenue,
    "clientState" -> clientState,
    "clientStats" -> clientStats,
    "infraNeighbourStats" -> infraNeighbourStats
  )
}
