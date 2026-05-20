// package shasta.telemetry.datapipeline
// package core.services.aggregations

// import configManager.Schemas.{
//   CONNECTION_CAPABILITIES_SCHEMA,
//   CONNECTION_CLOUD_DISCONNECTION_SCHEMA,
//   CONNECTION_DISCONNECTION_SCHEMA,
//   CONNECTION_PING_SCHEMA
// }
// import utils.logging.PipelineLogger

// //import com.amazonaws.services.gamesparks.AWSGameSparksClient
// import org.apache.spark.sql.{DataFrame, SparkSession}
// import org.apache.spark.sql.expressions.Window
// import org.apache.spark.sql.functions._
// import org.apache.spark.sql.types._
// import shasta.telemetry.datapipeline.configManager.{
//   AppConfig,
//   DatabaseConfig,
//   TimeBoundaries
// }
// import shasta.telemetry.datapipeline.utilsManager.CustomUtils.getDBConnectionProperties

// import java.util.Properties;

// class batchAggregations(val appConfig: AppConfig) {
//   private val log = PipelineLogger("batchAggregations")

//   private var infraUnitDeltaData: DataFrame = _
//   private var infraLinkStateDeltaData: DataFrame = _
//   private var infraRadiosDeltaData: DataFrame = _
//   private var infraInterfaceDeltaData: DataFrame = _
//   private var infraSSIDsDeltaData: DataFrame = _
//   private var infraUserdeviceDeltaData: DataFrame = _
//   private var infraNeighbourDeltaData: DataFrame = _
//   private var infraConnectionDeltaData: DataFrame = _
//   private var alertsDatabaseData: DataFrame = _
//   private var userDeviceDetailsDatabaseData: DataFrame = _

//   private var sparkClient: SparkSession = _
//   private var windowTime: String = _
//   private var timeBoundaries: TimeBoundaries = _
//   private var orgStateDF: DataFrame = _
//   private var venueStateDF: DataFrame = _
//   private var infraStateDF: DataFrame = _
//   private var aggregatedInfraUnitDF: DataFrame = _
//   private var aggregatedInfraLinkStateDF: DataFrame = _
//   private var aggregatedInfraRadiosDF: DataFrame = _
//   private var aggregatedInfraInterfacesDF: DataFrame = _
//   private var aggregatedInfraSSIDsDF: DataFrame = _
//   private var aggregatedInfraUserDevicesDF: DataFrame = _
//   private var aggregatedInfraConnectionDF: DataFrame = _
//   private var aggregatedInfraNeighbourDF: DataFrame = _

//   private val connectionProperties: Properties = getDBConnectionProperties(
//     DatabaseConfig(
//       appConfig.DATABASE_URL,
//       appConfig.DATABASE_USER,
//       appConfig.DATABASE_PASSWORD
//     )
//   )

//   private def readDataFromDatabase(databaseQuery: String): DataFrame = {
//     sparkClient.read
//       .jdbc(
//         appConfig.DATABASE_URL,
//         databaseQuery,
//         connectionProperties
//       )
//   }

//   def setSparkSession(sparkClient: SparkSession): Unit = {
//     this.sparkClient = sparkClient
//   }
//   def setBatchWindowRange(windowTime: String): Unit = {
//     this.windowTime = windowTime
//   }
//   def setJobTimeBoundaries(timeBoundaries: TimeBoundaries): Unit = {
//     this.timeBoundaries = timeBoundaries
//   }
//   def setOrganizationStateData(dataFrame: DataFrame): Unit = {
//     this.orgStateDF = dataFrame
//   }
//   def setVenueStateData(dataFrame: DataFrame): Unit = {
//     this.venueStateDF = dataFrame
//   }
//   def setInfrastructureStateData(dataFrame: DataFrame): Unit = {
//     this.infraStateDF = dataFrame
//   }
//   def setInfrastructureUnitDeltaData(dataFrame: DataFrame): Unit = {
//     this.infraUnitDeltaData = dataFrame
//   }
//   def setInfrastructureLinkStateDeltaData(dataFrame: DataFrame): Unit = {
//     this.infraLinkStateDeltaData = dataFrame
//   }
//   def setInfrastructureRadiosDeltaData(dataFrame: DataFrame): Unit = {
//     this.infraRadiosDeltaData = dataFrame
//   }
//   def setInfrastructureInterfacesDeltaData(dataFrame: DataFrame): Unit = {
//     this.infraInterfaceDeltaData = dataFrame
//   }
//   def setInfrastructureSSIDsDeltaData(dataFrame: DataFrame): Unit = {
//     this.infraSSIDsDeltaData = dataFrame
//   }
//   def setInfrastructureUserdeviceDeltaData(dataFrame: DataFrame): Unit = {
//     this.infraUserdeviceDeltaData = dataFrame
//   }
//   def setInfrastructureNeighbourDeltaData(dataFrame: DataFrame): Unit = {
//     this.infraNeighbourDeltaData = dataFrame
//   }
//   def setInfrastructureConnectionDeltaData(dataFrame: DataFrame): Unit = {
//     this.infraConnectionDeltaData = dataFrame
//   }
//   def setAlertsDatabaseSnapshot(dataFrame: DataFrame): Unit = {
//     this.alertsDatabaseData = dataFrame
//   }
//   def setUserDeviceDetailsDatabaseSnapshot(dataFrame: DataFrame): Unit = {
//     this.userDeviceDetailsDatabaseData = dataFrame
//   }

//   def aggregateBatch5MinInfrastructureUnitData(): Unit = {
//     log.logDebug("Aggregating infrastructure unit statistics")
//     this.aggregatedInfraUnitDF = aggregateInfrastructureUnit()
//   }
//   def aggregateBatch5MinInfrastructureLinkStateData(): Unit = {
//     log.logDebug("Aggregating infrastructure link-state statistics")
//     this.aggregatedInfraLinkStateDF = aggregateInfrastructureLinkState()

//   }
//   def aggregateBatch5MinInfrastructureRadiosData(): Unit = {
//     log.logDebug("Aggregating infrastructure radios statistics")
//     this.aggregatedInfraRadiosDF = aggregateInfrastructureRadios()
//   }
//   def aggregateBatch5MinInfrastructureInterfacesData(): Unit = {
//     log.logDebug("Aggregating infrastructure interfaces statistics")
//     this.aggregatedInfraInterfacesDF = aggregateInfrastructureInterfaces()
//   }
//   def aggregateBatch5MinInfrastructureSSIDsData(): Unit = {
//     log.logDebug("Aggregating infrastructure networks statistics")
//     this.aggregatedInfraSSIDsDF = aggregateInfrastructureSSIDs()
//   }
//   def aggregateBatch5MinInfrastructureUserdevicesData(): Unit = {
//     log.logDebug("Aggregating infrastructure userdevices statistics")
//     this.aggregatedInfraUserDevicesDF = aggregateInfrastructureUserdevices()
//   }
//   def aggregateBatch5MinInfrastructureConnectionData(): Unit = {
//     log.logDebug("Aggregating infrastructure connection status statistics")
//     this.aggregatedInfraConnectionDF = aggregateInfrastructureStatus()
//   }
//   def aggregateBatch5MinInfrastructureNeighbourData(): Unit = {
//     log.logDebug("Aggregating infrastructure neighbour status statistics")
//     this.aggregatedInfraNeighbourDF = aggregateInfrastructureNeighbour()
//   }
//   private def aggregateInfrastructureUnit(): DataFrame = {

//     //    payload-schema
//     //    |-- ts: timestamp (nullable = true)
//     //    |-- dt: date (nullable = true)
//     //    |-- org_id: integer (nullable = true)
//     //    |-- venue_id: integer (nullable = true)
//     //    |-- mac_address: string (nullable = true)
//     //    |-- infra_id: integer (nullable = true)
//     //    |-- infra_category: byte (nullable = true)
//     //    |-- boot_time: integer (nullable = true)
//     //    |-- uptime: long (nullable = true)
//     //    |-- cpu_load: double (nullable = false)
//     //    |-- load_1m: double (nullable = false)
//     //    |-- load_5m: double (nullable = false)
//     //    |-- load_15m: double (nullable = false)
//     //    |-- total_memory: long (nullable = false)
//     //    |-- buffered_memory: long (nullable = false)
//     //    |-- cached_memory: long (nullable = false)
//     //    |-- free_memory: long (nullable = false)
//     //    |-- temperature: double (nullable = false)

//     log.logDebug("Processing infrastructure unit aggregation from Delta data")
//     val agg30mUnitStatsDF = this.infraUnitDeltaData
//       .orderBy(
//         col("ts").asc
//       )
//       .groupBy(
//         window(col("ts"), this.windowTime),
//         col("org_id"),
//         col("venue_id"),
//         col("mac_address")
//       )
//       .agg(
//         last(col("infra_id"))
//           .alias("infra_id"),
//         last(col("infra_category"))
//           .cast(ByteType)
//           .alias("infra_category"),
//         max(col("boot_time"))
//           .alias("boot_time"),
//         max(col("uptime"))
//           .cast(IntegerType)
//           .alias("uptime"),
//         round(avg(col("cpu_load")), 4)
//           .alias("cpu_load"),
//         round(avg(col("load_1m")), 4)
//           .alias("load_1m"),
//         round(avg(col("load_5m")), 4)
//           .alias("load_5m"),
//         round(avg(col("load_15m")), 4)
//           .alias("load_15m"),
//         avg(col("total_memory"))
//           .cast(LongType)
//           .alias("mem_total"),
//         avg(col("buffered_memory"))
//           .cast(LongType)
//           .alias("mem_buffered"),
//         avg(col("cached_memory"))
//           .cast(LongType)
//           .alias("mem_cached"),
//         avg(col("free_memory"))
//           .cast(LongType)
//           .alias("mem_free"),
//         round(avg(col("temperature")), 4)
//           .alias("temperature")
//       )
//       .withColumn(
//         "boot_time",
//         when(
//           col("boot_time").isNotNull,
//           from_unixtime(col("boot_time")).cast(TimestampType)
//         )
//       )
//       .select(
//         col("window.start")
//           .alias("ts"),
//         to_date(col("ts"))
//           .alias("dt"),
//         col("*")
//       )
//       .drop(
//         col("window")
//       )
//     agg30mUnitStatsDF
//   }

//   private def aggregateInfrastructureLinkState(): DataFrame = {

//     //    payload-schema
//     //    |-- ts: timestamp (nullable = true)
//     //    |-- dt: date (nullable = true)
//     //    |-- org_id: integer (nullable = true)
//     //    |-- venue_id: integer (nullable = true)
//     //    |-- mac_address: string (nullable = true)
//     //    |-- infra_id: integer (nullable = true)
//     //    |-- infra_category: byte (nullable = true)
//     //    |-- num_rx_packets: long (nullable = false)
//     //    |-- num_rx_bytes: long (nullable = false)
//     //    |-- num_rx_errors: long (nullable = false)
//     //    |-- num_tx_packets: long (nullable = false)
//     //    |-- num_tx_bytes: long (nullable = false)
//     //    |-- num_tx_errors: long (nullable = false)

//     log.logDebug(
//       "Processing infrastructure link-state aggregation from Delta data"
//     )
//     val agg30mLinkStateDF = this.infraLinkStateDeltaData
//       .groupBy(
//         window(col("ts"), this.windowTime),
//         col("org_id"),
//         col("venue_id"),
//         col("mac_address")
//       )
//       .agg(
//         last(col("infra_id"))
//           .alias("infra_id"),
//         last(col("infra_category"))
//           .alias("infra_category"),
//         sum(col("num_rx_packets"))
//           .alias("num_rx_packets"),
//         sum(col("num_rx_bytes"))
//           .alias("num_rx_bytes"),
//         sum(col("num_rx_errors"))
//           .alias("num_rx_errors"),
//         sum(col("num_tx_packets"))
//           .alias("num_tx_packets"),
//         sum(col("num_tx_bytes"))
//           .alias("num_tx_bytes"),
//         sum(col("num_tx_errors"))
//           .alias("num_tx_errors")
//       )
//       .na
//       .fill(
//         0,
//         Seq(
//           "num_rx_packets",
//           "num_rx_bytes",
//           "num_rx_errors",
//           "num_tx_packets",
//           "num_tx_bytes",
//           "num_tx_errors"
//         )
//       )
//       .select(
//         col("window.start")
//           .alias("ts"),
//         to_date(col("ts"))
//           .alias("dt"),
//         col("*")
//       )
//       .drop(
//         col("window")
//       )
//     agg30mLinkStateDF
//   }

//   private def aggregateInfrastructureRadios(): DataFrame = {

//     //    payload-schema
//     //    |-- ts: timestamp (nullable = true)
//     //    |-- dt: date (nullable = true)
//     //    |-- org_id: integer (nullable = true)
//     //    |-- venue_id: integer (nullable = true)
//     //    |-- mac_address: string (nullable = true)
//     //    |-- band: string (nullable = true)
//     //    |-- infra_id: integer (nullable = true)
//     //    |-- infra_category: byte (nullable = true)
//     //    |-- channel: integer (nullable = true)
//     //    |-- channel_width: integer (nullable = true)
//     //    |-- tx_power: short (nullable = true)
//     //    |-- temperature: short (nullable = true)

//     log.logDebug("Processing infrastructure radios aggregation from Delta data")
//     val agg30mRadiosStatsDF = this.infraRadiosDeltaData
//       .groupBy(
//         window(col("ts"), this.windowTime),
//         col("org_id"),
//         col("venue_id"),
//         col("mac_address"),
//         col("band")
//       )
//       .agg(
//         last(col("infra_id"))
//           .alias("infra_id"),
//         last(col("infra_category"))
//           .alias("infra_category"),
//         last(col("channel"))
//           .alias("channel"),
//         last(col("channel_width"))
//           .alias("channel_width"),
//         avg(col("tx_power"))
//           .cast(ShortType)
//           .alias("tx_power"),
//         avg(col("temperature"))
//           .cast(ShortType)
//           .alias("temperature")
//       )
//       .select(
//         col("window.start")
//           .alias("ts"),
//         to_date(col("ts"))
//           .alias("dt"),
//         col("*")
//       )
//       .drop(
//         col("window"),
//         col("exploded_radios")
//       )
//     agg30mRadiosStatsDF
//   }

//   private def aggregateInfrastructureInterfaces(): DataFrame = {

//     //    payload-schema
//     //    |-- ts: timestamp (nullable = true)
//     //    |-- dt: date (nullable = true)
//     //    |-- org_id: integer (nullable = true)
//     //    |-- venue_id: integer (nullable = true)
//     //    |-- mac_address: string (nullable = true)
//     //    |-- interface_name: string (nullable = true)
//     //    |-- infra_id: integer (nullable = true)
//     //    |-- infra_category: byte (nullable = true)
//     //    |-- num_rx_packets: long (nullable = false)
//     //    |-- num_rx_bytes: long (nullable = false)
//     //    |-- num_tx_packets: long (nullable = false)
//     //    |-- num_tx_bytes: long (nullable = false)

//     log.logDebug(
//       "Processing infrastructure interfaces aggregation from Delta data"
//     )
//     val agg30mInterfacesStatsDF = this.infraInterfaceDeltaData
//       .groupBy(
//         window(col("ts"), this.windowTime),
//         col("org_id"),
//         col("venue_id"),
//         col("mac_address"),
//         col("interface_name").alias("interface_name")
//       )
//       .agg(
//         last(col("infra_id"))
//           .alias("infra_id"),
//         last(col("infra_category"))
//           .alias("infra_category"),
//         sum(col("num_rx_packets"))
//           .alias("num_rx_packets"),
//         sum(col("num_rx_bytes"))
//           .alias("num_rx_bytes"),
//         sum(col("num_tx_packets"))
//           .alias("num_tx_packets"),
//         sum(col("num_tx_bytes"))
//           .alias("num_tx_bytes"),
//         sum(col("num_delta_tx_bytes"))
//           .alias("num_delta_tx_bytes"),
//         sum(col("num_delta_rx_bytes"))
//           .alias("num_delta_rx_bytes")
//       )
//       .na
//       .fill(
//         0,
//         Seq(
//           "num_rx_packets",
//           "num_rx_bytes",
//           "num_tx_packets",
//           "num_tx_bytes",
//           "num_delta_tx_bytes",
//           "num_delta_rx_bytes"
//         )
//       )
//       .select(
//         col("window.start")
//           .alias("ts"),
//         to_date(col("ts"))
//           .alias("dt"),
//         col("*")
//       )
//       .drop(
//         col("window"),
//         col("exploded_interfaces")
//       )
//     agg30mInterfacesStatsDF
//   }

//   private def aggregateInfrastructureSSIDs(): DataFrame = {

//     //    payload-schema
//     //    |-- ts: timestamp (nullable = true)
//     //    |-- dt: date (nullable = true)
//     //    |-- org_id: integer (nullable = true)
//     //    |-- venue_id: integer (nullable = true)
//     //    |-- mac_address: string (nullable = true)
//     //    |-- network_id: integer (nullable = true)
//     //    |-- band: string (nullable = true)
//     //    |-- infra_id: integer (nullable = true)
//     //    |-- infra_category: byte (nullable = true)
//     //    |-- mode: string (nullable = true)
//     //    |-- ssid: string (nullable = true)
//     //    |-- num_collisions: long (nullable = true)
//     //    |-- num_multicast: long (nullable = true)
//     //    |-- num_rx_packets: long (nullable = true)
//     //    |-- num_rx_bytes: long (nullable = true)
//     //    |-- num_rx_dropped: long (nullable = true)
//     //    |-- num_rx_errors: long (nullable = true)
//     //    |-- num_tx_packets: long (nullable = true)
//     //    |-- num_tx_bytes: long (nullable = true)
//     //    |-- num_tx_dropped: long (nullable = true)
//     //    |-- num_tx_errors: long (nullable = true)
//     //    |-- num_tx_failed: long (nullable = true)
//     //    |-- num_tx_retries: long (nullable = true)

//     log.logDebug(
//       "Processing infrastructure networks aggregation from Delta data"
//     )
//     val agg30mSSIDsStatsDF = this.infraSSIDsDeltaData
//       .groupBy(
//         window(col("ts"), this.windowTime),
//         col("org_id"),
//         col("venue_id"),
//         col("mac_address"),
//         col("network_id"),
//         col("bssid"),
//         col("band")
//       )
//       .agg(
//         last(col("infra_id"))
//           .alias("infra_id"),
//         last(col("infra_category"))
//           .cast(ByteType)
//           .alias("infra_category"),
//         last(col("mode"))
//           .alias("mode"),
//         last(col("ssid"))
//           .alias("ssid"),
//         sum(col("num_collisions"))
//           .alias("num_collisions"),
//         sum(col("num_multicast"))
//           .alias("num_multicast"),
//         sum(col("num_rx_packets"))
//           .alias("num_rx_packets"),
//         sum(col("num_rx_bytes"))
//           .alias("num_rx_bytes"),
//         sum(col("num_rx_dropped"))
//           .alias("num_rx_dropped"),
//         sum(col("num_rx_errors"))
//           .alias("num_rx_errors"),
//         sum(col("num_tx_packets"))
//           .alias("num_tx_packets"),
//         sum(col("num_tx_bytes"))
//           .alias("num_tx_bytes"),
//         sum(col("num_tx_dropped"))
//           .alias("num_tx_dropped"),
//         sum(col("num_tx_errors"))
//           .alias("num_tx_errors"),
//         sum(col("num_tx_failed"))
//           .alias("num_tx_failed"),
//         sum(col("num_tx_retries"))
//           .alias("num_tx_retries")
//       )
//       .select(
//         col("window.start")
//           .alias("ts"),
//         to_date(col("ts"))
//           .alias("dt"),
//         col("*")
//       )
//       .drop(
//         col("window"),
//         col("exploded_interfaces"),
//         col("exploded_ssid")
//       )
//     agg30mSSIDsStatsDF
//   }

//   private def aggregateInfrastructureUserdevices(): DataFrame = {

//     //    payload-schema
//     //    |-- ts: timestamp (nullable = true)
//     //    |-- dt: date (nullable = true)
//     //    |-- connection_type: string (nullable = false)
//     //    |-- org_id: integer (nullable = true)
//     //    |-- venue_id: integer (nullable = true)
//     //    |-- mac_address: string (nullable = true)
//     //    |-- network_id: integer (nullable = true)
//     //    |-- band: string (nullable = true)
//     //    |-- mac: string (nullable = true)
//     //    |-- infra_id: integer (nullable = true)
//     //    |-- infra_category: byte (nullable = true)
//     //    |-- ssid: string (nullable = true)
//     //    |-- bssid: string (nullable = true)
//     //    |-- connected: integer (nullable = true)
//     //    |-- tx_bytes: long (nullable = true)
//     //    |-- rx_bytes: long (nullable = true)
//     //    |-- rssi_min: integer (nullable = true)
//     //    |-- rssi_max: integer (nullable = true)
//     //    |-- rssi_avg: double (nullable = true)
//     //    |-- ack_rssi_min: integer (nullable = true)
//     //    |-- ack_rssi_max: integer (nullable = true)
//     //    |-- ack_rssi_avg: double (nullable = true)
//     //    |-- tx_phyrate_min: integer (nullable = true)
//     //    |-- tx_phyrate_max: integer (nullable = true)
//     //    |-- tx_phyrate_avg: double (nullable = true)
//     //    |-- rx_phyrate_min: integer (nullable = true)
//     //    |-- rx_phyrate_max: integer (nullable = true)
//     //    |-- rx_phyrate_avg: double (nullable = true)
//     //    |-- tx_chwidth_min: integer (nullable = true)
//     //    |-- tx_chwidth_max: integer (nullable = true)
//     //    |-- rx_chwidth_min: integer (nullable = true)
//     //    |-- rx_chwidth_max: integer (nullable = true)

//     log.logDebug(
//       "Processing infrastructure userdevices aggregation from Delta data"
//     )
//     val windowSpec = Window.partitionBy("mac").orderBy("connected")
//     val agg30mWirelessUEStatsDF = this.infraUserdeviceDeltaData
//       .filter(col("connection_type") === ("wireless"))
//       .groupBy(
//         window(col("ts"), this.windowTime),
//         col("org_id"),
//         col("venue_id"),
//         col("mac_address"),
//         col("network_id"),
//         col("band"),
//         col("mac")
//       )
//       .agg(
//         max(col("last_connected_ts")).alias("last_connected_ts"),
//         last(col("infra_id"))
//           .alias("infra_id"),
//         last(col("infra_category"))
//           .alias("infra_category"),
//         last(col("ssid"))
//           .alias("ssid"),
//         last(col("bssid"))
//           .alias("bssid"),
//         max(col("connected"))
//           .alias("connected"),
//         max(col("tx_duration"))
//           .alias("tx_duration"),
//         max(col("rx_duration"))
//           .alias("rx_duration"),
//         sum(col("tx_bytes"))
//           .alias("tx_bytes"),
//         sum(col("rx_bytes"))
//           .alias("rx_bytes"),
//         sum(col("tx_packets"))
//           .alias("tx_packets"),
//         sum(col("tx_failed"))
//           .alias("tx_failed"),
//         sum(col("tx_retries"))
//           .alias("tx_retries"),
//         sum(col("rx_packets"))
//           .alias("rx_packets"),
//         min(col("rssi_min"))
//           .alias("rssi_min"),
//         max(col("rssi_max"))
//           .alias("rssi_max"),
//         round(avg(col("rssi_avg")), 6)
//           .alias("rssi_avg"),
//         min(col("ack_rssi_min"))
//           .alias("ack_rssi_min"),
//         max(col("ack_rssi_max"))
//           .alias("ack_rssi_max"),
//         round(avg(col("ack_rssi_avg")), 6)
//           .alias("ack_rssi_avg"),
//         min(col("tx_phyrate_min"))
//           .alias("tx_phyrate_min"),
//         max(col("tx_phyrate_max"))
//           .alias("tx_phyrate_max"),
//         round(avg(col("tx_phyrate_avg")), 6)
//           .alias("tx_phyrate_avg"),
//         min(col("rx_phyrate_min"))
//           .alias("rx_phyrate_min"),
//         max(col("rx_phyrate_max"))
//           .alias("rx_phyrate_max"),
//         round(avg(col("rx_phyrate_avg")), 6)
//           .alias("rx_phyrate_avg"),
//         min(col("tx_chwidth_min"))
//           .alias("tx_chwidth_min"),
//         max(col("tx_chwidth_max"))
//           .alias("tx_chwidth_max"),
//         min(col("rx_chwidth_min"))
//           .alias("rx_chwidth_min"),
//         max(col("rx_chwidth_max"))
//           .alias("rx_chwidth_max")
//       )
//       .select(
//         col("window.start")
//           .alias("ts"),
//         to_date(col("ts"))
//           .alias("dt"),
//         lit("wireless")
//           .alias("connection_type"),
//         col("*")
//       )
//       .drop(
//         col("window")
//       )
//       .withColumn("row_number", row_number.over(windowSpec))
//       .where("row_number == 1")
//       .drop(col("row_number"))

//     val agg30mWiredUEStatsDF = this.infraUserdeviceDeltaData
//       .filter(col("connection_type") === ("wired"))
//       .groupBy(
//         window(col("ts"), this.windowTime),
//         col("org_id"),
//         col("venue_id"),
//         col("mac_address"),
//         col("mac")
//       )
//       .agg(
//         max(col("last_connected_ts")).alias("last_connected_ts"),
//         last(col("infra_id"))
//           .alias("infra_id"),
//         last(col("infra_category"))
//           .alias("infra_category"),
//         max(col("ts"))
//           .alias("ts")
//       )
//       .drop(col("ts"))
//       .select(
//         col("window.start")
//           .alias("ts"),
//         to_date(col("ts"))
//           .alias("dt"),
//         lit("wired")
//           .alias("connection_type"),
//         col("*")
//       )
//       .drop(
//         col("window")
//       )
//       .withColumn("network_id", lit(null))
//       .withColumn("band", lit(null))
//       .withColumn("ssid", lit(null))
//       .withColumn("bssid", lit(null))
//       .withColumn("connected", lit(null))
//       .withColumn("tx_bytes", lit(null))
//       .withColumn("rx_bytes", lit(null))
//       .withColumn("tx_packets", lit(null))
//       .withColumn("tx_failed", lit(null))
//       .withColumn("tx_retries", lit(null))
//       .withColumn("rx_packets", lit(null))
//       .withColumn("tx_duration", lit(null))
//       .withColumn("rx_duration", lit(null))
//       .withColumn("rssi_min", lit(null))
//       .withColumn("rssi_max", lit(null))
//       .withColumn("rssi_avg", lit(null))
//       .withColumn("ack_rssi_min", lit(null))
//       .withColumn("ack_rssi_max", lit(null))
//       .withColumn("ack_rssi_avg", lit(null))
//       .withColumn("tx_phyrate_min", lit(null))
//       .withColumn("tx_phyrate_max", lit(null))
//       .withColumn("tx_phyrate_avg", lit(null))
//       .withColumn("rx_phyrate_min", lit(null))
//       .withColumn("rx_phyrate_max", lit(null))
//       .withColumn("rx_phyrate_avg", lit(null))
//       .withColumn("tx_chwidth_min", lit(null))
//       .withColumn("tx_chwidth_max", lit(null))
//       .withColumn("rx_chwidth_min", lit(null))
//       .withColumn("rx_chwidth_max", lit(null))

//     var aggUEStatsDF = agg30mWirelessUEStatsDF.unionByName(agg30mWiredUEStatsDF)
//     aggUEStatsDF = aggUEStatsDF
//       .as("aggUEStatsDF")
//       .join(
//         userDeviceDetailsDatabaseData.as("userDeviceDetailsDatabaseData"),
//         aggUEStatsDF("org_id") === userDeviceDetailsDatabaseData("org_id") &&
//           aggUEStatsDF("mac") === userDeviceDetailsDatabaseData("mac"),
//         "left_outer"
//       )
//       .drop(
//         col("userDeviceDetailsDatabaseData.org_id"),
//         col("userDeviceDetailsDatabaseData.mac")
//       )
//     aggUEStatsDF
//   }

//   private def aggregateInfrastructureStatus(): DataFrame = {
//     log.logDebug(
//       "Processing infrastructure connection status aggregation from Delta data"
//     )
//     val windowSpec = Window.partitionBy("mac_address").orderBy("ts")
//     val connectionStructuredDF =
//       this.infraConnectionDeltaData
//         .withColumn(
//           "prev_status",
//           lag("device_status", 1).over(windowSpec)
//         )
//         .withColumn(
//           "status_change",
//           when(
//             col("device_status") === "connected" && col(
//               "prev_status"
//             ) === "disconnected",
//             1
//           ).otherwise(0)
//         )
//         .filter(
//           col("device_status") =!= col("prev_status") || col(
//             "prev_status"
//           ).isNull
//         )
//         .withColumn(
//           "dt",
//           to_date(col("ts"))
//         )
//     connectionStructuredDF
//   }

//   private def aggregateInfrastructureNeighbour(): DataFrame = {
//     var aggregatedDF = this.infraNeighbourDeltaData
//       .groupBy(
//         window(col("ts"), this.windowTime),
//         col("org_id"),
//         col("venue_id"),
//         col("infra_id"),
//         col("band"),
//         col("bssid"),
//         col("ssid")
//       )
//       .agg(
//         min(col("rssi")).as("rssi_min"),
//         max(col("rssi")).as("rssi_max"),
//         round(avg(col("rssi")), 6).as("rssi_avg"),
//         last(col("in_network")).as("in_network"),
//         last(col("last_seen_secs_ago")).as("last_seen_secs_ago"),
//         collect_set(col("channel")).as("channels"),
//         collect_list(col("channel")).as("channels_array"),
//         last(col("channel")).as("last_channel")
//       )
//       .select(
//         col("window.start")
//           .alias("ts"),
//         to_date(col("ts"))
//           .alias("dt"),
//         hour(col("ts"))
//           .cast(ByteType)
//           .alias("hr"),
//         col("*")
//       )
//       .drop(
//         col("window")
//       )

//     val explodedDF = aggregatedDF
//       .select(explode(col("channels_array")).as("channel"))

//     val mostFrequentChannelDF = explodedDF
//       .groupBy("channel")
//       .agg(count("*").as("frequency"))
//       .orderBy(desc("frequency"))
//       .limit(1)

//     aggregatedDF = aggregatedDF
//       .crossJoin(mostFrequentChannelDF.select("channel"))
//       .withColumnRenamed(
//         "channel",
//         "predominant_channel"
//       )
//       .drop("channels_array")
//     aggregatedDF
//   }

//   def getInfrastructureNeighbourStats: DataFrame = {
//     var neighbourStatsDF = this.aggregatedInfraNeighbourDF
//     neighbourStatsDF
//   }

//   def getOrganizationStats: DataFrame = {
//     val orgInfrastructureDF: DataFrame = getOrgInfrastructure
//     val orgUserdeviceDF: DataFrame = getOrgUserdevice
//     val orgAlarmsDF = getOrgAlarms

//     val orgCategoryDF = this.orgStateDF
//       .select(
//         col("org_id"),
//         explode(col("children")).alias("child_org_id")
//       )
//       .dropDuplicates("org_id", "child_org_id")
//       .join(
//         this.orgStateDF
//           .dropDuplicates("org_id")
//           .select("org_id", "org_type_id")
//           .alias("child_category"),
//         col("child_org_id") === col("child_category.org_id"),
//         "left_outer"
//       )
//       .filter(
//         col("org_type_id").isNotNull
//       )
//       .drop(col("child_category.org_id"))
//       .groupBy("org_id")
//       .agg(
//         count(col("*")).cast(IntegerType).alias("num_child_orgs"),
//         sum(when(col("org_type_id") === 2, 1).otherwise(0))
//           .cast(IntegerType)
//           .alias("num_child_msp_orgs"),
//         sum(when(col("org_type_id") === 3, 1).otherwise(0))
//           .cast(IntegerType)
//           .alias("num_child_business_orgs")
//       )
//     val venueCategoryDF = this.venueStateDF
//       .select(col("org_id"), col("venue_id"), col("venue_type_id"))
//       .join(
//         this.venueStateDF.select(
//           col("venue_id"),
//           explode(col("children")).as("child_venue_id")
//         ),
//         Seq("venue_id"),
//         "left_outer"
//       )
//       .dropDuplicates("venue_id", "child_venue_id")
//       .groupBy("org_id")
//       .agg(
//         countDistinct(col("venue_id")).cast(IntegerType).alias("num_venues"),
//         countDistinct(
//           when(col("venue_type_id") === 1, col("venue_id")).otherwise(lit(0))
//         ).cast(IntegerType).alias("num_site_venues")
//       )
//     val orgListDF = this.orgStateDF
//       .select(
//         col("org_id")
//       )
//       .dropDuplicates()
//     val orgStatsDF = orgListDF
//       .as("orgListDF")
//       .join(
//         orgCategoryDF.as("orgCategoryDF"),
//         orgCategoryDF("org_id") === orgListDF("org_id"),
//         "left_outer"
//       )
//       .drop(
//         col("orgCategoryDF.org_id")
//       )
//       .join(
//         venueCategoryDF.as("venueCategoryDF"),
//         venueCategoryDF("org_id") === orgListDF("org_id"),
//         "left_outer"
//       )
//       .drop(
//         col("venueCategoryDF.org_id")
//       )
//       .join(
//         orgAlarmsDF
//           .select(
//             col("org_id"),
//             col("num_active_alarms")
//           )
//           .as("orgAlarmsDF"),
//         orgAlarmsDF("org_id") === orgListDF("org_id"),
//         "left_outer"
//       )
//       .drop(
//         col("orgAlarmsDF.org_id")
//       )
//       .join(
//         orgInfrastructureDF.as("orgInfrastructureDF"),
//         orgInfrastructureDF("org_id") === orgListDF("org_id"),
//         "left_outer"
//       )
//       .drop(
//         col("orgInfrastructureDF.org_id"),
//         col("orgInfrastructureDF.infra_list")
//       )
//       .join(
//         orgUserdeviceDF
//           .select(
//             col("org_id"),
//             col("num_wireless_connected_clients"),
//             col("num_wired_connected_clients")
//           )
//           .as("orgUserdeviceDF"),
//         orgUserdeviceDF("org_id") === orgListDF("org_id"),
//         "left_outer"
//       )
//       .drop(
//         col("orgUserdeviceDF.org_id")
//       )
//       .na
//       .fill(
//         0,
//         Seq(
//           "num_child_orgs",
//           "num_child_msp_orgs",
//           "num_child_business_orgs",
//           "num_venues",
//           "num_site_venues",
//           "num_access_points_online",
//           "num_switches_online",
//           "num_active_alarms",
//           "num_wireless_connected_clients",
//           "num_wired_connected_clients"
//         )
//       )
//       .withColumn(
//         "ts",
//         lit(timeBoundaries.lowerBoundString).cast(TimestampType)
//       )
//       .withColumn(
//         "dt",
//         to_date(col("ts"))
//       )
//       .withColumn(
//         "hr",
//         hour(col("ts")).cast(ByteType)
//       )
//     orgStatsDF
//   }

//   def getVenueStats: DataFrame = {
//     val venueAlarmsDF = getVenueAlarms
//     val venueInfrastructureDF = getVenueInfrastructure(
//       aggregatedInfraConnectionDF
//     )
//     val venueUserdeviceDF = getVenueUserdevice(aggregatedInfraUserDevicesDF)

//     val venueListDF = this.venueStateDF
//       .select(
//         col("org_id"),
//         col("venue_id"),
//         col("children")
//       )
//       .dropDuplicates()
//     val venueStatsDF = venueListDF
//       .as("venueListDF")
//       .join(
//         venueInfrastructureDF.as("venueInfrastructureDF"),
//         venueInfrastructureDF("venue_id") === venueListDF("venue_id"),
//         "left_outer"
//       )
//       .drop(
//         col("venueInfrastructureDF.venue_id"),
//         col("venueInfrastructureDF.infra_list")
//       )
//       .join(
//         venueAlarmsDF.as("venueAlarmsDF"),
//         venueAlarmsDF("venue_id") === venueListDF("venue_id"),
//         "left_outer"
//       )
//       .drop(
//         col("venueAlarmsDF.venue_id")
//       )
//       .join(
//         venueUserdeviceDF
//           .select(
//             col("venue_id"),
//             col("num_wireless_connected_clients"),
//             col("num_wired_connected_clients")
//           )
//           .as("venueUserdeviceDF"),
//         venueUserdeviceDF("venue_id") === venueListDF("venue_id"),
//         "left_outer"
//       )
//       .drop(
//         col("venueUserdeviceDF.venue_id")
//       )
//       .withColumn(
//         "num_child_venues",
//         size(coalesce(col("children"), array()))
//       )
//       .drop(
//         col("children")
//       )
//       .na
//       .fill(
//         0,
//         Seq(
//           "num_access_points_online",
//           "num_switches_online",
//           "num_active_alarms",
//           "num_wireless_connected_clients",
//           "num_wired_connected_clients"
//         )
//       )
//       .withColumn(
//         "ts",
//         lit(timeBoundaries.lowerBoundString).cast(TimestampType)
//       )
//       .withColumn(
//         "dt",
//         to_date(col("ts"))
//       )
//       .withColumn(
//         "hr",
//         hour(col("ts")).cast(ByteType)
//       )
//     venueStatsDF
//   }

//   def getInfrastructureStats: DataFrame = {
//     val infraStatusDF = getInfraStatus(aggregatedInfraConnectionDF)
//     val infraNetworksDF = getInfraNetworks(aggregatedInfraSSIDsDF)
//     val infraRadiosDF = getInfraRadios(aggregatedInfraRadiosDF)
//     val infraInterfacesDF = getInfraInterfaces(aggregatedInfraInterfacesDF)
//     val infraUserdeviceDF = getInfraUserdevice(aggregatedInfraUserDevicesDF)

//     val infraStatsDF = aggregatedInfraUnitDF
//       .alias("aggregatedInfraUnitDF")
//       .join(
//         infraStatusDF.as("infraStatusDF"),
//         infraStatusDF("mac_address") === aggregatedInfraUnitDF("mac_address") &&
//           infraStatusDF("infra_id") === aggregatedInfraUnitDF("infra_id"),
//         "left_outer"
//       )
//       .join(
//         infraRadiosDF.as("infraRadiosDF"),
//         infraRadiosDF("mac_address") === aggregatedInfraUnitDF("mac_address") &&
//           infraRadiosDF("infra_id") === aggregatedInfraUnitDF("infra_id"),
//         "left_outer"
//       )
//       .join(
//         infraInterfacesDF.as("infraInterfacesDF"),
//         infraInterfacesDF("mac_address") === aggregatedInfraUnitDF(
//           "mac_address"
//         ) &&
//           infraInterfacesDF("infra_id") === aggregatedInfraUnitDF("infra_id"),
//         "left_outer"
//       )
//       .join(
//         infraNetworksDF.as("infraNetworksDF"),
//         infraNetworksDF("mac_address") === aggregatedInfraUnitDF(
//           "mac_address"
//         ) &&
//           infraNetworksDF("infra_id") === aggregatedInfraUnitDF("infra_id"),
//         "left_outer"
//       )
//       .join(
//         infraStateDF
//           .select(
//             col("mac_address"),
//             col("infra_id"),
//             col("last_connected_ts"),
//             col("last_disconnected_ts")
//           )
//           .as("infraStateDF"),
//         infraStateDF("mac_address") === aggregatedInfraUnitDF("mac_address") &&
//           infraStateDF("infra_id") === aggregatedInfraUnitDF("infra_id"),
//         "left_outer"
//       )
//       .drop(
//         col("infraStateDF.mac_address"),
//         col("infraStateDF.infra_id")
//       )
//       .join(
//         infraUserdeviceDF
//           .select(
//             col("mac_address"),
//             col("infra_id"),
//             col("num_wireless_connected_clients"),
//             col("num_wired_connected_clients")
//           )
//           .as("infraUserdeviceDF"),
//         infraUserdeviceDF("mac_address") === aggregatedInfraUnitDF(
//           "mac_address"
//         ) &&
//           infraUserdeviceDF("infra_id") === aggregatedInfraUnitDF("infra_id"),
//         "left_outer"
//       )
//       .na
//       .fill(
//         0,
//         Seq(
//           "num_radios",
//           "num_ssids",
//           "num_interfaces",
//           "cpu_load",
//           "load_1m",
//           "load_5m",
//           "load_15m",
//           "mem_total",
//           "mem_free",
//           "mem_buffered",
//           "mem_cached",
//           "temperature",
//           "num_wireless_connected_clients",
//           "num_wired_connected_clients"
//         )
//       )
//       .drop(
//         col("infraStatusDF.mac_address"),
//         col("infraStatusDF.infra_id"),
//         col("infraRadiosDF.mac_address"),
//         col("infraRadiosDF.infra_id"),
//         col("infraInterfacesDF.mac_address"),
//         col("infraInterfacesDF.infra_id"),
//         col("infraNetworksDF.mac_address"),
//         col("infraNetworksDF.infra_id"),
//         col("infraUserdeviceDF.mac_address"),
//         col("infraUserdeviceDF.infra_id")
//       )
//       .withColumn(
//         "dt",
//         to_date(col("ts"))
//       )
//       .withColumn(
//         "hr",
//         hour(col("ts")).cast(ByteType)
//       )
//     infraStatsDF
//   }

//   def getInfrastructureRadioStats: DataFrame = {
//     val bandNetworkDF = getBandNetwork(aggregatedInfraSSIDsDF)
//     val bandUserdeviceDF = getBandUserdevice(aggregatedInfraUserDevicesDF)

//     val infraRadiosStatsDF = aggregatedInfraRadiosDF
//       .as("aggregatedInfraRadiosDF")
//       .join(
//         bandNetworkDF.as("bandNetworkDF"),
//         bandNetworkDF("mac_address") === aggregatedInfraRadiosDF(
//           "mac_address"
//         ) && bandNetworkDF("infra_id") === aggregatedInfraRadiosDF(
//           "infra_id"
//         ) && bandNetworkDF("band") === aggregatedInfraRadiosDF("band"),
//         "left_outer"
//       )
//       .join(
//         bandUserdeviceDF.as("bandUserdeviceDF"),
//         bandUserdeviceDF("mac_address") === aggregatedInfraRadiosDF(
//           "mac_address"
//         ) && bandUserdeviceDF("infra_id") === aggregatedInfraRadiosDF(
//           "infra_id"
//         ) && bandUserdeviceDF("band") === aggregatedInfraRadiosDF("band"),
//         "left_outer"
//       )
//       .na
//       .fill(
//         0,
//         Seq(
//           "num_connected_clients",
//           "num_ssids"
//         )
//       )
//       .drop(
//         col("bandNetworkDF.mac_address"),
//         col("bandNetworkDF.infra_id"),
//         col("bandNetworkDF.band"),
//         col("bandUserdeviceDF.mac_address"),
//         col("bandUserdeviceDF.infra_id"),
//         col("bandUserdeviceDF.band")
//       )
//       .withColumn(
//         "dt",
//         to_date(col("ts"))
//       )
//       .withColumn(
//         "hr",
//         hour(col("ts")).cast(ByteType)
//       )

//     infraRadiosStatsDF
//   }

//   def getInfrastructureBSSIDsStats: DataFrame = {
//     var networkUserdeviceDF = getNetworkUserdevice(aggregatedInfraUserDevicesDF)
//     networkUserdeviceDF = networkUserdeviceDF
//       .as("networkUserdeviceDF")
//       .join(
//         venueStateDF
//           .select(
//             col("venue_id"),
//             col("venue_type_id")
//           )
//           .as("venueStateDF"),
//         venueStateDF("venue_id") === networkUserdeviceDF("venue_id"),
//         "inner"
//       )
//       .drop(
//         col("venueStateDF.venue_id")
//       )

//     val infraNetworkStatsDF = aggregatedInfraSSIDsDF
//       .as("aggregatedInfraSSIDsDF")
//       .join(
//         networkUserdeviceDF.as("networkUserdeviceDf"),
//         networkUserdeviceDF("mac_address") === aggregatedInfraSSIDsDF(
//           "mac_address"
//         ) &&
//           networkUserdeviceDF("infra_id") === aggregatedInfraSSIDsDF(
//             "infra_id"
//           ) && networkUserdeviceDF("network_id") === aggregatedInfraSSIDsDF(
//             "network_id"
//           ) && networkUserdeviceDF("band") === aggregatedInfraSSIDsDF("band"),
//         "left_outer"
//       )
//       .na
//       .fill(
//         0,
//         Seq("num_connected_clients")
//       )
//       .drop(
//         col("networkUserdeviceDF.venue_id"),
//         col("networkUserdeviceDf.mac_address"),
//         col("networkUserdeviceDf.infra_id"),
//         col("networkUserdeviceDf.network_id"),
//         col("networkUserdeviceDf.band")
//       )
//       .withColumn(
//         "dt",
//         to_date(col("ts"))
//       )
//       .withColumn(
//         "hr",
//         hour(col("ts")).cast(ByteType)
//       )
//     infraNetworkStatsDF
//   }

//   def getNetworkStatsDF: DataFrame = {
//     var networkUserdeviceDF = getNetworkUserdevice(aggregatedInfraUserDevicesDF)
//     networkUserdeviceDF = networkUserdeviceDF
//       .as("networkUserdeviceDF")
//       .join(
//         venueStateDF
//           .select(
//             col("venue_id"),
//             col("venue_type_id")
//           )
//           .as("venueStateDF"),
//         venueStateDF("venue_id") === networkUserdeviceDF("venue_id"),
//         "inner"
//       )
//       .drop(
//         col("venueStateDF.venue_id")
//       )
//     val networkByVenueDF = networkUserdeviceDF
//       .groupBy("network_id")
//       .agg(
//         countDistinct(col("venue_id")).cast(IntegerType).alias("num_venues"),
//         countDistinct(when(col("venue_type_id") === 1, col("venue_id")))
//           .cast(IntegerType)
//           .alias("num_site_venues"),
//         countDistinct(col("band")).cast(IntegerType).alias("num_bands"),
//         sum(col("num_connected_clients"))
//           .cast(IntegerType)
//           .alias("num_connected_clients"),
//         countDistinct(col("mac_address"))
//           .cast(IntegerType)
//           .alias("num_access_points")
//       )

//     val networkStatsDF = aggregatedInfraSSIDsDF
//       .drop(
//         col("venue_id"),
//         col("mac_address"),
//         col("band"),
//         col("infra_id"),
//         col("infra_category"),
//         col("mode"),
//         col("ssid")
//       )
//       .as("aggregatedInfraSSIDsDF")
//       .join(
//         networkByVenueDF.as("networkByVenueDF"),
//         networkByVenueDF("network_id") === aggregatedInfraSSIDsDF("network_id"),
//         "left_outer"
//       )
//       .drop(
//         col("networkByVenueDF.network_id")
//       )
//       .na
//       .fill(
//         0,
//         Seq(
//           "num_connected_clients",
//           "num_venues",
//           "num_site_venues",
//           "num_bands",
//           "num_access_points"
//         )
//       )
//       .withColumn(
//         "hr",
//         hour(col("ts")).cast(ByteType)
//       )
//     networkStatsDF
//   }

//   def getNetworkStatsByBandDF: DataFrame = {
//     var networkUserdeviceDF = getNetworkUserdevice(aggregatedInfraUserDevicesDF)
//     networkUserdeviceDF = networkUserdeviceDF
//       .as("networkUserdeviceDF")
//       .join(
//         venueStateDF
//           .select(
//             col("venue_id"),
//             col("venue_type_id")
//           )
//           .as("venueStateDF"),
//         venueStateDF("venue_id") === networkUserdeviceDF("venue_id"),
//         "inner"
//       )
//       .drop(
//         col("venueStateDF.venue_id")
//       )

//     val networkStatsByBandDF = aggregatedInfraSSIDsDF
//       .as("aggregatedInfraSSIDsDF")
//       .join(
//         networkUserdeviceDF.as("networkUserdeviceDf"),
//         networkUserdeviceDF("network_id") === aggregatedInfraSSIDsDF(
//           "network_id"
//         ) &&
//           networkUserdeviceDF("band") === aggregatedInfraSSIDsDF("band"),
//         "left_outer"
//       )
//       .na
//       .fill(
//         0,
//         Seq("num_connected_clients")
//       )
//       .drop(
//         col("aggregatedInfraSSIDsDF.venue_id"),
//         col("networkUserdeviceDf.venue_id"),
//         col("aggregatedInfraSSIDsDF.mac_address"),
//         col("aggregatedInfraSSIDsDF.infra_id"),
//         col("infra_category"),
//         col("mode"),
//         col("ssid"),
//         col("venue_type_id"),
//         col("networkUserdeviceDF.infra_id"),
//         col("networkUserdeviceDF.mac_address"),
//         col("networkUserdeviceDF.network_id"),
//         col("networkUserdeviceDF.band")
//       )
//       .withColumn(
//         "hr",
//         hour(col("ts")).cast(ByteType)
//       )
//     networkStatsByBandDF
//   }

//   def getNetworkStatsByInfraBandDF: DataFrame = {
//     var networkUserdeviceDF = getNetworkUserdevice(aggregatedInfraUserDevicesDF)
//     networkUserdeviceDF = networkUserdeviceDF
//       .as("networkUserdeviceDF")
//       .join(
//         venueStateDF
//           .select(
//             col("venue_id"),
//             col("venue_type_id")
//           )
//           .as("venueStateDF"),
//         venueStateDF("venue_id") === networkUserdeviceDF("venue_id"),
//         "inner"
//       )
//       .drop(
//         col("venueStateDF.venue_id")
//       )

//     val networkStatsByInfraBandDF = aggregatedInfraSSIDsDF
//       .as("aggregatedInfraSSIDsDF")
//       .join(
//         networkUserdeviceDF.as("networkUserdeviceDf"),
//         networkUserdeviceDF("network_id") === aggregatedInfraSSIDsDF(
//           "network_id"
//         ) &&
//           networkUserdeviceDF("band") === aggregatedInfraSSIDsDF("band"),
//         "left_outer"
//       )
//       .na
//       .fill(
//         0,
//         Seq("num_connected_clients")
//       )
//       .drop(
//         col("infra_category"),
//         col("mode"),
//         col("ssid"),
//         col("venue_type_id"),
//         col("networkUserdeviceDF.venue_id"),
//         col("networkUserdeviceDF.infra_id"),
//         col("networkUserdeviceDF.mac_address"),
//         col("networkUserdeviceDF.network_id"),
//         col("networkUserdeviceDF.band")
//       )
//       .withColumn(
//         "hr",
//         hour(col("ts")).cast(ByteType)
//       )
//     networkStatsByInfraBandDF
//   }

//   def getNetworkStatsByVenuesDF: DataFrame = {
//     var networkUserdeviceDF = getNetworkUserdevice(aggregatedInfraUserDevicesDF)
//     networkUserdeviceDF = networkUserdeviceDF
//       .as("networkUserdeviceDF")
//       .join(
//         venueStateDF
//           .select(
//             col("venue_id"),
//             col("venue_type_id")
//           )
//           .as("venueStateDF"),
//         venueStateDF("venue_id") === networkUserdeviceDF("venue_id"),
//         "inner"
//       )
//       .drop(
//         col("venueStateDF.venue_id")
//       )

//     val networkStatsByVenuesDF = aggregatedInfraSSIDsDF
//       .drop(
//         col("mac_address"),
//         col("band"),
//         col("infra_id"),
//         col("infra_category"),
//         col("mode"),
//         col("ssid")
//       )
//       .as("aggregatedInfraSSIDsDF")
//       .join(
//         networkUserdeviceDF
//           .groupBy(
//             col("network_id"),
//             col("venue_id")
//           )
//           .agg(
//             countDistinct(col("mac_address"))
//               .cast(IntegerType)
//               .alias("num_access_points"),
//             sum(col("num_connected_clients"))
//               .cast(IntegerType)
//               .alias("num_connected_clients")
//           )
//           .as("networkUserdeviceDF"),
//         networkUserdeviceDF("network_id") === aggregatedInfraSSIDsDF(
//           "network_id"
//         ) && networkUserdeviceDF("venue_id") === aggregatedInfraSSIDsDF(
//           "venue_id"
//         ),
//         "left_outer"
//       )
//       .drop(
//         col("networkUserdeviceDF.network_id"),
//         col("networkUserdeviceDF.venue_id")
//       )
//       .na
//       .fill(
//         0,
//         Seq(
//           "num_connected_clients",
//           "num_access_points"
//         )
//       )
//       .withColumn(
//         "hr",
//         hour(col("ts")).cast(ByteType)
//       )
//     networkStatsByVenuesDF
//   }

//   def getOrgInfrastructure: DataFrame = {
//     val orgInfraDF = this.aggregatedInfraConnectionDF
//       .filter(
//         col("org_id").isNotNull
//       )
//       .groupBy(
//         window(col("ts"), this.windowTime),
//         col("org_id")
//       )
//       .agg(
//         countDistinct(
//           when(
//             col("infra_category") === 1 && col("device_status") === "connected",
//             col("mac_address")
//           )
//         ).cast(IntegerType).alias("num_access_points_online"),
//         countDistinct(
//           when(
//             col("infra_category") === 2 && col("device_status") === "connected",
//             col("mac_address")
//           )
//         ).cast(IntegerType).alias("num_switches_online"),
//         collect_set(
//           when(col("device_status") === "connected", col("mac_address"))
//         ).alias("infra_list")
//       )
//       .select(
//         col("window.start")
//           .alias("ts"),
//         col("*")
//       )
//       .drop(
//         col("window")
//       )

//     orgInfraDF
//   }

//   def getOrgAlarms: DataFrame = {
//     val orgAlarmsDF = this.alertsDatabaseData
//       .groupBy(
//         col("ts"),
//         col("org_id")
//       )
//       .agg(
//         countDistinct(
//           col("venue_id")
//         ).alias("num_venues_with_alert"),
//         collect_set(
//           col("venue_id")
//         ).alias("venue_list"),
//         countDistinct(
//           col("alert_id")
//         ).cast(IntegerType).alias("num_active_alarms")
//       )
//     orgAlarmsDF
//   }

//   def getOrgUserdevice: DataFrame = {
//     val userdeviceDF = this.aggregatedInfraUserDevicesDF
//       .groupBy(
//         col("ts"),
//         col("org_id")
//       )
//       .agg(
//         countDistinct(
//           when(col("connection_type") === "wireless", col("mac"))
//         ).cast(IntegerType).alias("num_wireless_connected_clients"),
//         countDistinct(
//           when(col("connection_type") === "wired", col("mac"))
//         ).cast(IntegerType).alias("num_wired_connected_clients"),
//         collect_set(
//           when(col("connection_type") === "wireless", col("mac"))
//         ).alias("wireless_client_list"),
//         collect_set(
//           when(col("connection_type") === "wired", col("mac"))
//         ).alias("wired_client_list")
//       )
//     userdeviceDF
//   }

//   def getVenueInfrastructure(DF: DataFrame): DataFrame = {
//     val venueInfraDF = DF
//       .filter(
//         col("venue_id").isNotNull
//       )
//       .groupBy(
//         col("venue_id")
//       )
//       .agg(
//         countDistinct(
//           when(
//             col("infra_category") === 1 && col("device_status") === "connected",
//             col("mac_address")
//           )
//         ).cast(IntegerType).alias("num_access_points_online"),
//         countDistinct(
//           when(
//             col("infra_category") === 2 && col("device_status") === "connected",
//             col("mac_address")
//           )
//         ).cast(IntegerType).alias("num_switches_online"),
//         collect_set(
//           when(col("device_status") === "connected", col("mac_address"))
//         ).alias("infra_list")
//       )
//     venueInfraDF
//   }

//   def getVenueUserdevice(DF: DataFrame): DataFrame = {
//     val userdeviceDF = DF
//       .groupBy(
//         col("ts"),
//         col("venue_id")
//       )
//       .agg(
//         countDistinct(
//           when(col("connection_type") === "wireless", col("mac"))
//         ).cast(IntegerType).alias("num_wireless_connected_clients"),
//         countDistinct(
//           when(col("connection_type") === "wired", col("mac"))
//         ).cast(IntegerType).alias("num_wired_connected_clients"),
//         collect_set(
//           when(col("connection_type") === "wireless", col("mac"))
//         ).alias("wireless_client_list"),
//         collect_set(
//           when(col("connection_type") === "wired", col("mac"))
//         ).alias("wired_client_list")
//       )
//     userdeviceDF
//   }

//   def getVenueAlarms: DataFrame = {
//     val venueAlarmsDF = this.alertsDatabaseData
//       .groupBy(
//         col("ts"),
//         col("venue_id")
//       )
//       .agg(
//         countDistinct(
//           col("alert_id")
//         ).cast(IntegerType).alias("num_active_alarms")
//       )
//     venueAlarmsDF
//   }

//   def getInfraUserdevice(DF: DataFrame): DataFrame = {
//     log.logDebug("Processing infrastructure userdevice transformation")
//     val userdeviceDF = DF
//       .groupBy(
//         col("ts"),
//         col("org_id"),
//         col("venue_id"),
//         col("infra_id"),
//         col("infra_category"),
//         col("mac_address")
//       )
//       .agg(
//         countDistinct(
//           when(col("connection_type") === "wireless", col("mac"))
//         ).cast(IntegerType).alias("num_wireless_connected_clients"),
//         countDistinct(
//           when(col("connection_type") === "wired", col("mac"))
//         ).cast(IntegerType).alias("num_wired_connected_clients"),
//         collect_set(
//           when(col("connection_type") === "wireless", col("mac"))
//         ).alias("wireless_client_list"),
//         collect_set(
//           when(col("connection_type") === "wired", col("mac"))
//         ).alias("wired_client_list")
//       )
//     userdeviceDF
//   }

//   def getInfraTraffic(
//       accesspointsDF: DataFrame,
//       switchesDF: DataFrame
//   ): DataFrame = {
//     val accesspointsTrafficDF = accesspointsDF
//       .groupBy(
//         col("ts"),
//         col("org_id"),
//         col("venue_id"),
//         col("infra_id"),
//         col("mac_address")
//       )
//       .agg(
//         round(sum(col("num_tx_bytes")).cast(DoubleType) / (1000 * 1000), 6)
//           .alias("avg_tx_bytes"),
//         round(sum(col("num_rx_bytes")).cast(DoubleType) / (1000 * 1000), 6)
//           .alias("avg_rx_bytes")
//       )
//       .withColumn(
//         "traffic_type",
//         lit("up")
//       )

//     val switchesTrafficDF = switchesDF
//       .groupBy(
//         col("ts"),
//         col("org_id"),
//         col("venue_id"),
//         col("infra_id"),
//         col("mac_address")
//       )
//       .agg(
//         round(
//           sum(col("num_delta_tx_bytes")).cast(DoubleType) / (1000 * 1000),
//           6
//         ).alias("avg_tx_bytes"),
//         round(
//           sum(col("num_delta_rx_bytes")).cast(DoubleType) / (1000 * 1000),
//           6
//         ).alias("avg_rx_bytes")
//       )
//       .withColumn(
//         "traffic_type",
//         lit("eth")
//       )

//     val trafficDF = accesspointsTrafficDF.unionByName(switchesTrafficDF)
//     trafficDF
//   }

//   def getInfraStatus(DF: DataFrame): DataFrame = {
//     val statusDF = DF
//       .orderBy(
//         col("ts").asc
//       )
//       .groupBy(
//         col("infra_id"),
//         col("mac_address")
//       )
//       .agg(
//         last(col("device_status")).alias("last_state"),
//         sum(col("status_change")).cast(IntegerType).alias("num_connects")
//       )
//       .withColumn(
//         "is_connected",
//         when(col("last_state") === "connected", "true")
//           .otherwise(lit("false"))
//           .cast(BooleanType)
//       )
//     statusDF
//   }

//   def getInfraRadios(DF: DataFrame): DataFrame = {
//     val radiosDF = DF
//       .groupBy(
//         col("infra_id"),
//         col("mac_address")
//       )
//       .agg(
//         countDistinct(col("band")).cast(IntegerType).alias("num_radios")
//       )
//     radiosDF
//   }

//   def getInfraInterfaces(DF: DataFrame): DataFrame = {
//     val interfacesDF = DF
//       .groupBy(
//         col("infra_id"),
//         col("mac_address")
//       )
//       .agg(
//         countDistinct(col("interface_name"))
//           .cast(IntegerType)
//           .alias("num_interfaces")
//       )
//     interfacesDF
//   }

//   def getInfraNetworks(DF: DataFrame): DataFrame = {
//     val networksDF = DF
//       .groupBy(
//         col("infra_id"),
//         col("mac_address")
//       )
//       .agg(
//         count(col("*")).cast(IntegerType).alias("num_ssids")
//       )
//     networksDF
//   }

//   def getBandNetwork(DF: DataFrame): DataFrame = {
//     val networkDF = DF
//       .groupBy(
//         col("infra_id"),
//         col("mac_address"),
//         col("band")
//       )
//       .agg(
//         count("*").cast(IntegerType).alias("num_ssids")
//       )
//     networkDF
//   }

//   def getBandUserdevice(DF: DataFrame): DataFrame = {
//     val userdeviceDF = DF
//       .filter(
//         col("connection_type") === "wireless"
//       )
//       .groupBy(
//         col("infra_id"),
//         col("mac_address"),
//         col("band")
//       )
//       .agg(
//         countDistinct(col("mac"))
//           .cast(IntegerType)
//           .alias("num_connected_clients")
//       )
//     userdeviceDF
//   }

//   def getNetworkUserdevice(DF: DataFrame): DataFrame = {
//     val userdeviceDF = DF
//       .filter(
//         col("connection_type") === "wireless"
//       )
//       .groupBy(
//         col("venue_id"),
//         col("infra_id"),
//         col("mac_address"),
//         col("network_id"),
//         col("band")
//       )
//       .agg(
//         countDistinct(col("mac"))
//           .cast(IntegerType)
//           .alias("num_connected_clients")
//       )
//     userdeviceDF
//   }

//   def getUserDeviceState: DataFrame = {
//     val userdeviceStateDF = this.aggregatedInfraUserDevicesDF
//       .filter(
//         col("org_id").isNotNull
//       )
//       .select(
//         col("ts"),
//         col("org_id"),
//         col("venue_id"),
//         col("infra_id"),
//         col("network_id"),
//         col("mac_address"),
//         col("mac"),
//         col("band"),
//         col("nickname"),
//         col("connection_type")
//       )
//       .groupBy(
//         col("ts"),
//         col("org_id"),
//         col("mac")
//       )
//       .agg(
//         last(col("nickname")).alias("nickname"),
//         last(col("connection_type")).alias("device_type"),
//         lit("connected").alias("last_state"),
//         last(col("band")).alias("last_band"),
//         last(col("venue_id")).alias("last_venue_id"),
//         last(col("infra_id")).alias("last_infra_id"),
//         last(col("network_id")).alias("last_network_id")
//       )
//       .withColumn(
//         "dt",
//         to_date(col("ts"))
//       )
//       .withColumn(
//         "hr",
//         hour(col("ts")).cast(ByteType)
//       )
//     userdeviceStateDF
//   }

//   def getUserDeviceStats: DataFrame = {
//     val userdeviceStateDF = this.aggregatedInfraUserDevicesDF
//       .filter(
//         col("org_id").isNotNull
//       )
//       .groupBy(
//         col("ts"),
//         col("org_id"),
//         col("mac")
//       )
//       .agg(
//         max(col("last_connected_ts")).alias("last_connected_ts"),
//         lit("connected").alias("last_state"),
//         last(col("venue_id")).alias("last_venue_id"),
//         last(col("infra_id")).alias("last_infra_id"),
//         last(col("network_id")).alias("last_network_id"),
//         last(col("band")).alias("band"),
//         sum(col("tx_bytes"))
//           .alias("num_tx_bytes"),
//         sum(col("rx_bytes"))
//           .alias("num_rx_bytes"),
//         sum(col("tx_packets"))
//           .alias("num_tx_packets"),
//         sum(col("tx_failed"))
//           .alias("num_tx_failed"),
//         sum(col("tx_retries"))
//           .alias("num_tx_retries"),
//         sum(col("rx_packets"))
//           .alias("num_rx_packets"),
//         max(col("tx_duration"))
//           .alias("tx_duration"),
//         max(col("rx_duration"))
//           .alias("rx_duration"),
//         min(col("rssi_min"))
//           .alias("rssi_min"),
//         max(col("rssi_max"))
//           .alias("rssi_max"),
//         round(avg(col("rssi_avg")), 6)
//           .alias("rssi_avg"),
//         min(col("ack_rssi_min"))
//           .alias("ack_rssi_min"),
//         max(col("ack_rssi_max"))
//           .alias("ack_rssi_max"),
//         round(avg(col("ack_rssi_avg")), 6)
//           .alias("ack_rssi_avg"),
//         min(col("tx_phyrate_min"))
//           .alias("tx_phyrate_min"),
//         max(col("tx_phyrate_max"))
//           .alias("tx_phyrate_max"),
//         round(avg(col("tx_phyrate_avg")), 6)
//           .alias("tx_phyrate_avg"),
//         min(col("rx_phyrate_min"))
//           .alias("rx_phyrate_min"),
//         max(col("rx_phyrate_max"))
//           .alias("rx_phyrate_max"),
//         round(avg(col("rx_phyrate_avg")), 6)
//           .alias("rx_phyrate_avg"),
//         min(col("tx_chwidth_min"))
//           .alias("tx_chwidth_min"),
//         max(col("tx_chwidth_max"))
//           .alias("tx_chwidth_max"),
//         min(col("rx_chwidth_min"))
//           .alias("rx_chwidth_min"),
//         max(col("rx_chwidth_max"))
//           .alias("rx_chwidth_max")
//       )
//       .withColumn(
//         "tx_chwidth_avg",
//         greatest(col("tx_chwidth_min"), col("tx_chwidth_max"))
//       )
//       .withColumn(
//         "rx_chwidth_avg",
//         greatest(col("rx_chwidth_min"), col("rx_chwidth_max"))
//       )
//       .withColumn(
//         "dt",
//         to_date(col("ts"))
//       )
//       .withColumn(
//         "hr",
//         hour(col("ts")).cast(ByteType)
//       )
//     userdeviceStateDF
//   }

//   def getOpensearchDocument: DataFrame = {
//     val infraStateQuery =
//       """(
//        |with infra_status as (
//        | select mac_address as device_serial, status from public."Infrastructure" where is_active = true
//        |)
//        |
//        |select 1 as id, demo.count as demo_infra, pending.count as pending_infra, connected.count as online_infra, disconnected.count as offline_infra from
//        | (select count(*) from infra_status where status = 'connected') as connected,
//        | (Select count(*) from infra_status where status = 'disconnected') as disconnected,
//        | (select count(*) from infra_status where status = 'demo') as demo,
//        | (select count(*) from infra_status where status = 'pending') as pending
//        |) AS infra_table""".stripMargin

//     val infraStateDBSnapshot: DataFrame = readDataFromDatabase(infraStateQuery)
//     val shastaUptimeQuery =
//       s"""
//         |(
//         |select 1 as id, device_serial, uptime_delta
//         |from infra_stats_history where timestamp >= '${timeBoundaries.lowerBoundString}' and timestamp < '${timeBoundaries.upperBoundString}'
//         |) AS uptime_table""".stripMargin

//     val shastaUptimeDatabaseSnapshot = readDataFromDatabase(shastaUptimeQuery)
//     val shastaUptimeDF = shastaUptimeDatabaseSnapshot
//       .withColumn("timestamp", lit(timeBoundaries.upperBoundString))
//       .groupBy(
//         col("timestamp")
//       )
//       .agg(
//         last(col("id")).alias("id"),
//         sum("uptime_delta").alias("total_uptime_30_m"),
//         countDistinct(col("device_serial")).alias("total_infra_30_m")
//       )
//       .select(
//         col("id"),
//         (col("total_uptime_30_m") / col("total_infra_30_m"))
//           .cast(DoubleType)
//           .alias("average_uptime"),
//         col("timestamp")
//       )
//     var shastaTrafficDF = getInfraTraffic(
//       this.aggregatedInfraLinkStateDF,
//       this.aggregatedInfraInterfacesDF.filter(col("infra_category") === 2)
//     ).filter(col("org_id").isNotNull)
//     shastaTrafficDF = shastaTrafficDF
//       .agg(
//         (sum(col("avg_tx_bytes")) * (1000 * 1000))
//           .alias("traffic_bytes_upload"),
//         (sum(col("avg_rx_bytes")) * (1000 * 1000))
//           .alias("traffic_bytes_download")
//       )
//       .withColumn(
//         "id",
//         lit(1)
//       )

//     val shastaUserdeviceDF = this.aggregatedInfraUserDevicesDF
//       .filter(
//         col("org_id").isNotNull
//       )
//       .agg(
//         countDistinct(
//           when(col("connection_type") === "wireless", col("mac"))
//         ).alias("ue_count")
//       )
//       .withColumn(
//         "id",
//         lit(1)
//       )

//     val shastaStatsDF = infraStateDBSnapshot
//       .as("infraStateDBSnapshot")
//       .join(
//         shastaTrafficDF.as("shastaTrafficDF"),
//         infraStateDBSnapshot("id") === shastaTrafficDF("id"),
//         "inner"
//       )
//       .join(
//         shastaUserdeviceDF.as("shastaUserdeviceDF"),
//         infraStateDBSnapshot("id") === shastaUserdeviceDF("id"),
//         "inner"
//       )
//       .join(
//         shastaUptimeDF.as("shastaUptimeDF"),
//         infraStateDBSnapshot("id") === shastaUptimeDF("id"),
//         "inner"
//       )
//       .withColumn(
//         "env",
//         lit(appConfig.DEPLOYMENT_ENV)
//       )
//       .withColumn(
//         "total_infra",
//         col("demo_infra") + col("pending_infra") + col("online_infra") + col(
//           "offline_infra"
//         )
//       )
//       .drop(
//         col("shastaTrafficDF.id"),
//         col("shastaUserdeviceDF.id"),
//         col("infraStateDBSnapshot.id"),
//         col("shastaUptimeDF.id")
//       )

//     val openSearchDfToSend = shastaStatsDF
//       .withColumn(
//         "total",
//         struct(
//           col("demo_infra").cast("int").as("demo_infra"),
//           col("online_infra").cast("int").as("online_infra"),
//           col("offline_infra").cast("int").as("offline_infra"),
//           col("pending_infra").cast("int").as("pending_infra"),
//           col("total_infra").cast("int").as("total_infra"),
//           col("traffic_bytes_upload").cast("double").as("traffic_bytes_upload"),
//           col("traffic_bytes_download")
//             .cast("double")
//             .as("traffic_bytes_download"),
//           col("ue_count").cast("int").as("ue_count"),
//           col("average_uptime").cast("double").as("average_uptime")
//         )
//       )
//       .select("total")
//       .withColumn(
//         "env",
//         lit(appConfig.OPENSEARCH_ENV)
//       )
//       .withColumn(
//         "timestamp",
//         lit(to_timestamp(current_timestamp(), "yyyy-MM-dd'T'HH:mm:ss.SSSXXX"))
//       )
//     openSearchDfToSend
//   }

//   //
//   //
//   //  def getVenueTraffic(DF: DataFrame): DataFrame = {
//   //    val trafficDF = DF
//   //      .groupBy(
//   //        col("ts"),
//   //        col("venue_id")
//   //      )
//   //      .agg(
//   //        round(sum(col("avg_tx_bytes")), 4).alias("avg_tx_bytes"),
//   //        round(sum(col("avg_rx_bytes")), 4).alias("avg_rx_bytes")
//   //      )
//   //      .withColumn(
//   //        "traffic_type",
//   //        lit("up")
//   //      )
//   //    trafficDF
//   //  }
//   //
//   //
//   //
//   //  def getVenueInfraReboot(DF: DataFrame): DataFrame = {
//   //    val rebootDF = DF
//   //      .groupBy(
//   //        col("ts"),
//   //        col("venue_id")
//   //      )
//   //      .agg(
//   //        sum(col("status_change")).alias("num_connects")
//   //      )
//   //    rebootDF
//   //  }
//   //
//   //
//   //  def getOrgTraffic(DF: DataFrame): DataFrame = {
//   //    val trafficDF = DF
//   //      .groupBy(
//   //        col("ts"),
//   //        col("org_id")
//   //      )
//   //      .agg(
//   //        round(sum(col("avg_tx_bytes")), 4).alias("avg_tx_bytes"),
//   //        round(sum(col("avg_rx_bytes")), 4).alias("avg_rx_bytes")
//   //      )
//   //      .withColumn(
//   //        "traffic_type",
//   //        lit("up")
//   //      )
//   //    trafficDF
//   //  }
//   //
//   //
//   //
//   //  def getOrgAlarms(DF: DataFrame): DataFrame = {
//   //    val orgAlarmsDF = DF
//   //      .dropDuplicates(
//   //        "org_id",
//   //        "venue_id"
//   //      )
//   //    orgAlarmsDF
//   //  }
//   //
//   //
//   //
//   //  def getUserdeviceTraffic(DF: DataFrame): DataFrame = {
//   //    val userdeviceDF = DF
//   //      .filter(
//   //        col("connection_type") === "wireless"
//   //      )
//   //      .groupBy(
//   //        col("ts"),
//   //        col("org_id"),
//   //        col("mac")
//   //      )
//   //      .agg(
//   //        last(col("network_id")).alias("network_id"),
//   //        last(col("ssid")).alias("ssid"),
//   //        round(avg(col("rssi_avg")), 4).alias("rssi_avg"),
//   //        round(avg(col("tx_phyrate_avg")), 4).cast(DoubleType).alias("tx_phyrate_avg"),
//   //        round(avg(col("rx_phyrate_avg")), 4).cast(DoubleType).alias("rx_phyrate_avg"),
//   //        round(sum(col("tx_bytes")).cast(DoubleType) / (1000 * 1000), 6).alias("avg_delta_tx"),
//   //        round(sum(col("rx_bytes")).cast(DoubleType) / (1000 * 1000), 6).alias("avg_delta_rx"),
//   //      )
//   //    userdeviceDF
//   //  }
//   //
//   //  def getNetworkTraffic(DF: DataFrame): DataFrame = {
//   //    val trafficDF = DF
//   //      .groupBy(
//   //        col("ts"),
//   //        col("org_id"),
//   //        col("venue_id"),
//   //        col("network_id")
//   //      )
//   //      .agg(
//   //        last(col("ssid")).alias("ssid"),
//   //        round(sum(col("num_tx_bytes")).cast(DoubleType) / (1000 * 1000), 6).alias("avg_delta_tx"),
//   //        round(sum(col("num_rx_bytes")).cast(DoubleType) / (1000 * 1000), 6).alias("avg_delta_rx")
//   //      )
//   //    trafficDF
//   //  }
//   //

// }
