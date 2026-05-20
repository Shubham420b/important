// package shasta.telemetry.datapipeline
// package core.services.aggregations

// import configManager.Schemas.{
//   CONNECTION_CAPABILITIES_SCHEMA,
//   CONNECTION_CLOUD_DISCONNECTION_SCHEMA,
//   CONNECTION_DISCONNECTION_SCHEMA,
//   CONNECTION_PING_SCHEMA
// }
// import utils.logging.PipelineLogger

// import org.apache.spark.sql.DataFrame
// import org.apache.spark.sql.expressions.Window
// import org.apache.spark.sql.functions._
// import org.apache.spark.sql.types._;

// object batchTransformations {
//   private val log = PipelineLogger("batchTransformations")

//   def getOrgInfrastructure(DF: DataFrame, windowTime: String): DataFrame = {
//     val orgInfraDF = DF
//       .filter(
//         col("org_id").isNotNull
//       )
//       .groupBy(
//         window(col("ts"), windowTime),
//         col("org_id")
//       )
//       .agg(
//         countDistinct(
//           when(
//             col("infra_category") === 1 && col("device_status") === "connected",
//             col("device_serial")
//           )
//         ).cast(IntegerType).alias("num_access_points_online"),
//         countDistinct(
//           when(
//             col("infra_category") === 2 && col("device_status") === "connected",
//             col("device_serial")
//           )
//         ).cast(IntegerType).alias("num_switches_online"),
//         collect_set(
//           when(col("device_status") === "connected", col("device_serial"))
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

//   def getOrgAlarms(DF: DataFrame): DataFrame = {
//     val orgAlarmsDF = DF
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

//   def getOrgUserdevice(DF: DataFrame): DataFrame = {
//     val userdeviceDF = DF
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
//             col("device_serial")
//           )
//         ).cast(IntegerType).alias("num_access_points_online"),
//         countDistinct(
//           when(
//             col("infra_category") === 2 && col("device_status") === "connected",
//             col("device_serial")
//           )
//         ).cast(IntegerType).alias("num_switches_online"),
//         collect_set(
//           when(col("device_status") === "connected", col("device_serial"))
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

//   def getVenueAlarms(DF: DataFrame): DataFrame = {
//     val venueAlarmsDF = DF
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
//     log.logDebug("Processing infrastructure userdevice aggregation")
//     val userdeviceDF = DF
//       .groupBy(
//         col("ts"),
//         col("org_id"),
//         col("venue_id"),
//         col("infra_id"),
//         col("infra_category"),
//         col("device_serial")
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
//         col("device_serial")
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
//         col("device_serial")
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
//         col("device_serial")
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
//         col("device_serial")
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
//         col("device_serial")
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
//         col("device_serial")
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
//         col("device_serial"),
//         col("band")
//       )
//       .agg(
//         count("*").alias("num_ssids")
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
//         col("device_serial"),
//         col("band")
//       )
//       .agg(
//         countDistinct(col("mac")).alias("num_connected_clients")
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
//         col("device_serial"),
//         col("network_id"),
//         col("band")
//       )
//       .agg(
//         countDistinct(col("mac")).alias("num_connected_clients")
//       )
//     userdeviceDF
//   }

//   //
// //
// //  def getVenueTraffic(DF: DataFrame): DataFrame = {
// //    val trafficDF = DF
// //      .groupBy(
// //        col("ts"),
// //        col("venue_id")
// //      )
// //      .agg(
// //        round(sum(col("avg_tx_bytes")), 4).alias("avg_tx_bytes"),
// //        round(sum(col("avg_rx_bytes")), 4).alias("avg_rx_bytes")
// //      )
// //      .withColumn(
// //        "traffic_type",
// //        lit("up")
// //      )
// //    trafficDF
// //  }
// //
// //
// //
// //  def getVenueInfraReboot(DF: DataFrame): DataFrame = {
// //    val rebootDF = DF
// //      .groupBy(
// //        col("ts"),
// //        col("venue_id")
// //      )
// //      .agg(
// //        sum(col("status_change")).alias("num_connects")
// //      )
// //    rebootDF
// //  }
// //
// //
// //  def getOrgTraffic(DF: DataFrame): DataFrame = {
// //    val trafficDF = DF
// //      .groupBy(
// //        col("ts"),
// //        col("org_id")
// //      )
// //      .agg(
// //        round(sum(col("avg_tx_bytes")), 4).alias("avg_tx_bytes"),
// //        round(sum(col("avg_rx_bytes")), 4).alias("avg_rx_bytes")
// //      )
// //      .withColumn(
// //        "traffic_type",
// //        lit("up")
// //      )
// //    trafficDF
// //  }
// //
// //
// //
// //  def getOrgAlarms(DF: DataFrame): DataFrame = {
// //    val orgAlarmsDF = DF
// //      .dropDuplicates(
// //        "org_id",
// //        "venue_id"
// //      )
// //    orgAlarmsDF
// //  }
// //
// //
// //
// //  def getUserdeviceTraffic(DF: DataFrame): DataFrame = {
// //    val userdeviceDF = DF
// //      .filter(
// //        col("connection_type") === "wireless"
// //      )
// //      .groupBy(
// //        col("ts"),
// //        col("org_id"),
// //        col("mac")
// //      )
// //      .agg(
// //        last(col("network_id")).alias("network_id"),
// //        last(col("ssid")).alias("ssid"),
// //        round(avg(col("rssi_avg")), 4).alias("rssi_avg"),
// //        round(avg(col("tx_phyrate_avg")), 4).cast(DoubleType).alias("tx_phyrate_avg"),
// //        round(avg(col("rx_phyrate_avg")), 4).cast(DoubleType).alias("rx_phyrate_avg"),
// //        round(sum(col("tx_bytes")).cast(DoubleType) / (1000 * 1000), 6).alias("avg_delta_tx"),
// //        round(sum(col("rx_bytes")).cast(DoubleType) / (1000 * 1000), 6).alias("avg_delta_rx"),
// //      )
// //    userdeviceDF
// //  }
// //
// //  def getNetworkTraffic(DF: DataFrame): DataFrame = {
// //    val trafficDF = DF
// //      .groupBy(
// //        col("ts"),
// //        col("org_id"),
// //        col("venue_id"),
// //        col("network_id")
// //      )
// //      .agg(
// //        last(col("ssid")).alias("ssid"),
// //        round(sum(col("num_tx_bytes")).cast(DoubleType) / (1000 * 1000), 6).alias("avg_delta_tx"),
// //        round(sum(col("num_rx_bytes")).cast(DoubleType) / (1000 * 1000), 6).alias("avg_delta_rx")
// //      )
// //    trafficDF
// //  }
// //

//   def aggregateInfraStatistics(
//       rawBatch: DataFrame,
//       windowTime: String
//   ): DataFrame = {

//     //    payload-schema
//     //    |-- ts: timestamp (nullable = true)
//     //    |-- dt: date (nullable = true)
//     //    |-- org_id: integer (nullable = true)
//     //    |-- venue_id: integer (nullable = true)
//     //    |-- device_serial: string (nullable = true)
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

//     log.logDebug("Aggregating infrastructure statistics")
//     val agg30mUnitStatsDF = rawBatch
//       .orderBy(
//         col("ts").asc
//       )
//       .groupBy(
//         window(col("ts"), windowTime),
//         col("org_id"),
//         col("venue_id"),
//         col("device_serial")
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

//   def aggregateInfraTraffic(
//       rawBatch: DataFrame,
//       windowTime: String
//   ): DataFrame = {

//     //    payload-schema
//     //    |-- ts: timestamp (nullable = true)
//     //    |-- dt: date (nullable = true)
//     //    |-- org_id: integer (nullable = true)
//     //    |-- venue_id: integer (nullable = true)
//     //    |-- device_serial: string (nullable = true)
//     //    |-- infra_id: integer (nullable = true)
//     //    |-- infra_category: byte (nullable = true)
//     //    |-- num_rx_packets: long (nullable = false)
//     //    |-- num_rx_bytes: long (nullable = false)
//     //    |-- num_rx_errors: long (nullable = false)
//     //    |-- num_tx_packets: long (nullable = false)
//     //    |-- num_tx_bytes: long (nullable = false)
//     //    |-- num_tx_errors: long (nullable = false)

//     log.logDebug("Aggregating infrastructure link state")
//     val agg30mLinkStateDF = rawBatch
//       .groupBy(
//         window(col("ts"), windowTime),
//         col("org_id"),
//         col("venue_id"),
//         col("device_serial")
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

//   def aggregateInfraRadios(
//       rawBatch: DataFrame,
//       windowTime: String
//   ): DataFrame = {

//     //    payload-schema
//     //    |-- ts: timestamp (nullable = true)
//     //    |-- dt: date (nullable = true)
//     //    |-- org_id: integer (nullable = true)
//     //    |-- venue_id: integer (nullable = true)
//     //    |-- device_serial: string (nullable = true)
//     //    |-- band: string (nullable = true)
//     //    |-- infra_id: integer (nullable = true)
//     //    |-- infra_category: byte (nullable = true)
//     //    |-- channel: integer (nullable = true)
//     //    |-- channel_width: integer (nullable = true)
//     //    |-- tx_power: short (nullable = true)
//     //    |-- temperature: short (nullable = true)

//     log.logDebug("Aggregating infrastructure radios")
//     val agg30mRadiosStatsDF = rawBatch
//       .groupBy(
//         window(col("ts"), windowTime),
//         col("org_id"),
//         col("venue_id"),
//         col("device_serial"),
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

//   def aggregateInfraInterfaces(
//       rawBatch: DataFrame,
//       windowTime: String
//   ): DataFrame = {

//     //    payload-schema
//     //    |-- ts: timestamp (nullable = true)
//     //    |-- dt: date (nullable = true)
//     //    |-- org_id: integer (nullable = true)
//     //    |-- venue_id: integer (nullable = true)
//     //    |-- device_serial: string (nullable = true)
//     //    |-- interface_name: string (nullable = true)
//     //    |-- infra_id: integer (nullable = true)
//     //    |-- infra_category: byte (nullable = true)
//     //    |-- num_rx_packets: long (nullable = false)
//     //    |-- num_rx_bytes: long (nullable = false)
//     //    |-- num_tx_packets: long (nullable = false)
//     //    |-- num_tx_bytes: long (nullable = false)

//     log.logDebug("Aggregating infrastructure interfaces")
//     val agg30mInterfacesStatsDF = rawBatch
//       .groupBy(
//         window(col("ts"), windowTime),
//         col("org_id"),
//         col("venue_id"),
//         col("device_serial"),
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

//   def aggregateInfraNetworks(
//       rawBatch: DataFrame,
//       windowTime: String
//   ): DataFrame = {

//     //    payload-schema
//     //    |-- ts: timestamp (nullable = true)
//     //    |-- dt: date (nullable = true)
//     //    |-- org_id: integer (nullable = true)
//     //    |-- venue_id: integer (nullable = true)
//     //    |-- device_serial: string (nullable = true)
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

//     log.logDebug("Aggregating infrastructure networks")
//     val agg30mSSIDsStatsDF = rawBatch
//       .groupBy(
//         window(col("ts"), windowTime),
//         col("org_id"),
//         col("venue_id"),
//         col("device_serial"),
//         col("network_id").alias("network_id"),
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
//           .alias("num_tx_errors")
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

//   def aggregateInfraUserdevices(
//       rawBatch: DataFrame,
//       windowTime: String
//   ): DataFrame = {

//     //    payload-schema
//     //    |-- ts: timestamp (nullable = true)
//     //    |-- dt: date (nullable = true)
//     //    |-- connection_type: string (nullable = false)
//     //    |-- org_id: integer (nullable = true)
//     //    |-- venue_id: integer (nullable = true)
//     //    |-- device_serial: string (nullable = true)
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

//     log.logDebug("Aggregating infrastructure userdevices")
//     val windowSpec = Window.partitionBy("mac").orderBy("connected")

//     val agg30mWirelessUEStatsDF = rawBatch
//       .filter(col("connection_type") === ("wireless"))
//       .groupBy(
//         window(col("ts"), windowTime),
//         col("org_id"),
//         col("venue_id"),
//         col("device_serial"),
//         col("network_id"),
//         col("band"),
//         col("mac")
//       )
//       .agg(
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
//         sum(col("tx_bytes"))
//           .alias("tx_bytes"),
//         sum(col("rx_bytes"))
//           .alias("rx_bytes"),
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

//     val agg30mWiredUEStatsDF = rawBatch
//       .filter(col("connection_type") === ("wired"))
//       .groupBy(
//         window(col("ts"), windowTime),
//         col("org_id"),
//         col("venue_id"),
//         col("device_serial"),
//         col("mac")
//       )
//       .agg(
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

//     val aggUEStatsDF = agg30mWirelessUEStatsDF.unionByName(agg30mWiredUEStatsDF)
//     aggUEStatsDF
//   }

//   def aggregateInfraStatus(rawBatch: DataFrame): DataFrame = {
//     val windowSpec = Window.partitionBy("device_serial").orderBy("ts")
//     val connectionStructuredDF =
//       rawBatch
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

// }
