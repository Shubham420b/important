// package shasta.telemetry.datapipeline
// package core.services.aggregations

// import utils.logging.PipelineLogger

// import org.apache.spark.sql.DataFrame
// import org.apache.spark.sql.expressions.Window
// import org.apache.spark.sql.functions.{
//   avg,
//   col,
//   hour,
//   lag,
//   last,
//   lit,
//   max,
//   min,
//   round,
//   row_number,
//   sum,
//   to_date,
//   window
// }
// import org.apache.spark.sql.types.{ByteType, LongType, ShortType}

// object transformationsBatch15Minute {
//   private val log = PipelineLogger("transformationsBatch15Minute")

//   def aggregateInfraStatistics15Minutes(
//       rawBatch: DataFrame,
//       windowTime: String
//   ): DataFrame = {

//     //    payload-schema
//     //    |-- ts: timestamp (nullable = true)
//     //    |-- dt: date (nullable = true)
//     //    |-- hr: byte (nullable = true)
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

//     log.logDebug("Aggregating infrastructure statistics (15min)")
//     val agg15mUnitStatsDF = rawBatch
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
//           .alias("uptime"),
//         round(avg(col("cpu_load")), 6)
//           .alias("cpu_load"),
//         round(avg(col("load_1m")), 6)
//           .alias("load_1m"),
//         round(avg(col("load_5m")), 6)
//           .alias("load_5m"),
//         round(avg(col("load_15m")), 6)
//           .alias("load_15m"),
//         avg(col("total_memory"))
//           .cast(LongType)
//           .alias("total_memory"),
//         avg(col("buffered_memory"))
//           .cast(LongType)
//           .alias("buffered_memory"),
//         avg(col("cached_memory"))
//           .cast(LongType)
//           .alias("cached_memory"),
//         avg(col("free_memory"))
//           .cast(LongType)
//           .alias("free_memory"),
//         round(avg(col("temperature")), 4)
//           .alias("temperature")
//       )
//       .na
//       .fill(
//         0,
//         Seq(
//           "cpu_load",
//           "load_1m",
//           "load_5m",
//           "load_15m",
//           "total_memory",
//           "buffered_memory",
//           "cached_memory",
//           "free_memory",
//           "temperature"
//         )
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
//     agg15mUnitStatsDF
//   }

//   def aggregateInfraTraffic15Minutes(
//       rawBatch: DataFrame,
//       windowTime: String
//   ): DataFrame = {

//     //    payload-schema
//     //    |-- ts: timestamp (nullable = true)
//     //    |-- dt: date (nullable = true)
//     //    |-- hr: byte (nullable = true)
//     //    |-- org_id: integer (nullable = true)
//     //    |-- venue_id: integer (nullable = true)
//     //    |-- device_serial: string (nullable = true)
//     //    |-- infra_id: integer (nullable = true)
//     //    |-- infra_category: byte (nullable = true)
//     //    |-- num_rx_packets: long (nullable = true)
//     //    |-- num_rx_bytes: long (nullable = true)
//     //    |-- num_rx_errors: long (nullable = true)
//     //    |-- num_tx_packets: long (nullable = true)
//     //    |-- num_tx_bytes: long (nullable = true)
//     //    |-- num_tx_errors: long (nullable = true)

//     log.logDebug("Aggregating infrastructure link state (15min)")
//     val agg15mLinkStateDF = rawBatch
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
//         hour(col("ts"))
//           .cast(ByteType)
//           .alias("hr"),
//         col("*")
//       )
//       .drop(
//         col("window")
//       )
//     agg15mLinkStateDF
//   }

//   def aggregateInfraRadios15Minutes(
//       rawBatch: DataFrame,
//       windowTime: String
//   ): DataFrame = {

//     //    payload-schema
//     //    |-- ts: timestamp (nullable = true)
//     //    |-- dt: date (nullable = true)
//     //    |-- hr: byte (nullable = true)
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

//     log.logDebug("Aggregating infrastructure radios (15min)")
//     val agg15mRadiosStatsDF = rawBatch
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
//           .cast(ByteType)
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
//         hour(col("ts"))
//           .cast(ByteType)
//           .alias("hr"),
//         col("*")
//       )
//       .drop(
//         col("window"),
//         col("exploded_radios")
//       )
//     agg15mRadiosStatsDF
//   }

//   def aggregateInfraInterfaces15Minutes(
//       rawBatch: DataFrame,
//       windowTime: String
//   ): DataFrame = {

//     //    payload-schema
//     //    |-- ts: timestamp (nullable = true)
//     //    |-- dt: date (nullable = true)
//     //    |-- hr: byte (nullable = true)
//     //    |-- org_id: integer (nullable = true)
//     //    |-- venue_id: integer (nullable = true)
//     //    |-- device_serial: string (nullable = true)
//     //    |-- interface_name: string (nullable = true)
//     //    |-- infra_id: integer (nullable = true)
//     //    |-- infra_category: byte (nullable = true)
//     //    |-- num_rx_packets: long (nullable = true)
//     //    |-- num_rx_bytes: long (nullable = true)
//     //    |-- num_tx_packets: long (nullable = true)
//     //    |-- num_tx_bytes: long (nullable = true)

//     log.logDebug("Aggregating infrastructure interfaces (15min)")
//     val agg15mInterfacesStatsDF = rawBatch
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
//           .cast(ByteType)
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
//         hour(col("ts"))
//           .cast(ByteType)
//           .alias("hr"),
//         col("*")
//       )
//       .drop(
//         col("window"),
//         col("exploded_interfaces")
//       )
//     agg15mInterfacesStatsDF
//   }

//   def aggregateInfraNetworks15Minutes(
//       rawBatch: DataFrame,
//       windowTime: String
//   ): DataFrame = {

//     //    payload-schema
//     //    |-- ts: timestamp (nullable = true)
//     //    |-- dt: date (nullable = true)
//     //    |-- hr: byte (nullable = true)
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

//     log.logDebug("Aggregating infrastructure networks (15min)")
//     val agg15mSSIDsStatsDF = rawBatch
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
//         hour(col("ts"))
//           .cast(ByteType)
//           .alias("hr"),
//         col("*")
//       )
//       .drop(
//         col("window"),
//         col("exploded_interfaces"),
//         col("exploded_ssid")
//       )
//     agg15mSSIDsStatsDF
//   }

//   def aggregateInfraUserdevices15Minutes(
//       rawBatch: DataFrame,
//       windowTime: String
//   ): DataFrame = {

//     //    payload-schema
//     //    |-- ts: timestamp (nullable = true)
//     //    |-- dt: date (nullable = true)
//     //    |-- hr: byte (nullable = true)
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

//     log.logDebug("Aggregating infrastructure userdevices (15min)")
//     val windowSpec = Window.partitionBy("mac").orderBy("connected")

//     val agg15mWirelessUEStatsDF = rawBatch
//       .filter(col("connection_type") === "wireless")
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
//           .cast(ByteType)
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
//         avg(col("rssi_avg"))
//           .alias("rssi_avg"),
//         min(col("ack_rssi_min"))
//           .alias("ack_rssi_min"),
//         max(col("ack_rssi_max"))
//           .alias("ack_rssi_max"),
//         avg(col("ack_rssi_avg"))
//           .alias("ack_rssi_avg"),
//         min(col("tx_phyrate_min"))
//           .alias("tx_phyrate_min"),
//         max(col("tx_phyrate_max"))
//           .alias("tx_phyrate_max"),
//         avg(col("tx_phyrate_avg"))
//           .alias("tx_phyrate_avg"),
//         min(col("rx_phyrate_min"))
//           .alias("rx_phyrate_min"),
//         max(col("rx_phyrate_max"))
//           .alias("rx_phyrate_max"),
//         avg(col("rx_phyrate_avg"))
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
//         hour(col("ts"))
//           .cast(ByteType)
//           .alias("hr"),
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

//     val agg15mWiredUEStatsDF = rawBatch
//       .filter(col("connection_type") === "wired")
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
//           .cast(ByteType)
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
//         hour(col("ts"))
//           .cast(ByteType)
//           .alias("hr"),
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

//     val aggUEStatsDF = agg15mWirelessUEStatsDF.unionByName(agg15mWiredUEStatsDF)
//     aggUEStatsDF
//   }

//   def aggregateInfraStatus15Minutes(rawBatch: DataFrame): DataFrame = {

//     //    payload-schema
//     //    |-- ts: timestamp (nullable = true)
//     //    |-- dt: date (nullable = true)
//     //    |-- hr: byte (nullable = true)
//     //    |-- org_id: integer (nullable = true)
//     //    |-- venue_id: integer (nullable = true)
//     //    |-- infra_id: integer (nullable = true)
//     //    |-- infra_category: byte (nullable = true)
//     //    |-- device_serial: string (nullable = true)
//     //    |-- device_status: string (nullable = true)

//     log.logDebug("Aggregating infrastructure connection status (15min)")
//     val windowSpec = Window.partitionBy("device_serial").orderBy("ts")
//     val connectionStructuredDF =
//       rawBatch
//         .withColumn(
//           "prev_status",
//           lag("device_status", 1).over(windowSpec)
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
//         .select(
//           col("org_id"),
//           col("venue_id"),
//           col("infra_id"),
//           col("infra_category"),
//           col("device_serial"),
//           col("device_status"),
//           col("ts").alias("ts"),
//           col("dt")
//         )
//         .withColumn(
//           "hr",
//           hour(col("ts")).cast(ByteType)
//         )
//     connectionStructuredDF
//   }

// }
