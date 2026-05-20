package shasta.telemetry.datapipeline
package sparkJobs.batch.batchTransformations

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.expressions.WindowTime
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions.{array_distinct, avg, coalesce, col, collect_list, collect_set, count, countDistinct, flatten, lag, last, lead, lit, max, min, round, row_number, sum, to_date, unix_timestamp, when, window}
import org.apache.spark.sql.types.{ByteType, DoubleType, LongType, ShortType, TimestampType}
import shasta.telemetry.datapipeline.configManager.TimeBoundaries

object transformationsBatch30Minute {
  def getInfraUserdevice(DF: DataFrame): DataFrame = {
    val userdeviceDF = DF
      .groupBy(
        col("ts"),
        col("org_id"),
        col("venue_id"),
        col("infra_id"),
        col("infra_category"),
        col("device_serial")
      )
      .agg(
        countDistinct(
          when(col("connection_type") === "wireless", col("mac"))
        ).alias("num_wireless_connected_clients"),
        countDistinct(
          when(col("connection_type") === "wired", col("mac"))
        ).alias("num_wired_connected_clients"),
        collect_set(
          when(col("connection_type") === "wireless", col("mac"))
        ).alias("wireless_client_list"),
        collect_set(
          when(col("connection_type") === "wired", col("mac"))
        ).alias("wired_client_list")
      )
    userdeviceDF
  }

  def getInfraTraffic(accesspointsDF: DataFrame, switchesDF: DataFrame): DataFrame = {
    val accesspointsTrafficDF = accesspointsDF
      .groupBy(
        col("ts"),
        col("org_id"),
        col("venue_id"),
        col("infra_id"),
        col("device_serial")
      )
      .agg(
        round(sum(col("num_tx_bytes")).cast(DoubleType) / (1000 * 1000), 6).alias("avg_tx_bytes"),
        round(sum(col("num_rx_bytes")).cast(DoubleType) / (1000 * 1000), 6).alias("avg_rx_bytes"),
        round(sum(col("min_rx_bytes")).cast(DoubleType) / (1000 * 1000), 6).alias("min_rx_bytes"),
        round(sum(col("max_rx_bytes")).cast(DoubleType) / (1000 * 1000), 6).alias("max_rx_bytes"),
        round(sum(col("min_tx_bytes")).cast(DoubleType) / (1000 * 1000), 6).alias("min_tx_bytes"),
        round(sum(col("max_tx_bytes")).cast(DoubleType) / (1000 * 1000), 6).alias("max_tx_bytes")
      )
      .withColumn(
        "traffic_type",
        lit("up")
      )

    val switchesTrafficDF = switchesDF
      .groupBy(
        col("ts"),
        col("org_id"),
        col("venue_id"),
        col("infra_id"),
        col("device_serial")
      )
      .agg(
        round(sum(col("num_delta_tx_bytes")).cast(DoubleType) / (1000 * 1000), 6).alias("avg_tx_bytes"),
        round(sum(col("num_delta_rx_bytes")).cast(DoubleType) / (1000 * 1000), 6).alias("avg_rx_bytes"),
        round(sum(col("min_delta_rx_bytes")).cast(DoubleType) / (1000 * 1000), 6).alias("min_rx_bytes"),
        round(sum(col("max_delta_rx_bytes")).cast(DoubleType) / (1000 * 1000), 6).alias("max_rx_bytes"),
        round(sum(col("min_delta_tx_bytes")).cast(DoubleType) / (1000 * 1000), 6).alias("min_tx_bytes"),
        round(sum(col("max_delta_tx_bytes")).cast(DoubleType) / (1000 * 1000), 6).alias("max_tx_bytes")
      )
      .withColumn(
        "traffic_type",
        lit("eth")
      )

    val trafficDF = accesspointsTrafficDF.unionByName(switchesTrafficDF)
    trafficDF
  }

  def getInfraStatus(DF: DataFrame): DataFrame = {
    val statusDF = DF
      .orderBy(
        col("ts").asc
      )
      .groupBy(
        col("infra_id"),
        col("device_serial")
      )
      .agg(
        last(col("device_status")).alias("last_state"),
        sum(col("status_change")).alias("num_connects")
      )
      .withColumn(
        "is_connected",
        when(col("last_state") === "connected", "true").otherwise(lit("false"))
      )
    statusDF
  }

  //  def getInfraConnectionTime(DF: DataFrame, timeBoundaries: TimeBoundaries, disconnectedInfraDF: DataFrame): DataFrame = {
  //
  //    val windowSpec = Window.partitionBy("device_serial").orderBy("ts")
  //
  //    val upperBoundTimestamp = unix_timestamp(lit(timeBoundaries.upperBoundString).cast(TimestampType))
  //    val lowerBoundTimestamp = unix_timestamp(lit(timeBoundaries.lowerBoundString).cast(TimestampType))
  //
  //    val transformedDF = DF
  //      .withColumn(
  //        "next_status",
  //        lead(col("device_status"), 1).over(windowSpec)
  //      )
  //      .withColumn(
  //        "next_ts",
  //        coalesce(lead(col("ts"), 1).over(windowSpec), lit(timeBoundaries.upperBoundString).cast(TimestampType))
  //      )
  //      .withColumn(
  //        "diff",
  //        (unix_timestamp(col("next_ts")) - unix_timestamp(col("ts"))).cast("int")
  //      )
  //      .withColumn(
  //        "prev_ts",
  //        coalesce(lag(col("ts"), 1).over(windowSpec), lit(timeBoundaries.lowerBoundString).cast(TimestampType))
  //      )
  //      .withColumn(
  //        "prev_ts_diff",
  //        (unix_timestamp(col("ts")) - unix_timestamp(col("prev_ts"))).cast("int")
  //      )
  //      .withColumn(
  //        "value_to_be_sub",
  //        when(
  //          col("device_status") === "connected" && col("prev_status").isNull && col("created_at") > lit(timeBoundaries.lowerBoundString).cast(TimestampType),
  //          unix_timestamp(col("created_at")) - lowerBoundTimestamp
  //        ).otherwise(0)
  //      )
  //      .withColumn(
  //        "sub_disconnected",
  //        when(
  //          col("device_status") === "connected" && col("prev_status").isNull && col("created_at") < lit(timeBoundaries.lowerBoundString).cast(TimestampType)
  //          && col("device_connection_status") === "disconnected",
  //          col("prev_ts_diff")
  //        ).otherwise(0)
  //      )
  //      .withColumn(
  //        "consider",
  //        when(
  //          (col("device_status") === "disconnected" && (col("next_status") === "connected" || col("next_status").isNull)),
  //          1
  //        ).otherwise(
  //          when(
  //            col("device_status") === "connected" && col("prev_status").isNull,
  //            2
  //          ).otherwise(
  //            0
  //          )
  //        )
  //      )
  //      .withColumn(
  //        "value_to_be_sub_from_connected",
  //        when(
  //          col("consider") === 1,
  //          col("diff")
  //        ).otherwise(
  //          col("value_to_be_sub") + col("sub_disconnected")
  //        )
  //      )
  //      .where(col("consider") =!= 0)
  //      .groupBy("org_id", "venue_id", "device_serial")
  //      .agg(
  //        (lit(1800) - sum(col("value_to_be_sub_from_connected"))).alias("connected_time"),
  //        (lit(1800) - sum(col("value_to_be_sub"))).alias("total_time")
  //      )
  //
  //    val disconnectedDF = disconnectedInfraDF
  //      .withColumn(
  //        "total_time",
  //        when(col("created_at") > lit(timeBoundaries.lowerBoundString).cast(TimestampType),
  //          upperBoundTimestamp - unix_timestamp(col("created_at"))
  //        ).otherwise(1800)
  //      )
  //      .withColumn("connected_time", lit(0))
  //      .select("org_id", "venue_id", "device_serial", "connected_time", "total_time")
  //
  //    val combinedDF = transformedDF.union(disconnectedDF)
  //
  //    combinedDF
  //  }

  def getInfraConnectionTime(historyDF: DataFrame, timeBoundaries: TimeBoundaries, missedDF: DataFrame): DataFrame = {

    // history -> "timestamp"	"org_id"	"venue_id"	"device_serial"	"device_status" "first_connected_at"
    // missed -> "org_id" "venue_id" "infra_id"	"device_serial"	"first_connected_at"	"last_disconnected_at"	"last_connected_at"

    val windowSpec = Window.partitionBy("device_serial", "venue_id", "org_id").orderBy("timestamp")

    val upperBoundTs = lit(timeBoundaries.upperBoundString).cast(TimestampType)
    val lowerBoundTs = lit(timeBoundaries.lowerBoundString).cast(TimestampType)

    var historyConnectionTimeDF = historyDF
      .withColumn(
        "prev_status",
        lag(col("device_status"), 1).over(windowSpec)
      )
      .withColumn(
        "next_status",
        lead(col("device_status"), 1).over(windowSpec)
      )
      .withColumn(
        "prev_ts",
        coalesce(lag(col("timestamp"), 1).over(windowSpec), lowerBoundTs)
      )
      .withColumn(
        "next_ts",
        coalesce(lead(col("timestamp"), 1).over(windowSpec), upperBoundTs)
      )
      .withColumn(
        "connected_seconds",
        when(
          col("device_status") === "connected" && col("next_status").isNull, unix_timestamp(col("next_ts")) - unix_timestamp(col("timestamp"))
        ).when(
          col("device_status") === "disconnected", unix_timestamp(col("timestamp")) - unix_timestamp(col("prev_ts"))
        ).otherwise(0)
      )
      .withColumn(
        "sub_from_total_time",
        when(
          col("device_status") === "connected" && col("prev_status").isNull && col("first_connected_at").between(lowerBoundTs, upperBoundTs), unix_timestamp(col("timestamp")) - unix_timestamp(lowerBoundTs)
        ).otherwise(0)
      )
      .groupBy("org_id", "venue_id", "device_serial")
      .agg(
        sum("connected_seconds").as("connected_time"),
        (lit(1800) - sum("sub_from_total_time")).as("total_time")
      )

    var missedHistoryConnectionTimeDF = missedDF
      .where(col("first_connected_at") < lowerBoundTs)
      .withColumn(
        "connected_time",
        when(
          col("last_disconnected_at") < lowerBoundTs && col("last_connected_at") >= upperBoundTs, lit(1800)
        ).when(
          col("last_disconnected_at") < lowerBoundTs && (col("last_connected_at") < lowerBoundTs || col("last_connected_at").isNull), lit(0)
        ).otherwise(0)
      )
      .withColumn(
        "total_time",
        lit(1800)
      )
      .select("org_id", "venue_id", "device_serial", "connected_time", "total_time")

    var result = historyConnectionTimeDF.union(missedHistoryConnectionTimeDF)

    result
  }

  def getInfraRadios(DF: DataFrame): DataFrame = {
    val radiosDF = DF
      .groupBy(
        col("infra_id"),
        col("device_serial")
      )
      .agg(
        countDistinct(col("band")).alias("num_radios")
      )
    radiosDF
  }

  def getInfraInterfaces(DF: DataFrame): DataFrame = {
    val interfacesDF = DF.
      groupBy(
        col("infra_id"),
        col("device_serial")
      )
      .agg(
        countDistinct(col("interface_name")).alias("num_interfaces")
      )
    interfacesDF
  }

  def getInfraRadioSurvey(DF: DataFrame): DataFrame = {
    val radioSurveyDF = DF
      .groupBy(
        col("ts"),
        col("org_id"),
        col("venue_id"),
        col("device_serial"),
        col("band")
      )
      .agg(
        last(col("infra_id"))
          .alias("infra_id"),
        last(col("infra_category"))
          .alias("infra_category"),
        sum(col("active_ms"))
          .alias("active_ms"),
        sum(col("busy_ms"))
          .alias("busy_ms"),
        sum(col("busy_rx_ms"))
          .alias("busy_rx_ms"),
        sum(col("busy_tx_ms"))
          .alias("busy_tx_ms"),
        array_distinct(flatten(collect_list(col("channels"))))
          .alias("channels"),
        round(avg(col("busy_pct")), 6)
          .alias("busy_pct"),
        sum(col("busy_self_ms"))
          .alias("busy_self_ms"),
        round(avg(col("busy_transmit_pct")), 6)
          .alias("busy_transmit_pct"),
        sum(col("noise_floor"))
          .alias("noise_floor"),
        round(avg(col("rrm_airtime_pct")), 6)
          .alias("rrm_airtime_pct"),
        last(col("last_on_chan_secs_ago"))
          .alias("last_on_chan_secs_ago")
      )

    radioSurveyDF
  }

  def getInfraNetworks(DF: DataFrame): DataFrame = {
    val networksDF = DF
      .groupBy(
        col("infra_id"),
        col("device_serial"),
      )
      .agg(
        count(col("*")).alias("num_ssids")
      )
    networksDF
  }

  def getVenueTraffic(DF: DataFrame): DataFrame = {
    val trafficDF = DF
      .groupBy(
        col("ts"),
        col("venue_id")
      )
      .agg(
        round(sum(col("avg_tx_bytes")), 4).alias("avg_tx_bytes"),
        round(sum(col("avg_rx_bytes")), 4).alias("avg_rx_bytes"),
        round(sum(col("min_rx_bytes")), 4).alias("min_rx_bytes"),
        round(sum(col("max_rx_bytes")), 4).alias("max_rx_bytes"),
        round(sum(col("min_tx_bytes")), 4).alias("min_tx_bytes"),
        round(sum(col("max_tx_bytes")), 4).alias("max_tx_bytes")
      )
      .withColumn(
        "traffic_type",
        lit("up")
      )
    trafficDF
  }

  def getVenueInfrastructure(DF: DataFrame): DataFrame = {
    val venueInfraDF = DF
      .filter(
        col("venue_id").isNotNull
      )
      .groupBy(
        col("venue_id")
      )
      .agg(
        countDistinct(
          when(col("infra_category") === 1 && col("device_status") === "connected", col("device_serial"))
        ).alias("num_access_points_online"),
        countDistinct(
          when(col("infra_category") === 2 && col("device_status") === "connected", col("device_serial"))
        ).alias("num_switches_online"),
        collect_set(
          when(col("device_status") === "connected", col("device_serial"))
        ).alias("infra_list")
      )
    venueInfraDF
  }

  def getVenueUserdevice(DF: DataFrame): DataFrame = {
    val userdeviceDF = DF
      .groupBy(
        col("ts"),
        col("venue_id")
      )
      .agg(
        countDistinct(
          when(col("connection_type") === "wireless", col("mac"))
        ).alias("num_wireless_connected_clients"),
        countDistinct(
          when(col("connection_type") === "wired", col("mac"))
        ).alias("num_wired_connected_clients"),
        collect_set(
          when(col("connection_type") === "wireless", col("mac"))
        ).alias("wireless_client_list"),
        collect_set(
          when(col("connection_type") === "wired", col("mac"))
        ).alias("wired_client_list")
      )
    userdeviceDF
  }

  def getVenueInfraReboot(DF: DataFrame): DataFrame = {
    val rebootDF = DF
      .groupBy(
        col("ts"),
        col("venue_id")
      )
      .agg(
        sum(col("total_reboots")).alias("total_reboots"),
        sum(col("factory_reboots")).alias("factory_reboots"),
        sum(col("admin_reboots")).alias("admin_reboots"),
        sum(col("upgrade_reboots")).alias("upgrade_reboots"),
        sum(col("transfer_reboots")).alias("transfer_reboots"),
        sum(col("certupdate_reboots")).alias("certupdate_reboots"),
        sum(col("fixedconfig_reboots")).alias("fixedconfig_reboots"),
        sum(col("bdfupdated_reboots")).alias("bdfupdated_reboots"),
        sum(col("shasta_wd_reboots")).alias("shasta_wd_reboots"),
        sum(col("upgradefailed_reboots")).alias("upgradefailed_reboots"),
        sum(col("crashlog_reboots")).alias("crashlog_reboots"),
        sum(col("coldboot_reboots")).alias("coldboot_reboots")
      )
    rebootDF
  }

  def getOrgTraffic(DF: DataFrame): DataFrame = {
    val trafficDF = DF
      .groupBy(
        col("ts"),
        col("org_id")
      )
      .agg(
        round(sum(col("avg_tx_bytes")), 4).alias("avg_tx_bytes"),
        round(sum(col("avg_rx_bytes")), 4).alias("avg_rx_bytes"),
        round(sum(col("min_rx_bytes")), 4).alias("min_rx_bytes"),
        round(sum(col("max_rx_bytes")), 4).alias("max_rx_bytes"),
        round(sum(col("min_tx_bytes")), 4).alias("min_tx_bytes"),
        round(sum(col("max_tx_bytes")), 4).alias("max_tx_bytes")
      )
      .withColumn(
        "traffic_type",
        lit("up")
      )
    trafficDF
  }

  def getOrgUserdevice(DF: DataFrame): DataFrame = {
    val userdeviceDF = DF
      .groupBy(
        col("ts"),
        col("org_id"),
      )
      .agg(
        countDistinct(
          when(col("connection_type") === "wireless", col("mac"))
        ).alias("num_wireless_connected_clients"),
        countDistinct(
          when(col("connection_type") === "wired", col("mac"))
        ).alias("num_wired_connected_clients"),
        collect_set(
          when(col("connection_type") === "wireless", col("mac"))
        ).alias("wireless_client_list"),
        collect_set(
          when(col("connection_type") === "wired", col("mac"))
        ).alias("wired_client_list")
      )
    userdeviceDF
  }

  def getOrgInfrastructure(DF: DataFrame): DataFrame = {
    val orgInfraDF = DF
      .filter(
        col("org_id").isNotNull
      )
      .groupBy(
        window(col("ts"), "30 minute"),
        col("org_id")
      )
      .agg(
        countDistinct(
          when(col("infra_category") === 1 && col("device_status") === "connected", col("device_serial"))
        ).alias("num_access_points_online"),
        countDistinct(
          when(col("infra_category") === 2 && col("device_status") === "connected", col("device_serial"))
        ).alias("num_switches_online"),
        collect_set(
          when(col("device_status") === "connected", col("device_serial"))
        ).alias("infra_list")
      )
      .select(
        col("window.start")
          .alias("ts"),
        col("*")
      )
      .drop(
        col("window"),
      )

    orgInfraDF
  }

  def getOrgAlarms(DF: DataFrame): DataFrame = {
    val orgAlarmsDF = DF
      .dropDuplicates(
        "org_id",
        "venue_id"
      )
    orgAlarmsDF
  }


//  def getOrgAlarms(DF: DataFrame): DataFrame = {
//    val orgAlarmsDF = DF
//      .groupBy(
//        col("ts"),
//        col("org_id")
//      )
//      .agg(
//        countDistinct(
//          col("venue_id")
//        ).alias("num_venues_with_alert"),
//        collect_set(
//          col("venue_id")
//        ).alias("venue_list"),
//        countDistinct(
//          col("alert_id")
//        ).alias("num_active_alarms")
//      )
//    orgAlarmsDF
//  }

  def getVenueAlarms(DF: DataFrame): DataFrame = {
    val venueAlarmsDF = DF
      .groupBy(
        col("ts"),
        col("venue_id")
      )
      .agg(
        countDistinct(
          col("alert_id")
        ).alias("num_active_alarms")
      )
    venueAlarmsDF
  }


  def getUserdeviceTraffic(DF: DataFrame): DataFrame = {
    val userdeviceDF = DF
      .filter(
        col("connection_type") === "wireless"
      )
      .groupBy(
        col("ts"),
        col("org_id"),
        col("mac")
      )
      .agg(
        last(col("network_id")).alias("network_id"),
        last(col("ssid")).alias("ssid"),
        round(avg(col("rssi_avg")), 4).alias("rssi_avg"),
        round(avg(col("tx_phyrate_avg")), 4).cast(DoubleType).alias("tx_phyrate_avg"),
        round(avg(col("rx_phyrate_avg")), 4).cast(DoubleType).alias("rx_phyrate_avg"),
        round(sum(col("tx_bytes")).cast(DoubleType) / (1000 * 1000), 6).alias("avg_delta_tx"),
        round(sum(col("rx_bytes")).cast(DoubleType) / (1000 * 1000), 6).alias("avg_delta_rx"),
        round(min(col("min_rx_bytes")).cast(DoubleType) / (1000 * 1000), 6).alias("min_rx_bytes"),
        round(max(col("max_rx_bytes")).cast(DoubleType) / (1000 * 1000), 6).alias("max_rx_bytes"),
        round(min(col("min_tx_bytes")).cast(DoubleType) / (1000 * 1000), 6).alias("min_tx_bytes"),
        round(max(col("max_tx_bytes")).cast(DoubleType) / (1000 * 1000), 6).alias("max_tx_bytes"),
        min(col("rssi_min")).alias("min_rssi"),
        max(col("rssi_max")).alias("max_rssi"),
        min(col("tx_phyrate_min")).alias("min_tx_phyrate"),
        max(col("tx_phyrate_max")).alias("max_tx_phyrate"),
        min(col("rx_phyrate_min")).alias("min_rx_phyrate"),
        max(col("rx_phyrate_max")).alias("max_rx_phyrate")
      )
    userdeviceDF
  }

  def getNetworkTraffic(DF: DataFrame): DataFrame = {
    DF.printSchema()
    DF.show(100, truncate = false)
    val trafficDF = DF
      .groupBy(
        col("ts"),
        col("org_id"),
        col("venue_id"),
        col("network_id")
      )
      .agg(
        last(col("ssid")).alias("ssid"),
        round(sum(col("num_tx_bytes")).cast(DoubleType) / (1000 * 1000), 6).alias("avg_delta_tx"),
        round(sum(col("num_rx_bytes")).cast(DoubleType) / (1000 * 1000), 6).alias("avg_delta_rx"),
        round(min(col("min_rx_bytes")).cast(DoubleType) / (1000 * 1000), 6).alias("min_rx_bytes"),
        round(max(col("max_rx_bytes")).cast(DoubleType) / (1000 * 1000), 6).alias("max_rx_bytes"),
        round(min(col("min_tx_bytes")).cast(DoubleType) / (1000 * 1000), 6).alias("min_tx_bytes"),
        round(max(col("max_tx_bytes")).cast(DoubleType) / (1000 * 1000), 6).alias("max_tx_bytes")

      )
    trafficDF
  }

  def getNetworkUserdevice(DF: DataFrame): DataFrame = {
    val userdeviceDF = DF
      .filter(
        col("connection_type") === "wireless"
      )
      .groupBy(
        col("infra_id"),
        col("device_serial"),
        col("network_id"),
        col("band")
      )
      .agg(
        countDistinct(col("mac")).alias("num_connected_clients")
      )
    userdeviceDF
  }


  def getBandNetwork(DF: DataFrame): DataFrame = {
    val networkDF = DF
      .groupBy(
        col("infra_id"),
        col("device_serial"),
        col("band")
      )
      .agg(
        count("*").alias("num_ssids")
      )
    networkDF
  }

  def getBandUserdevice(DF: DataFrame): DataFrame = {
    val userdeviceDF = DF
      .filter(
        col("connection_type") === "wireless"
      )
      .groupBy(
        col("infra_id"),
        col("device_serial"),
        col("band")
      )
      .agg(
        countDistinct(col("mac")).alias("num_connected_clients")
      )
    userdeviceDF
  }



  def aggregateInfraStatistics30Minutes(rawBatch: DataFrame, windowTime: String): DataFrame = {

    //    payload-schema
    //    |-- ts: timestamp (nullable = true)
    //    |-- dt: date (nullable = true)
    //    |-- org_id: integer (nullable = true)
    //    |-- venue_id: integer (nullable = true)
    //    |-- device_serial: string (nullable = true)
    //    |-- infra_id: integer (nullable = true)
    //    |-- infra_category: byte (nullable = true)
    //    |-- boot_time: integer (nullable = true)
    //    |-- uptime: long (nullable = true)
    //    |-- cpu_load: double (nullable = false)
    //    |-- load_1m: double (nullable = false)
    //    |-- load_5m: double (nullable = false)
    //    |-- load_15m: double (nullable = false)
    //    |-- total_memory: long (nullable = false)
    //    |-- buffered_memory: long (nullable = false)
    //    |-- cached_memory: long (nullable = false)
    //    |-- free_memory: long (nullable = false)
    //    |-- temperature: double (nullable = false)

    println("Dataframe aggregation | stats -> infrastructure unit")
    val agg30mUnitStatsDF = rawBatch
      .withColumnRenamed(
        "mac_address",
        "device_serial"
      )
      .orderBy(
        col("ts").asc
      )
      .groupBy(
        window(col("ts"), windowTime),
        col("org_id"),
        col("venue_id"),
        col("device_serial")
      )
      .agg(
        last(col("infra_id"))
          .alias("infra_id"),
        last(col("infra_category")).cast(ByteType)
          .alias("infra_category"),
        max(col("boot_time"))
          .alias("boot_time"),
        max(col("uptime"))
          .alias("uptime"),
        round(avg(col("cpu_load")), 4)
          .alias("cpu_load"),
        round(min(col("min_load")), 4)
          .alias("min_load"),
        round(max(col("max_load")), 4)
          .alias("max_load"),
        round(avg(col("load_1m")), 4)
          .alias("load_1m"),
        round(min(col("min_load_1m")), 4)
          .alias("min_load_1m"),
        round(max(col("max_load_1m")), 4)
          .alias("max_load_1m"),
        round(avg(col("load_5m")), 4)
          .alias("load_5m"),
        round(avg(col("load_15m")), 4)
          .alias("load_15m"),
        avg(col("total_memory")).cast(LongType)
          .alias("total_memory"),
        avg(col("buffered_memory")).cast(LongType)
          .alias("buffered_memory"),
        avg(col("cached_memory")).cast(LongType)
          .alias("cached_memory"),
        avg(col("free_memory")).cast(LongType)
          .alias("free_memory"),
        round(avg(col("temperature")), 4)
          .alias("temperature"),
        round(min(col("min_temperature")), 4)
          .alias("min_temperature"),
        round(max(col("max_temperature")), 4)
          .alias("max_temperature")
      )
      .na.fill(
        0,
        Seq(
          "cpu_load",
          "min_load",
          "max_load",
          "load_1m",
          "min_load_1m",
          "max_load_1m",
          "load_5m",
          "load_15m",
          "total_memory",
          "buffered_memory",
          "cached_memory",
          "free_memory",
          "temperature",
          "min_temperature",
          "max_temperature"
        )
      )
      .select(
        col("window.start")
          .alias("ts"),
        to_date(col("ts"))
          .alias("dt"),
        col("*")
      )
      .drop(
        col("window")
      )
    agg30mUnitStatsDF
  }

  def aggregateInfraTraffic30Minutes(rawBatch: DataFrame, windowTime: String): DataFrame = {

    //    payload-schema
    //    |-- ts: timestamp (nullable = true)
    //    |-- dt: date (nullable = true)
    //    |-- org_id: integer (nullable = true)
    //    |-- venue_id: integer (nullable = true)
    //    |-- device_serial: string (nullable = true)
    //    |-- infra_id: integer (nullable = true)
    //    |-- infra_category: byte (nullable = true)
    //    |-- num_rx_packets: long (nullable = false)
    //    |-- num_rx_bytes: long (nullable = false)
    //    |-- num_rx_errors: long (nullable = false)
    //    |-- num_tx_packets: long (nullable = false)
    //    |-- num_tx_bytes: long (nullable = false)
    //    |-- num_tx_errors: long (nullable = false)

    println("Dataframe aggregation | stats -> infrastructure link-state")
    val agg30mLinkStateDF = rawBatch
      .withColumnRenamed(
        "mac_address",
        "device_serial"
      )
      .groupBy(
        window(col("ts"), windowTime),
        col("org_id"),
        col("venue_id"),
        col("device_serial")
      )
      .agg(
        last(col("infra_id"))
          .alias("infra_id"),
        last(col("infra_category"))
          .alias("infra_category"),
        sum(col("num_rx_packets"))
          .alias("num_rx_packets"),
        sum(col("num_rx_bytes"))
          .alias("num_rx_bytes"),
        sum(col("num_rx_errors"))
          .alias("num_rx_errors"),
        sum(col("num_tx_packets"))
          .alias("num_tx_packets"),
        sum(col("num_tx_bytes"))
          .alias("num_tx_bytes"),
        sum(col("num_tx_errors"))
          .alias("num_tx_errors"),
        min(col("min_rx_bytes"))
          .alias("min_rx_bytes"),
        max(col("max_rx_bytes"))
          .alias("max_rx_bytes"),
        min(col("min_tx_bytes"))
          .alias("min_tx_bytes"),
        max(col("max_tx_bytes"))
          .alias("max_tx_bytes")
      )
      .na.fill(
        0,
        Seq(
          "num_rx_packets",
          "num_rx_bytes",
          "num_rx_errors",
          "num_tx_packets",
          "num_tx_bytes",
          "num_tx_errors",
          "min_rx_bytes",
          "max_rx_bytes",
          "min_tx_bytes",
          "max_tx_bytes"
        )
      )
      .select(
        col("window.start")
          .alias("ts"),
        to_date(col("ts"))
          .alias("dt"),
        col("*")
      )
      .drop(
        col("window"),
      )
    agg30mLinkStateDF
  }

  def aggregateInfraRadios30Minutes(rawBatch: DataFrame, windowTime: String): DataFrame = {

    //    payload-schema
    //    |-- ts: timestamp (nullable = true)
    //    |-- dt: date (nullable = true)
    //    |-- org_id: integer (nullable = true)
    //    |-- venue_id: integer (nullable = true)
    //    |-- device_serial: string (nullable = true)
    //    |-- band: string (nullable = true)
    //    |-- infra_id: integer (nullable = true)
    //    |-- infra_category: byte (nullable = true)
    //    |-- channel: integer (nullable = true)
    //    |-- channel_width: integer (nullable = true)
    //    |-- tx_power: short (nullable = true)
    //    |-- temperature: short (nullable = true)

    println("Dataframe aggregation | stats -> infrastructure radios")
    val agg30mRadiosStatsDF = rawBatch
      .withColumnRenamed(
        "mac_address",
        "device_serial"
      )
      .groupBy(
        window(col("ts"), windowTime),
        col("org_id"),
        col("venue_id"),
        col("device_serial"),
        col("band")
      )
      .agg(
        last(col("infra_id"))
          .alias("infra_id"),
        last(col("infra_category"))
          .alias("infra_category"),
        last(col("channel"))
          .alias("channel"),
        last(col("channel_width"))
          .alias("channel_width"),
        avg(col("tx_power")).cast(ShortType)
          .alias("tx_power"),
        avg(col("temperature")).cast(ShortType)
          .alias("temperature")
      )
      .select(
        col("window.start")
          .alias("ts"),
        to_date(col("ts"))
          .alias("dt"),
        col("*")
      )
      .drop(
        col("window"),
        col("exploded_radios")
      )
    agg30mRadiosStatsDF
  }

  def aggregateInfraInterfaces30Minutes(rawBatch: DataFrame, windowTime: String): DataFrame = {

    //    payload-schema
    //    |-- ts: timestamp (nullable = true)
    //    |-- dt: date (nullable = true)
    //    |-- org_id: integer (nullable = true)
    //    |-- venue_id: integer (nullable = true)
    //    |-- device_serial: string (nullable = true)
    //    |-- interface_name: string (nullable = true)
    //    |-- infra_id: integer (nullable = true)
    //    |-- infra_category: byte (nullable = true)
    //    |-- num_rx_packets: long (nullable = false)
    //    |-- num_rx_bytes: long (nullable = false)
    //    |-- num_tx_packets: long (nullable = false)
    //    |-- num_tx_bytes: long (nullable = false)

    println("Dataframe aggregation | stats -> infrastructure interfaces")
    val agg30mInterfacesStatsDF = rawBatch
      .withColumnRenamed(
        "mac_address",
        "device_serial"
      )
      .groupBy(
        window(col("ts"), windowTime),
        col("org_id"),
        col("venue_id"),
        col("device_serial"),
        col("interface_name").alias("interface_name")
      )
      .agg(
        last(col("infra_id"))
          .alias("infra_id"),
        last(col("infra_category"))
          .alias("infra_category"),
        sum(col("num_rx_packets"))
          .alias("num_rx_packets"),
        sum(col("num_rx_bytes"))
          .alias("num_rx_bytes"),
        sum(col("num_tx_packets"))
          .alias("num_tx_packets"),
        sum(col("num_tx_bytes"))
          .alias("num_tx_bytes"),
        sum(col("num_delta_tx_bytes"))
          .alias("num_delta_tx_bytes"),
        sum(col("num_delta_rx_bytes"))
          .alias("num_delta_rx_bytes"),
        min(col("min_delta_rx_bytes"))
          .alias("min_delta_rx_bytes"),
        max(col("max_delta_rx_bytes"))
          .alias("max_delta_rx_bytes"),
        min(col("min_delta_tx_bytes"))
          .alias("min_delta_tx_bytes"),
        max(col("max_delta_tx_bytes"))
          .alias("max_delta_tx_bytes")
      )
      .na.fill(
        0,
        Seq(
          "num_rx_packets",
          "num_rx_bytes",
          "num_tx_packets",
          "num_tx_bytes",
          "num_delta_tx_bytes",
          "num_delta_rx_bytes",
          "min_delta_rx_bytes",
          "max_delta_rx_bytes",
          "min_delta_tx_bytes",
          "max_delta_tx_bytes"
        )
      )
      .select(
        col("window.start")
          .alias("ts"),
        to_date(col("ts"))
          .alias("dt"),
        col("*")
      )
      .drop(
        col("window"),
        col("exploded_interfaces")
      )
    agg30mInterfacesStatsDF
  }

  def aggregateInfraNetworks30Minutes(rawBatch: DataFrame, windowTime: String): DataFrame = {

    //    payload-schema
    //    |-- ts: timestamp (nullable = true)
    //    |-- dt: date (nullable = true)
    //    |-- org_id: integer (nullable = true)
    //    |-- venue_id: integer (nullable = true)
    //    |-- device_serial: string (nullable = true)
    //    |-- network_id: integer (nullable = true)
    //    |-- band: string (nullable = true)
    //    |-- infra_id: integer (nullable = true)
    //    |-- infra_category: byte (nullable = true)
    //    |-- mode: string (nullable = true)
    //    |-- ssid: string (nullable = true)
    //    |-- num_collisions: long (nullable = true)
    //    |-- num_multicast: long (nullable = true)
    //    |-- num_rx_packets: long (nullable = true)
    //    |-- num_rx_bytes: long (nullable = true)
    //    |-- num_rx_dropped: long (nullable = true)
    //    |-- num_rx_errors: long (nullable = true)
    //    |-- num_tx_packets: long (nullable = true)
    //    |-- num_tx_bytes: long (nullable = true)
    //    |-- num_tx_dropped: long (nullable = true)
    //    |-- num_tx_errors: long (nullable = true)

    println("Dataframe aggregation | stats -> infrastructure networks")
    val agg30mSSIDsStatsDF = rawBatch
      .withColumnRenamed(
        "mac_address",
        "device_serial"
      )
      .groupBy(
        window(col("ts"), windowTime),
        col("org_id"),
        col("venue_id"),
        col("device_serial"),
        col("network_id").alias("network_id"),
        col("band")
      )
      .agg(
        last(col("infra_id"))
          .alias("infra_id"),
        last(col("infra_category")).cast(ByteType)
          .alias("infra_category"),
        last(col("mode"))
          .alias("mode"),
        last(col("ssid"))
          .alias("ssid"),
        sum(col("num_collisions"))
          .alias("num_collisions"),
        sum(col("num_multicast"))
          .alias("num_multicast"),
        sum(col("num_rx_packets"))
          .alias("num_rx_packets"),
        sum(col("num_rx_bytes"))
          .alias("num_rx_bytes"),
        sum(col("num_rx_dropped"))
          .alias("num_rx_dropped"),
        sum(col("num_rx_errors"))
          .alias("num_rx_errors"),
        sum(col("num_tx_packets"))
          .alias("num_tx_packets"),
        sum(col("num_tx_bytes"))
          .alias("num_tx_bytes"),
        sum(col("num_tx_dropped"))
          .alias("num_tx_dropped"),
        sum(col("num_tx_errors"))
          .alias("num_tx_errors"),
      )
      .select(
        col("window.start")
          .alias("ts"),
        to_date(col("ts"))
          .alias("dt"),
        col("*")
      )
      .drop(
        col("window"),
        col("exploded_interfaces"),
        col("exploded_ssid")
      )
    agg30mSSIDsStatsDF
  }

  def aggregateInfraUserdevices30Minutes(rawBatch: DataFrame, windowTime: String): DataFrame = {

    //    payload-schema
    //    |-- ts: timestamp (nullable = true)
    //    |-- dt: date (nullable = true)
    //    |-- connection_type: string (nullable = false)
    //    |-- org_id: integer (nullable = true)
    //    |-- venue_id: integer (nullable = true)
    //    |-- device_serial: string (nullable = true)
    //    |-- network_id: integer (nullable = true)
    //    |-- band: string (nullable = true)
    //    |-- mac: string (nullable = true)
    //    |-- infra_id: integer (nullable = true)
    //    |-- infra_category: byte (nullable = true)
    //    |-- ssid: string (nullable = true)
    //    |-- bssid: string (nullable = true)
    //    |-- connected: integer (nullable = true)
    //    |-- tx_bytes: long (nullable = true)
    //    |-- rx_bytes: long (nullable = true)
    //    |-- rssi_min: integer (nullable = true)
    //    |-- rssi_max: integer (nullable = true)
    //    |-- rssi_avg: double (nullable = true)
    //    |-- ack_rssi_min: integer (nullable = true)
    //    |-- ack_rssi_max: integer (nullable = true)
    //    |-- ack_rssi_avg: double (nullable = true)
    //    |-- tx_phyrate_min: integer (nullable = true)
    //    |-- tx_phyrate_max: integer (nullable = true)
    //    |-- tx_phyrate_avg: double (nullable = true)
    //    |-- rx_phyrate_min: integer (nullable = true)
    //    |-- rx_phyrate_max: integer (nullable = true)
    //    |-- rx_phyrate_avg: double (nullable = true)
    //    |-- tx_chwidth_min: integer (nullable = true)
    //    |-- tx_chwidth_max: integer (nullable = true)
    //    |-- rx_chwidth_min: integer (nullable = true)
    //    |-- rx_chwidth_max: integer (nullable = true)

    println("Dataframe aggregation | stats -> infrastructure userdevices")
    val windowSpec = Window.partitionBy("mac").orderBy("connected")

    val agg30mWirelessUEStatsDF = rawBatch
      .withColumnRenamed(
        "mac_address",
        "device_serial"
      )
      .filter(col("connection_type") === ("wireless"))
      .groupBy(
        window(col("ts"), windowTime),
        col("org_id"),
        col("venue_id"),
        col("device_serial"),
        col("network_id"),
        col("band"),
        col("mac")
      )
      .agg(
        last(col("infra_id"))
          .alias("infra_id"),
        last(col("infra_category"))
          .alias("infra_category"),
        last(col("ssid"))
          .alias("ssid"),
        last(col("bssid"))
          .alias("bssid"),
        max(col("connected"))
          .alias("connected"),
        sum(col("tx_bytes"))
          .alias("tx_bytes"),
        min(col("min_tx_bytes"))
          .alias("min_tx_bytes"),
        max(col("max_tx_bytes"))
          .alias("max_tx_bytes"),
        sum(col("rx_bytes"))
          .alias("rx_bytes"),
        min(col("min_rx_bytes"))
          .alias("min_rx_bytes"),
        max(col("max_rx_bytes"))
          .alias("max_rx_bytes"),
        min(col("rssi_min"))
          .alias("rssi_min"),
        max(col("rssi_max"))
          .alias("rssi_max"),
        round(avg(col("rssi_avg")), 6)
          .alias("rssi_avg"),
        min(col("ack_rssi_min"))
          .alias("ack_rssi_min"),
        max(col("ack_rssi_max"))
          .alias("ack_rssi_max"),
        round(avg(col("ack_rssi_avg")), 6)
          .alias("ack_rssi_avg"),
        min(col("tx_phyrate_min"))
          .alias("tx_phyrate_min"),
        max(col("tx_phyrate_max"))
          .alias("tx_phyrate_max"),
        round(avg(col("tx_phyrate_avg")), 6)
          .alias("tx_phyrate_avg"),
        min(col("rx_phyrate_min"))
          .alias("rx_phyrate_min"),
        max(col("rx_phyrate_max"))
          .alias("rx_phyrate_max"),
        round(avg(col("rx_phyrate_avg")), 6)
          .alias("rx_phyrate_avg"),
        min(col("tx_chwidth_min"))
          .alias("tx_chwidth_min"),
        max(col("tx_chwidth_max"))
          .alias("tx_chwidth_max"),
        min(col("rx_chwidth_min"))
          .alias("rx_chwidth_min"),
        max(col("rx_chwidth_max"))
          .alias("rx_chwidth_max")
      )
      .select(
        col("window.start")
          .alias("ts"),
        to_date(col("ts"))
          .alias("dt"),
        lit("wireless")
          .alias("connection_type"),
        col("*")
      )
      .drop(
        col("window"),
      )
      .withColumn("row_number", row_number.over(windowSpec))
      .where("row_number == 1")
      .drop(col("row_number"))


    val agg30mWiredUEStatsDF = rawBatch
      .withColumnRenamed(
        "mac_address",
        "device_serial"
      )
      .filter(col("connection_type") === ("wired"))
      .groupBy(
        window(col("ts"), windowTime),
        col("org_id"),
        col("venue_id"),
        col("device_serial"),
        col("mac")
      )
      .agg(
        last(col("infra_id"))
          .alias("infra_id"),
        last(col("infra_category"))
          .alias("infra_category"),
        max(col("ts"))
          .alias("ts")
      )
      .drop(col("ts"))
      .select(
        col("window.start")
          .alias("ts"),
        to_date(col("ts"))
          .alias("dt"),
        lit("wired")
          .alias("connection_type"),
        col("*")
      )
      .drop(
        col("window"),
      )
      .withColumn("network_id", lit(null))
      .withColumn("band", lit(null))
      .withColumn("ssid", lit(null))
      .withColumn("bssid", lit(null))
      .withColumn("connected", lit(null))
      .withColumn("tx_bytes", lit(null))
      .withColumn("min_tx_bytes", lit(null))
      .withColumn("max_tx_bytes", lit(null))
      .withColumn("rx_bytes", lit(null))
      .withColumn("min_rx_bytes", lit(null))
      .withColumn("max_rx_bytes", lit(null))
      .withColumn("rssi_min", lit(null))
      .withColumn("rssi_max", lit(null))
      .withColumn("rssi_avg", lit(null))
      .withColumn("ack_rssi_min", lit(null))
      .withColumn("ack_rssi_max", lit(null))
      .withColumn("ack_rssi_avg", lit(null))
      .withColumn("tx_phyrate_min", lit(null))
      .withColumn("tx_phyrate_max", lit(null))
      .withColumn("tx_phyrate_avg", lit(null))
      .withColumn("rx_phyrate_min", lit(null))
      .withColumn("rx_phyrate_max", lit(null))
      .withColumn("rx_phyrate_avg", lit(null))
      .withColumn("tx_chwidth_min", lit(null))
      .withColumn("tx_chwidth_max", lit(null))
      .withColumn("rx_chwidth_min", lit(null))
      .withColumn("rx_chwidth_max", lit(null))

    val aggUEStatsDF = agg30mWirelessUEStatsDF.unionByName(agg30mWiredUEStatsDF)
    aggUEStatsDF
  }

  def aggregateInfraStatus30Minutes(rawBatch: DataFrame): DataFrame = {

    println("Dataframe aggregation | stats -> infrastructure connection status")
    val windowSpec = Window.partitionBy("device_serial").orderBy("ts")
    val connectionStructuredDF = rawBatch
      .withColumnRenamed(
        "mac_address",
        "device_serial"
      )
      .withColumn(
          "prev_status",
          lag("device_status", 1).over(windowSpec)
        )
      .withColumn(
          "status_change",
          when(col("device_status") === "connected" && col("prev_status") === "disconnected", 1).otherwise(0)
        )
      .filter(
          col("device_status") =!= col("prev_status") || col("prev_status").isNull
        )
      .withColumn(
          "dt",
          to_date(col("ts"))
        )
    connectionStructuredDF
  }

  def aggregateInfraRadioSurvey30Minutes(rawBatch: DataFrame, windowTime: String): DataFrame = {
    println("Dataframe aggregation | stats -> infrastructure radio survey")
    val agg30mRadioSurveyStatsDF = rawBatch
      .withColumnRenamed(
        "mac_address",
        "device_serial"
      )
      .groupBy(
        window(col("ts"), windowTime),
        col("org_id"),
        col("venue_id"),
        col("device_serial"),
        col("band"),
        col("channel")
      )
      .agg(
        last(col("infra_id"))
          .alias("infra_id"),
        last(col("infra_category"))
          .alias("infra_category"),
        sum(col("active_ms"))
          .alias("active_ms"),
        sum(col("busy_ms"))
          .alias("busy_ms"),
        sum(col("busy_rx_ms"))
          .alias("busy_rx_ms"),
        sum(col("busy_tx_ms"))
          .alias("busy_tx_ms"),
        array_distinct(flatten(collect_list(col("channels"))))
          .alias("channels"),
        round(avg(col("busy_pct")), 6)
          .alias("busy_pct"),
        sum(col("busy_self_ms"))
          .alias("busy_self_ms"),
        round(avg(col("busy_transmit_pct")), 6)
          .alias("busy_transmit_pct"),
        sum(col("noise_floor"))
          .alias("noise_floor"),
        round(avg(col("rrm_airtime_pct")), 6)
          .alias("rrm_airtime_pct"),
        last(col("last_on_chan_secs_ago"))
          .alias("last_on_chan_secs_ago")
      )
      .select(
        col("window.start")
          .alias("ts"),
        to_date(col("ts"))
          .alias("dt"),
        col("*")
      )
      .drop(
        col("window")
      )
    agg30mRadioSurveyStatsDF
  }

  def aggregateInfraReboots30Minutes(rawBatch: DataFrame, windowTime: String): DataFrame = {
    println("Dataframe aggregation | stats -> infrastructure reboots")
    val agg30mRebootStatsDF = rawBatch
      .groupBy(
        window(col("ts"), windowTime),
        col("org_id"),
        col("venue_id"),
        col("device_serial"),
        col("infra_id")
      )
      .agg(
        sum(col("total_reboots")).alias("total_reboots"),
        sum(col("factory_reboots")).alias("factory_reboots"),
        sum(col("admin_reboots")).alias("admin_reboots"),
        sum(col("upgrade_reboots")).alias("upgrade_reboots"),
        sum(col("transfer_reboots")).alias("transfer_reboots"),
        sum(col("certupdate_reboots")).alias("certupdate_reboots"),
        sum(col("fixedconfig_reboots")).alias("fixedconfig_reboots"),
        sum(col("bdfupdated_reboots")).alias("bdfupdated_reboots"),
        sum(col("shasta_wd_reboots")).alias("shasta_wd_reboots"),
        sum(col("upgradefailed_reboots")).alias("upgradefailed_reboots"),
        sum(col("crashlog_reboots")).alias("crashlog_reboots"),
        sum(col("coldboot_reboots")).alias("coldboot_reboots")
      )
      .select(
        col("window.start")
          .alias("ts"),
        to_date(col("ts"))
          .alias("dt"),
        col("*")
      )
      .drop(
        col("window")
      )
    agg30mRebootStatsDF
  }

  def aggregateVenueTraffic30Minutes(rawBatch: DataFrame, windowTime: String): DataFrame = {
    val venueTrafficDF = rawBatch
      .groupBy(
        window(col("ts"), windowTime),
        col("org_id"),
        col("venue_id")
      )
      .agg(
        round(avg(col("avg_rx_bytes")), 4).alias("avg_rx_bytes"),
        round(min(col("min_rx_bytes")), 4).alias("min_rx_bytes"),
        round(max(col("max_rx_bytes")), 4).alias("max_rx_bytes"),
        round(avg(col("avg_tx_bytes")), 4).alias("avg_tx_bytes"),
        round(min(col("min_tx_bytes")), 4).alias("min_tx_bytes"),
        round(max(col("max_tx_bytes")), 4).alias("max_tx_bytes"),
        sum(col("total_rx_bytes")).alias("total_rx_bytes"),
        sum(col("total_tx_bytes")).alias("total_tx_bytes")
      )
      .select(
        col("window.start")
          .alias("ts"),
        to_date(col("ts"))
          .alias("dt"),
        col("*")
      )
      .drop(
        col("window")
      )
    venueTrafficDF
  }

  def aggregateOrgTraffic30Minutes(rawBatch: DataFrame, windowTime: String): DataFrame = {
    val venueTrafficDF = rawBatch
      .groupBy(
        window(col("ts"), windowTime),
        col("org_id")
      )
      .agg(
        round(avg(col("avg_rx_bytes")), 4).alias("avg_rx_bytes"),
        round(min(col("min_rx_bytes")), 4).alias("min_rx_bytes"),
        round(max(col("max_rx_bytes")), 4).alias("max_rx_bytes"),
        round(avg(col("avg_tx_bytes")), 4).alias("avg_tx_bytes"),
        round(min(col("min_tx_bytes")), 4).alias("min_tx_bytes"),
        round(max(col("max_tx_bytes")), 4).alias("max_tx_bytes"),
        sum(col("total_rx_bytes")).alias("total_rx_bytes"),
        sum(col("total_tx_bytes")).alias("total_tx_bytes")
      )
      .select(
        col("window.start")
          .alias("ts"),
        to_date(col("ts"))
          .alias("dt"),
        col("*")
      )
      .drop(
        col("window")
      )
    venueTrafficDF
  }
}