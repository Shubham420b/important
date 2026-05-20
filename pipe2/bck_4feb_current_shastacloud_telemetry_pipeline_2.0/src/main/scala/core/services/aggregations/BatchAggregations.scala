package shasta.telemetry.datapipeline
package core.services.aggregations

import org.slf4j.Logger
import java.time.LocalDateTime
import org.apache.spark.sql.{Column, DataFrame, SparkSession}
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.storage.StorageLevel

import di.Container
import utils.common.TimeBucket
import utils.logging.Slf4jLogger._
import utils.logging.PipelineLoggerExtensions.RichLogger
import infrastructure.config.EnvConfig

trait BatchAggregations {
  def aggregateInfrastructureUnit(
      infraUnitDF: DataFrame,
      windowTime: String
  ): DataFrame

  def aggregateInfrastructureLinkState(
      infraLinkStateDF: DataFrame,
      windowTime: String
  ): DataFrame

  def aggregateInfrastructureRadios(
      infraRadiosDF: DataFrame,
      windowTime: String
  ): DataFrame

  def aggregateInfrastructureInterfaces(
      infraInterfacesDF: DataFrame,
      windowTime: String
  ): DataFrame

  def aggregateInfrastructureSSIDs(
      infraSSIDsDF: DataFrame,
      windowTime: String
  ): DataFrame

  def aggregateInfrastructureUserdevices(
      infraUserdeviceDF: DataFrame,
      userDeviceDetailsDF: DataFrame,
      windowTime: String
  ): DataFrame

  def aggregateInfrastructureStatus(
      infraConnectionDF: DataFrame
  ): DataFrame

  def aggregateInfrastructureNeighbour(
      infraNeighbourDF: DataFrame,
      windowTime: String
  ): DataFrame

  def aggregateReboot5Minutes(
      rawBatch: DataFrame,
      windowTime: String
  ): DataFrame


  // ========================================================================
  // Final Gold-layer stats (called by batch jobs)
  // ========================================================================
  def getOrganizationStats(
      orgStateDF: DataFrame,
      venueStateDF: DataFrame,
      aggregatedInfraConnectionDF: DataFrame,
      aggregatedInfraUserDevicesDF: DataFrame,
      alertsDF: DataFrame,
      windowTime: String,
      timeBoundaries: TimeBucket
  ): DataFrame

  def getVenueStats(
      venueStateDF: DataFrame,
      aggregatedInfraConnectionDF: DataFrame,
      aggregatedInfraUserDevicesDF: DataFrame,
      alertsDF: DataFrame,
      timeBoundaries: TimeBucket
  ): DataFrame

  def getInfrastructureStats(
      aggregatedInfraUnitDF: DataFrame,
      aggregatedInfraConnectionDF: DataFrame,
      aggregatedInfraRadiosDF: DataFrame,
      aggregatedInfraInterfacesDF: DataFrame,
      aggregatedInfraSSIDsDF: DataFrame,
      aggregatedInfraUserDevicesDF: DataFrame,
      infraStateDF: DataFrame
  ): DataFrame

  def getInfrastructureRadioStats(
      aggregatedInfraRadiosDF: DataFrame,
      aggregatedInfraSSIDsDF: DataFrame,
      aggregatedInfraUserDevicesDF: DataFrame
  ): DataFrame

  def getInfrastructureBSSIDsStats(
      aggregatedInfraSSIDsDF: DataFrame,
      aggregatedInfraUserDevicesDF: DataFrame,
      venueStateDF: DataFrame
  ): DataFrame

  def getNetworkStatsDF(
      aggregatedInfraSSIDsDF: DataFrame,
      aggregatedInfraUserDevicesDF: DataFrame,
      venueStateDF: DataFrame
  ): DataFrame

  def getNetworkStatsByBandDF(
      aggregatedInfraSSIDsDF: DataFrame,
      aggregatedInfraUserDevicesDF: DataFrame,
      venueStateDF: DataFrame
  ): DataFrame

  def getNetworkStatsByInfraBandDF(
      aggregatedInfraSSIDsDF: DataFrame,
      aggregatedInfraUserDevicesDF: DataFrame,
      venueStateDF: DataFrame
  ): DataFrame

  def getNetworkStatsByVenuesDF(
      aggregatedInfraSSIDsDF: DataFrame,
      aggregatedInfraUserDevicesDF: DataFrame,
      venueStateDF: DataFrame
  ): DataFrame

  def getUserDeviceState(
      aggregatedInfraUserDevicesDF: DataFrame
  ): DataFrame

  def getUserDeviceStats(
      aggregatedInfraUserDevicesDF: DataFrame
  ): DataFrame
}

class BatchAggregationsImpl(container: Container) extends BatchAggregations {
  val log: Logger = container.log.forName("[BatchAggregator]")
  val envConfig: EnvConfig = container.envConfig
  val spark: SparkSession = container.spark
  val jobSubmittedAt: LocalDateTime = container.jobSubmittedAt

  // ========================================================================
  // BASE AGGREGATION FUNCTIONS
  // ========================================================================
  
  override def aggregateInfrastructureUnit(
      infraUnitDF: DataFrame,
      windowTime: String
  ): DataFrame = {
    infraUnitDF
      .orderBy(col("ts").asc)
      .groupBy(
        window(col("ts"), windowTime),
        col("org_id"),
        col("venue_id"),
        col("mac_address")
      )
      .agg(
        last(col("infra_id")).alias("infra_id"),
        last(col("infra_category")).cast(ByteType).alias("infra_category"),
        max(col("boot_time")).alias("boot_time"),
        max(col("uptime")).cast(IntegerType).alias("uptime"),
        round(avg(col("cpu_load")), 4).alias("cpu_load"),
        round(avg(col("load_1m")), 4).alias("load_1m"),
        round(avg(col("load_5m")), 4).alias("load_5m"),
        round(avg(col("load_15m")), 4).alias("load_15m"),
        avg(col("total_memory")).cast(LongType).alias("mem_total"),
        avg(col("buffered_memory")).cast(LongType).alias("mem_buffered"),
        avg(col("cached_memory")).cast(LongType).alias("mem_cached"),
        avg(col("free_memory")).cast(LongType).alias("mem_free"),
        round(avg(col("temperature")), 4).alias("temperature")
      )
      .withColumn(
        "boot_time",
        when(
          col("boot_time").isNotNull,
          from_unixtime(col("boot_time")).cast(TimestampType)
        )
      )
      .select(
        col("window.start").alias("ts"),
        to_date(col("ts")).alias("dt"),
        col("*")
      )
      .drop(col("window"))
      .persist(StorageLevel.MEMORY_AND_DISK_SER)
  }

  override def aggregateInfrastructureLinkState(
      infraLinkStateDF: DataFrame,
      windowTime: String
  ): DataFrame = {

    infraLinkStateDF
      .groupBy(
        window(col("ts"), windowTime),
        col("org_id"),
        col("venue_id"),
        col("mac_address")
      )
      .agg(
        last(col("infra_id")).alias("infra_id"),
        last(col("infra_category")).alias("infra_category"),
        sum(col("num_rx_packets")).alias("num_rx_packets"),
        sum(col("num_rx_bytes")).alias("num_rx_bytes"),
        sum(col("num_rx_errors")).alias("num_rx_errors"),
        sum(col("num_tx_packets")).alias("num_tx_packets"),
        sum(col("num_tx_bytes")).alias("num_tx_bytes"),
        sum(col("num_tx_errors")).alias("num_tx_errors")
      )
      .na
      .fill(
        0,
        Seq(
          "num_rx_packets",
          "num_rx_bytes",
          "num_rx_errors",
          "num_tx_packets",
          "num_tx_bytes",
          "num_tx_errors"
        )
      )
      .select(
        col("window.start").alias("ts"),
        to_date(col("ts")).alias("dt"),
        col("*")
      )
      .drop(col("window"))
      .persist(StorageLevel.MEMORY_AND_DISK_SER)
  }

  override def aggregateInfrastructureRadios(
      infraRadiosDF: DataFrame,
      windowTime: String
  ): DataFrame = {

    infraRadiosDF
      .groupBy(
        window(col("ts"), windowTime),
        col("org_id"),
        col("venue_id"),
        col("mac_address"),
        col("band")
      )
      .agg(
        last(col("infra_id")).alias("infra_id"),
        last(col("infra_category")).alias("infra_category"),
        last(col("channel")).alias("channel"),
        last(col("channel_width")).alias("channel_width"),
        avg(col("tx_power")).cast(ShortType).alias("tx_power"),
        avg(col("temperature")).cast(ShortType).alias("temperature")
      )
      .select(
        col("window.start").alias("ts"),
        to_date(col("ts")).alias("dt"),
        col("*")
      )
      .drop(col("window"))
      .persist(StorageLevel.MEMORY_AND_DISK_SER)
  }

  override def aggregateInfrastructureInterfaces(
      infraInterfacesDF: DataFrame,
      windowTime: String
  ): DataFrame = {

    infraInterfacesDF
      .groupBy(
        window(col("ts"), windowTime),
        col("org_id"),
        col("venue_id"),
        col("mac_address"),
        col("interface_name")
      )
      .agg(
        last(col("infra_id")).alias("infra_id"),
        last(col("infra_category")).alias("infra_category"),
        sum(col("num_rx_packets")).alias("num_rx_packets"),
        sum(col("num_rx_bytes")).alias("num_rx_bytes"),
        sum(col("num_tx_packets")).alias("num_tx_packets"),
        sum(col("num_tx_bytes")).alias("num_tx_bytes"),
        sum(col("num_delta_tx_bytes")).alias("num_delta_tx_bytes"),
        sum(col("num_delta_rx_bytes")).alias("num_delta_rx_bytes")
      )
      .na
      .fill(
        0,
        Seq(
          "num_rx_packets",
          "num_rx_bytes",
          "num_tx_packets",
          "num_tx_bytes",
          "num_delta_tx_bytes",
          "num_delta_rx_bytes"
        )
      )
      .select(
        col("window.start").alias("ts"),
        to_date(col("ts")).alias("dt"),
        col("*")
      )
      .drop(col("window"))
      .persist(StorageLevel.MEMORY_AND_DISK_SER)
  }

  override def aggregateInfrastructureSSIDs(
      infraSSIDsDF: DataFrame,
      windowTime: String
  ): DataFrame = {

    infraSSIDsDF
      .groupBy(
        window(col("ts"), windowTime),
        col("org_id"),
        col("venue_id"),
        col("mac_address"),
        col("network_id"),
        col("bssid"),
        col("band")
      )
      .agg(
        last(col("infra_id")).alias("infra_id"),
        last(col("infra_category")).cast(ByteType).alias("infra_category"),
        last(col("mode")).alias("mode"),
        last(col("ssid")).alias("ssid"),
        sum(col("num_collisions")).alias("num_collisions"),
        sum(col("num_multicast")).alias("num_multicast"),
        sum(col("num_rx_packets")).alias("num_rx_packets"),
        sum(col("num_rx_bytes")).alias("num_rx_bytes"),
        sum(col("num_rx_dropped")).alias("num_rx_dropped"),
        sum(col("num_rx_errors")).alias("num_rx_errors"),
        sum(col("num_tx_packets")).alias("num_tx_packets"),
        sum(col("num_tx_bytes")).alias("num_tx_bytes"),
        sum(col("num_tx_dropped")).alias("num_tx_dropped"),
        sum(col("num_tx_errors")).alias("num_tx_errors"),
        sum(col("num_tx_failed")).alias("num_tx_failed"),
        sum(col("num_tx_retries")).alias("num_tx_retries")
      )
      .select(
        col("window.start").alias("ts"),
        to_date(col("ts")).alias("dt"),
        col("*")
      )
      .drop(col("window"))
      .persist(StorageLevel.MEMORY_AND_DISK_SER)
  }

  override def aggregateInfrastructureUserdevices(
      infraUserdeviceDF: DataFrame,
      userDeviceDetailsDF: DataFrame,
      windowTime: String
  ): DataFrame = {

    val windowSpec = Window.partitionBy("mac").orderBy("connected")

    val agg30mWirelessUEStatsDF = infraUserdeviceDF
      .filter(col("connection_type") === "wireless")
      .groupBy(
        window(col("ts"), windowTime),
        col("org_id"),
        col("venue_id"),
        col("mac_address"),
        col("network_id"),
        col("band"),
        col("mac")
      )
      .agg(
        max(col("last_connected_ts")).alias("last_connected_ts"),
        last(col("infra_id")).alias("infra_id"),
        last(col("infra_category")).alias("infra_category"),
        last(col("ssid")).alias("ssid"),
        last(col("bssid")).alias("bssid"),
        max(col("connected")).alias("connected"),
        max(col("tx_duration")).alias("tx_duration"),
        max(col("rx_duration")).alias("rx_duration"),
        sum(col("tx_bytes")).alias("tx_bytes"),
        sum(col("rx_bytes")).alias("rx_bytes"),
        sum(col("tx_packets")).alias("tx_packets"),
        sum(col("tx_failed")).alias("tx_failed"),
        sum(col("tx_retries")).alias("tx_retries"),
        sum(col("rx_packets")).alias("rx_packets"),
        min(col("rssi_min")).alias("rssi_min"),
        max(col("rssi_max")).alias("rssi_max"),
        round(avg(col("rssi_avg")), 6).alias("rssi_avg"),
        min(col("ack_rssi_min")).alias("ack_rssi_min"),
        max(col("ack_rssi_max")).alias("ack_rssi_max"),
        round(avg(col("ack_rssi_avg")), 6).alias("ack_rssi_avg"),
        min(col("tx_phyrate_min")).alias("tx_phyrate_min"),
        max(col("tx_phyrate_max")).alias("tx_phyrate_max"),
        round(avg(col("tx_phyrate_avg")), 6).alias("tx_phyrate_avg"),
        min(col("rx_phyrate_min")).alias("rx_phyrate_min"),
        max(col("rx_phyrate_max")).alias("rx_phyrate_max"),
        round(avg(col("rx_phyrate_avg")), 6).alias("rx_phyrate_avg"),
        min(col("tx_chwidth_min")).alias("tx_chwidth_min"),
        max(col("tx_chwidth_max")).alias("tx_chwidth_max"),
        min(col("rx_chwidth_min")).alias("rx_chwidth_min"),
        max(col("rx_chwidth_max")).alias("rx_chwidth_max")
      )
      .select(
        col("window.start").alias("ts"),
        to_date(col("ts")).alias("dt"),
        lit("wireless").alias("connection_type"),
        col("*")
      )
      .drop(col("window"))
      .withColumn("row_number", row_number.over(windowSpec))
      .where("row_number == 1")
      .drop(col("row_number"))

    val agg30mWiredUEStatsDF = infraUserdeviceDF
      .filter(col("connection_type") === "wired")
      .groupBy(
        window(col("ts"), windowTime),
        col("org_id"),
        col("venue_id"),
        col("mac_address"),
        col("mac")
      )
      .agg(
        max(col("last_connected_ts")).alias("last_connected_ts"),
        last(col("infra_id")).alias("infra_id"),
        last(col("infra_category")).alias("infra_category"),
        max(col("ts")).alias("ts")
      )
      .drop(col("ts"))
      .select(
        col("window.start").alias("ts"),
        to_date(col("ts")).alias("dt"),
        lit("wired").alias("connection_type"),
        col("*")
      )
      .drop(col("window"))
      .withColumn("network_id", lit(null))
      .withColumn("band", lit(null))
      .withColumn("ssid", lit(null))
      .withColumn("bssid", lit(null))
      .withColumn("connected", lit(null))
      .withColumn("tx_bytes", lit(null))
      .withColumn("rx_bytes", lit(null))
      .withColumn("tx_packets", lit(null))
      .withColumn("tx_failed", lit(null))
      .withColumn("tx_retries", lit(null))
      .withColumn("rx_packets", lit(null))
      .withColumn("tx_duration", lit(null))
      .withColumn("rx_duration", lit(null))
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

    var aggUEStatsDF = agg30mWirelessUEStatsDF.unionByName(agg30mWiredUEStatsDF)
    aggUEStatsDF = aggUEStatsDF
      .as("aggUEStatsDF")
      .join(
        userDeviceDetailsDF.as("userDeviceDetailsDatabaseData"),
        aggUEStatsDF("org_id") === userDeviceDetailsDF("org_id") &&
          aggUEStatsDF("mac") === userDeviceDetailsDF("mac"),
        "left_outer"
      )
      .drop(
        col("userDeviceDetailsDatabaseData.org_id"),
        col("userDeviceDetailsDatabaseData.mac")
      )
      .persist(StorageLevel.MEMORY_AND_DISK_SER)

    aggUEStatsDF
  }

  override def aggregateInfrastructureStatus(
      infraConnectionDF: DataFrame
  ): DataFrame = {

    val windowSpec = Window.partitionBy("mac_address").orderBy("ts")

    val connectionStructuredDF = infraConnectionDF
      .withColumn(
        "prev_status",
        lag("device_status", 1).over(windowSpec)
      )
      .withColumn(
        "status_change",
        when(
          col("device_status") === "connected" && col(
            "prev_status"
          ) === "disconnected",
          1
        ).otherwise(0)
      )
      .filter(
        col("device_status") =!= col("prev_status") || col("prev_status").isNull
      )
      .withColumn(
        "dt",
        to_date(col("ts"))
      )
      .persist(StorageLevel.MEMORY_AND_DISK_SER)

    connectionStructuredDF
  }

  override def aggregateInfrastructureNeighbour(
      infraNeighbourDF: DataFrame,
      windowTime: String
  ): DataFrame = {

    // var aggregatedDF = infraNeighbourDF
    //   .groupBy(
    //     window(col("ts"), windowTime),
    //     col("org_id"),
    //     col("venue_id"),
    //     col("infra_id"),
    //     col("band"),
    //     col("bssid"),
    //     col("ssid")
    //   )
    //   .agg(
    //     min(col("rssi")).as("rssi_min"),
    //     max(col("rssi")).as("rssi_max"),
    //     round(avg(col("rssi")), 6).as("rssi_avg"),
    //     last(col("in_network")).as("in_network"),
    //     last(col("last_seen_secs_ago")).as("last_seen_secs_ago"),
    //     collect_set(col("channel")).as("channels"),
    //     collect_list(col("channel")).as("channels_array"),
    //     last(col("channel")).as("last_channel")
    //   )
    //   .select(
    //     col("window.start").alias("ts"),
    //     to_date(col("ts")).alias("dt"),
    //     hour(col("ts")).cast(ByteType).alias("hr"),
    //     col("*")
    //   )
    //   .drop(col("window"))

    // val explodedDF = aggregatedDF
    //   .select(explode(col("channels_array")).as("channel"))

    // val mostFrequentChannelDF = explodedDF
    //   .groupBy("channel")
    //   .agg(count("*").as("frequency"))
    //   .orderBy(desc("frequency"))
    //   .limit(1)

    // aggregatedDF = aggregatedDF
    //   .crossJoin(mostFrequentChannelDF.select("channel"))
    //   .withColumnRenamed("channel", "predominant_channel")
    //   .drop("channels_array")
    //   .persist(StorageLevel.MEMORY_AND_DISK_SER)


    var aggregatedDF = infraNeighbourDF
      .groupBy(
        window(col("ts"), windowTime),
        col("org_id"),
        col("venue_id"),
        col("infra_id"),
        col("band"),
        col("bssid"),
        col("ssid")
      )
      .agg(
        min(col("rssi_min")).as("rssi_min"),
        max(col("rssi_max")).as("rssi_max"),
        round(avg(col("rssi_avg")), 6).as("rssi_avg"),
        last(col("in_network")).as("in_network"),
        last(col("last_seen_secs_ago")).as("last_seen_secs_ago"),
        // collect_set(col("channel")).as("channels"),
        // collect_list(col("channel")).as("channels_array"),
        last(col("last_channel")).as("last_channel")
      )
      .select(
        col("window.start").alias("ts"),
        to_date(col("ts")).alias("dt"),
        hour(col("ts")).cast(ByteType).alias("hr"),
        col("*")
      )
      .drop(col("window"))

    aggregatedDF
  }

  def aggregateReboot5Minutes(
      rawBatch: DataFrame,
      windowTime: String
  ): DataFrame = {
    val totalValidRebootCondition = col("reason").isin("factory", "reboot", "upgrade", "transfer", "certupdate", "fixedconfig", "bdfUpdated", "upgradefailed", "crashlog", "coldboot") || col("reason").startsWith("shasta-wd")    

    var eventsDF = rawBatch
      .groupBy(
        window(col("timestamp"), windowTime),
        col("org_id"),
        col("site_id"),
        col("venue_id"),
        col("device_serial"),
        col("infra_id")
      )
      .agg(
        count(when(totalValidRebootCondition, 1)).alias("total_reboots"),
        count(when(col("reason") === "factory", 1).otherwise(null))
          .alias("factory_reboots"),
        count(when(col("reason") === "reboot", 1).otherwise(null))
          .alias("admin_reboots"),
        count(when(col("reason") === "upgrade", 1).otherwise(null))
          .alias("upgrade_reboots"),
        count(when(col("reason") === "transfer", 1).otherwise(null))
          .alias("transfer_reboots"),
        count(when(col("reason") === "certupdate", 1).otherwise(null))
          .alias("certupdate_reboots"),
        count(when(col("reason") === "fixedconfig", 1).otherwise(null))
          .alias("fixedconfig_reboots"),
        count(when(col("reason") === "bdfUpdated", 1).otherwise(null))
          .alias("bdfupdated_reboots"),
        count(when(col("reason").startsWith("shasta-wd"), 1).otherwise(null))
          .alias("shasta_wd_reboots"),
        count(when(col("reason") === "upgradefailed", 1).otherwise(null))
          .alias("upgradefailed_reboots"),
        count(when(col("reason") === "crashlog", 1).otherwise(null))
          .alias("crashlog_reboots"),
        count(when(col("reason") === "coldboot", 1).otherwise(null))
          .alias("coldboot_reboots"),
        last(col("site_venue_name")).alias("site_venue_name"),
        last(col("infra_name")).alias("infra_name"),
        last(col("time_zone")).alias("time_zone"),
        last(col("infra_category")).alias("infra_category")
      )
      .select(
        col("window.start")
          .alias("ts"),
        to_date(col("ts"))
          .alias("dt"),
        hour(col("ts"))
          .cast(ByteType)
          .alias("hr"),
        col("*")
      )
      .drop(
        col("window")
      )

    eventsDF

  }

  // ========================================================================
  // HELPER METHODS - Support functions for building final stats
  // ========================================================================

  private def getOrgInfrastructure(
      aggregatedInfraConnectionDF: DataFrame,
      windowTime: String
  ): DataFrame = {
    aggregatedInfraConnectionDF
      .filter(col("org_id").isNotNull)
      .groupBy(
        window(col("ts"), windowTime),
        col("org_id")
      )
      .agg(
        countDistinct(
          when(
            col("infra_category") === 1 && col("device_status") === "connected",
            col("mac_address")
          )
        ).cast(IntegerType).alias("num_access_points_online"),
        countDistinct(
          when(
            col("infra_category") === 2 && col("device_status") === "connected",
            col("mac_address")
          )
        ).cast(IntegerType).alias("num_switches_online"),
        collect_set(
          when(col("device_status") === "connected", col("mac_address"))
        ).alias("infra_list")
      )
      .select(
        col("window.start").alias("ts"),
        col("*")
      )
      .drop(col("window"))
  }

  private def getOrgAlarms(
      alertsDF: DataFrame
  ): DataFrame = {
    alertsDF
      .groupBy(
        col("ts"),
        col("org_id")
      )
      .agg(
        countDistinct(col("venue_id")).alias("num_venues_with_alert"),
        collect_set(col("venue_id")).alias("venue_list"),
        countDistinct(col("alert_id"))
          .cast(IntegerType)
          .alias("num_active_alarms")
      )
  }

  private def getOrgUserdevice(
      aggregatedInfraUserDevicesDF: DataFrame
  ): DataFrame = {
    aggregatedInfraUserDevicesDF
      .groupBy(
        col("ts"),
        col("org_id")
      )
      .agg(
        countDistinct(
          when(col("connection_type") === "wireless", col("mac"))
        ).cast(IntegerType).alias("num_wireless_connected_clients"),
        countDistinct(
          when(col("connection_type") === "wired", col("mac"))
        ).cast(IntegerType).alias("num_wired_connected_clients"),
        collect_set(
          when(col("connection_type") === "wireless", col("mac"))
        ).alias("wireless_client_list"),
        collect_set(
          when(col("connection_type") === "wired", col("mac"))
        ).alias("wired_client_list")
      )
  }

  private def getVenueInfrastructure(
      aggregatedInfraConnectionDF: DataFrame
  ): DataFrame = {
    aggregatedInfraConnectionDF
      .filter(col("venue_id").isNotNull)
      .groupBy(col("venue_id"))
      .agg(
        countDistinct(
          when(
            col("infra_category") === 1 && col("device_status") === "connected",
            col("mac_address")
          )
        ).cast(IntegerType).alias("num_access_points_online"),
        countDistinct(
          when(
            col("infra_category") === 2 && col("device_status") === "connected",
            col("mac_address")
          )
        ).cast(IntegerType).alias("num_switches_online"),
        collect_set(
          when(col("device_status") === "connected", col("mac_address"))
        ).alias("infra_list")
      )
  }

  private def getVenueUserdevice(
      aggregatedInfraUserDevicesDF: DataFrame
  ): DataFrame = {
    aggregatedInfraUserDevicesDF
      .groupBy(
        col("ts"),
        col("venue_id")
      )
      .agg(
        countDistinct(
          when(col("connection_type") === "wireless", col("mac"))
        ).cast(IntegerType).alias("num_wireless_connected_clients"),
        countDistinct(
          when(col("connection_type") === "wired", col("mac"))
        ).cast(IntegerType).alias("num_wired_connected_clients"),
        collect_set(
          when(col("connection_type") === "wireless", col("mac"))
        ).alias("wireless_client_list"),
        collect_set(
          when(col("connection_type") === "wired", col("mac"))
        ).alias("wired_client_list")
      )
  }

  private def getVenueAlarms(
      alertsDF: DataFrame
  ): DataFrame = {
    alertsDF
      .groupBy(
        col("ts"),
        col("venue_id")
      )
      .agg(
        countDistinct(col("alert_id"))
          .cast(IntegerType)
          .alias("num_active_alarms")
      )
  }

  private def getInfraStatus(
      aggregatedInfraConnectionDF: DataFrame
  ): DataFrame = {
    aggregatedInfraConnectionDF
      .orderBy(col("ts").asc)
      .groupBy(
        col("infra_id"),
        col("mac_address")
      )
      .agg(
        last(col("device_status")).alias("last_state"),
        sum(col("status_change")).cast(IntegerType).alias("num_connects")
      )
      .withColumn(
        "is_connected",
        when(col("last_state") === "connected", "true")
          .otherwise(lit("false"))
          .cast(BooleanType)
      )
  }

  private def getInfraRadios(
      aggregatedInfraRadiosDF: DataFrame
  ): DataFrame = {
    aggregatedInfraRadiosDF
      .groupBy(
        col("infra_id"),
        col("mac_address")
      )
      .agg(
        countDistinct(col("band")).cast(IntegerType).alias("num_radios")
      )
  }

  private def getInfraInterfaces(
      aggregatedInfraInterfacesDF: DataFrame
  ): DataFrame = {
    aggregatedInfraInterfacesDF
      .groupBy(
        col("infra_id"),
        col("mac_address")
      )
      .agg(
        countDistinct(col("interface_name"))
          .cast(IntegerType)
          .alias("num_interfaces")
      )
  }

  private def getInfraNetworks(
      aggregatedInfraSSIDsDF: DataFrame
  ): DataFrame = {
    aggregatedInfraSSIDsDF
      .groupBy(
        col("infra_id"),
        col("mac_address")
      )
      .agg(
        count(col("*")).cast(IntegerType).alias("num_ssids")
      )
  }

  private def getInfraUserdevice(
      aggregatedInfraUserDevicesDF: DataFrame
  ): DataFrame = {
    aggregatedInfraUserDevicesDF
      .groupBy(
        col("ts"),
        col("org_id"),
        col("venue_id"),
        col("infra_id"),
        col("infra_category"),
        col("mac_address")
      )
      .agg(
        countDistinct(
          when(col("connection_type") === "wireless", col("mac"))
        ).cast(IntegerType).alias("num_wireless_connected_clients"),
        countDistinct(
          when(col("connection_type") === "wired", col("mac"))
        ).cast(IntegerType).alias("num_wired_connected_clients"),
        collect_set(
          when(col("connection_type") === "wireless", col("mac"))
        ).alias("wireless_client_list"),
        collect_set(
          when(col("connection_type") === "wired", col("mac"))
        ).alias("wired_client_list")
      )
  }

  private def getBandNetwork(
      aggregatedInfraSSIDsDF: DataFrame
  ): DataFrame = {
    aggregatedInfraSSIDsDF
      .groupBy(
        col("infra_id"),
        col("mac_address"),
        col("band")
      )
      .agg(
        count("*").cast(IntegerType).alias("num_ssids")
      )
  }

  private def getBandUserdevice(
      aggregatedInfraUserDevicesDF: DataFrame
  ): DataFrame = {
    aggregatedInfraUserDevicesDF
      .filter(col("connection_type") === "wireless")
      .groupBy(
        col("infra_id"),
        col("mac_address"),
        col("band")
      )
      .agg(
        countDistinct(col("mac"))
          .cast(IntegerType)
          .alias("num_connected_clients")
      )
  }

  private def getNetworkUserdevice(
      aggregatedInfraUserDevicesDF: DataFrame
  ): DataFrame = {
    aggregatedInfraUserDevicesDF
      .filter(col("connection_type") === "wireless")
      .groupBy(
        col("venue_id"),
        col("infra_id"),
        col("mac_address"),
        col("network_id"),
        col("band")
      )
      .agg(
        countDistinct(col("mac"))
          .cast(IntegerType)
          .alias("num_connected_clients")
      )
  }

  private def getInfraTraffic(
      accesspointsDF: DataFrame,
      switchesDF: DataFrame
  ): DataFrame = {
    val accesspointsTrafficDF = accesspointsDF
      .groupBy(
        col("ts"),
        col("org_id"),
        col("venue_id"),
        col("infra_id"),
        col("mac_address")
      )
      .agg(
        round(sum(col("num_tx_bytes")).cast(DoubleType) / (1000 * 1000), 6)
          .alias("avg_tx_bytes"),
        round(sum(col("num_rx_bytes")).cast(DoubleType) / (1000 * 1000), 6)
          .alias("avg_rx_bytes")
      )
      .withColumn("traffic_type", lit("up"))

    val switchesTrafficDF = switchesDF
      .groupBy(
        col("ts"),
        col("org_id"),
        col("venue_id"),
        col("infra_id"),
        col("mac_address")
      )
      .agg(
        round(
          sum(col("num_delta_tx_bytes")).cast(DoubleType) / (1000 * 1000),
          6
        ).alias("avg_tx_bytes"),
        round(
          sum(col("num_delta_rx_bytes")).cast(DoubleType) / (1000 * 1000),
          6
        ).alias("avg_rx_bytes")
      )
      .withColumn("traffic_type", lit("eth"))

    accesspointsTrafficDF.unionByName(switchesTrafficDF)
  }

  // ========================================================================
  // FINAL STATS METHODS - Build complete output DataFrames
  // ========================================================================

  override def getOrganizationStats(
      orgStateDF: DataFrame,
      venueStateDF: DataFrame,
      aggregatedInfraConnectionDF: DataFrame,
      aggregatedInfraUserDevicesDF: DataFrame,
      alertsDF: DataFrame,
      windowTime: String,
      timeBoundaries: TimeBucket
  ): DataFrame = {

    val orgInfrastructureDF = getOrgInfrastructure(aggregatedInfraConnectionDF, windowTime)
    val orgUserdeviceDF = getOrgUserdevice(aggregatedInfraUserDevicesDF)
    val orgAlarmsDF = getOrgAlarms(alertsDF)

    val orgCategoryDF = orgStateDF
      .select(
        col("org_id"),
        explode(col("children")).alias("child_org_id")
      )
      .dropDuplicates("org_id", "child_org_id")
      .join(
        orgStateDF
          .dropDuplicates("org_id")
          .select("org_id", "org_type_id")
          .alias("child_category"),
        col("child_org_id") === col("child_category.org_id"),
        "left_outer"
      )
      .filter(col("org_type_id").isNotNull)
      .drop(col("child_category.org_id"))
      .groupBy("org_id")
      .agg(
        count(col("*")).cast(IntegerType).alias("num_child_orgs"),
        sum(when(col("org_type_id") === 2, 1).otherwise(0))
          .cast(IntegerType)
          .alias("num_child_msp_orgs"),
        sum(when(col("org_type_id") === 3, 1).otherwise(0))
          .cast(IntegerType)
          .alias("num_child_business_orgs")
      )

    val venueCategoryDF = venueStateDF
      .select(
        col("org_id"),
        col("venue_id"),
        col("venue_type_id")
      )
      .join(
        venueStateDF.select(
          col("venue_id"),
          explode(col("children")).as("child_venue_id")
        ),
        Seq("venue_id"),
        "left_outer"
      )
      .dropDuplicates("venue_id", "child_venue_id")
      .groupBy("org_id")
      .agg(
        countDistinct(col("venue_id")).cast(IntegerType).alias("num_venues"),
        countDistinct(
          when(col("venue_type_id") === 1, col("venue_id")).otherwise(lit(0))
        ).cast(IntegerType).alias("num_site_venues")
      )

    val orgListDF = orgStateDF
      .select(col("org_id"))
      .dropDuplicates()

    val orgStatsDF = orgListDF
      .as("orgListDF")
      .join(
        orgCategoryDF.as("orgCategoryDF"),
        orgCategoryDF("org_id") === orgListDF("org_id"),
        "left_outer"
      )
      .drop(col("orgCategoryDF.org_id"))
      .join(
        venueCategoryDF.as("venueCategoryDF"),
        venueCategoryDF("org_id") === orgListDF("org_id"),
        "left_outer"
      )
      .drop(col("venueCategoryDF.org_id"))
      .join(
        orgAlarmsDF
          .select(
            col("org_id"),
            col("num_active_alarms")
          )
          .as("orgAlarmsDF"),
        orgAlarmsDF("org_id") === orgListDF("org_id"),
        "left_outer"
      )
      .drop(col("orgAlarmsDF.org_id"))
      .join(
        orgInfrastructureDF.as("orgInfrastructureDF"),
        orgInfrastructureDF("org_id") === orgListDF("org_id"),
        "left_outer"
      )
      .drop(
        col("orgInfrastructureDF.org_id"),
        col("orgInfrastructureDF.infra_list")
      )
      .join(
        orgUserdeviceDF
          .select(
            col("org_id"),
            col("num_wireless_connected_clients"),
            col("num_wired_connected_clients")
          )
          .as("orgUserdeviceDF"),
        orgUserdeviceDF("org_id") === orgListDF("org_id"),
        "left_outer"
      )
      .drop(col("orgUserdeviceDF.org_id"))
      .na
      .fill(
        0,
        Seq(
          "num_child_orgs",
          "num_child_msp_orgs",
          "num_child_business_orgs",
          "num_venues",
          "num_site_venues",
          "num_access_points_online",
          "num_switches_online",
          "num_active_alarms",
          "num_wireless_connected_clients",
          "num_wired_connected_clients"
        )
      )
      .withColumn(
        "ts",
        lit(timeBoundaries.lowerBoundString).cast(TimestampType)
      )
      .withColumn(
        "dt",
        to_date(col("ts"))
      )
      .withColumn(
        "hr",
        hour(col("ts")).cast(ByteType)
      )

    orgStatsDF
  }

  override def getVenueStats(
      venueStateDF: DataFrame,
      aggregatedInfraConnectionDF: DataFrame,
      aggregatedInfraUserDevicesDF: DataFrame,
      alertsDF: DataFrame,
      timeBoundaries: TimeBucket
  ): DataFrame = {

    val venueAlarmsDF = getVenueAlarms(alertsDF)
    val venueInfrastructureDF = getVenueInfrastructure(
      aggregatedInfraConnectionDF
    )
    val venueUserdeviceDF = getVenueUserdevice(aggregatedInfraUserDevicesDF)

    val venueListDF = venueStateDF
      .select(
        col("org_id"),
        col("venue_id"),
        col("children")
      )
      .dropDuplicates()

    val venueStatsDF = venueListDF
      .as("venueListDF")
      .join(
        venueInfrastructureDF.as("venueInfrastructureDF"),
        venueInfrastructureDF("venue_id") === venueListDF("venue_id"),
        "left_outer"
      )
      .drop(
        col("venueInfrastructureDF.venue_id"),
        col("venueInfrastructureDF.infra_list")
      )
      .join(
        venueAlarmsDF.as("venueAlarmsDF"),
        venueAlarmsDF("venue_id") === venueListDF("venue_id"),
        "left_outer"
      )
      .drop(col("venueAlarmsDF.venue_id"))
      .join(
        venueUserdeviceDF
          .select(
            col("venue_id"),
            col("num_wireless_connected_clients"),
            col("num_wired_connected_clients")
          )
          .as("venueUserdeviceDF"),
        venueUserdeviceDF("venue_id") === venueListDF("venue_id"),
        "left_outer"
      )
      .drop(col("venueUserdeviceDF.venue_id"))
      .withColumn(
        "num_child_venues",
        size(coalesce(col("children"), array()))
      )
      .drop(col("children"))
      .na
      .fill(
        0,
        Seq(
          "num_access_points_online",
          "num_switches_online",
          "num_active_alarms",
          "num_wireless_connected_clients",
          "num_wired_connected_clients"
        )
      )
      .withColumn(
        "ts",
        lit(timeBoundaries.lowerBoundString).cast(TimestampType)
      )
      .withColumn(
        "dt",
        to_date(col("ts"))
      )
      .withColumn(
        "hr",
        hour(col("ts")).cast(ByteType)
      )

    venueStatsDF
  }

  override def getInfrastructureStats(
      aggregatedInfraUnitDF: DataFrame,
      aggregatedInfraConnectionDF: DataFrame,
      aggregatedInfraRadiosDF: DataFrame,
      aggregatedInfraInterfacesDF: DataFrame,
      aggregatedInfraSSIDsDF: DataFrame,
      aggregatedInfraUserDevicesDF: DataFrame,
      infraStateDF: DataFrame
  ): DataFrame = {

    val infraStatusDF = getInfraStatus(aggregatedInfraConnectionDF)
    val infraNetworksDF = getInfraNetworks(aggregatedInfraSSIDsDF)
    val infraRadiosDF = getInfraRadios(aggregatedInfraRadiosDF)
    val infraInterfacesDF = getInfraInterfaces(aggregatedInfraInterfacesDF)
    val infraUserdeviceDF = getInfraUserdevice(aggregatedInfraUserDevicesDF)

    val infraStatsDF = aggregatedInfraUnitDF
      .alias("aggregatedInfraUnitDF")
      .join(
        infraStatusDF.as("infraStatusDF"),
        infraStatusDF("mac_address") === aggregatedInfraUnitDF("mac_address") &&
          infraStatusDF("infra_id") === aggregatedInfraUnitDF("infra_id"),
        "left_outer"
      )
      .join(
        infraRadiosDF.as("infraRadiosDF"),
        infraRadiosDF("mac_address") === aggregatedInfraUnitDF("mac_address") &&
          infraRadiosDF("infra_id") === aggregatedInfraUnitDF("infra_id"),
        "left_outer"
      )
      .join(
        infraInterfacesDF.as("infraInterfacesDF"),
        infraInterfacesDF("mac_address") === aggregatedInfraUnitDF(
          "mac_address"
        ) &&
          infraInterfacesDF("infra_id") === aggregatedInfraUnitDF("infra_id"),
        "left_outer"
      )
      .join(
        infraNetworksDF.as("infraNetworksDF"),
        infraNetworksDF("mac_address") === aggregatedInfraUnitDF(
          "mac_address"
        ) &&
          infraNetworksDF("infra_id") === aggregatedInfraUnitDF("infra_id"),
        "left_outer"
      )
      .join(
        infraStateDF
          .select(
            col("mac_address"),
            col("infra_id"),
            col("last_connected_ts"),
            col("last_disconnected_ts")
          )
          .as("infraStateDF"),
        infraStateDF("mac_address") === aggregatedInfraUnitDF("mac_address") &&
          infraStateDF("infra_id") === aggregatedInfraUnitDF("infra_id"),
        "left_outer"
      )
      .drop(
        col("infraStateDF.mac_address"),
        col("infraStateDF.infra_id")
      )
      .join(
        infraUserdeviceDF
          .select(
            col("mac_address"),
            col("infra_id"),
            col("num_wireless_connected_clients"),
            col("num_wired_connected_clients")
          )
          .as("infraUserdeviceDF"),
        infraUserdeviceDF("mac_address") === aggregatedInfraUnitDF(
          "mac_address"
        ) &&
          infraUserdeviceDF("infra_id") === aggregatedInfraUnitDF("infra_id"),
        "left_outer"
      )
      .na
      .fill(
        0,
        Seq(
          "num_radios",
          "num_ssids",
          "num_interfaces",
          "cpu_load",
          "load_1m",
          "load_5m",
          "load_15m",
          "mem_total",
          "mem_free",
          "mem_buffered",
          "mem_cached",
          "temperature",
          "num_wireless_connected_clients",
          "num_wired_connected_clients"
        )
      )
      .drop(
        col("infraStatusDF.mac_address"),
        col("infraStatusDF.infra_id"),
        col("infraRadiosDF.mac_address"),
        col("infraRadiosDF.infra_id"),
        col("infraInterfacesDF.mac_address"),
        col("infraInterfacesDF.infra_id"),
        col("infraNetworksDF.mac_address"),
        col("infraNetworksDF.infra_id"),
        col("infraUserdeviceDF.mac_address"),
        col("infraUserdeviceDF.infra_id")
      )
      .withColumn(
        "dt",
        to_date(col("ts"))
      )
      .withColumn(
        "hr",
        hour(col("ts")).cast(ByteType)
      )

    infraStatsDF
  }

  override def getInfrastructureRadioStats(
      aggregatedInfraRadiosDF: DataFrame,
      aggregatedInfraSSIDsDF: DataFrame,
      aggregatedInfraUserDevicesDF: DataFrame
  ): DataFrame = {

    val bandNetworkDF = getBandNetwork(aggregatedInfraSSIDsDF)
    val bandUserdeviceDF = getBandUserdevice(aggregatedInfraUserDevicesDF)

    val infraRadiosStatsDF = aggregatedInfraRadiosDF
      .as("aggregatedInfraRadiosDF")
      .join(
        bandNetworkDF.as("bandNetworkDF"),
        bandNetworkDF("mac_address") === aggregatedInfraRadiosDF(
          "mac_address"
        ) &&
          bandNetworkDF("infra_id") === aggregatedInfraRadiosDF("infra_id") &&
          bandNetworkDF("band") === aggregatedInfraRadiosDF("band"),
        "left_outer"
      )
      .join(
        bandUserdeviceDF.as("bandUserdeviceDF"),
        bandUserdeviceDF("mac_address") === aggregatedInfraRadiosDF(
          "mac_address"
        ) &&
          bandUserdeviceDF("infra_id") === aggregatedInfraRadiosDF(
            "infra_id"
          ) &&
          bandUserdeviceDF("band") === aggregatedInfraRadiosDF("band"),
        "left_outer"
      )
      .na
      .fill(
        0,
        Seq(
          "num_connected_clients",
          "num_ssids"
        )
      )
      .drop(
        col("bandNetworkDF.mac_address"),
        col("bandNetworkDF.infra_id"),
        col("bandNetworkDF.band"),
        col("bandUserdeviceDF.mac_address"),
        col("bandUserdeviceDF.infra_id"),
        col("bandUserdeviceDF.band")
      )
      .withColumn(
        "dt",
        to_date(col("ts"))
      )
      .withColumn(
        "hr",
        hour(col("ts")).cast(ByteType)
      )

    infraRadiosStatsDF
  }

  override def getInfrastructureBSSIDsStats(
      aggregatedInfraSSIDsDF: DataFrame,
      aggregatedInfraUserDevicesDF: DataFrame,
      venueStateDF: DataFrame
  ): DataFrame = {

    var networkUserdeviceDF = getNetworkUserdevice(aggregatedInfraUserDevicesDF)
    networkUserdeviceDF = networkUserdeviceDF
      .as("networkUserdeviceDF")
      .join(
        venueStateDF
          .select(
            col("venue_id"),
            col("venue_type_id")
          )
          .as("venueStateDF"),
        venueStateDF("venue_id") === networkUserdeviceDF("venue_id"),
        "inner"
      )
      .drop(col("venueStateDF.venue_id"))

    val infraNetworkStatsDF = aggregatedInfraSSIDsDF
      .as("aggregatedInfraSSIDsDF")
      .join(
        networkUserdeviceDF.as("networkUserdeviceDf"),
        networkUserdeviceDF("mac_address") === aggregatedInfraSSIDsDF(
          "mac_address"
        ) &&
          networkUserdeviceDF("infra_id") === aggregatedInfraSSIDsDF(
            "infra_id"
          ) &&
          networkUserdeviceDF("network_id") === aggregatedInfraSSIDsDF(
            "network_id"
          ) &&
          networkUserdeviceDF("band") === aggregatedInfraSSIDsDF("band"),
        "left_outer"
      )
      .na
      .fill(
        0,
        Seq("num_connected_clients")
      )
      .drop(
        col("networkUserdeviceDF.venue_id"),
        col("networkUserdeviceDf.mac_address"),
        col("networkUserdeviceDf.infra_id"),
        col("networkUserdeviceDf.network_id"),
        col("networkUserdeviceDf.band")
      )
      .withColumn(
        "dt",
        to_date(col("ts"))
      )
      .withColumn(
        "hr",
        hour(col("ts")).cast(ByteType)
      )

    infraNetworkStatsDF
  }

  override def getNetworkStatsDF(
      aggregatedInfraSSIDsDF: DataFrame,
      aggregatedInfraUserDevicesDF: DataFrame,
      venueStateDF: DataFrame
  ): DataFrame = {

    var networkUserdeviceDF = getNetworkUserdevice(aggregatedInfraUserDevicesDF)
    networkUserdeviceDF = networkUserdeviceDF
      .as("networkUserdeviceDF")
      .join(
        venueStateDF
          .select(
            col("venue_id"),
            col("venue_type_id")
          )
          .as("venueStateDF"),
        venueStateDF("venue_id") === networkUserdeviceDF("venue_id"),
        "inner"
      )
      .drop(col("venueStateDF.venue_id"))

    val networkByVenueDF = networkUserdeviceDF
      .groupBy("network_id")
      .agg(
        countDistinct(col("venue_id")).cast(IntegerType).alias("num_venues"),
        countDistinct(when(col("venue_type_id") === 1, col("venue_id")))
          .cast(IntegerType)
          .alias("num_site_venues"),
        countDistinct(col("band")).cast(IntegerType).alias("num_bands"),
        sum(col("num_connected_clients"))
          .cast(IntegerType)
          .alias("num_connected_clients"),
        countDistinct(col("mac_address"))
          .cast(IntegerType)
          .alias("num_access_points")
      )

    val networkStatsDF = aggregatedInfraSSIDsDF
      .drop(
        col("venue_id"),
        col("mac_address"),
        col("band"),
        col("infra_id"),
        col("infra_category"),
        col("mode"),
        col("ssid")
      )
      .as("aggregatedInfraSSIDsDF")
      .join(
        networkByVenueDF.as("networkByVenueDF"),
        networkByVenueDF("network_id") === aggregatedInfraSSIDsDF("network_id"),
        "left_outer"
      )
      .drop(col("networkByVenueDF.network_id"))
      .na
      .fill(
        0,
        Seq(
          "num_connected_clients",
          "num_venues",
          "num_site_venues",
          "num_bands",
          "num_access_points"
        )
      )
      .withColumn(
        "hr",
        hour(col("ts")).cast(ByteType)
      )

    networkStatsDF
  }

  override def getNetworkStatsByBandDF(
      aggregatedInfraSSIDsDF: DataFrame,
      aggregatedInfraUserDevicesDF: DataFrame,
      venueStateDF: DataFrame
  ): DataFrame = {

    var networkUserdeviceDF = getNetworkUserdevice(aggregatedInfraUserDevicesDF)
    networkUserdeviceDF = networkUserdeviceDF
      .as("networkUserdeviceDF")
      .join(
        venueStateDF
          .select(
            col("venue_id"),
            col("venue_type_id")
          )
          .as("venueStateDF"),
        venueStateDF("venue_id") === networkUserdeviceDF("venue_id"),
        "inner"
      )
      .drop(col("venueStateDF.venue_id"))

    val networkStatsByBandDF = aggregatedInfraSSIDsDF
      .as("aggregatedInfraSSIDsDF")
      .join(
        networkUserdeviceDF.as("networkUserdeviceDf"),
        networkUserdeviceDF("network_id") === aggregatedInfraSSIDsDF(
          "network_id"
        ) &&
          networkUserdeviceDF("band") === aggregatedInfraSSIDsDF("band"),
        "left_outer"
      )
      .na
      .fill(
        0,
        Seq("num_connected_clients")
      )
      .drop(
        col("aggregatedInfraSSIDsDF.venue_id"),
        col("networkUserdeviceDf.venue_id"),
        col("aggregatedInfraSSIDsDF.mac_address"),
        col("aggregatedInfraSSIDsDF.infra_id"),
        col("infra_category"),
        col("mode"),
        col("ssid"),
        col("venue_type_id"),
        col("networkUserdeviceDF.infra_id"),
        col("networkUserdeviceDF.mac_address"),
        col("networkUserdeviceDF.network_id"),
        col("networkUserdeviceDF.band")
      )
      .withColumn(
        "hr",
        hour(col("ts")).cast(ByteType)
      )

    networkStatsByBandDF
  }

  override def getNetworkStatsByInfraBandDF(
      aggregatedInfraSSIDsDF: DataFrame,
      aggregatedInfraUserDevicesDF: DataFrame,
      venueStateDF: DataFrame
  ): DataFrame = {

    var networkUserdeviceDF = getNetworkUserdevice(aggregatedInfraUserDevicesDF)
    networkUserdeviceDF = networkUserdeviceDF
      .as("networkUserdeviceDF")
      .join(
        venueStateDF
          .select(
            col("venue_id"),
            col("venue_type_id")
          )
          .as("venueStateDF"),
        venueStateDF("venue_id") === networkUserdeviceDF("venue_id"),
        "inner"
      )
      .drop(col("venueStateDF.venue_id"))

    val networkStatsByInfraBandDF = aggregatedInfraSSIDsDF
      .as("aggregatedInfraSSIDsDF")
      .join(
        networkUserdeviceDF.as("networkUserdeviceDf"),
        networkUserdeviceDF("network_id") === aggregatedInfraSSIDsDF(
          "network_id"
        ) &&
          networkUserdeviceDF("band") === aggregatedInfraSSIDsDF("band"),
        "left_outer"
      )
      .na
      .fill(
        0,
        Seq("num_connected_clients")
      )
      .drop(
        col("infra_category"),
        col("mode"),
        col("ssid"),
        col("venue_type_id"),
        col("networkUserdeviceDF.venue_id"),
        col("networkUserdeviceDF.infra_id"),
        col("networkUserdeviceDF.mac_address"),
        col("networkUserdeviceDF.network_id"),
        col("networkUserdeviceDF.band")
      )
      .withColumn(
        "hr",
        hour(col("ts")).cast(ByteType)
      )

    networkStatsByInfraBandDF
  }

  override def getNetworkStatsByVenuesDF(
      aggregatedInfraSSIDsDF: DataFrame,
      aggregatedInfraUserDevicesDF: DataFrame,
      venueStateDF: DataFrame
  ): DataFrame = {

    var networkUserdeviceDF = getNetworkUserdevice(aggregatedInfraUserDevicesDF)
    networkUserdeviceDF = networkUserdeviceDF
      .as("networkUserdeviceDF")
      .join(
        venueStateDF
          .select(
            col("venue_id"),
            col("venue_type_id")
          )
          .as("venueStateDF"),
        venueStateDF("venue_id") === networkUserdeviceDF("venue_id"),
        "inner"
      )
      .drop(col("venueStateDF.venue_id"))

    val networkStatsByVenuesDF = aggregatedInfraSSIDsDF
      .drop(
        col("mac_address"),
        col("band"),
        col("infra_id"),
        col("infra_category"),
        col("mode"),
        col("ssid")
      )
      .as("aggregatedInfraSSIDsDF")
      .join(
        networkUserdeviceDF
          .groupBy(
            col("network_id"),
            col("venue_id")
          )
          .agg(
            countDistinct(col("mac_address"))
              .cast(IntegerType)
              .alias("num_access_points"),
            sum(col("num_connected_clients"))
              .cast(IntegerType)
              .alias("num_connected_clients")
          )
          .as("networkUserdeviceDF"),
        networkUserdeviceDF("network_id") === aggregatedInfraSSIDsDF(
          "network_id"
        ) &&
          networkUserdeviceDF("venue_id") === aggregatedInfraSSIDsDF(
            "venue_id"
          ),
        "left_outer"
      )
      .drop(
        col("networkUserdeviceDF.network_id"),
        col("networkUserdeviceDF.venue_id")
      )
      .na
      .fill(
        0,
        Seq(
          "num_connected_clients",
          "num_access_points"
        )
      )
      .withColumn(
        "hr",
        hour(col("ts")).cast(ByteType)
      )

    networkStatsByVenuesDF
  }

  override def getUserDeviceState(
      aggregatedInfraUserDevicesDF: DataFrame
  ): DataFrame = {

    val userdeviceStateDF = aggregatedInfraUserDevicesDF
      .filter(col("org_id").isNotNull)
      .select(
        col("ts"),
        col("org_id"),
        col("venue_id"),
        col("infra_id"),
        col("network_id"),
        col("mac_address"),
        col("mac"),
        col("band"),
        col("nickname"),
        col("connection_type")
      )
      .groupBy(
        col("ts"),
        col("org_id"),
        col("mac")
      )
      .agg(
        last(col("nickname")).alias("nickname"),
        last(col("connection_type")).alias("device_type"),
        lit("connected").alias("last_state"),
        last(col("band")).alias("last_band"),
        last(col("venue_id")).alias("last_venue_id"),
        last(col("infra_id")).alias("last_infra_id"),
        last(col("network_id")).alias("last_network_id")
      )
      .withColumn(
        "dt",
        to_date(col("ts"))
      )
      .withColumn(
        "hr",
        hour(col("ts")).cast(ByteType)
      )

    userdeviceStateDF
  }

  override def getUserDeviceStats(
      aggregatedInfraUserDevicesDF: DataFrame
  ): DataFrame = {

    val userdeviceStatsDF = aggregatedInfraUserDevicesDF
      .filter(col("org_id").isNotNull)
      .groupBy(
        col("ts"),
        col("org_id"),
        col("mac")
      )
      .agg(
        max(col("last_connected_ts")).alias("last_connected_ts"),
        lit("connected").alias("last_state"),
        last(col("venue_id")).alias("last_venue_id"),
        last(col("infra_id")).alias("last_infra_id"),
        last(col("network_id")).alias("last_network_id"),
        last(col("band")).alias("band"),
        sum(col("tx_bytes")).alias("num_tx_bytes"),
        sum(col("rx_bytes")).alias("num_rx_bytes"),
        sum(col("tx_packets")).alias("num_tx_packets"),
        sum(col("tx_failed")).alias("num_tx_failed"),
        sum(col("tx_retries")).alias("num_tx_retries"),
        sum(col("rx_packets")).alias("num_rx_packets"),
        max(col("tx_duration")).alias("tx_duration"),
        max(col("rx_duration")).alias("rx_duration"),
        min(col("rssi_min")).alias("rssi_min"),
        max(col("rssi_max")).alias("rssi_max"),
        round(avg(col("rssi_avg")), 6).alias("rssi_avg"),
        min(col("ack_rssi_min")).alias("ack_rssi_min"),
        max(col("ack_rssi_max")).alias("ack_rssi_max"),
        round(avg(col("ack_rssi_avg")), 6).alias("ack_rssi_avg"),
        min(col("tx_phyrate_min")).alias("tx_phyrate_min"),
        max(col("tx_phyrate_max")).alias("tx_phyrate_max"),
        round(avg(col("tx_phyrate_avg")), 6).alias("tx_phyrate_avg"),
        min(col("rx_phyrate_min")).alias("rx_phyrate_min"),
        max(col("rx_phyrate_max")).alias("rx_phyrate_max"),
        round(avg(col("rx_phyrate_avg")), 6).alias("rx_phyrate_avg"),
        min(col("tx_chwidth_min")).alias("tx_chwidth_min"),
        max(col("tx_chwidth_max")).alias("tx_chwidth_max"),
        min(col("rx_chwidth_min")).alias("rx_chwidth_min"),
        max(col("rx_chwidth_max")).alias("rx_chwidth_max")
      )
      .withColumn(
        "tx_chwidth_avg",
        greatest(col("tx_chwidth_min"), col("tx_chwidth_max"))
      )
      .withColumn(
        "rx_chwidth_avg",
        greatest(col("rx_chwidth_min"), col("rx_chwidth_max"))
      )
      .withColumn(
        "dt",
        to_date(col("ts"))
      )
      .withColumn(
        "hr",
        hour(col("ts")).cast(ByteType)
      )

    userdeviceStatsDF
  }

  private def calculateOptimalPartitions(df: DataFrame): Int = {
    val recordCount = df.count()
    val bytesPerRecord = 1024 // 1KB per record estimate
    val targetPartitionSizeMB = 128
    val estimatedSizeMB = (recordCount * bytesPerRecord) / (1024 * 1024)
    val calculatedPartitions = (estimatedSizeMB / targetPartitionSizeMB).toInt

    // Bounds: min 10, max 500
    Math.max(10, Math.min(500, calculatedPartitions))
  }
}

object BatchAggregations {
  def apply(container: Container): BatchAggregations =
    new BatchAggregationsImpl(container)

  case class AggregationContext(
      // Delta DataFrames (Bronze layer)
      infraUnitDF: DataFrame,
      infraLinkStateDF: DataFrame,
      infraRadiosDF: DataFrame,
      infraInterfacesDF: DataFrame,
      infraSSIDsDF: DataFrame,
      infraUserdeviceDF: DataFrame,
      infraConnectionDF: DataFrame,
      infraNeighbourDF: DataFrame,

      // State/Dimension DataFrames
      orgStateDF: DataFrame,
      venueStateDF: DataFrame,
      infraStateDF: DataFrame,
      activeAlarmsDF: DataFrame,
      clientNicknameDF: DataFrame,

      // Configuration
      windowTime: String,
      timeBoundaries: TimeBucket
  )(implicit val spark: SparkSession)
}
