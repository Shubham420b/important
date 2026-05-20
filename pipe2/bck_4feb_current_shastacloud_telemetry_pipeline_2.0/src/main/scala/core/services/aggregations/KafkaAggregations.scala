package shasta.telemetry.datapipeline
package core.services.aggregations

import org.slf4j.Logger
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.types._

import di.ConfigModule
import utils.logging.Slf4jLogger._
import utils.logging.PipelineLoggerExtensions.RichLogger
import core.schema.StateSchema.MAC_FORWARDING_TABLE_SCHEMA
import core.schema.ConnectionSchema.{
  CONNECTION_CAPABILITIES_SCHEMA,
  CONNECTION_CLOUD_DISCONNECTION_SCHEMA,
  CONNECTION_DISCONNECTION_SCHEMA,
  CONNECTION_PING_SCHEMA
}

trait KafkaAggregations {
  def aggregateInfraStatistics5Minutes(
      rawBatch: DataFrame,
      windowTime: String
  ): DataFrame
  def aggregateInfraTraffic5Minutes(
      rawBatch: DataFrame,
      windowTime: String
  ): DataFrame
  def aggregateInfraRadios5Minutes(
      rawBatch: DataFrame,
      windowTime: String
  ): DataFrame
  def aggregateInfraInterfaces5Minutes(
      rawBatch: DataFrame,
      windowTime: String
  ): DataFrame
  def aggregateInfraNetworks5Minutes(
      rawBatch: DataFrame,
      windowTime: String
  ): DataFrame
  def aggregateInfraUserdevices5Minutes(
      rawBatch: DataFrame,
      windowTime: String
  ): DataFrame
  def aggregateInfraStatus5Minutes(
      connectionRawDF: DataFrame
  ): DataFrame
  def aggregateInfraRadioSurvey5Minutes(
      rawBatch: DataFrame,
      windowTime: String
  ): DataFrame
  def aggregateInfraNeighbour5Minutes(
      rawBatch: DataFrame,
      windowTime: String
  ): DataFrame
  def aggregateInfraTraffic1Minute(
      rawBatch: DataFrame,
      windowTime: String
  ): DataFrame
  def newAggregateTraffic1Minute(
      rawBatch: DataFrame,
      vstackVenueDB: DataFrame,
      windowTime: String
  ): (DataFrame, DataFrame, DataFrame)
  def aggregateVenueTraffic5Minutes(
      venueTraffic1mDF: DataFrame,
      windowTime: String
  ): DataFrame
  def aggregateVenueVstackTraffic5Minutes(
      vstackVenueTraffic1mDF: DataFrame,
      windowTime: String
  ): DataFrame
  def aggregateOrgTraffic5Minutes(
      orgTraffic1mDF: DataFrame,
      windowTime: String
  ): DataFrame
}

class KafkaAggregationsImpl(configModule: ConfigModule)
    extends KafkaAggregations {
  val log: Logger = configModule.log.forName("[KafkaAggregator]")

  override def aggregateInfraStatistics5Minutes(
      rawBatch: DataFrame,
      windowTime: String
  ): DataFrame = {
    log.logInfo(
      "Aggregation Statistics: aggregation={}, windowTime={}, layer={}",
      "InfraStatistics",
      windowTime,
      "bronze"
    )
    
    val preAggDF = rawBatch
      .select(
        col("timestamp"),
        col("org_id"),
        col("venue_id"),
        col("infra_id"),
        col("infra_category"),
        col("device_serial"),
        col("state.unit.*")
      )
    
    val agg5mUnitStatsDF = preAggDF
      .groupBy(
        window(col("timestamp"), windowTime),
        col("org_id"),
        col("venue_id"),
        col("device_serial")
      )
      .agg(
        last(col("infra_id")).alias("infra_id"),
        last(col("infra_category")).cast(ByteType).alias("infra_category"),
        max(col("boottime")).alias("boot_time"),
        max(col("uptime")).alias("uptime"),
        round(avg(col("cpu_load").getItem(0).cast(DoubleType)), 6).alias("cpu_load"),
        round(min(col("cpu_load").getItem(0).cast(DoubleType)), 6).alias("min_load"),
        round(max(col("cpu_load").getItem(0).cast(DoubleType)), 6).alias("max_load"),
        round(avg(col("load").getItem(0).cast(DoubleType)), 6).alias("load_1m"),
        round(min(col("load").getItem(0).cast(DoubleType)), 6).alias("min_load_1m"),
        round(max(col("load").getItem(0).cast(DoubleType)), 6).alias("max_load_1m"),
        round(avg(col("load").getItem(1).cast(DoubleType)), 6).alias("load_5m"),
        round(avg(col("load").getItem(2).cast(DoubleType)), 6).alias("load_15m"),
        avg(col("memory.total")).cast(LongType).alias("total_memory"),
        avg(col("memory.buffered")).cast(LongType).alias("buffered_memory"),
        avg(col("memory.cached")).cast(LongType).alias("cached_memory"),
        avg(col("memory.free")).cast(LongType).alias("free_memory"),
        round(avg(col("temperature").getItem(0).cast(ShortType)), 2).alias("temperature"),
        round(min(col("temperature").getItem(0).cast(ShortType)), 2).alias("min_temperature"),
        round(max(col("temperature").getItem(0).cast(ShortType)), 2).alias("max_temperature")
      )
      .na
      .fill(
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
        col("window.start").alias("ts"),
        to_date(col("ts")).alias("dt"),
        hour(col("ts")).cast(ByteType).alias("hr"),
        col("*")
      )
      .drop(col("window"))
      .withColumnRenamed("device_serial", "mac_address")

    if (preAggDF.isEmpty) {
      log.logWarn("InfraStatistics: Empty DataFrame detected, returning empty result with schema")
      agg5mUnitStatsDF.limit(0)
    } else {
      agg5mUnitStatsDF
    }
  }

  override def aggregateInfraTraffic5Minutes(
      rawBatch: DataFrame,
      windowTime: String
  ): DataFrame = {
    log.logInfo(
      "Aggregation Statistics: aggregation={}, windowTime={}, layer={}",
      "InfraTraffic",
      windowTime,
      "bronze"
    )

    val preAggDF = rawBatch
      .filter(col("state.link-state.upstream.WAN").isNotNull)
      .select(
        col("timestamp"),
        col("org_id"),
        col("venue_id"),
        col("infra_id"),
        col("infra_category"),
        col("device_serial"),
        col("state.link-state.upstream.WAN.delta_counters").alias(
          "delta_counters"
        )
      )
    
    val agg5mLinkStateDF = preAggDF
      .groupBy(
        window(col("timestamp"), windowTime),
        col("org_id"),
        col("venue_id"),
        col("device_serial")
      )
      .agg(
        last(col("infra_id")).alias("infra_id"),
        last(col("infra_category")).cast(ByteType).alias("infra_category"),
        sum(col("delta_counters.rx_packets")).alias("num_rx_packets"),
        sum(col("delta_counters.rx_bytes")).alias("num_rx_bytes"),
        sum(col("delta_counters.rx_errors")).alias("num_rx_errors"),
        sum(col("delta_counters.tx_packets")).alias("num_tx_packets"),
        sum(col("delta_counters.tx_bytes")).alias("num_tx_bytes"),
        sum(col("delta_counters.tx_errors")).alias("num_tx_errors"),
        min(col("delta_counters.rx_bytes")).alias("min_rx_bytes"),
        max(col("delta_counters.rx_bytes")).alias("max_rx_bytes"),
        min(col("delta_counters.tx_bytes")).alias("min_tx_bytes"),
        max(col("delta_counters.tx_bytes")).alias("max_tx_bytes")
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
          "num_tx_errors",
          "min_rx_bytes",
          "max_rx_bytes",
          "min_tx_bytes",
          "max_tx_bytes"
        )
      )
      .select(
        col("window.start").alias("ts"),
        to_date(col("ts")).alias("dt"),
        hour(col("ts")).cast(ByteType).alias("hr"),
        col("*")
      )
      .drop(col("window"))
      .withColumnRenamed("device_serial", "mac_address")

    if (preAggDF.isEmpty) {
      log.logWarn("InfraTraffic: Empty DataFrame detected, returning empty result with schema")
      agg5mLinkStateDF.limit(0)
    } else {
      agg5mLinkStateDF
    }
  }

  override def aggregateInfraRadios5Minutes(
      rawBatch: DataFrame,
      windowTime: String
  ): DataFrame = {
    log.logInfo(
      "Aggregation Statistics: aggregation={}, windowTime={}, layer={}",
      "InfraRadios",
      windowTime,
      "bronze"
    )

    val preAggDF = rawBatch
      .filter(col("state.radios").isNotNull)
      .select(
        col("timestamp"),
        col("org_id"),
        col("venue_id"),
        col("infra_id"),
        col("infra_category"),
        col("device_serial"),
        explode(col("state.radios")).alias("exploded_radios")
      )
      .withColumn("band", col("exploded_radios.band").getItem(0))
    
    val agg5mRadiosStatsDF = preAggDF
      .groupBy(
        window(col("timestamp"), windowTime),
        col("org_id"),
        col("venue_id"),
        col("device_serial"),
        col("band")
      )
      .agg(
        last(col("infra_id")).alias("infra_id"),
        last(col("infra_category")).cast(ByteType).alias("infra_category"),
        last(col("exploded_radios.channel")).alias("channel"),
        last(col("exploded_radios.channel_width")).alias("channel_width"),
        avg(col("exploded_radios.tx_power")).cast(ShortType).alias("tx_power"),
        avg(col("exploded_radios.temperature"))
          .cast(ShortType)
          .alias("temperature")
      )
      .select(
        col("window.start").alias("ts"),
        to_date(col("ts")).alias("dt"),
        hour(col("ts")).cast(ByteType).alias("hr"),
        col("*")
      )
      .drop(col("window"), col("exploded_radios"))
      .withColumnRenamed("device_serial", "mac_address")

    if (preAggDF.isEmpty) {
      log.logWarn("InfraRadios: Empty DataFrame detected, returning empty result with schema")
      agg5mRadiosStatsDF.limit(0)
    } else {
      agg5mRadiosStatsDF
    }
  }

  override def aggregateInfraInterfaces5Minutes(
      rawBatch: DataFrame,
      windowTime: String
  ): DataFrame = {
    log.logInfo(
      "Aggregation Statistics: aggregation={}, windowTime={}, layer={}",
      "InfraInterfaces",
      windowTime,
      "bronze"
    )

    val windowSpec = Window
      .partitionBy("org_id", "venue_id", "device_serial", "interface_name")
      .orderBy("timestamp")

    // Step 1: Prepare DataFrame before aggregation
    val preAggDF = rawBatch
      .withColumn("exploded_interfaces", explode_outer(col("state.interfaces")))
      .withColumn("interface_name", col("exploded_interfaces.name"))
      .withColumn("tx_bytes", col("exploded_interfaces.counters.tx_bytes"))
      .withColumn("rx_bytes", col("exploded_interfaces.counters.rx_bytes"))

    // Step 2: Perform aggregation
    val agg5mInterfacesStatsDF = preAggDF
      .withColumn(
        "prev_tx_bytes",
        coalesce(
          lag("exploded_interfaces.counters.tx_bytes", 1).over(windowSpec),
          col("exploded_interfaces.counters.tx_bytes")
        )
      )
      .withColumn(
        "prev_rx_bytes",
        coalesce(
          lag("exploded_interfaces.counters.rx_bytes", 1).over(windowSpec),
          col("exploded_interfaces.counters.rx_bytes")
        )
      )
      .withColumn(
        "delta_tx_bytes",
        when(
          col("prev_tx_bytes") <= col("tx_bytes"),
          col("tx_bytes") - col("prev_tx_bytes")
        ).otherwise(col("tx_bytes"))
      )
      .withColumn(
        "delta_rx_bytes",
        when(
          col("prev_rx_bytes") <= col("rx_bytes"),
          col("rx_bytes") - col("prev_rx_bytes")
        ).otherwise(col("rx_bytes"))
      )
      .groupBy(
        window(col("timestamp"), windowTime),
        col("org_id"),
        col("venue_id"),
        col("device_serial"),
        col("exploded_interfaces.name").alias("interface_name")
      )
      .agg(
        last(col("infra_id")).alias("infra_id"),
        last(col("infra_category")).cast(ByteType).alias("infra_category"),
        sum(col("exploded_interfaces.counters.rx_packets")).alias(
          "num_rx_packets"
        ),
        sum(col("exploded_interfaces.counters.rx_bytes")).alias("num_rx_bytes"),
        sum(col("exploded_interfaces.counters.tx_packets")).alias(
          "num_tx_packets"
        ),
        sum(col("exploded_interfaces.counters.tx_bytes")).alias("num_tx_bytes"),
        sum(col("delta_tx_bytes")).alias("num_delta_tx_bytes"),
        sum(col("delta_rx_bytes")).alias("num_delta_rx_bytes"),
        min(col("delta_rx_bytes")).alias("min_delta_rx_bytes"),
        max(col("delta_rx_bytes")).alias("max_delta_rx_bytes"),
        min(col("delta_tx_bytes")).alias("min_delta_tx_bytes"),
        max(col("delta_tx_bytes")).alias("max_delta_tx_bytes")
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
          "num_delta_rx_bytes",
          "min_delta_rx_bytes",
          "max_delta_rx_bytes",
          "min_delta_tx_bytes",
          "max_delta_tx_bytes"
        )
      )
      .select(
        col("window.start").alias("ts"),
        to_date(col("ts")).alias("dt"),
        hour(col("ts")).cast(ByteType).alias("hr"),
        col("*")
      )
      .drop(col("window"), col("exploded_interfaces"))
      .withColumnRenamed("device_serial", "mac_address")

    // Step 3: Handle empty DataFrame to preserve schema
    if (preAggDF.isEmpty) {
      log.logWarn("InfraInterfaces: Empty DataFrame detected, returning empty result with schema")
      agg5mInterfacesStatsDF.limit(0)
    } else {
      agg5mInterfacesStatsDF
    }
  }

  override def aggregateInfraNetworks5Minutes(
      rawBatch: DataFrame,
      windowTime: String
  ): DataFrame = {
    log.logInfo(
      "Aggregation Statistics: aggregation={}, windowTime={}, layer={}",
      "InfraNetworks",
      windowTime,
      "bronze"
    )

    // Step 1: Prepare DataFrame before aggregation
    val preAggDF = rawBatch
      .withColumn("exploded_interfaces", explode_outer(col("state.interfaces")))
      .withColumn("exploded_ssid", explode(col("exploded_interfaces.ssids")))
      .filter(col("exploded_ssid").isNotNull)

    // Step 2: Perform aggregation
    val agg5mSSIDsStatsDF = preAggDF
      .groupBy(
        window(col("timestamp"), windowTime),
        col("org_id"),
        col("venue_id"),
        col("device_serial"),
        col("exploded_ssid.cloud-id").cast(IntegerType).alias("network_id"),
        col("exploded_ssid.bssid").alias("bssid"),
        col("exploded_ssid.band")
      )
      .agg(
        last(col("infra_id")).alias("infra_id"),
        last(col("infra_category")).cast(ByteType).alias("infra_category"),
        last(col("exploded_ssid.mode")).alias("mode"),
        last(col("exploded_ssid.ssid")).alias("ssid"),
        sum(col("exploded_ssid.delta_counters.collisions")).alias(
          "num_collisions"
        ),
        sum(col("exploded_ssid.delta_counters.multicast")).alias(
          "num_multicast"
        ),
        sum(col("exploded_ssid.delta_counters.rx_packets")).alias(
          "num_rx_packets"
        ),
        sum(col("exploded_ssid.delta_counters.rx_bytes")).alias("num_rx_bytes"),
        sum(col("exploded_ssid.delta_counters.rx_dropped")).alias(
          "num_rx_dropped"
        ),
        sum(col("exploded_ssid.delta_counters.rx_errors")).alias(
          "num_rx_errors"
        ),
        sum(col("exploded_ssid.delta_counters.tx_packets")).alias(
          "num_tx_packets"
        ),
        sum(col("exploded_ssid.delta_counters.tx_bytes")).alias("num_tx_bytes"),
        sum(col("exploded_ssid.delta_counters.tx_dropped")).alias(
          "num_tx_dropped"
        ),
        sum(col("exploded_ssid.delta_counters.tx_errors")).alias(
          "num_tx_errors"
        ),
        sum(col("exploded_ssid.delta_counters.tx_failed")).alias(
          "num_tx_failed"
        ),
        sum(col("exploded_ssid.delta_counters.tx_retries")).alias(
          "num_tx_retries"
        ),
        min(col("exploded_ssid.delta_counters.rx_bytes")).alias("min_rx_bytes"),
        max(col("exploded_ssid.delta_counters.rx_bytes")).alias("max_rx_bytes"),
        min(col("exploded_ssid.delta_counters.tx_bytes")).alias("min_tx_bytes"),
        max(col("exploded_ssid.delta_counters.tx_bytes")).alias("max_tx_bytes")
      )
      .na
      .fill(
        0,
        Seq(
          "num_collisions",
          "num_multicast",
          "num_rx_packets",
          "num_rx_bytes",
          "num_rx_dropped",
          "num_rx_errors",
          "num_tx_packets",
          "num_tx_bytes",
          "num_tx_dropped",
          "num_tx_errors",
          "num_tx_failed",
          "num_tx_retries",
          "min_rx_bytes",
          "max_rx_bytes",
          "min_tx_bytes",
          "max_tx_bytes"
        )
      )
      .select(
        col("window.start").alias("ts"),
        to_date(col("ts")).alias("dt"),
        hour(col("ts")).cast(ByteType).alias("hr"),
        col("*")
      )
      .drop(col("window"), col("exploded_interfaces"), col("exploded_ssid"))
      .withColumnRenamed("device_serial", "mac_address")

    // Step 3: Handle empty DataFrame to preserve schema
    if (preAggDF.isEmpty) {
      log.logWarn("InfraNetworks: Empty DataFrame detected, returning empty result with schema")
      agg5mSSIDsStatsDF.limit(0)
    } else {
      agg5mSSIDsStatsDF
    }
  }

  override def aggregateInfraUserdevices5Minutes(
      rawBatch: DataFrame,
      windowTime: String
  ): DataFrame = {
    log.logInfo(
      "Aggregation Statistics: aggregation={}, windowTime={}, layer={}",
      "InfraUserDevices",
      windowTime,
      "bronze"
    )

    val windowSpec = Window.partitionBy("ts", "device_serial", "mac").orderBy("connected")

    // WIRELESS CLIENTS - From state.interfaces.ssids.associations
    val wirelessClientsDF = rawBatch
      .withColumn("exploded_interfaces", explode_outer(col("state.interfaces")))
      .withColumn("exploded_ssid", explode(col("exploded_interfaces.ssids")))
      .withColumn(
        "exploded_associations",
        explode(col("exploded_ssid.associations"))
      )
      .drop(col("exploded_interfaces"))
      .select(
        col("timestamp"),
        col("org_id"),
        col("venue_id"),
        col("infra_id"),
        col("infra_category"),
        col("device_serial"),
        col("exploded_ssid.ssid"),
        col("exploded_ssid.band"),
        col("exploded_ssid.cloud-id").cast(IntegerType).alias("network_id"),
        col("exploded_associations.bssid"),
        col("exploded_associations.connected"),
        col("exploded_associations.tx_duration"),
        col("exploded_associations.rx_duration"),
        col("exploded_associations.delta_counters.tx_bytes"),
        col("exploded_associations.delta_counters.tx_packets"),
        col("exploded_associations.delta_counters.tx_failed"),
        col("exploded_associations.delta_counters.tx_retries"),
        col("exploded_associations.delta_counters.rx_bytes"),
        col("exploded_associations.delta_counters.rx_packets"),
        col("exploded_associations.rx_rate.bitrate").alias("rx_bitrate"),
        col("exploded_associations.rx_rate.chwidth").alias("rx_chwidth"),
        col("exploded_associations.tx_rate.bitrate").alias("tx_bitrate"),
        col("exploded_associations.tx_rate.chwidth").alias("tx_chwidth"),
        col("exploded_associations.station").alias("mac"),
        col("exploded_associations.rssi").alias("rssi"),
        col("exploded_associations.ack_signal").alias("ack_signal"),
        col("exploded_associations.ack_signal_avg").alias("ack_signal_avg")
      )
      .drop(
        col("exploded_interfaces"),
        col("exploded_ssid"),
        col("exploded_associations")
      )

    var agg5mWirelessUEStatsDF = wirelessClientsDF
      .groupBy(
        window(col("timestamp"), windowTime),
        col("org_id"),
        col("venue_id"),
        col("device_serial"),
        col("network_id"),
        col("band"),
        col("mac")
      )
      .agg(
        max(col("timestamp")).cast(TimestampType).alias("last_connected_ts"),
        last(col("infra_id")).alias("infra_id"),
        last(col("infra_category")).cast(ByteType).alias("infra_category"),
        last(col("ssid")).alias("ssid"),
        last(col("bssid")).alias("bssid"),
        max(col("connected")).alias("connected"),
        max(col("tx_duration")).alias("tx_duration"),
        max(col("rx_duration")).alias("rx_duration"),
        sum(col("tx_bytes")).alias("tx_bytes"),
        min(col("tx_bytes")).alias("min_tx_bytes"),
        max(col("tx_bytes")).alias("max_tx_bytes"),
        sum(col("rx_bytes")).alias("rx_bytes"),
        min(col("rx_bytes")).alias("min_rx_bytes"),
        max(col("rx_bytes")).alias("max_rx_bytes"),
        sum(col("tx_packets")).alias("tx_packets"),
        sum(col("tx_failed")).alias("tx_failed"),
        sum(col("tx_retries")).alias("tx_retries"),
        sum(col("rx_packets")).alias("rx_packets"),
        min(col("rssi")).alias("rssi_min"),
        max(col("rssi")).alias("rssi_max"),
        avg(col("rssi")).alias("rssi_avg"),
        min(col("ack_signal")).alias("ack_rssi_min"),
        max(col("ack_signal")).alias("ack_rssi_max"),
        avg(col("ack_signal_avg")).alias("ack_rssi_avg"),
        min(col("tx_bitrate")).alias("tx_phyrate_min"),
        max(col("tx_bitrate")).alias("tx_phyrate_max"),
        avg(col("tx_bitrate")).alias("tx_phyrate_avg"),
        min(col("rx_bitrate")).alias("rx_phyrate_min"),
        max(col("rx_bitrate")).alias("rx_phyrate_max"),
        avg(col("rx_bitrate")).alias("rx_phyrate_avg"),
        min(col("tx_chwidth")).alias("tx_chwidth_min"),
        max(col("tx_chwidth")).alias("tx_chwidth_max"),
        min(col("rx_chwidth")).alias("rx_chwidth_min"),
        max(col("rx_chwidth")).alias("rx_chwidth_max")
      )
      .na
      .fill(
        0,
        Seq(
          "tx_duration",
          "rx_duration",
          "tx_bytes",
          "min_tx_bytes",
          "max_tx_bytes",
          "rx_bytes",
          "min_rx_bytes",
          "max_rx_bytes",
          "tx_packets",
          "tx_failed",
          "tx_retries",
          "rx_packets",
          "rssi_min",
          "rssi_max",
          "rssi_avg",
          "ack_rssi_min",
          "ack_rssi_max",
          "ack_rssi_avg",
          "tx_phyrate_min",
          "tx_phyrate_max",
          "tx_phyrate_avg",
          "rx_phyrate_min",
          "rx_phyrate_max",
          "rx_phyrate_avg",
          "tx_chwidth_min",
          "tx_chwidth_max",
          "rx_chwidth_min",
          "rx_chwidth_max"
        )
      )
      .select(
        col("window.start").alias("ts"),
        to_date(col("ts")).alias("dt"),
        hour(col("ts")).cast(ByteType).alias("hr"),
        lit("wireless").alias("connection_type"),
        col("*")
      )
      .drop(col("window"))
      .withColumn("port", lit(null))
      .withColumn("vlan", lit(null))

    agg5mWirelessUEStatsDF = agg5mWirelessUEStatsDF
      .withColumn("row_number", row_number.over(windowSpec))
      .where("row_number == 1")
      .drop(col("row_number"))

    // WIRED CLIENTS (AP) - From state.interfaces.clients with LAN ports
    val wiredClientsDF = rawBatch
      .withColumn("exploded_interfaces", explode_outer(col("state.interfaces")))
      .withColumn(
        "exploded_clients",
        explode(col("exploded_interfaces.clients"))
      )
      .drop(col("exploded_interfaces"))
      .select(
        col("timestamp"),
        col("org_id"),
        col("venue_id"),
        col("infra_id"),
        col("infra_category"),
        col("device_serial"),
        col("exploded_clients.mac"),
        col("exploded_clients.ports")
      )
      .drop(col("exploded_interfaces"), col("exploded_clients"))
      .filter(
        col("ports").isNotNull && lower(concat_ws(",", col("ports")))
          .ilike("lan%")
      )

    val agg5mWiredUEStatsDF = wiredClientsDF
      .groupBy(
        window(col("timestamp"), windowTime),
        col("org_id"),
        col("venue_id"),
        col("device_serial"),
        col("mac")
      )
      .agg(
        last(col("infra_id")).alias("infra_id"),
        last(col("infra_category")).cast(ByteType).alias("infra_category"),
        max(col("timestamp")).cast(TimestampType).alias("last_connected_ts")
      )
      .select(
        col("window.start").alias("ts"),
        to_date(col("ts")).alias("dt"),
        hour(col("ts")).cast(ByteType).alias("hr"),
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
      .withColumn("min_tx_bytes", lit(null))
      .withColumn("max_tx_bytes", lit(null))
      .withColumn("rx_bytes", lit(null))
      .withColumn("min_rx_bytes", lit(null))
      .withColumn("max_rx_bytes", lit(null))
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
      .withColumn("port", lit(null))
      .withColumn("vlan", lit(null))

    // WIRED CLIENTS (SWITCH) - From state.mac-forwarding-table or state.mac-address-list
    val switchWiredClientsDF = rawBatch
      .withColumn(
        "wired-mac-list",
        when(
          col("state.mac-forwarding-table").isNotNull,
          col("state.mac-forwarding-table")
        )
          .when(
            col("state.mac-address-list").isNotNull,
            col("state.mac-address-list")
          )
          .otherwise(lit(null))
      )
      .select(
        col("org_id"),
        col("venue_id"),
        col("infra_id"),
        col("infra_category"),
        col("device_serial"),
        col("timestamp"),
        explode(
          map_filter(col("wired-mac-list"), (k, v) => !k.equalTo("overflow"))
            .as("wired-mac-list")
        ).as(List("port", "value"))
      )
      .select(
        col("org_id"),
        col("venue_id"),
        col("infra_id"),
        col("infra_category"),
        col("device_serial"),
        col("timestamp"),
        col("port"),
        explode(
          from_json(col("value"), MAC_FORWARDING_TABLE_SCHEMA).alias("value")
        ).as(List("vlan", "macs"))
      )
      .select(
        col("org_id"),
        col("venue_id"),
        col("infra_id"),
        col("infra_category"),
        col("device_serial"),
        col("timestamp"),
        col("port"),
        col("vlan"),
        explode(col("macs")).alias("mac")
      )

    val agg5mSwitchWiredClientsDF = switchWiredClientsDF
      .groupBy(
        window(col("timestamp"), windowTime),
        col("org_id"),
        col("venue_id"),
        col("device_serial"),
        col("mac")
      )
      .agg(
        last(col("infra_id")).alias("infra_id"),
        last(col("infra_category")).cast(ByteType).alias("infra_category"),
        max(col("timestamp")).cast(TimestampType).alias("last_connected_ts"),
        last(col("port")).alias("port"),
        last(col("vlan")).alias("vlan")
      )
      .select(
        col("window.start").alias("ts"),
        to_date(col("ts")).alias("dt"),
        hour(col("ts")).cast(ByteType).alias("hr"),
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
      .withColumn("min_tx_bytes", lit(null))
      .withColumn("max_tx_bytes", lit(null))
      .withColumn("rx_bytes", lit(null))
      .withColumn("min_rx_bytes", lit(null))
      .withColumn("max_rx_bytes", lit(null))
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

    // UNION ALL THREE CLIENT TYPES
    val aggUEStatsDF = agg5mWirelessUEStatsDF
      .unionByName(agg5mWiredUEStatsDF)
      .unionByName(agg5mSwitchWiredClientsDF)
      .withColumnRenamed("device_serial", "mac_address")

    if (aggUEStatsDF.isEmpty) {
      log.logWarn("InfraStatus: Empty DataFrame detected, returning empty result with schema")
      aggUEStatsDF.limit(0)
    } else {
      aggUEStatsDF
    }
  }

  override def aggregateInfraStatus5Minutes(
      connectionRawDF: DataFrame
  ): DataFrame = {
    log.logInfo(
      "Aggregation Statistics: aggregation={}, windowTime={}, layer={}",
      "InfraStatus",
      "5 minute",
      "bronze"
    )

    val windowSpec = Window.partitionBy("device_serial").orderBy("timestamp")

    val connectionStructuredDF = connectionRawDF
      .withColumn(
        "ping",
        when(
          col("payload").contains("ping"),
          from_json(col("payload"), CONNECTION_PING_SCHEMA)
        )
          .otherwise(lit(null))
      )
      .withColumn(
        "disconnection",
        when(
          col("payload").contains("disconnection"),
          from_json(col("payload"), CONNECTION_DISCONNECTION_SCHEMA)
        )
          .otherwise(lit(null))
      )
      .withColumn(
        "cloud_disconnection",
        when(
          col("payload").contains("cloud_disconnection"),
          from_json(col("payload"), CONNECTION_CLOUD_DISCONNECTION_SCHEMA)
        )
          .otherwise(lit(null))
      )
      .withColumn(
        "capabilities",
        when(
          col("payload").contains("capabilities"),
          from_json(col("payload"), CONNECTION_CAPABILITIES_SCHEMA)
        )
          .otherwise(lit(null))
      )
      .withColumnRenamed("capabilities.capabilities.serial", "serialNumber")
      .withColumn(
        "device_serial",
        when(
          col("ping.ping.serialNumber").isNotNull,
          col("ping.ping.serialNumber")
        )
          .when(
            col("disconnection.disconnection.serialNumber").isNotNull,
            col("disconnection.disconnection.serialNumber")
          )
          .when(
            col(
              "cloud_disconnection.cloud_disconnection.serialNumber"
            ).isNotNull,
            col("cloud_disconnection.cloud_disconnection.serialNumber")
          )
          .when(
            col("capabilities.serial").isNotNull,
            col("capabilities.serial")
          )
      )
      .withColumn(
        "timestamp",
        when(col("ping.ping.timestamp").isNotNull, col("ping.ping.timestamp"))
          .when(
            col("disconnection.disconnection.timestamp").isNotNull,
            col("disconnection.disconnection.timestamp")
          )
          .when(
            col("cloud_disconnection.cloud_disconnection.timestamp").isNotNull,
            col("cloud_disconnection.cloud_disconnection.timestamp")
          )
          .when(
            col("capabilities.timestamp").isNotNull,
            col("capabilities.timestamp")
          )
      )
      .withColumn(
        "device_status",
        when(col("ping").isNotNull, lit("connected"))
          .when(col("disconnection").isNotNull, lit("disconnected"))
          .when(col("cloud_disconnection").isNotNull, lit("disconnected"))
          .when(col("capabilities").isNotNull, lit("connected"))
      )
      .withColumn(
        "cloud-header",
        when(col("ping.cloud-header").isNotNull, col("ping.cloud-header"))
          .when(
            col("disconnection.cloud-header").isNotNull,
            col("disconnection.cloud-header")
          )
          .when(
            col("cloud_disconnection.cloud-header").isNotNull,
            col("cloud_disconnection.cloud-header")
          )
          .when(
            col("capabilities.cloud-header").isNotNull,
            col("capabilities.cloud-header")
          )
          .otherwise(lit(null))
      )
      .withColumn("device_serial", lower(col("device_serial")))
      .withColumn(
        "timestamp",
        from_unixtime(col("timestamp")).cast(TimestampType)
      )
      .withColumn("prev_status", lag("device_status", 1).over(windowSpec))
      .filter(
        col("device_status") =!= col("prev_status") || col("prev_status").isNull
      )
      .withColumn("dt", to_date(col("timestamp")))
      .select(
        col("cloud-header.shasta-org").cast(IntegerType).alias("org_id"),
        col("cloud-header.shasta-venue").cast(IntegerType).alias("venue_id"),
        col("cloud-header.shasta-infra").cast(IntegerType).alias("infra_id"),
        col("cloud-header.shasta-infra-category")
          .cast(ByteType)
          .alias("infra_category"),
        col("device_serial"),
        col("device_status"),
        col("timestamp").alias("ts"),
        col("dt")
      )
      .withColumn("hr", hour(col("ts")).cast(ByteType))
      .drop(col("cloud-header"))
      .withColumnRenamed("device_serial", "mac_address")

    // Step 3: Handle empty DataFrame to preserve schema
    if (connectionStructuredDF.isEmpty) {
      log.logWarn("InfraStatus: Empty DataFrame detected, returning empty result with schema")
      connectionStructuredDF.limit(0)
    } else {
      connectionStructuredDF
    }
  }

  override def aggregateInfraRadioSurvey5Minutes(
      rawBatch: DataFrame,
      windowTime: String
  ): DataFrame = {
    log.logInfo(
      "Aggregation Statistics: aggregation={}, windowTime={}, layer={}",
      "InfraRadioSurvey",
      windowTime,
      "bronze"
    )

    // Step 1: Prepare DataFrame before aggregation
    val preAggDF = rawBatch
      .filter(col("state.radios").isNotNull)
      .select(
        col("timestamp"),
        col("org_id"),
        col("venue_id"),
        col("infra_id"),
        col("infra_category"),
        col("device_serial"),
        explode(col("state.radios")).alias("exploded_radios")
      )
      .withColumn("band", col("exploded_radios.band").getItem(0))
      .withColumn("survey", col("exploded_radios.survey"))
      .select(
        col("*"),
        explode(col("survey")).alias("exploded_survey")
      )
      .withColumn("on_chan",
        coalesce(
          col("exploded_survey.`on-chan`"),
          col("exploded_survey.on_chan")
        )
      )
      .where(col("on_chan") === true)

    // Step 2: Perform aggregation
    val agg5mRadioSurveyStatsDF = preAggDF
      .withColumn("active_ms", col("exploded_survey.active_ms"))
      .withColumn("busy_ms", col("exploded_survey.busy_ms"))
      .withColumn("busy_rx_ms", col("exploded_survey.busy_rx_ms"))
      .withColumn("busy_tx_ms", col("exploded_survey.busy_tx_ms"))
      .withColumn("busy_pct", col("exploded_survey.busy_pct"))
      .withColumn("busy_self_ms", col("exploded_survey.busy_self_ms"))
      .withColumn("busy_transmit_pct", col("exploded_survey.busy_transmit_pct"))
      .withColumn("noise_floor", col("exploded_survey.noise_floor"))
      .withColumn("rrm_airtime_pct", col("exploded_survey.rrm_airtime_pct"))
      .withColumn(
        "last_on_chan_secs_ago",
        col("exploded_survey.last_on_chan_secs_ago")
      )
      .withColumn("channel", col("exploded_survey.channel"))
      .na
      .fill(
        0,
        Seq(
          "active_ms",
          "busy_ms",
          "busy_rx_ms",
          "busy_tx_ms",
          "busy_pct",
          "busy_self_ms",
          "busy_transmit_pct",
          "noise_floor",
          "rrm_airtime_pct",
          "last_on_chan_secs_ago"
        )
      )
      .groupBy(
        window(col("timestamp"), windowTime),
        col("org_id"),
        col("venue_id"),
        col("device_serial"),
        col("band"),
        col("channel")
      )
      .agg(
        last(col("infra_id")).alias("infra_id"),
        last(col("infra_category")).cast(ByteType).alias("infra_category"),
        sum(col("active_ms")).alias("active_ms"),
        sum(col("busy_ms")).alias("busy_ms"),
        sum(col("busy_rx_ms")).alias("busy_rx_ms"),
        sum(col("busy_tx_ms")).alias("busy_tx_ms"),
        collect_set(col("channel")).alias("channels"),
        round(avg(col("busy_pct")), 6).alias("busy_pct"),
        sum(col("busy_self_ms")).alias("busy_self_ms"),
        round(avg(col("busy_transmit_pct")), 6).alias("busy_transmit_pct"),
        sum(col("noise_floor")).alias("noise_floor"),
        round(avg(col("rrm_airtime_pct")), 6).alias("rrm_airtime_pct"),
        last(col("last_on_chan_secs_ago")).alias("last_on_chan_secs_ago")
      )
      .select(
        col("window.start").alias("ts"),
        to_date(col("ts")).alias("dt"),
        hour(col("ts")).cast(ByteType).alias("hr"),
        col("*")
      )
      .drop(col("window"), col("exploded_radios"), col("exploded_survey"))
      .withColumnRenamed("device_serial", "mac_address")

    // Step 3: Handle empty DataFrame to preserve schema
    if (preAggDF.isEmpty) {
      log.logWarn("InfraRadioSurvey: Empty DataFrame detected, returning empty result with schema")
      agg5mRadioSurveyStatsDF.limit(0)
    } else {
      agg5mRadioSurveyStatsDF
    }
  }

  override def aggregateInfraNeighbour5Minutes(
      rawBatch: DataFrame,
      windowTime: String
  ): DataFrame = {
    log.logInfo(
      "Aggregation Statistics: aggregation={}, windowTime={}, layer={}",
      "InfraNeighbours",
      windowTime,
      "bronze"
    )

    // Step 1: Prepare DataFrame before aggregation
    val preAggDF = rawBatch
      .filter(col("state.radios").isNotNull)
      .select(
        col("timestamp").cast(TimestampType),
        col("org_id"),
        col("venue_id"),
        col("infra_id"),
        explode(col("state.radios")).alias("exploded_radios")
      )
      .withColumn("band", col("exploded_radios.band").getItem(0))
      .withColumn("neighbors", col("exploded_radios.neighbors"))
      .drop("exploded_radios")
      .select(
        col("timestamp").alias("ts"),
        col("org_id"),
        col("venue_id"),
        col("infra_id"),
        col("band"),
        explode(col("neighbors"))
      )
      .withColumn("ssid", col("key"))
      .withColumn("value", explode(col("value")))
      .withColumn("bssid", col("value.bssid"))
      .withColumn("channel", col("value.channel"))
      .withColumn("in_network", col("value.in_network"))
      .withColumn("last_seen_secs_ago", col("value.last_seen_secs_ago"))
      .withColumn("rssi", col("value.rssi"))
      .withColumn("dt", to_date(col("ts")))
      .withColumn("hr", hour(col("ts")).cast(ByteType))
      .drop("key", "value")
      .where(
        (unix_timestamp(col("ts")) - col(
          "last_seen_secs_ago"
        )) >= (unix_timestamp(col("ts")) - unix_timestamp(col("ts")) % 300)
      )

// println("raw neighbour----------------------")
// preAggDF.show(1000, truncate = false)
// println("=11111111==============")

      var agg5mStatsNeighbourDF = preAggDF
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
          min(col("rssi")).as("rssi_min"),
          max(col("rssi")).as("rssi_max"),
          round(avg(col("rssi")), 6).as("rssi_avg"),
          last(col("in_network")).as("in_network"),
          last(col("last_seen_secs_ago")).as("last_seen_secs_ago"),
          // collect_set(col("channel")).as("channels"),
          // collect_list(col("channel")).as("channels_array"),
          last(col("channel")).as("last_channel")
        )
        .select(
          col("window.start").alias("ts"),
          to_date(col("ts")).alias("dt"),
          hour(col("ts")).cast(ByteType).alias("hr"),
          col("*")
        )
        .drop(col("window"))



    // Step 2: Handle empty DataFrame to preserve schema
    (
      if (agg5mStatsNeighbourDF.isEmpty) {
      log.logWarn("InfraNeighbour: Empty DataFrame detected, returning empty result with schema")
      agg5mStatsNeighbourDF.limit(0)  // Empty DF with correct schema
      } else {
        agg5mStatsNeighbourDF
      }
    )
  }

  override def aggregateInfraTraffic1Minute(
      rawBatch: DataFrame,
      windowTime: String
  ): DataFrame = {
    log.logInfo(
      "Aggregation Statistics: aggregation={}, windowTime={}, layer={}",
      "InfraTraffic1Min",
      windowTime,
      "bronze"
    )

    val windowSpec = Window
      .partitionBy("org_id", "venue_id", "device_serial")
      .orderBy("timestamp")

    val filteredBatch = rawBatch
      .filter(
        col("state.interfaces").isNotNull && 
        size(col("state.interfaces")) > 0
      )

    // SWITCH TRAFFIC - From state.interfaces with delta calculations
    val agg1mSwitchTrafficDF = filteredBatch
      .withColumn("exploded_interfaces", explode_outer(col("state.interfaces")))
      .withColumn("interface_name", col("exploded_interfaces.name"))
      .withColumn("tx_bytes", col("exploded_interfaces.counters.tx_bytes"))
      .withColumn("rx_bytes", col("exploded_interfaces.counters.rx_bytes"))
      .withColumn(
        "prev_tx_bytes",
        coalesce(
          lag("exploded_interfaces.counters.tx_bytes", 1).over(windowSpec),
          col("exploded_interfaces.counters.tx_bytes")
        )
      )
      .withColumn(
        "prev_rx_bytes",
        coalesce(
          lag("exploded_interfaces.counters.rx_bytes", 1).over(windowSpec),
          col("exploded_interfaces.counters.rx_bytes")
        )
      )
      .withColumn(
        "delta_tx_bytes",
        when(
          col("prev_tx_bytes") <= col("tx_bytes"),
          col("tx_bytes") - col("prev_tx_bytes")
        ).otherwise(col("tx_bytes"))
      )
      .withColumn(
        "delta_rx_bytes",
        when(
          col("prev_rx_bytes") <= col("rx_bytes"),
          col("rx_bytes") - col("prev_rx_bytes")
        ).otherwise(col("rx_bytes"))
      )
      .groupBy(
        window(col("timestamp"), windowTime),
        col("org_id"),
        col("venue_id"),
        col("device_serial")
      )
      .agg(
        last(col("infra_id")).alias("infra_id"),
        last(col("infra_category")).cast(ByteType).alias("infra_category"),
        round(sum(col("delta_tx_bytes")) / (1000 * 1000), 6).alias(
          "num_tx_bytes"
        ),
        round(sum(col("delta_rx_bytes")) / (1000 * 1000), 6).alias(
          "num_rx_bytes"
        )
      )
      .filter(col("infra_category") === 2)
      .select(col("window.start").alias("ts"), col("*"))
      .na
      .fill(0, Seq("num_tx_bytes", "num_rx_bytes"))
      .drop(col("window"), col("exploded_interfaces"))

    // AP TRAFFIC - From state.link-state.upstream.WAN
    val agg1mAPTrafficDF = rawBatch
      .filter(col("state.link-state.upstream.WAN").isNotNull)
      .select(
        col("timestamp"),
        col("org_id"),
        col("venue_id"),
        col("infra_id"),
        col("infra_category"),
        col("device_serial"),
        col("state.link-state.upstream.WAN.delta_counters").alias(
          "delta_counters"
        )
      )
      .groupBy(
        window(col("timestamp"), windowTime),
        col("org_id"),
        col("venue_id"),
        col("device_serial")
      )
      .agg(
        last(col("infra_id")).alias("infra_id"),
        last(col("infra_category")).cast(ByteType).alias("infra_category"),
        round(sum(col("delta_counters.rx_bytes")) / (1000 * 1000), 6)
          .alias("num_rx_bytes"),
        round(sum(col("delta_counters.tx_bytes")) / (1000 * 1000), 6)
          .alias("num_tx_bytes")
      )
      .select(col("window.start").alias("ts"), col("*"))
      .na
      .fill(0, Seq("num_rx_bytes", "num_tx_bytes"))
      .drop(col("window"))

    // UNION BOTH TRAFFIC TYPES - Return infra-level 1-minute traffic
    agg1mSwitchTrafficDF
      .unionByName(agg1mAPTrafficDF)
      .filter(
        col("org_id").isNotNull && col("venue_id").isNotNull && col(
          "device_serial"
        ).isNotNull
      )
  }

  override def newAggregateTraffic1Minute(
      rawBatch: DataFrame,
      vstackVenueDB: DataFrame,
      windowTime: String
  ): (DataFrame, DataFrame, DataFrame) = {
    val infraTrafficDF = aggregateInfraTraffic1Minute(rawBatch, windowTime)

    // Venue level aggregation
    val venueTrafficDF = infraTrafficDF
      .groupBy(col("ts"), col("org_id"), col("venue_id"))
      .agg(
        sum(col("num_rx_bytes")).alias("num_rx_bytes"),
        sum(col("num_tx_bytes")).alias("num_tx_bytes")
      )
      .na
      .fill(0, Seq("num_rx_bytes", "num_tx_bytes"))

    // Org level aggregation
    val orgTrafficDF = infraTrafficDF
      .groupBy(col("ts"), col("org_id"))
      .agg(
        sum(col("num_rx_bytes")).alias("num_rx_bytes"),
        sum(col("num_tx_bytes")).alias("num_tx_bytes")
      )
      .na
      .fill(0, Seq("num_rx_bytes", "num_tx_bytes"))

    // Venue Vstack aggregation
    val infraSwitchTrafficDF = infraTrafficDF.filter(col("infra_category") === 2)
    val vstackVenueTrafficDF = infraSwitchTrafficDF
      .as("infraSwitchTrafficDF")
      .join(
        vstackVenueDB.as("vstackVenueDB"),
        col("infraSwitchTrafficDF.venue_id") === col("vstackVenueDB.venue_id") &&
          col("infraSwitchTrafficDF.org_id") === col("vstackVenueDB.org_id"),
          "inner"
      )
      .groupBy(col("ts"), col("infraSwitchTrafficDF.org_id"), col("infraSwitchTrafficDF.venue_id"))
      .agg(
        sum(col("num_rx_bytes")).alias("num_rx_bytes"),
        sum(col("num_tx_bytes")).alias("num_tx_bytes")
      )
      .na
      .fill(0, Seq("num_rx_bytes", "num_tx_bytes"))
      .drop(
        col("vstackVenueDB.venue_id"),
        col("vstackVenueDB.org_id")
      )
    (venueTrafficDF, orgTrafficDF, vstackVenueTrafficDF)
  }

  override def aggregateVenueTraffic5Minutes(
      venueTraffic1mDF: DataFrame,
      windowTime: String
  ): DataFrame = {
    log.logInfo(
      "Aggregation Statistics: aggregation={}, windowTime={}, layer={}",
      "VenueTraffic",
      windowTime,
      "bronze"
    )

    // Step 1: Perform aggregation
    val agg5mVenueTrafficDF = venueTraffic1mDF
      .groupBy(
        window(col("ts"), windowTime),
        col("org_id"),
        col("venue_id")
      )
      .agg(
        avg(col("num_rx_bytes")).alias("avg_rx_bytes"),
        avg(col("num_tx_bytes")).alias("avg_tx_bytes"),
        min(col("num_rx_bytes")).alias("min_rx_bytes"),
        min(col("num_tx_bytes")).alias("min_tx_bytes"),
        max(col("num_rx_bytes")).alias("max_rx_bytes"),
        max(col("num_tx_bytes")).alias("max_tx_bytes"),
        sum(col("num_rx_bytes")).alias("total_rx_bytes"),
        sum(col("num_tx_bytes")).alias("total_tx_bytes")  
      )
      .na
      .fill(0)
      .select(
        col("window.start").alias("ts"),
        to_date(col("ts")).alias("dt"),
        hour(col("ts")).cast(ByteType).alias("hr"),
        col("*")
      )
      .drop(col("window"))

    // Step 2: Handle empty DataFrame to preserve schema
    if (venueTraffic1mDF.isEmpty) {
      log.logWarn("VenueTraffic: Empty DataFrame detected, returning empty result with schema")
      agg5mVenueTrafficDF.limit(0)
    } else {
      agg5mVenueTrafficDF
    }
  }

  override def aggregateVenueVstackTraffic5Minutes(
      vstackVenueTraffic1mDF: DataFrame,
      windowTime: String
      ): DataFrame = {
    log.logInfo(
      "Aggregation Statistics: aggregation={}, windowTime={}, layer={}",
      "VenueVstackTraffic",
      windowTime,
      "bronze"
    )

    // Step 1: Perform aggregation
    val agg5mVstackVenueTrafficDF = vstackVenueTraffic1mDF
      .groupBy(
        window(col("ts"), windowTime),
        col("org_id"),
        col("venue_id")
      )
      .agg(
        avg(col("num_rx_bytes")).alias("avg_rx_bytes"),
        avg(col("num_tx_bytes")).alias("avg_tx_bytes"),
        min(col("num_rx_bytes")).alias("min_rx_bytes"),
        min(col("num_tx_bytes")).alias("min_tx_bytes"),
        max(col("num_rx_bytes")).alias("max_rx_bytes"),
        max(col("num_tx_bytes")).alias("max_tx_bytes"),
        sum(col("num_rx_bytes")).alias("total_rx_bytes"),
        sum(col("num_tx_bytes")).alias("total_tx_bytes")
      )
      .na
      .fill(0)
      .select(
        col("window.start").alias("ts"),
        to_date(col("ts")).alias("dt"),
        hour(col("ts")).cast(ByteType).alias("hr"),
        col("*")
      )
      .drop(col("window"))

    // Step 2: Handle empty DataFrame to preserve schema
    if (vstackVenueTraffic1mDF.isEmpty) {
      log.logWarn("VenueVstackTraffic: Empty DataFrame detected, returning empty result with schema")
      agg5mVstackVenueTrafficDF.limit(0)
    } else {
      agg5mVstackVenueTrafficDF
    }
  }

  override def aggregateOrgTraffic5Minutes(
      orgTraffic1mDF: DataFrame,
      windowTime: String
  ): DataFrame = {
    log.logInfo(
      "Aggregation Statistics: aggregation={}, windowTime={}, layer={}",
      "OrgTraffic",
      windowTime,
      "bronze"
    )

    // Step 1: Perform aggregation
    val agg5mOrgTrafficDF = orgTraffic1mDF
      .groupBy(
        window(col("ts"), windowTime),
        col("org_id")
      )
      .agg(
        avg(col("num_rx_bytes")).alias("avg_rx_bytes"),
        avg(col("num_tx_bytes")).alias("avg_tx_bytes"),
        min(col("num_rx_bytes")).alias("min_rx_bytes"),
        min(col("num_tx_bytes")).alias("min_tx_bytes"),
        max(col("num_rx_bytes")).alias("max_rx_bytes"),
        max(col("num_tx_bytes")).alias("max_tx_bytes"),
        sum(col("num_rx_bytes")).alias("total_rx_bytes"),
        sum(col("num_tx_bytes")).alias("total_tx_bytes")
      )
      .na
      .fill(
        0,
        Seq(
          "avg_rx_bytes",
          "avg_tx_bytes",
          "min_rx_bytes",
          "min_tx_bytes",
          "max_rx_bytes",
          "max_tx_bytes",
          "total_rx_bytes",
          "total_tx_bytes"          
        )
      )
      .select(
        col("window.start").alias("ts"),
        to_date(col("ts")).alias("dt"),
        hour(col("ts")).cast(ByteType).alias("hr"),
        col("*")
      )
      .drop(col("window"))

    // Step 2: Handle empty DataFrame to preserve schema
    if (orgTraffic1mDF.isEmpty) {
      log.logWarn("OrgTraffic: Empty DataFrame detected, returning empty result with schema")
      agg5mOrgTrafficDF.limit(0)
    } else {
      agg5mOrgTrafficDF
    }
  }

}

object KafkaAggregations {
  def apply(configModule: ConfigModule): KafkaAggregations =
    new KafkaAggregationsImpl(configModule)
}
