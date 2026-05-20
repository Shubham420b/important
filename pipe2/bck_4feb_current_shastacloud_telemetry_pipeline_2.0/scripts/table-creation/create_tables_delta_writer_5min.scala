package shasta.telemetry.datapipeline
package scripts.tablecreation

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.types._
import io.delta.tables.DeltaTable

/**
 * Production-Grade Table Creation Script for BatchDeltaWriter5Minute
 * 
 * This script creates all Delta Lake Silver layer tables used by BatchDeltaWriter5Minute.scala
 * with Delta Lake 3.3.2 optimizations. BatchDeltaWriter5Minute reads from Bronze layer
 * and writes aggregated business metrics to Silver layer.
 * 
 * USAGE:
 *   spark-submit --class shasta.telemetry.datapipeline.scripts.tablecreation.CreateTablesDeltaWriter5Min \
 *     --deploy-mode client \
 *     --master yarn \
 *     --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension \
 *     --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog \
 *     target/scala-2.12/shastacloud-telemetry-pipeline_2.12-3.5.0.jar \
 *     <deployment_env>
 * 
 * ARGUMENTS:
 *   deployment_env: dev|test|dogfood|staging|prod
 * 
 * FEATURES:
 * - Delta Lake 3.3.2 Silver layer tables
 * - Optimized for analytical queries (MERGE operations)
 * - Proper partitioning strategy (dt, hr)
 * - Z-ordering on business keys
 * - Data retention and compaction policies
 * - Schema evolution support
 * - Optimized for time-series analytics
 * 
 * Created: 2025-12-23
 * Author: Shasta Cloud DevOps Team
 */
object CreateTablesDeltaWriter5Min {

  // ============================================================================
  // CONFIGURATION
  // ============================================================================
  
  case class Config(
    deploymentEnv: String,
    silverBucket: String,
    timePrefix5M: String
  )

  def getConfig(args: Array[String]): Config = {
    require(args.length >= 1, "Usage: <deployment_env>")
    
    val deploymentEnv = args(0)
    
    // S3 bucket configuration based on environment
    val (silverBucket, timePrefix) = deploymentEnv match {
      case "dev"     => ("shasta-telemetry-dev-silver", "/5_minute/")
      case "test"    => ("shasta-telemetry-test-silver", "/5_minute/")
      case "dogfood" => ("shasta-telemetry-dogfood-silver", "/5_minute/")
      case "staging" => ("shasta-telemetry-staging-silver", "/5_minute/")
      case "prod"    => ("shasta-telemetry-prod-silver", "/5_minute/")
      case _         => throw new IllegalArgumentException(s"Invalid deployment environment: $deploymentEnv")
    }
    
    Config(deploymentEnv, silverBucket, timePrefix)
  }

  def getTablePrefix(env: String): String = env match {
    case "dev"     => "dev_aps1_red_"
    case "test"    => "test_aps1_red_"
    case "dogfood" => "dog_aps1_red_"
    case "staging" => "stage_usw2_red_"
    case "prod"    => "prod_usw2_red_"
    case _         => "dev_aps1_red_"
  }

  // ============================================================================
  // DELTA LAKE SILVER LAYER SCHEMAS (AGGREGATED BUSINESS METRICS)
  // ============================================================================

  /**
   * Organization State Schema
   * Business-level aggregation: Organization snapshot
   */
  val ORG_STATE_SCHEMA: StructType = StructType(Seq(
    StructField("ts", TimestampType, nullable = false, new MetadataBuilder().putString("comment", "Snapshot timestamp").build()),
    StructField("dt", DateType, nullable = false, new MetadataBuilder().putString("comment", "Partition key: date").build()),
    StructField("hr", ByteType, nullable = false, new MetadataBuilder().putString("comment", "Partition key: hour (0-23)").build()),
    StructField("org_id", IntegerType, nullable = false, new MetadataBuilder().putString("comment", "Organization ID").build()),
    StructField("org_name", StringType, nullable = true, new MetadataBuilder().putString("comment", "Organization name").build()),
    StructField("total_venues", IntegerType, nullable = true, new MetadataBuilder().putString("comment", "Total number of venues").build()),
    StructField("total_devices", IntegerType, nullable = true, new MetadataBuilder().putString("comment", "Total number of devices").build()),
    StructField("connected_devices", IntegerType, nullable = true, new MetadataBuilder().putString("comment", "Number of connected devices").build()),
    StructField("disconnected_devices", IntegerType, nullable = true, new MetadataBuilder().putString("comment", "Number of disconnected devices").build()),
    StructField("total_clients", IntegerType, nullable = true, new MetadataBuilder().putString("comment", "Total connected clients").build())
  ))

  /**
   * Venue State Schema
   * Business-level aggregation: Venue snapshot
   */
  val VENUE_STATE_SCHEMA: StructType = StructType(Seq(
    StructField("ts", TimestampType, nullable = false),
    StructField("dt", DateType, nullable = false),
    StructField("hr", ByteType, nullable = false),
    StructField("org_id", IntegerType, nullable = false),
    StructField("venue_id", IntegerType, nullable = false, new MetadataBuilder().putString("comment", "Venue ID").build()),
    StructField("venue_name", StringType, nullable = true, new MetadataBuilder().putString("comment", "Venue name").build()),
    StructField("total_devices", IntegerType, nullable = true),
    StructField("connected_devices", IntegerType, nullable = true),
    StructField("disconnected_devices", IntegerType, nullable = true),
    StructField("total_clients", IntegerType, nullable = true),
    StructField("total_aps", IntegerType, nullable = true, new MetadataBuilder().putString("comment", "Total access points").build()),
    StructField("total_switches", IntegerType, nullable = true, new MetadataBuilder().putString("comment", "Total switches").build()),
    StructField("total_gateways", IntegerType, nullable = true, new MetadataBuilder().putString("comment", "Total gateways").build())
  ))

  /**
   * Infrastructure State Schema
   * Business-level aggregation: Device-level snapshot
   */
  val INFRA_STATE_SCHEMA: StructType = StructType(Seq(
    StructField("ts", TimestampType, nullable = false),
    StructField("dt", DateType, nullable = false),
    StructField("hr", ByteType, nullable = false),
    StructField("org_id", IntegerType, nullable = false),
    StructField("venue_id", IntegerType, nullable = false),
    StructField("infra_id", IntegerType, nullable = false, new MetadataBuilder().putString("comment", "Infrastructure device ID").build()),
    StructField("device_serial", StringType, nullable = false),
    StructField("infra_name", StringType, nullable = true, new MetadataBuilder().putString("comment", "Device name").build()),
    StructField("infra_category", IntegerType, nullable = true, new MetadataBuilder().putString("comment", "Device category: 1=AP, 2=Switch, 3=Gateway").build()),
    StructField("device_status", StringType, nullable = true, new MetadataBuilder().putString("comment", "Connection status").build()),
    StructField("uptime", LongType, nullable = true, new MetadataBuilder().putString("comment", "Device uptime in seconds").build()),
    StructField("total_clients", IntegerType, nullable = true),
    StructField("memory_utilization", DoubleType, nullable = true, new MetadataBuilder().putString("comment", "Memory utilization percentage").build()),
    StructField("is_active", BooleanType, nullable = true, new MetadataBuilder().putString("comment", "Active status flag").build())
  ))

  /**
   * Organization Statistics Schema
   * Business metrics: Aggregated organization-level traffic and clients
   */
  val ORG_STATS_SCHEMA: StructType = StructType(Seq(
    StructField("ts", TimestampType, nullable = false),
    StructField("dt", DateType, nullable = false),
    StructField("hr", ByteType, nullable = false),
    StructField("org_id", IntegerType, nullable = false),
    StructField("total_rx_bytes", LongType, nullable = true, new MetadataBuilder().putString("comment", "Total received bytes").build()),
    StructField("total_tx_bytes", LongType, nullable = true, new MetadataBuilder().putString("comment", "Total transmitted bytes").build()),
    StructField("total_rx_packets", LongType, nullable = true),
    StructField("total_tx_packets", LongType, nullable = true),
    StructField("avg_client_count", DoubleType, nullable = true, new MetadataBuilder().putString("comment", "Average client count").build()),
    StructField("peak_client_count", IntegerType, nullable = true, new MetadataBuilder().putString("comment", "Peak client count").build()),
    StructField("total_unique_clients", IntegerType, nullable = true, new MetadataBuilder().putString("comment", "Unique clients in window").build())
  ))

  /**
   * Venue Statistics Schema
   * Business metrics: Aggregated venue-level traffic and clients
   */
  val VENUE_STATS_SCHEMA: StructType = StructType(Seq(
    StructField("ts", TimestampType, nullable = false),
    StructField("dt", DateType, nullable = false),
    StructField("hr", ByteType, nullable = false),
    StructField("org_id", IntegerType, nullable = false),
    StructField("venue_id", IntegerType, nullable = false),
    StructField("total_rx_bytes", LongType, nullable = true),
    StructField("total_tx_bytes", LongType, nullable = true),
    StructField("total_rx_packets", LongType, nullable = true),
    StructField("total_tx_packets", LongType, nullable = true),
    StructField("avg_client_count", DoubleType, nullable = true),
    StructField("peak_client_count", IntegerType, nullable = true),
    StructField("total_unique_clients", IntegerType, nullable = true)
  ))

  /**
   * Infrastructure Statistics Schema
   * Business metrics: Aggregated device-level metrics
   */
  val INFRA_STATS_SCHEMA: StructType = StructType(Seq(
    StructField("ts", TimestampType, nullable = false),
    StructField("dt", DateType, nullable = false),
    StructField("hr", ByteType, nullable = false),
    StructField("org_id", IntegerType, nullable = false),
    StructField("venue_id", IntegerType, nullable = false),
    StructField("infra_id", IntegerType, nullable = false),
    StructField("device_serial", StringType, nullable = false),
    StructField("total_rx_bytes", LongType, nullable = true),
    StructField("total_tx_bytes", LongType, nullable = true),
    StructField("total_rx_packets", LongType, nullable = true),
    StructField("total_tx_packets", LongType, nullable = true),
    StructField("avg_client_count", DoubleType, nullable = true),
    StructField("peak_client_count", IntegerType, nullable = true),
    StructField("avg_memory_utilization", DoubleType, nullable = true),
    StructField("avg_load_1", DoubleType, nullable = true, new MetadataBuilder().putString("comment", "Average 1-minute load").build())
  ))

  /**
   * Infrastructure Radio Statistics Schema
   * Business metrics: Radio-level performance aggregations
   */
  val INFRA_RADIO_STATS_SCHEMA: StructType = StructType(Seq(
    StructField("ts", TimestampType, nullable = false),
    StructField("dt", DateType, nullable = false),
    StructField("hr", ByteType, nullable = false),
    StructField("org_id", IntegerType, nullable = false),
    StructField("venue_id", IntegerType, nullable = false),
    StructField("infra_id", IntegerType, nullable = false),
    StructField("device_serial", StringType, nullable = false),
    StructField("radio_name", StringType, nullable = false),
    StructField("band", StringType, nullable = true, new MetadataBuilder().putString("comment", "Frequency band: 2G, 5G, 6G").build()),
    StructField("channel", IntegerType, nullable = true),
    StructField("channel_width", IntegerType, nullable = true),
    StructField("tx_power", IntegerType, nullable = true),
    StructField("avg_utilization", DoubleType, nullable = true, new MetadataBuilder().putString("comment", "Average radio utilization %").build()),
    StructField("peak_utilization", DoubleType, nullable = true),
    StructField("avg_client_count", DoubleType, nullable = true),
    StructField("peak_client_count", IntegerType, nullable = true)
  ))

  /**
   * Infrastructure BSSID Statistics Schema
   * Business metrics: BSSID-level (per-radio SSID) aggregations
   */
  val INFRA_BSSID_STATS_SCHEMA: StructType = StructType(Seq(
    StructField("ts", TimestampType, nullable = false),
    StructField("dt", DateType, nullable = false),
    StructField("hr", ByteType, nullable = false),
    StructField("org_id", IntegerType, nullable = false),
    StructField("venue_id", IntegerType, nullable = false),
    StructField("infra_id", IntegerType, nullable = false),
    StructField("device_serial", StringType, nullable = false),
    StructField("ssid", StringType, nullable = false),
    StructField("bssid", StringType, nullable = false, new MetadataBuilder().putString("comment", "Basic Service Set Identifier").build()),
    StructField("band", StringType, nullable = true),
    StructField("total_rx_bytes", LongType, nullable = true),
    StructField("total_tx_bytes", LongType, nullable = true),
    StructField("total_rx_packets", LongType, nullable = true),
    StructField("total_tx_packets", LongType, nullable = true),
    StructField("avg_client_count", DoubleType, nullable = true),
    StructField("peak_client_count", IntegerType, nullable = true)
  ))

  /**
   * Network Statistics Schema
   * Business metrics: Network (SSID) level aggregations across all devices
   */
  val NETWORK_STATS_SCHEMA: StructType = StructType(Seq(
    StructField("ts", TimestampType, nullable = false),
    StructField("dt", DateType, nullable = false),
    StructField("hr", ByteType, nullable = false),
    StructField("org_id", IntegerType, nullable = false),
    StructField("venue_id", IntegerType, nullable = false),
    StructField("ssid", StringType, nullable = false, new MetadataBuilder().putString("comment", "Network SSID name").build()),
    StructField("total_rx_bytes", LongType, nullable = true),
    StructField("total_tx_bytes", LongType, nullable = true),
    StructField("total_rx_packets", LongType, nullable = true),
    StructField("total_tx_packets", LongType, nullable = true),
    StructField("avg_client_count", DoubleType, nullable = true),
    StructField("peak_client_count", IntegerType, nullable = true),
    StructField("total_bssids", IntegerType, nullable = true, new MetadataBuilder().putString("comment", "Number of BSSIDs for this SSID").build())
  ))

  /**
   * Network Statistics By Band Schema
   * Business metrics: Network aggregations split by frequency band
   */
  val NETWORK_STATS_BY_BAND_SCHEMA: StructType = StructType(Seq(
    StructField("ts", TimestampType, nullable = false),
    StructField("dt", DateType, nullable = false),
    StructField("hr", ByteType, nullable = false),
    StructField("org_id", IntegerType, nullable = false),
    StructField("venue_id", IntegerType, nullable = false),
    StructField("ssid", StringType, nullable = false),
    StructField("band", StringType, nullable = false, new MetadataBuilder().putString("comment", "Frequency band: 2G, 5G, 6G").build()),
    StructField("total_rx_bytes", LongType, nullable = true),
    StructField("total_tx_bytes", LongType, nullable = true),
    StructField("total_rx_packets", LongType, nullable = true),
    StructField("total_tx_packets", LongType, nullable = true),
    StructField("avg_client_count", DoubleType, nullable = true),
    StructField("peak_client_count", IntegerType, nullable = true)
  ))

  /**
   * Network Statistics By Infrastructure Band Schema
   * Business metrics: Per-device network stats by band
   */
  val NETWORK_STATS_BY_INFRA_BAND_SCHEMA: StructType = StructType(Seq(
    StructField("ts", TimestampType, nullable = false),
    StructField("dt", DateType, nullable = false),
    StructField("hr", ByteType, nullable = false),
    StructField("org_id", IntegerType, nullable = false),
    StructField("venue_id", IntegerType, nullable = false),
    StructField("infra_id", IntegerType, nullable = false),
    StructField("device_serial", StringType, nullable = false),
    StructField("ssid", StringType, nullable = false),
    StructField("band", StringType, nullable = false),
    StructField("total_rx_bytes", LongType, nullable = true),
    StructField("total_tx_bytes", LongType, nullable = true),
    StructField("total_rx_packets", LongType, nullable = true),
    StructField("total_tx_packets", LongType, nullable = true),
    StructField("avg_client_count", DoubleType, nullable = true),
    StructField("peak_client_count", IntegerType, nullable = true)
  ))

  /**
   * Network Statistics By Venue Schema
   * Business metrics: Cross-venue network performance
   */
  val NETWORK_STATS_BY_VENUE_SCHEMA: StructType = StructType(Seq(
    StructField("ts", TimestampType, nullable = false),
    StructField("dt", DateType, nullable = false),
    StructField("hr", ByteType, nullable = false),
    StructField("org_id", IntegerType, nullable = false),
    StructField("ssid", StringType, nullable = false),
    StructField("total_venues", IntegerType, nullable = true, new MetadataBuilder().putString("comment", "Number of venues with this SSID").build()),
    StructField("total_rx_bytes", LongType, nullable = true),
    StructField("total_tx_bytes", LongType, nullable = true),
    StructField("total_rx_packets", LongType, nullable = true),
    StructField("total_tx_packets", LongType, nullable = true),
    StructField("avg_client_count", DoubleType, nullable = true),
    StructField("peak_client_count", IntegerType, nullable = true)
  ))

  /**
   * Client State Schema
   * Business-level: Current state of connected clients
   */
  val CLIENT_STATE_SCHEMA: StructType = StructType(Seq(
    StructField("ts", TimestampType, nullable = false),
    StructField("dt", DateType, nullable = false),
    StructField("hr", ByteType, nullable = false),
    StructField("org_id", IntegerType, nullable = false),
    StructField("venue_id", IntegerType, nullable = false),
    StructField("infra_id", IntegerType, nullable = false),
    StructField("device_serial", StringType, nullable = false),
    StructField("client_mac", StringType, nullable = false, new MetadataBuilder().putString("comment", "Client MAC address").build()),
    StructField("bssid", StringType, nullable = true),
    StructField("ssid", StringType, nullable = true),
    StructField("connection_state", StringType, nullable = true, new MetadataBuilder().putString("comment", "Connection state: connected/disconnected").build()),
    StructField("rssi", IntegerType, nullable = true, new MetadataBuilder().putString("comment", "Signal strength (RSSI)").build()),
    StructField("band", StringType, nullable = true)
  ))

  /**
   * Client Statistics Schema
   * Business metrics: Aggregated client-level traffic
   */
  val CLIENT_STATS_SCHEMA: StructType = StructType(Seq(
    StructField("ts", TimestampType, nullable = false),
    StructField("dt", DateType, nullable = false),
    StructField("hr", ByteType, nullable = false),
    StructField("org_id", IntegerType, nullable = false),
    StructField("venue_id", IntegerType, nullable = false),
    StructField("client_mac", StringType, nullable = false),
    StructField("total_rx_bytes", LongType, nullable = true),
    StructField("total_tx_bytes", LongType, nullable = true),
    StructField("total_rx_packets", LongType, nullable = true),
    StructField("total_tx_packets", LongType, nullable = true),
    StructField("avg_rssi", DoubleType, nullable = true, new MetadataBuilder().putString("comment", "Average signal strength").build()),
    StructField("connection_duration", LongType, nullable = true, new MetadataBuilder().putString("comment", "Total connection time in seconds").build())
  ))

  /**
   * Infrastructure Neighbor Statistics Schema
   * Business metrics: Neighboring AP detection aggregations
   */
  val INFRA_NEIGHBOUR_STATS_SCHEMA: StructType = StructType(Seq(
    StructField("ts", TimestampType, nullable = false),
    StructField("dt", DateType, nullable = false),
    StructField("hr", ByteType, nullable = false),
    StructField("org_id", IntegerType, nullable = false),
    StructField("venue_id", IntegerType, nullable = false),
    StructField("infra_id", IntegerType, nullable = false),
    StructField("device_serial", StringType, nullable = false),
    StructField("neighbor_bssid", StringType, nullable = false, new MetadataBuilder().putString("comment", "Neighboring AP BSSID").build()),
    StructField("neighbor_ssid", StringType, nullable = true),
    StructField("channel", IntegerType, nullable = true),
    StructField("band", StringType, nullable = true),
    StructField("avg_rssi", DoubleType, nullable = true, new MetadataBuilder().putString("comment", "Average neighbor signal strength").build()),
    StructField("detection_count", IntegerType, nullable = true, new MetadataBuilder().putString("comment", "Number of times detected in window").build())
  ))

  // ============================================================================
  // DELTA LAKE SILVER TABLE CREATION FUNCTIONS
  // ============================================================================

  /**
   * Create Delta Lake Silver table with optimized properties for analytics
   * 
   * Silver layer features:
   * - MERGE operations support (not append-only)
   * - Optimized for business queries
   * - Change Data Feed enabled for downstream consumers
   * - Longer retention for analytical workloads
   */
  def createSilverTable(
    spark: SparkSession,
    tablePath: String,
    schema: StructType,
    tableName: String,
    partitionColumns: Seq[String] = Seq("dt", "hr"),
    zOrderColumns: Seq[String],
    description: String = ""
  ): Unit = {
    
    println(s"Creating Silver table: $tableName at $tablePath")
    
    // Check if table already exists
    if (DeltaTable.isDeltaTable(spark, tablePath)) {
      println(s"  ✓ Table already exists: $tableName")
      return
    }
    
    // Create empty DataFrame with schema
    val emptyDF = spark.createDataFrame(
      spark.sparkContext.emptyRDD[org.apache.spark.sql.Row],
      schema
    )
    
    // Write with Delta Lake 3.3.2 Silver layer optimized properties
    val writer = emptyDF.write
      .format("delta")
      .mode("overwrite")
      // Partitioning for time-series data
      .partitionBy(partitionColumns: _*)
      // Delta Lake 3.3.2 Silver layer properties
      .option("delta.autoOptimize.autoCompact", "true")
      .option("delta.autoOptimize.optimizeWrite", "true")
      .option("delta.targetFileSize", "134217728")  // 128 MB
      .option("delta.tuneFileSizesForRewrites", "true")
      // Data skipping and statistics
      .option("delta.dataSkippingNumIndexedCols", "32")
      .option("delta.checkpoint.writeStatsAsJson", "true")
      .option("delta.checkpoint.writeStatsAsStruct", "true")
      // Silver layer specific: Enable CDC for downstream consumers
      .option("delta.enableChangeDataFeed", "true")  // Enable for Silver layer
      // Longer retention for analytical workloads
      .option("delta.deletedFileRetentionDuration", "interval 30 days")  // Longer retention
      .option("delta.logRetentionDuration", "interval 90 days")  // Longer log retention
      // Metadata
      .option("delta.appendOnly", "false")  // MERGE operations allowed in Silver
      .option("description", description)
      // Schema evolution
      .option("delta.columnMapping.mode", "name")  // Enable column mapping for schema evolution
      .option("delta.minReaderVersion", "2")
      .option("delta.minWriterVersion", "5")
    
    writer.save(tablePath)
    
    // Load the Delta table and create Z-order indexes
    val deltaTable = DeltaTable.forPath(spark, tablePath)
    
    // Run initial OPTIMIZE with Z-ordering on business keys
    if (zOrderColumns.nonEmpty) {
      println(s"  → Creating Z-order index on columns: ${zOrderColumns.mkString(", ")}")
      deltaTable.optimize().executeZOrderBy(zOrderColumns: _*)
    }
    
    // Analyze table statistics
    spark.sql(s"ANALYZE TABLE delta.`$tablePath` COMPUTE STATISTICS")
    
    println(s"  ✓ Successfully created: $tableName")
  }

  /**
   * Create all Delta Lake Silver tables for BatchDeltaWriter5Minute
   */
  def createAllSilverTables(spark: SparkSession, config: Config): Unit = {
    println("\n" + "="*80)
    println("CREATING DELTA LAKE SILVER LAYER TABLES")
    println("="*80 + "\n")
    
    val tablePrefix = getTablePrefix(config.deploymentEnv)
    val basePath = s"s3a://${config.silverBucket}${config.timePrefix5M}${tablePrefix}"
    
    // 1. Organization State
    createSilverTable(
      spark,
      s"${basePath}org_state",
      ORG_STATE_SCHEMA,
      "org_state",
      partitionColumns = Seq("dt", "hr"),
      zOrderColumns = Seq("org_id", "ts"),
      description = "Organization-level state snapshot at 5-minute intervals"
    )
    
    // 2. Venue State
    createSilverTable(
      spark,
      s"${basePath}venue_state",
      VENUE_STATE_SCHEMA,
      "venue_state",
      partitionColumns = Seq("dt", "hr"),
      zOrderColumns = Seq("venue_id", "ts", "org_id"),
      description = "Venue-level state snapshot at 5-minute intervals"
    )
    
    // 3. Infrastructure State
    createSilverTable(
      spark,
      s"${basePath}infra_state",
      INFRA_STATE_SCHEMA,
      "infra_state",
      partitionColumns = Seq("dt", "hr"),
      zOrderColumns = Seq("device_serial", "ts", "org_id"),
      description = "Infrastructure device state snapshot at 5-minute intervals"
    )
    
    // 4. Organization Statistics
    createSilverTable(
      spark,
      s"${basePath}org_stats",
      ORG_STATS_SCHEMA,
      "org_stats",
      partitionColumns = Seq("dt", "hr"),
      zOrderColumns = Seq("org_id", "ts"),
      description = "Aggregated organization-level traffic and client statistics"
    )
    
    // 5. Venue Statistics
    createSilverTable(
      spark,
      s"${basePath}venue_stats",
      VENUE_STATS_SCHEMA,
      "venue_stats",
      partitionColumns = Seq("dt", "hr"),
      zOrderColumns = Seq("venue_id", "ts", "org_id"),
      description = "Aggregated venue-level traffic and client statistics"
    )
    
    // 6. Infrastructure Statistics
    createSilverTable(
      spark,
      s"${basePath}infra_stats",
      INFRA_STATS_SCHEMA,
      "infra_stats",
      partitionColumns = Seq("dt", "hr"),
      zOrderColumns = Seq("device_serial", "ts", "org_id"),
      description = "Aggregated infrastructure device traffic and performance metrics"
    )
    
    // 7. Infrastructure Radio Statistics
    createSilverTable(
      spark,
      s"${basePath}infra_radio_stats",
      INFRA_RADIO_STATS_SCHEMA,
      "infra_radio_stats",
      partitionColumns = Seq("dt", "hr"),
      zOrderColumns = Seq("device_serial", "radio_name", "ts"),
      description = "Aggregated WiFi radio performance metrics"
    )
    
    // 8. Infrastructure BSSID Statistics
    createSilverTable(
      spark,
      s"${basePath}infra_bssid_stats",
      INFRA_BSSID_STATS_SCHEMA,
      "infra_bssid_stats",
      partitionColumns = Seq("dt", "hr"),
      zOrderColumns = Seq("device_serial", "bssid", "ts"),
      description = "Aggregated BSSID-level traffic and client statistics"
    )
    
    // 9. Network Statistics
    createSilverTable(
      spark,
      s"${basePath}network_stats",
      NETWORK_STATS_SCHEMA,
      "network_stats",
      partitionColumns = Seq("dt", "hr"),
      zOrderColumns = Seq("ssid", "venue_id", "ts"),
      description = "Aggregated network (SSID) statistics across all devices"
    )
    
    // 10. Network Statistics By Band
    createSilverTable(
      spark,
      s"${basePath}network_stats_by_band",
      NETWORK_STATS_BY_BAND_SCHEMA,
      "network_stats_by_band",
      partitionColumns = Seq("dt", "hr"),
      zOrderColumns = Seq("ssid", "band", "venue_id", "ts"),
      description = "Network statistics split by frequency band (2G/5G/6G)"
    )
    
    // 11. Network Statistics By Infrastructure Band
    createSilverTable(
      spark,
      s"${basePath}network_stats_by_infra_band",
      NETWORK_STATS_BY_INFRA_BAND_SCHEMA,
      "network_stats_by_infra_band",
      partitionColumns = Seq("dt", "hr"),
      zOrderColumns = Seq("device_serial", "ssid", "band", "ts"),
      description = "Per-device network statistics by frequency band"
    )
    
    // 12. Network Statistics By Venue
    createSilverTable(
      spark,
      s"${basePath}network_stats_by_venue",
      NETWORK_STATS_BY_VENUE_SCHEMA,
      "network_stats_by_venue",
      partitionColumns = Seq("dt", "hr"),
      zOrderColumns = Seq("ssid", "org_id", "ts"),
      description = "Cross-venue network performance aggregations"
    )
    
    // 13. Client State
    createSilverTable(
      spark,
      s"${basePath}client_state",
      CLIENT_STATE_SCHEMA,
      "client_state",
      partitionColumns = Seq("dt", "hr"),
      zOrderColumns = Seq("client_mac", "device_serial", "ts"),
      description = "Current state of connected clients at 5-minute intervals"
    )
    
    // 14. Client Statistics
    createSilverTable(
      spark,
      s"${basePath}client_stats",
      CLIENT_STATS_SCHEMA,
      "client_stats",
      partitionColumns = Seq("dt", "hr"),
      zOrderColumns = Seq("client_mac", "venue_id", "ts"),
      description = "Aggregated client-level traffic and connection metrics"
    )
    
    // 15. Infrastructure Neighbor Statistics
    createSilverTable(
      spark,
      s"${basePath}infra_neighbor_stats",
      INFRA_NEIGHBOUR_STATS_SCHEMA,
      "infra_neighbor_stats",
      partitionColumns = Seq("dt", "hr"),
      zOrderColumns = Seq("device_serial", "neighbor_bssid", "ts"),
      description = "Aggregated neighboring AP detection and signal strength metrics"
    )
    
    println("\n" + "="*80)
    println("✓ ALL DELTA LAKE SILVER TABLES CREATED SUCCESSFULLY")
    println("="*80 + "\n")
  }

  // ============================================================================
  // MAIN EXECUTION
  // ============================================================================

  def main(args: Array[String]): Unit = {
    println("\n" + "="*80)
    println("TABLE CREATION SCRIPT FOR BatchDeltaWriter5Minute")
    println("Production-Grade Delta Lake 3.3.2 Silver Layer")
    println("="*80 + "\n")
    
    // Parse configuration
    val config = getConfig(args)
    
    println("Configuration:")
    println(s"  Deployment Environment: ${config.deploymentEnv}")
    println(s"  Silver Bucket: ${config.silverBucket}")
    println(s"  Time Prefix: ${config.timePrefix5M}")
    println()
    
    // Create Spark session with Delta Lake configuration
    val spark = SparkSession.builder()
      .appName(s"CreateTables-DeltaWriter5Min-${config.deploymentEnv}")
      .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      // Delta Lake 3.3.2 optimizations
      .config("spark.databricks.delta.properties.defaults.autoOptimize.optimizeWrite", "true")
      .config("spark.databricks.delta.properties.defaults.autoOptimize.autoCompact", "true")
      .config("spark.databricks.delta.optimizeWrite.enabled", "true")
      .config("spark.databricks.delta.autoCompact.enabled", "true")
      // Silver layer specific
      .config("spark.databricks.delta.properties.defaults.enableChangeDataFeed", "true")
      .config("spark.databricks.delta.schema.autoMerge.enabled", "true")
      // S3 optimizations
      .config("spark.hadoop.fs.s3a.connection.maximum", "200")
      .config("spark.hadoop.fs.s3a.threads.max", "100")
      .config("spark.hadoop.fs.s3a.fast.upload", "true")
      .config("spark.hadoop.fs.s3a.multipart.size", "134217728") // 128 MB
      .getOrCreate()
    
    try {
      // Create Delta Lake Silver tables
      createAllSilverTables(spark, config)
      
      println("\n" + "="*80)
      println("✓✓✓ SILVER LAYER TABLE CREATION COMPLETED SUCCESSFULLY ✓✓✓")
      println("="*80)
      println("\nSummary:")
      println("  - Delta Lake Silver Tables: 15 tables created")
      println("\nTable Categories:")
      println("  - State Tables (snapshots): 3 tables")
      println("    → org_state, venue_state, infra_state")
      println("  - Statistics Tables (aggregated metrics): 12 tables")
      println("    → org_stats, venue_stats, infra_stats, infra_radio_stats,")
      println("      infra_bssid_stats, network_stats, network_stats_by_band,")
      println("      network_stats_by_infra_band, network_stats_by_venue,")
      println("      client_state, client_stats, infra_neighbor_stats")
      println("\nFeatures Enabled:")
      println("  ✓ Partitioning by dt (date) and hr (hour)")
      println("  ✓ Z-ordering on business keys for fast queries")
      println("  ✓ Change Data Feed for downstream consumers")
      println("  ✓ Schema evolution support (column mapping)")
      println("  ✓ Auto-optimization (compact + optimize write)")
      println("  ✓ Extended retention (30 days deleted, 90 days logs)")
      println("\nNext Steps:")
      println("  1. Verify table creation in AWS S3 console")
      println("  2. Run BatchDeltaWriter5Minute to populate tables")
      println("  3. Verify data quality and aggregations")
      println("  4. Set up downstream analytics queries")
      println("  5. Schedule regular OPTIMIZE and VACUUM operations")
      println("="*80 + "\n")
      
    } catch {
      case e: Exception =>
        println(s"\n✗ ERROR: ${e.getMessage}")
        e.printStackTrace()
        System.exit(1)
    } finally {
      spark.stop()
    }
  }
}
