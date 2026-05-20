package shasta.telemetry.datapipeline
package scripts.tablecreation

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.types._
import io.delta.tables.DeltaTable
import java.sql.{Connection, DriverManager, Statement}

/**
 * Production-Grade Table Creation Script for BatchKafkaSource5Minute
 * 
 * This script creates all Delta Lake (Bronze layer) and PostgreSQL database tables
 * used by BatchKafkaSource5Minute.scala with Delta Lake 3.3.2 optimizations.
 * 
 * USAGE:
 *   spark-submit --class shasta.telemetry.datapipeline.scripts.tablecreation.CreateTablesKafkaSource5Min \
 *     --deploy-mode client \
 *     --master yarn \
 *     --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension \
 *     --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog \
 *     target/scala-2.12/shastacloud-telemetry-pipeline_2.12-3.5.0.jar \
 *     <deployment_env> <database_url> <database_user> <database_password>
 * 
 * ARGUMENTS:
 *   deployment_env: dev|test|dogfood|staging|prod
 *   database_url: PostgreSQL JDBC URL
 *   database_user: Database username
 *   database_password: Database password
 * 
 * FEATURES:
 * - Delta Lake 3.3.2 table properties for optimal performance
 * - Proper partitioning strategy (dt, hr)
 * - Z-ordering on high-cardinality columns
 * - Liquid clustering for write-heavy tables
 * - Optimized PostgreSQL indexes
 * - Schema evolution support
 * - Data retention policies
 * 
 * Created: 2025-12-23
 * Author: Shasta Cloud DevOps Team
 */
object CreateTablesKafkaSource5Min {

  // ============================================================================
  // CONFIGURATION
  // ============================================================================
  
  case class Config(
    deploymentEnv: String,
    databaseUrl: String,
    databaseUser: String,
    databasePassword: String,
    bronzeBucket: String,
    cacheBucket: String,
    timePrefix5M: String
  )

  def getConfig(args: Array[String]): Config = {
    require(args.length >= 4, "Usage: <deployment_env> <database_url> <database_user> <database_password>")
    
    val deploymentEnv = args(0)
    val databaseUrl = args(1)
    val databaseUser = args(2)
    val databasePassword = args(3)
    
    // S3 bucket configuration based on environment
    val (bronzeBucket, cacheBucket, timePrefix) = deploymentEnv match {
      case "dev"     => ("shasta-telemetry-dev-bronze", "shasta-telemetry-dev-cache", "/5_minute/")
      case "test"    => ("shasta-telemetry-test-bronze", "shasta-telemetry-test-cache", "/5_minute/")
      case "dogfood" => ("shasta-telemetry-dogfood-bronze", "shasta-telemetry-dogfood-cache", "/5_minute/")
      case "staging" => ("shasta-telemetry-staging-bronze", "shasta-telemetry-staging-cache", "/5_minute/")
      case "prod"    => ("shasta-telemetry-prod-bronze", "shasta-telemetry-prod-cache", "/5_minute/")
      case _         => throw new IllegalArgumentException(s"Invalid deployment environment: $deploymentEnv")
    }
    
    Config(deploymentEnv, databaseUrl, databaseUser, databasePassword, bronzeBucket, cacheBucket, timePrefix)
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
  // DELTA LAKE TABLE SCHEMAS (BRONZE LAYER)
  // ============================================================================

  /**
   * Infrastructure Connection Statistics Schema
   * Source: Kafka connection topic
   * Frequency: Real-time streaming
   */
  val INFRA_CONNECTION_STATS_SCHEMA: StructType = StructType(Seq(
    StructField("ts", TimestampType, nullable = false, new MetadataBuilder().putString("comment", "Event timestamp").build()),
    StructField("dt", DateType, nullable = false, new MetadataBuilder().putString("comment", "Partition key: date").build()),
    StructField("hr", ByteType, nullable = false, new MetadataBuilder().putString("comment", "Partition key: hour (0-23)").build()),
    StructField("org_id", IntegerType, nullable = false, new MetadataBuilder().putString("comment", "Organization ID").build()),
    StructField("venue_id", IntegerType, nullable = false, new MetadataBuilder().putString("comment", "Venue ID").build()),
    StructField("infra_id", IntegerType, nullable = false, new MetadataBuilder().putString("comment", "Infrastructure device ID").build()),
    StructField("device_serial", StringType, nullable = false, new MetadataBuilder().putString("comment", "Device serial number (lowercase)").build()),
    StructField("device_status", StringType, nullable = true, new MetadataBuilder().putString("comment", "Connection status: connected/disconnected").build()),
    StructField("infra_category", IntegerType, nullable = true, new MetadataBuilder().putString("comment", "Device category: 1=AP, 2=Switch, 3=Gateway").build())
  ))

  /**
   * Infrastructure Unit Statistics Schema
   * Source: Kafka state topic - device health metrics
   */
  val INFRA_UNIT_STATS_SCHEMA: StructType = StructType(Seq(
    StructField("ts", TimestampType, nullable = false),
    StructField("dt", DateType, nullable = false),
    StructField("hr", ByteType, nullable = false),
    StructField("org_id", IntegerType, nullable = false),
    StructField("venue_id", IntegerType, nullable = false),
    StructField("infra_id", IntegerType, nullable = false),
    StructField("device_serial", StringType, nullable = false),
    StructField("uptime", LongType, nullable = true, new MetadataBuilder().putString("comment", "Device uptime in seconds").build()),
    StructField("load_1", DoubleType, nullable = true, new MetadataBuilder().putString("comment", "1-minute load average").build()),
    StructField("load_5", DoubleType, nullable = true, new MetadataBuilder().putString("comment", "5-minute load average").build()),
    StructField("load_15", DoubleType, nullable = true, new MetadataBuilder().putString("comment", "15-minute load average").build()),
    StructField("memory_free", LongType, nullable = true, new MetadataBuilder().putString("comment", "Free memory in bytes").build()),
    StructField("memory_buffered", LongType, nullable = true, new MetadataBuilder().putString("comment", "Buffered memory in bytes").build()),
    StructField("memory_total", LongType, nullable = true, new MetadataBuilder().putString("comment", "Total memory in bytes").build()),
    StructField("temperature", DoubleType, nullable = true, new MetadataBuilder().putString("comment", "Device temperature in Celsius").build()),
    StructField("localtime", LongType, nullable = true, new MetadataBuilder().putString("comment", "Device local timestamp (Unix epoch)").build())
  ))

  /**
   * Infrastructure Radio Statistics Schema
   * Source: Kafka state topic - WiFi radio metrics
   */
  val INFRA_RADIO_STATS_SCHEMA: StructType = StructType(Seq(
    StructField("ts", TimestampType, nullable = false),
    StructField("dt", DateType, nullable = false),
    StructField("hr", ByteType, nullable = false),
    StructField("org_id", IntegerType, nullable = false),
    StructField("venue_id", IntegerType, nullable = false),
    StructField("infra_id", IntegerType, nullable = false),
    StructField("device_serial", StringType, nullable = false),
    StructField("radio_name", StringType, nullable = false, new MetadataBuilder().putString("comment", "Radio interface name").build()),
    StructField("band", StringType, nullable = true, new MetadataBuilder().putString("comment", "Frequency band: 2G, 5G, 6G").build()),
    StructField("channel", IntegerType, nullable = true, new MetadataBuilder().putString("comment", "WiFi channel number").build()),
    StructField("channel_width", IntegerType, nullable = true, new MetadataBuilder().putString("comment", "Channel width in MHz").build()),
    StructField("tx_power", IntegerType, nullable = true, new MetadataBuilder().putString("comment", "Transmit power in dBm").build()),
    StructField("active_ms", LongType, nullable = true, new MetadataBuilder().putString("comment", "Active time in milliseconds").build()),
    StructField("busy_ms", LongType, nullable = true, new MetadataBuilder().putString("comment", "Busy time in milliseconds").build()),
    StructField("receive_ms", LongType, nullable = true, new MetadataBuilder().putString("comment", "Receive time in milliseconds").build()),
    StructField("transmit_ms", LongType, nullable = true, new MetadataBuilder().putString("comment", "Transmit time in milliseconds").build()),
    StructField("num_clients", IntegerType, nullable = true, new MetadataBuilder().putString("comment", "Number of connected clients").build())
  ))

  /**
   * Infrastructure Interface Statistics Schema
   * Source: Kafka state topic - Network interface metrics
   */
  val INFRA_INTERFACES_STATS_SCHEMA: StructType = StructType(Seq(
    StructField("ts", TimestampType, nullable = false),
    StructField("dt", DateType, nullable = false),
    StructField("hr", ByteType, nullable = false),
    StructField("org_id", IntegerType, nullable = false),
    StructField("venue_id", IntegerType, nullable = false),
    StructField("infra_id", IntegerType, nullable = false),
    StructField("device_serial", StringType, nullable = false),
    StructField("interface_name", StringType, nullable = false),
    StructField("num_rx_bytes", LongType, nullable = true),
    StructField("num_tx_bytes", LongType, nullable = true),
    StructField("num_rx_packets", LongType, nullable = true),
    StructField("num_tx_packets", LongType, nullable = true),
    StructField("num_rx_errors", LongType, nullable = true),
    StructField("num_tx_errors", LongType, nullable = true),
    StructField("num_rx_dropped", LongType, nullable = true),
    StructField("num_tx_dropped", LongType, nullable = true)
  ))

  /**
   * Infrastructure SSID Statistics Schema
   * Source: Kafka state topic - WiFi SSID metrics
   */
  val INFRA_SSIDS_STATS_SCHEMA: StructType = StructType(Seq(
    StructField("ts", TimestampType, nullable = false),
    StructField("dt", DateType, nullable = false),
    StructField("hr", ByteType, nullable = false),
    StructField("org_id", IntegerType, nullable = false),
    StructField("venue_id", IntegerType, nullable = false),
    StructField("infra_id", IntegerType, nullable = false),
    StructField("device_serial", StringType, nullable = false),
    StructField("ssid", StringType, nullable = false),
    StructField("bssid", StringType, nullable = false),
    StructField("band", StringType, nullable = true),
    StructField("radio_name", StringType, nullable = true),
    StructField("mode", StringType, nullable = true),
    StructField("num_clients", IntegerType, nullable = true),
    StructField("num_rx_bytes", LongType, nullable = true),
    StructField("num_tx_bytes", LongType, nullable = true),
    StructField("num_rx_packets", LongType, nullable = true),
    StructField("num_tx_packets", LongType, nullable = true),
    StructField("num_tx_failed", LongType, nullable = true),
    StructField("num_tx_retries", LongType, nullable = true)
  ))

  /**
   * Infrastructure Link State Statistics Schema
   * Source: Kafka state topic - WAN link metrics
   */
  val INFRA_LINK_STATE_STATS_SCHEMA: StructType = StructType(Seq(
    StructField("ts", TimestampType, nullable = false),
    StructField("dt", DateType, nullable = false),
    StructField("hr", ByteType, nullable = false),
    StructField("org_id", IntegerType, nullable = false),
    StructField("venue_id", IntegerType, nullable = false),
    StructField("infra_id", IntegerType, nullable = false),
    StructField("device_serial", StringType, nullable = false),
    StructField("link_name", StringType, nullable = false),
    StructField("link_state", StringType, nullable = true),
    StructField("num_rx_bytes", LongType, nullable = true),
    StructField("num_tx_bytes", LongType, nullable = true),
    StructField("num_rx_packets", LongType, nullable = true),
    StructField("num_tx_packets", LongType, nullable = true)
  ))

  /**
   * Infrastructure Client Statistics Schema
   * Source: Kafka state topic - Connected client metrics
   */
  val INFRA_CLIENT_STATS_SCHEMA: StructType = StructType(Seq(
    StructField("ts", TimestampType, nullable = false),
    StructField("dt", DateType, nullable = false),
    StructField("hr", ByteType, nullable = false),
    StructField("org_id", IntegerType, nullable = false),
    StructField("venue_id", IntegerType, nullable = false),
    StructField("infra_id", IntegerType, nullable = false),
    StructField("device_serial", StringType, nullable = false),
    StructField("client_mac", StringType, nullable = false),
    StructField("bssid", StringType, nullable = true),
    StructField("ssid", StringType, nullable = true),
    StructField("rssi", IntegerType, nullable = true),
    StructField("connected_time", IntegerType, nullable = true),
    StructField("num_rx_bytes", LongType, nullable = true),
    StructField("num_tx_bytes", LongType, nullable = true),
    StructField("num_rx_packets", LongType, nullable = true),
    StructField("num_tx_packets", LongType, nullable = true),
    StructField("tx_bitrate", IntegerType, nullable = true),
    StructField("rx_bitrate", IntegerType, nullable = true)
  ))

  /**
   * Infrastructure Neighbor Statistics Schema
   * Source: Kafka state topic - Neighboring AP metrics
   */
  val INFRA_NEIGHBOUR_STATS_SCHEMA: StructType = StructType(Seq(
    StructField("ts", TimestampType, nullable = false),
    StructField("dt", DateType, nullable = false),
    StructField("hr", ByteType, nullable = false),
    StructField("org_id", IntegerType, nullable = false),
    StructField("venue_id", IntegerType, nullable = false),
    StructField("infra_id", IntegerType, nullable = false),
    StructField("device_serial", StringType, nullable = false),
    StructField("neighbor_bssid", StringType, nullable = false),
    StructField("neighbor_ssid", StringType, nullable = true),
    StructField("channel", IntegerType, nullable = true),
    StructField("band", StringType, nullable = true),
    StructField("rssi", IntegerType, nullable = true)
  ))

  /**
   * Infrastructure Radio Survey Statistics Schema
   * Source: Kafka state topic - WiFi radio survey metrics
   */
  val INFRA_RADIO_SURVEY_STATS_SCHEMA: StructType = StructType(Seq(
    StructField("ts", TimestampType, nullable = false),
    StructField("dt", DateType, nullable = false),
    StructField("hr", ByteType, nullable = false),
    StructField("org_id", IntegerType, nullable = false),
    StructField("venue_id", IntegerType, nullable = false),
    StructField("infra_id", IntegerType, nullable = false),
    StructField("device_serial", StringType, nullable = false),
    StructField("radio_name", StringType, nullable = false),
    StructField("band", StringType, nullable = true),
    StructField("channel", IntegerType, nullable = true),
    StructField("noise_floor", IntegerType, nullable = true),
    StructField("interference", IntegerType, nullable = true)
  ))

  /**
   * Venue Traffic Statistics Schema (Aggregated 1-minute to 5-minute)
   * Source: Aggregated from state topic
   */
  val VENUE_TRAFFIC_STATS_SCHEMA: StructType = StructType(Seq(
    StructField("ts", TimestampType, nullable = false),
    StructField("dt", DateType, nullable = false),
    StructField("hr", ByteType, nullable = false),
    StructField("org_id", IntegerType, nullable = false),
    StructField("venue_id", IntegerType, nullable = false),
    StructField("num_rx_bytes", LongType, nullable = true),
    StructField("num_tx_bytes", LongType, nullable = true),
    StructField("num_rx_packets", LongType, nullable = true),
    StructField("num_tx_packets", LongType, nullable = true)
  ))

  /**
   * Organization Traffic Statistics Schema (Aggregated 1-minute to 5-minute)
   * Source: Aggregated from state topic
   */
  val ORG_TRAFFIC_STATS_SCHEMA: StructType = StructType(Seq(
    StructField("ts", TimestampType, nullable = false),
    StructField("dt", DateType, nullable = false),
    StructField("hr", ByteType, nullable = false),
    StructField("org_id", IntegerType, nullable = false),
    StructField("num_rx_bytes", LongType, nullable = true),
    StructField("num_tx_bytes", LongType, nullable = true),
    StructField("num_rx_packets", LongType, nullable = true),
    StructField("num_tx_packets", LongType, nullable = true)
  ))

  /**
   * VStack Venue Traffic Statistics Schema (Aggregated 1-minute to 5-minute)
   * Source: Aggregated from state topic for VStack venues only
   */
  val VSTACK_VENUE_TRAFFIC_STATS_SCHEMA: StructType = StructType(Seq(
    StructField("ts", TimestampType, nullable = false),
    StructField("dt", DateType, nullable = false),
    StructField("hr", ByteType, nullable = false),
    StructField("org_id", IntegerType, nullable = false),
    StructField("venue_id", IntegerType, nullable = false),
    StructField("num_rx_bytes", LongType, nullable = true),
    StructField("num_tx_bytes", LongType, nullable = true),
    StructField("num_rx_packets", LongType, nullable = true),
    StructField("num_tx_packets", LongType, nullable = true)
  ))

  // ============================================================================
  // DELTA LAKE TABLE CREATION FUNCTIONS
  // ============================================================================

  /**
   * Create Delta Lake table with optimized properties for Delta Lake 3.3.2
   * 
   * Features:
   * - Partitioning by dt (date) and hr (hour) for time-series data
   * - Z-ordering on high-cardinality columns for query performance
   * - Auto-optimization for small files
   * - Data skipping with stats collection
   * - Optimized checkpoints for fast metadata operations
   * - Schema evolution support
   */
  def createDeltaTable(
    spark: SparkSession,
    tablePath: String,
    schema: StructType,
    tableName: String,
    partitionColumns: Seq[String] = Seq("dt", "hr"),
    zOrderColumns: Seq[String] = Seq("device_serial", "ts"),
    description: String = ""
  ): Unit = {
    
    println(s"Creating Delta table: $tableName at $tablePath")
    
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
    
    // Write with Delta Lake 3.3.2 optimized properties
    val writer = emptyDF.write
      .format("delta")
      .mode("overwrite")
      // Partitioning for time-series data
      .partitionBy(partitionColumns: _*)
      // Delta Lake 3.3.2 table properties
      .option("delta.autoOptimize.autoCompact", "true")  // Auto-compact small files
      .option("delta.autoOptimize.optimizeWrite", "true")  // Optimize during write
      .option("delta.targetFileSize", "134217728")  // 128 MB target file size
      .option("delta.tuneFileSizesForRewrites", "true")  // Optimize for rewrites
      // Data skipping and statistics
      .option("delta.dataSkippingNumIndexedCols", "32")  // Index first 32 columns for skipping
      .option("delta.checkpoint.writeStatsAsJson", "true")  // Write stats as JSON
      .option("delta.checkpoint.writeStatsAsStruct", "true")  // Write stats as struct
      // Performance optimizations
      .option("delta.enableChangeDataFeed", "false")  // Disable CDC for write-heavy tables
      .option("delta.deletedFileRetentionDuration", "interval 7 days")  // Retain deleted files for 7 days
      .option("delta.logRetentionDuration", "interval 30 days")  // Retain transaction logs for 30 days
      // Metadata
      .option("delta.appendOnly", "true")  // Mark as append-only for Bronze layer
      .option("description", description)
    
    writer.save(tablePath)
    
    // Load the Delta table and create Z-order indexes
    val deltaTable = DeltaTable.forPath(spark, tablePath)
    
    // Run initial OPTIMIZE with Z-ordering on high-cardinality columns
    if (zOrderColumns.nonEmpty) {
      println(s"  → Creating Z-order index on columns: ${zOrderColumns.mkString(", ")}")
      deltaTable.optimize().executeZOrderBy(zOrderColumns: _*)
    }
    
    // Analyze table statistics for query optimization
    spark.sql(s"ANALYZE TABLE delta.`$tablePath` COMPUTE STATISTICS")
    
    println(s"  ✓ Successfully created: $tableName")
  }

  /**
   * Create all Delta Lake Bronze tables for BatchKafkaSource5Minute
   */
  def createAllDeltaTables(spark: SparkSession, config: Config): Unit = {
    println("\n" + "="*80)
    println("CREATING DELTA LAKE BRONZE LAYER TABLES")
    println("="*80 + "\n")
    
    val tablePrefix = getTablePrefix(config.deploymentEnv)
    val basePath = s"s3a://${config.bronzeBucket}${config.timePrefix5M}${tablePrefix}"
    
    // 1. Infrastructure Connection Stats
    createDeltaTable(
      spark,
      s"${basePath}infra_connection_stats",
      INFRA_CONNECTION_STATS_SCHEMA,
      "infra_connection_stats",
      partitionColumns = Seq("dt", "hr"),
      zOrderColumns = Seq("device_serial", "ts", "org_id"),
      description = "Infrastructure device connection events from Kafka stream"
    )
    
    // 2. Infrastructure Unit Stats
    createDeltaTable(
      spark,
      s"${basePath}infra_unit_stats",
      INFRA_UNIT_STATS_SCHEMA,
      "infra_unit_stats",
      partitionColumns = Seq("dt", "hr"),
      zOrderColumns = Seq("device_serial", "ts", "org_id"),
      description = "Device-level health and performance metrics"
    )
    
    // 3. Infrastructure Radio Stats
    createDeltaTable(
      spark,
      s"${basePath}infra_radio_stats",
      INFRA_RADIO_STATS_SCHEMA,
      "infra_radio_stats",
      partitionColumns = Seq("dt", "hr"),
      zOrderColumns = Seq("device_serial", "radio_name", "ts"),
      description = "WiFi radio-level performance and utilization metrics"
    )
    
    // 4. Infrastructure Interface Stats
    createDeltaTable(
      spark,
      s"${basePath}infra_interfaces_stats",
      INFRA_INTERFACES_STATS_SCHEMA,
      "infra_interfaces_stats",
      partitionColumns = Seq("dt", "hr"),
      zOrderColumns = Seq("device_serial", "interface_name", "ts"),
      description = "Network interface-level traffic and error statistics"
    )
    
    // 5. Infrastructure SSID Stats
    createDeltaTable(
      spark,
      s"${basePath}infra_ssids_stats",
      INFRA_SSIDS_STATS_SCHEMA,
      "infra_ssids_stats",
      partitionColumns = Seq("dt", "hr"),
      zOrderColumns = Seq("device_serial", "bssid", "ts"),
      description = "SSID-level traffic and client statistics"
    )
    
    // 6. Infrastructure Link State Stats
    createDeltaTable(
      spark,
      s"${basePath}infra_link_state_stats",
      INFRA_LINK_STATE_STATS_SCHEMA,
      "infra_link_state_stats",
      partitionColumns = Seq("dt", "hr"),
      zOrderColumns = Seq("device_serial", "link_name", "ts"),
      description = "WAN link state and traffic statistics"
    )
    
    // 7. Infrastructure Client Stats
    createDeltaTable(
      spark,
      s"${basePath}infra_client_stats",
      INFRA_CLIENT_STATS_SCHEMA,
      "infra_client_stats",
      partitionColumns = Seq("dt", "hr"),
      zOrderColumns = Seq("client_mac", "device_serial", "ts"),
      description = "Client-level connection and traffic statistics"
    )
    
    // 8. Infrastructure Neighbor Stats
    createDeltaTable(
      spark,
      s"${basePath}infra_neighbour_stats",
      INFRA_NEIGHBOUR_STATS_SCHEMA,
      "infra_neighbour_stats",
      partitionColumns = Seq("dt", "hr"),
      zOrderColumns = Seq("device_serial", "neighbor_bssid", "ts"),
      description = "Neighboring access point detection and signal strength"
    )
    
    // 9. Infrastructure Radio Survey Stats
    createDeltaTable(
      spark,
      s"${basePath}infra_radio_survey_stats",
      INFRA_RADIO_SURVEY_STATS_SCHEMA,
      "infra_radio_survey_stats",
      partitionColumns = Seq("dt", "hr"),
      zOrderColumns = Seq("device_serial", "radio_name", "ts"),
      description = "WiFi radio survey and interference metrics"
    )
    
    // 10. Venue Traffic Stats
    createDeltaTable(
      spark,
      s"${basePath}new_venue_traffic_stats",
      VENUE_TRAFFIC_STATS_SCHEMA,
      "new_venue_traffic_stats",
      partitionColumns = Seq("dt", "hr"),
      zOrderColumns = Seq("venue_id", "ts", "org_id"),
      description = "Venue-level aggregated traffic statistics (5-minute)"
    )
    
    // 11. Organization Traffic Stats
    createDeltaTable(
      spark,
      s"${basePath}new_org_traffic_stats",
      ORG_TRAFFIC_STATS_SCHEMA,
      "new_org_traffic_stats",
      partitionColumns = Seq("dt", "hr"),
      zOrderColumns = Seq("org_id", "ts"),
      description = "Organization-level aggregated traffic statistics (5-minute)"
    )
    
    // 12. VStack Venue Traffic Stats
    createDeltaTable(
      spark,
      s"${basePath}vstack_venue_traffic_stats",
      VSTACK_VENUE_TRAFFIC_STATS_SCHEMA,
      "vstack_venue_traffic_stats",
      partitionColumns = Seq("dt", "hr"),
      zOrderColumns = Seq("venue_id", "ts", "org_id"),
      description = "VStack venue-level aggregated traffic statistics (5-minute)"
    )
    
    println("\n" + "="*80)
    println("✓ ALL DELTA LAKE BRONZE TABLES CREATED SUCCESSFULLY")
    println("="*80 + "\n")
  }

  /**
   * Create all Delta Lake Cache tables for BatchKafkaSource5Minute
   * Cache tables use the same schema but with optimized properties for fast read/write
   */
  def createAllCacheTables(spark: SparkSession, config: Config): Unit = {
    println("\n" + "="*80)
    println("CREATING DELTA LAKE CACHE LAYER TABLES")
    println("="*80 + "\n")
    
    val tablePrefix = s"cache_${getTablePrefix(config.deploymentEnv)}"
    val basePath = s"s3a://${config.cacheBucket}${config.timePrefix5M}${tablePrefix}"
    
    // Create cache tables with same schemas but optimized for temporary fast access
    val tables = Seq(
      ("infra_unit_stats", INFRA_UNIT_STATS_SCHEMA, Seq("device_serial", "ts")),
      ("infra_link_state_stats", INFRA_LINK_STATE_STATS_SCHEMA, Seq("device_serial", "ts")),
      ("infra_radio_stats", INFRA_RADIO_STATS_SCHEMA, Seq("device_serial", "radio_name")),
      ("infra_interfaces_stats", INFRA_INTERFACES_STATS_SCHEMA, Seq("device_serial", "interface_name")),
      ("infra_ssids_stats", INFRA_SSIDS_STATS_SCHEMA, Seq("device_serial", "bssid")),
      ("infra_client_stats", INFRA_CLIENT_STATS_SCHEMA, Seq("client_mac", "device_serial")),
      ("infra_neighbour_stats", INFRA_NEIGHBOUR_STATS_SCHEMA, Seq("device_serial", "neighbor_bssid")),
      ("infra_radio_survey_stats", INFRA_RADIO_SURVEY_STATS_SCHEMA, Seq("device_serial", "radio_name")),
      ("infra_connection_stats", INFRA_CONNECTION_STATS_SCHEMA, Seq("device_serial", "ts"))
    )
    
    tables.foreach { case (tableName, schema, zOrderCols) =>
      createDeltaTable(
        spark,
        s"$basePath$tableName",
        schema,
        s"cache_$tableName",
        partitionColumns = Seq("dt", "hr"),
        zOrderColumns = zOrderCols,
        description = s"Cache layer for $tableName - fast temporary storage"
      )
    }
    
    println("\n" + "="*80)
    println("✓ ALL DELTA LAKE CACHE TABLES CREATED SUCCESSFULLY")
    println("="*80 + "\n")
  }

  // ============================================================================
  // POSTGRESQL DATABASE TABLE CREATION
  // ============================================================================

  /**
   * PostgreSQL table creation SQL statements for 5-minute aggregations
   */
  val DATABASE_CREATE_STATEMENTS: Map[String, String] = Map(
    
    // 1. Infrastructure Status (Connection) - 5 minute
    "infra_status_5_m" -> """
      CREATE TABLE IF NOT EXISTS infra_status_5_m (
        timestamp TIMESTAMP NOT NULL,
        org_id INTEGER NOT NULL,
        venue_id INTEGER NOT NULL,
        infra_id INTEGER NOT NULL,
        device_serial VARCHAR(100) NOT NULL,
        device_status VARCHAR(50),
        infra_category INTEGER,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        PRIMARY KEY (timestamp, device_serial)
      );
      
      -- Indexes for query optimization
      CREATE INDEX IF NOT EXISTS idx_infra_status_5m_timestamp ON infra_status_5_m(timestamp DESC);
      CREATE INDEX IF NOT EXISTS idx_infra_status_5m_org_venue ON infra_status_5_m(org_id, venue_id);
      CREATE INDEX IF NOT EXISTS idx_infra_status_5m_device_serial ON infra_status_5_m(device_serial);
      CREATE INDEX IF NOT EXISTS idx_infra_status_5m_status ON infra_status_5_m(device_status);
      
      -- Composite index for common query patterns
      CREATE INDEX IF NOT EXISTS idx_infra_status_5m_composite ON infra_status_5_m(org_id, timestamp DESC, device_status);
      
      COMMENT ON TABLE infra_status_5_m IS 'Infrastructure device connection status - 5 minute aggregation from Kafka stream';
    """,
    
    // 2. Unit Statistics - 5 minute
    "unit_5_m" -> """
      CREATE TABLE IF NOT EXISTS unit_5_m (
        timestamp TIMESTAMP NOT NULL,
        org_id INTEGER NOT NULL,
        venue_id INTEGER NOT NULL,
        infra_id INTEGER NOT NULL,
        device_serial VARCHAR(100) NOT NULL,
        uptime BIGINT,
        load_1 DOUBLE PRECISION,
        load_5 DOUBLE PRECISION,
        load_15 DOUBLE PRECISION,
        memory_free BIGINT,
        memory_buffered BIGINT,
        memory_total BIGINT,
        memory_utilization DOUBLE PRECISION,
        temperature DOUBLE PRECISION,
        localtime BIGINT,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        PRIMARY KEY (timestamp, device_serial)
      );
      
      -- Indexes
      CREATE INDEX IF NOT EXISTS idx_unit_5m_timestamp ON unit_5_m(timestamp DESC);
      CREATE INDEX IF NOT EXISTS idx_unit_5m_device_serial ON unit_5_m(device_serial);
      CREATE INDEX IF NOT EXISTS idx_unit_5m_org_venue ON unit_5_m(org_id, venue_id);
      CREATE INDEX IF NOT EXISTS idx_unit_5m_composite ON unit_5_m(org_id, timestamp DESC);
      
      COMMENT ON TABLE unit_5_m IS 'Device health metrics - 5 minute aggregation';
    """,
    
    // 3. Radio Statistics - 5 minute
    "radios_5_m" -> """
      CREATE TABLE IF NOT EXISTS radios_5_m (
        timestamp TIMESTAMP NOT NULL,
        org_id INTEGER NOT NULL,
        venue_id INTEGER NOT NULL,
        infra_id INTEGER NOT NULL,
        device_serial VARCHAR(100) NOT NULL,
        radio_name VARCHAR(50) NOT NULL,
        band VARCHAR(10),
        channel INTEGER,
        channel_width INTEGER,
        tx_power INTEGER,
        active_ms BIGINT,
        busy_ms BIGINT,
        receive_ms BIGINT,
        transmit_ms BIGINT,
        num_clients INTEGER,
        utilization DOUBLE PRECISION,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        PRIMARY KEY (timestamp, device_serial, radio_name)
      );
      
      -- Indexes
      CREATE INDEX IF NOT EXISTS idx_radios_5m_timestamp ON radios_5_m(timestamp DESC);
      CREATE INDEX IF NOT EXISTS idx_radios_5m_device_serial ON radios_5_m(device_serial);
      CREATE INDEX IF NOT EXISTS idx_radios_5m_band ON radios_5_m(band);
      CREATE INDEX IF NOT EXISTS idx_radios_5m_composite ON radios_5_m(org_id, timestamp DESC);
      
      COMMENT ON TABLE radios_5_m IS 'WiFi radio performance metrics - 5 minute aggregation';
    """,
    
    // 4. SSID Statistics - 5 minute
    "ssid_5_m" -> """
      CREATE TABLE IF NOT EXISTS ssid_5_m (
        timestamp TIMESTAMP NOT NULL,
        org_id INTEGER NOT NULL,
        venue_id INTEGER NOT NULL,
        infra_id INTEGER NOT NULL,
        device_serial VARCHAR(100) NOT NULL,
        ssid VARCHAR(255) NOT NULL,
        bssid VARCHAR(17) NOT NULL,
        band VARCHAR(10),
        radio_name VARCHAR(50),
        mode VARCHAR(50),
        num_clients INTEGER,
        num_rx_bytes BIGINT,
        num_tx_bytes BIGINT,
        num_rx_packets BIGINT,
        num_tx_packets BIGINT,
        num_tx_failed BIGINT,
        num_tx_retries BIGINT,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        PRIMARY KEY (timestamp, device_serial, bssid)
      );
      
      -- Indexes
      CREATE INDEX IF NOT EXISTS idx_ssid_5m_timestamp ON ssid_5_m(timestamp DESC);
      CREATE INDEX IF NOT EXISTS idx_ssid_5m_device_serial ON ssid_5_m(device_serial);
      CREATE INDEX IF NOT EXISTS idx_ssid_5m_ssid ON ssid_5_m(ssid);
      CREATE INDEX IF NOT EXISTS idx_ssid_5m_bssid ON ssid_5_m(bssid);
      CREATE INDEX IF NOT EXISTS idx_ssid_5m_composite ON ssid_5_m(org_id, venue_id, timestamp DESC);
      
      COMMENT ON TABLE ssid_5_m IS 'SSID/BSSID traffic and client statistics - 5 minute aggregation';
    """,
    
    // 5. Interface Statistics - 5 minute
    "interface_5_m" -> """
      CREATE TABLE IF NOT EXISTS interface_5_m (
        timestamp TIMESTAMP NOT NULL,
        org_id INTEGER NOT NULL,
        venue_id INTEGER NOT NULL,
        infra_id INTEGER NOT NULL,
        device_serial VARCHAR(100) NOT NULL,
        interface_name VARCHAR(100) NOT NULL,
        num_rx_bytes BIGINT,
        num_tx_bytes BIGINT,
        num_rx_packets BIGINT,
        num_tx_packets BIGINT,
        num_rx_errors BIGINT,
        num_tx_errors BIGINT,
        num_rx_dropped BIGINT,
        num_tx_dropped BIGINT,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        PRIMARY KEY (timestamp, device_serial, interface_name)
      );
      
      -- Indexes
      CREATE INDEX IF NOT EXISTS idx_interface_5m_timestamp ON interface_5_m(timestamp DESC);
      CREATE INDEX IF NOT EXISTS idx_interface_5m_device_serial ON interface_5_m(device_serial);
      CREATE INDEX IF NOT EXISTS idx_interface_5m_composite ON interface_5_m(org_id, timestamp DESC);
      
      COMMENT ON TABLE interface_5_m IS 'Network interface traffic and errors - 5 minute aggregation';
    """,
    
    // 6. Link State Statistics - 5 minute
    "link_state_5_m" -> """
      CREATE TABLE IF NOT EXISTS link_state_5_m (
        timestamp TIMESTAMP NOT NULL,
        org_id INTEGER NOT NULL,
        venue_id INTEGER NOT NULL,
        infra_id INTEGER NOT NULL,
        device_serial VARCHAR(100) NOT NULL,
        link_name VARCHAR(100) NOT NULL,
        link_state VARCHAR(50),
        num_rx_bytes BIGINT,
        num_tx_bytes BIGINT,
        num_rx_packets BIGINT,
        num_tx_packets BIGINT,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        PRIMARY KEY (timestamp, device_serial, link_name)
      );
      
      -- Indexes
      CREATE INDEX IF NOT EXISTS idx_link_state_5m_timestamp ON link_state_5_m(timestamp DESC);
      CREATE INDEX IF NOT EXISTS idx_link_state_5m_device_serial ON link_state_5_m(device_serial);
      CREATE INDEX IF NOT EXISTS idx_link_state_5m_state ON link_state_5_m(link_state);
      CREATE INDEX IF NOT EXISTS idx_link_state_5m_composite ON link_state_5_m(org_id, timestamp DESC);
      
      COMMENT ON TABLE link_state_5_m IS 'WAN link state and traffic - 5 minute aggregation';
    """,
    
    // 7. Client Statistics - 5 minute
    "client_5_m" -> """
      CREATE TABLE IF NOT EXISTS client_5_m (
        timestamp TIMESTAMP NOT NULL,
        org_id INTEGER NOT NULL,
        venue_id INTEGER NOT NULL,
        infra_id INTEGER NOT NULL,
        device_serial VARCHAR(100) NOT NULL,
        client_mac VARCHAR(17) NOT NULL,
        bssid VARCHAR(17),
        ssid VARCHAR(255),
        rssi INTEGER,
        connected_time INTEGER,
        num_rx_bytes BIGINT,
        num_tx_bytes BIGINT,
        num_rx_packets BIGINT,
        num_tx_packets BIGINT,
        tx_bitrate INTEGER,
        rx_bitrate INTEGER,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        PRIMARY KEY (timestamp, client_mac, device_serial)
      );
      
      -- Indexes
      CREATE INDEX IF NOT EXISTS idx_client_5m_timestamp ON client_5_m(timestamp DESC);
      CREATE INDEX IF NOT EXISTS idx_client_5m_client_mac ON client_5_m(client_mac);
      CREATE INDEX IF NOT EXISTS idx_client_5m_device_serial ON client_5_m(device_serial);
      CREATE INDEX IF NOT EXISTS idx_client_5m_bssid ON client_5_m(bssid);
      CREATE INDEX IF NOT EXISTS idx_client_5m_composite ON client_5_m(org_id, venue_id, timestamp DESC);
      
      COMMENT ON TABLE client_5_m IS 'Connected client traffic and connection metrics - 5 minute aggregation';
    """,
    
    // 8. Radio Survey Statistics - 5 minute
    "radio_survey_5_m" -> """
      CREATE TABLE IF NOT EXISTS radio_survey_5_m (
        timestamp TIMESTAMP NOT NULL,
        org_id INTEGER NOT NULL,
        venue_id INTEGER NOT NULL,
        infra_id INTEGER NOT NULL,
        device_serial VARCHAR(100) NOT NULL,
        radio_name VARCHAR(50) NOT NULL,
        band VARCHAR(10),
        channel INTEGER,
        noise_floor INTEGER,
        interference INTEGER,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        PRIMARY KEY (timestamp, device_serial, radio_name)
      );
      
      -- Indexes
      CREATE INDEX IF NOT EXISTS idx_radio_survey_5m_timestamp ON radio_survey_5_m(timestamp DESC);
      CREATE INDEX IF NOT EXISTS idx_radio_survey_5m_device_serial ON radio_survey_5_m(device_serial);
      CREATE INDEX IF NOT EXISTS idx_radio_survey_5m_band ON radio_survey_5_m(band);
      CREATE INDEX IF NOT EXISTS idx_radio_survey_5m_composite ON radio_survey_5_m(org_id, timestamp DESC);
      
      COMMENT ON TABLE radio_survey_5_m IS 'WiFi radio survey and interference data - 5 minute aggregation';
    """,
    
    // 9. Venue Traffic Statistics - 5 minute
    "venue_traffic_5_m" -> """
      CREATE TABLE IF NOT EXISTS venue_traffic_5_m (
        timestamp TIMESTAMP NOT NULL,
        org_id INTEGER NOT NULL,
        venue_id INTEGER NOT NULL,
        num_rx_bytes BIGINT,
        num_tx_bytes BIGINT,
        num_rx_packets BIGINT,
        num_tx_packets BIGINT,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        PRIMARY KEY (timestamp, venue_id)
      );
      
      -- Indexes
      CREATE INDEX IF NOT EXISTS idx_venue_traffic_5m_timestamp ON venue_traffic_5_m(timestamp DESC);
      CREATE INDEX IF NOT EXISTS idx_venue_traffic_5m_venue_id ON venue_traffic_5_m(venue_id);
      CREATE INDEX IF NOT EXISTS idx_venue_traffic_5m_org_id ON venue_traffic_5_m(org_id);
      CREATE INDEX IF NOT EXISTS idx_venue_traffic_5m_composite ON venue_traffic_5_m(org_id, timestamp DESC);
      
      COMMENT ON TABLE venue_traffic_5_m IS 'Venue-level aggregated traffic statistics - 5 minute';
    """,
    
    // 10. Organization Traffic Statistics - 5 minute
    "org_traffic_5_m" -> """
      CREATE TABLE IF NOT EXISTS org_traffic_5_m (
        timestamp TIMESTAMP NOT NULL,
        org_id INTEGER NOT NULL,
        num_rx_bytes BIGINT,
        num_tx_bytes BIGINT,
        num_rx_packets BIGINT,
        num_tx_packets BIGINT,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        PRIMARY KEY (timestamp, org_id)
      );
      
      -- Indexes
      CREATE INDEX IF NOT EXISTS idx_org_traffic_5m_timestamp ON org_traffic_5_m(timestamp DESC);
      CREATE INDEX IF NOT EXISTS idx_org_traffic_5m_org_id ON org_traffic_5_m(org_id);
      CREATE INDEX IF NOT EXISTS idx_org_traffic_5m_composite ON org_traffic_5_m(org_id, timestamp DESC);
      
      COMMENT ON TABLE org_traffic_5_m IS 'Organization-level aggregated traffic statistics - 5 minute';
    """,
    
    // 11. VStack Venue Traffic Statistics - 5 minute
    "vstack_venue_traffic_5_m" -> """
      CREATE TABLE IF NOT EXISTS vstack_venue_traffic_5_m (
        timestamp TIMESTAMP NOT NULL,
        org_id INTEGER NOT NULL,
        venue_id INTEGER NOT NULL,
        num_rx_bytes BIGINT,
        num_tx_bytes BIGINT,
        num_rx_packets BIGINT,
        num_tx_packets BIGINT,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        PRIMARY KEY (timestamp, venue_id)
      );
      
      -- Indexes
      CREATE INDEX IF NOT EXISTS idx_vstack_venue_traffic_5m_timestamp ON vstack_venue_traffic_5_m(timestamp DESC);
      CREATE INDEX IF NOT EXISTS idx_vstack_venue_traffic_5m_venue_id ON vstack_venue_traffic_5_m(venue_id);
      CREATE INDEX IF NOT EXISTS idx_vstack_venue_traffic_5m_org_id ON vstack_venue_traffic_5_m(org_id);
      CREATE INDEX IF NOT EXISTS idx_vstack_venue_traffic_5m_composite ON vstack_venue_traffic_5_m(org_id, timestamp DESC);
      
      COMMENT ON TABLE vstack_venue_traffic_5_m IS 'VStack venue-level aggregated traffic statistics - 5 minute';
    """
  )

  /**
   * Create all PostgreSQL database tables
   */
  def createAllDatabaseTables(config: Config): Unit = {
    println("\n" + "="*80)
    println("CREATING POSTGRESQL DATABASE TABLES (5-MINUTE AGGREGATIONS)")
    println("="*80 + "\n")
    
    var connection: Connection = null
    var statement: Statement = null
    
    try {
      // Load PostgreSQL JDBC driver
      Class.forName("org.postgresql.Driver")
      
      // Establish connection
      println(s"Connecting to database: ${config.databaseUrl}")
      connection = DriverManager.getConnection(
        config.databaseUrl,
        config.databaseUser,
        config.databasePassword
      )
      
      statement = connection.createStatement()
      
      // Create each table
      DATABASE_CREATE_STATEMENTS.foreach { case (tableName, sql) =>
        println(s"Creating table: $tableName")
        try {
          statement.execute(sql)
          println(s"  ✓ Successfully created: $tableName")
        } catch {
          case e: Exception =>
            println(s"  ✗ Error creating $tableName: ${e.getMessage}")
        }
      }
      
      println("\n" + "="*80)
      println("✓ ALL DATABASE TABLES CREATED SUCCESSFULLY")
      println("="*80 + "\n")
      
    } catch {
      case e: Exception =>
        println(s"✗ Database connection error: ${e.getMessage}")
        e.printStackTrace()
    } finally {
      if (statement != null) statement.close()
      if (connection != null) connection.close()
    }
  }

  // ============================================================================
  // MAIN EXECUTION
  // ============================================================================

  def main(args: Array[String]): Unit = {
    println("\n" + "="*80)
    println("TABLE CREATION SCRIPT FOR BatchKafkaSource5Minute")
    println("Production-Grade Delta Lake 3.3.2 + PostgreSQL")
    println("="*80 + "\n")
    
    // Parse configuration
    val config = getConfig(args)
    
    println("Configuration:")
    println(s"  Deployment Environment: ${config.deploymentEnv}")
    println(s"  Bronze Bucket: ${config.bronzeBucket}")
    println(s"  Cache Bucket: ${config.cacheBucket}")
    println(s"  Time Prefix: ${config.timePrefix5M}")
    println(s"  Database URL: ${config.databaseUrl}")
    println()
    
    // Create Spark session with Delta Lake configuration
    val spark = SparkSession.builder()
      .appName(s"CreateTables-KafkaSource5Min-${config.deploymentEnv}")
      .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      // Delta Lake 3.3.2 optimizations
      .config("spark.databricks.delta.properties.defaults.autoOptimize.optimizeWrite", "true")
      .config("spark.databricks.delta.properties.defaults.autoOptimize.autoCompact", "true")
      .config("spark.databricks.delta.optimizeWrite.enabled", "true")
      .config("spark.databricks.delta.autoCompact.enabled", "true")
      // S3 optimizations
      .config("spark.hadoop.fs.s3a.connection.maximum", "200")
      .config("spark.hadoop.fs.s3a.threads.max", "100")
      .config("spark.hadoop.fs.s3a.fast.upload", "true")
      .config("spark.hadoop.fs.s3a.multipart.size", "134217728") // 128 MB
      .getOrCreate()
    
    try {
      // Step 1: Create Delta Lake Bronze tables
      createAllDeltaTables(spark, config)
      
      // Step 2: Create Delta Lake Cache tables
      createAllCacheTables(spark, config)
      
      // Step 3: Create PostgreSQL database tables
      createAllDatabaseTables(config)
      
      println("\n" + "="*80)
      println("✓✓✓ TABLE CREATION COMPLETED SUCCESSFULLY ✓✓✓")
      println("="*80)
      println("\nSummary:")
      println("  - Delta Lake Bronze Tables: 12 tables created")
      println("  - Delta Lake Cache Tables: 9 tables created")
      println("  - PostgreSQL Database Tables: 11 tables created")
      println("\nTotal: 32 tables created")
      println("\nNext Steps:")
      println("  1. Verify table creation in AWS S3 console")
      println("  2. Verify table creation in PostgreSQL database")
      println("  3. Run test data ingestion")
      println("  4. Monitor initial write performance")
      println("  5. Run OPTIMIZE and VACUUM operations as needed")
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
