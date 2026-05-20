//package shasta.telemetry.datapipelinepackage shasta.telemetry.datapipeline.infrastructure.schema
//
//package infrastructure.schema
//
//
//import org.apache.spark.sql.types._
//import scala.collection.immutable.ListMap
//
///**
// * Production-grade Schema Registry
// *
// * Centralized schema definitions for all tables in the telemetry pipeline.
// * This ensures:
// * - Explicit schema definition (no auto-inference)
// * - Schema versioning and evolution tracking
// * - Type safety and validation
// * - Documentation of data structures
// *
// * Schema Versioning Convention:
// * - Version format: v{major}.{minor}.{patch}
// * - Major: Breaking changes (field removal, type changes)
// * - Minor: Backward-compatible additions
// * - Patch: Documentation or metadata updates
// */
//object SchemaRegistry {
//
//  /**
//   * Schema Version Tracking
//   */
//  case class SchemaVersion(
//      version: String,
//      description: String,
//      createdAt: String,
//      deprecatedAt: Option[String] = None
//  )
//
//  case class TableSchema(
//      tableName: String,
//      schema: StructType,
//      version: SchemaVersion,
//      partitionKeys: Seq[String],
//      sortKeys: Option[Seq[String]] = None,
//      description: String
//  )
//
//  // =========================================================================
//  // BRONZE LAYER SCHEMAS (Raw/Internal 5-minute aggregations)
//  // =========================================================================
//
//  /**
//   * Infrastructure Connection Statistics - Raw Kafka stream processing
//   */
//  val INFRA_CONNECTION_STATS_SCHEMA: StructType = StructType(
//    Seq(
//      StructField("ts", TimestampType, nullable = false, Metadata.empty.withComment("Event timestamp")),
//      StructField("dt", DateType, nullable = false, Metadata.empty.withComment("Partition: date")),
//      StructField("hr", ByteType, nullable = false, Metadata.empty.withComment("Partition: hour (0-23)")),
//      StructField("org_id", IntegerType, nullable = false, Metadata.empty.withComment("Organization ID")),
//      StructField("venue_id", IntegerType, nullable = false, Metadata.empty.withComment("Venue ID")),
//      StructField("infra_id", IntegerType, nullable = false, Metadata.empty.withComment("Infrastructure device ID")),
//      StructField("device_serial", StringType, nullable = false, Metadata.empty.withComment("Device serial number (lowercase)")),
//      StructField("device_status", StringType, nullable = true, Metadata.empty.withComment("Connection status: connected/disconnected")),
//      StructField("infra_category", IntegerType, nullable = true, Metadata.empty.withComment("Device category: 1=AP, 2=Switch, 3=Gateway"))
//    )
//  )
//
//  val INFRA_CONNECTION_STATS = TableSchema(
//    tableName = "infra_connection_stats",
//    schema = INFRA_CONNECTION_STATS_SCHEMA,
//    version = SchemaVersion("v1.0.0", "Initial production schema", "2025-12-18"),
//    partitionKeys = Seq("dt", "hr"),
//    sortKeys = Some(Seq("ts", "device_serial")),
//    description = "Infrastructure device connection events from Kafka stream"
//  )
//
//  /**
//   * Infrastructure Unit Statistics - Device health metrics
//   */
//  val INFRA_UNIT_STATS_SCHEMA: StructType = StructType(
//    Seq(
//      StructField("ts", TimestampType, nullable = false),
//      StructField("dt", DateType, nullable = false),
//      StructField("hr", ByteType, nullable = false),
//      StructField("org_id", IntegerType, nullable = false),
//      StructField("venue_id", IntegerType, nullable = false),
//      StructField("infra_id", IntegerType, nullable = false),
//      StructField("device_serial", StringType, nullable = false),
//      StructField("uptime", LongType, nullable = true, Metadata.empty.withComment("Device uptime in seconds")),
//      StructField("load_1", DoubleType, nullable = true, Metadata.empty.withComment("1-minute load average")),
//      StructField("load_5", DoubleType, nullable = true, Metadata.empty.withComment("5-minute load average")),
//      StructField("load_15", DoubleType, nullable = true, Metadata.empty.withComment("15-minute load average")),
//      StructField("memory_free", LongType, nullable = true, Metadata.empty.withComment("Free memory in bytes")),
//      StructField("memory_buffered", LongType, nullable = true, Metadata.empty.withComment("Buffered memory in bytes")),
//      StructField("memory_total", LongType, nullable = true, Metadata.empty.withComment("Total memory in bytes")),
//      StructField("localtime", LongType, nullable = true, Metadata.empty.withComment("Device local timestamp (Unix epoch)"))
//    )
//  )
//
//  val INFRA_UNIT_STATS = TableSchema(
//    tableName = "infra_unit_stats",
//    schema = INFRA_UNIT_STATS_SCHEMA,
//    version = SchemaVersion("v1.0.0", "Initial production schema", "2025-12-18"),
//    partitionKeys = Seq("dt", "hr"),
//    sortKeys = Some(Seq("ts", "device_serial")),
//    description = "Device-level health and performance metrics"
//  )
//
//  /**
//   * Infrastructure Radio Statistics - WiFi radio metrics
//   */
//  val INFRA_RADIO_STATS_SCHEMA: StructType = StructType(
//    Seq(
//      StructField("ts", TimestampType, nullable = false),
//      StructField("dt", DateType, nullable = false),
//      StructField("hr", ByteType, nullable = false),
//      StructField("org_id", IntegerType, nullable = false),
//      StructField("venue_id", IntegerType, nullable = false),
//      StructField("infra_id", IntegerType, nullable = false),
//      StructField("device_serial", StringType, nullable = false),
//      StructField("radio_name", StringType, nullable = false, Metadata.empty.withComment("Radio interface name")),
//      StructField("band", StringType, nullable = true, Metadata.empty.withComment("Frequency band: 2G, 5G, 6G")),
//      StructField("channel", IntegerType, nullable = true, Metadata.empty.withComment("WiFi channel number")),
//      StructField("channel_width", IntegerType, nullable = true, Metadata.empty.withComment("Channel width in MHz")),
//      StructField("tx_power", IntegerType, nullable = true, Metadata.empty.withComment("Transmit power in dBm")),
//      StructField("active_ms", LongType, nullable = true, Metadata.empty.withComment("Active time in milliseconds")),
//      StructField("busy_ms", LongType, nullable = true, Metadata.empty.withComment("Busy time in milliseconds")),
//      StructField("receive_ms", LongType, nullable = true, Metadata.empty.withComment("Receive time in milliseconds")),
//      StructField("transmit_ms", LongType, nullable = true, Metadata.empty.withComment("Transmit time in milliseconds")),
//      StructField("num_clients", IntegerType, nullable = true, Metadata.empty.withComment("Number of connected clients"))
//    )
//  )
//
//  val INFRA_RADIO_STATS = TableSchema(
//    tableName = "infra_radio_stats",
//    schema = INFRA_RADIO_STATS_SCHEMA,
//    version = SchemaVersion("v1.0.0", "Initial production schema", "2025-12-18"),
//    partitionKeys = Seq("dt", "hr"),
//    sortKeys = Some(Seq("ts", "device_serial", "radio_name")),
//    description = "WiFi radio-level performance and utilization metrics"
//  )
//
//  /**
//   * Infrastructure Interface Statistics - Network interface metrics
//   */
//  val INFRA_INTERFACES_STATS_SCHEMA: StructType = StructType(
//    Seq(
//      StructField("ts", TimestampType, nullable = false),
//      StructField("dt", DateType, nullable = false),
//      StructField("hr", ByteType, nullable = false),
//      StructField("org_id", IntegerType, nullable = false),
//      StructField("venue_id", IntegerType, nullable = false),
//      StructField("infra_id", IntegerType, nullable = false),
//      StructField("device_serial", StringType, nullable = false),
//      StructField("interface_name", StringType, nullable = false),
//      StructField("num_rx_bytes", LongType, nullable = true),
//      StructField("num_tx_bytes", LongType, nullable = true),
//      StructField("num_rx_packets", LongType, nullable = true),
//      StructField("num_tx_packets", LongType, nullable = true),
//      StructField("num_rx_errors", LongType, nullable = true),
//      StructField("num_tx_errors", LongType, nullable = true),
//      StructField("num_rx_dropped", LongType, nullable = true),
//      StructField("num_tx_dropped", LongType, nullable = true)
//    )
//  )
//
//  val INFRA_INTERFACES_STATS = TableSchema(
//    tableName = "infra_interfaces_stats",
//    schema = INFRA_INTERFACES_STATS_SCHEMA,
//    version = SchemaVersion("v1.0.0", "Initial production schema", "2025-12-18"),
//    partitionKeys = Seq("dt", "hr"),
//    sortKeys = Some(Seq("ts", "device_serial", "interface_name")),
//    description = "Network interface-level traffic and error statistics"
//  )
//
//  /**
//   * Infrastructure SSID Statistics - WiFi SSID metrics
//   */
//  val INFRA_SSIDS_STATS_SCHEMA: StructType = StructType(
//    Seq(
//      StructField("ts", TimestampType, nullable = false),
//      StructField("dt", DateType, nullable = false),
//      StructField("hr", ByteType, nullable = false),
//      StructField("org_id", IntegerType, nullable = false),
//      StructField("venue_id", IntegerType, nullable = false),
//      StructField("infra_id", IntegerType, nullable = false),
//      StructField("device_serial", StringType, nullable = false),
//      StructField("ssid", StringType, nullable = false),
//      StructField("bssid", StringType, nullable = false),
//      StructField("band", StringType, nullable = true),
//      StructField("radio_name", StringType, nullable = true),
//      StructField("mode", StringType, nullable = true),
//      StructField("num_clients", IntegerType, nullable = true),
//      StructField("num_rx_bytes", LongType, nullable = true),
//      StructField("num_tx_bytes", LongType, nullable = true),
//      StructField("num_rx_packets", LongType, nullable = true),
//      StructField("num_tx_packets", LongType, nullable = true),
//      StructField("num_tx_failed", LongType, nullable = true),
//      StructField("num_tx_retries", LongType, nullable = true)
//    )
//  )
//
//  val INFRA_SSIDS_STATS = TableSchema(
//    tableName = "infra_ssids_stats",
//    schema = INFRA_SSIDS_STATS_SCHEMA,
//    version = SchemaVersion("v1.0.0", "Initial production schema", "2025-12-18"),
//    partitionKeys = Seq("dt", "hr"),
//    sortKeys = Some(Seq("ts", "device_serial", "bssid")),
//    description = "SSID-level traffic and client statistics"
//  )
//
//  /**
//   * Infrastructure Link State Statistics - WAN link metrics
//   */
//  val INFRA_LINK_STATE_STATS_SCHEMA: StructType = StructType(
//    Seq(
//      StructField("ts", TimestampType, nullable = false),
//      StructField("dt", DateType, nullable = false),
//      StructField("hr", ByteType, nullable = false),
//      StructField("org_id", IntegerType, nullable = false),
//      StructField("venue_id", IntegerType, nullable = false),
//      StructField("infra_id", IntegerType, nullable = false),
//      StructField("device_serial", StringType, nullable = false),
//      StructField("link_name", StringType, nullable = false),
//      StructField("link_state", StringType, nullable = true),
//      StructField("num_rx_bytes", LongType, nullable = true),
//      StructField("num_tx_bytes", LongType, nullable = true),
//      StructField("num_rx_packets", LongType, nullable = true),
//      StructField("num_tx_packets", LongType, nullable = true)
//    )
//  )
//
//  val INFRA_LINK_STATE_STATS = TableSchema(
//    tableName = "infra_link_state_stats",
//    schema = INFRA_LINK_STATE_STATS_SCHEMA,
//    version = SchemaVersion("v1.0.0", "Initial production schema", "2025-12-18"),
//    partitionKeys = Seq("dt", "hr"),
//    sortKeys = Some(Seq("ts", "device_serial", "link_name")),
//    description = "WAN link state and traffic statistics"
//  )
//
//  /**
//   * Infrastructure Client Statistics - Connected client metrics
//   */
//  val INFRA_CLIENT_STATS_SCHEMA: StructType = StructType(
//    Seq(
//      StructField("ts", TimestampType, nullable = false),
//      StructField("dt", DateType, nullable = false),
//      StructField("hr", ByteType, nullable = false),
//      StructField("org_id", IntegerType, nullable = false),
//      StructField("venue_id", IntegerType, nullable = false),
//      StructField("infra_id", IntegerType, nullable = false),
//      StructField("device_serial", StringType, nullable = false),
//      StructField("client_mac", StringType, nullable = false),
//      StructField("bssid", StringType, nullable = true),
//      StructField("ssid", StringType, nullable = true),
//      StructField("rssi", IntegerType, nullable = true),
//      StructField("connected_time", IntegerType, nullable = true),
//      StructField("num_rx_bytes", LongType, nullable = true),
//      StructField("num_tx_bytes", LongType, nullable = true),
//      StructField("num_rx_packets", LongType, nullable = true),
//      StructField("num_tx_packets", LongType, nullable = true),
//      StructField("tx_bitrate", IntegerType, nullable = true),
//      StructField("rx_bitrate", IntegerType, nullable = true)
//    )
//  )
//
//  val INFRA_CLIENT_STATS = TableSchema(
//    tableName = "infra_client_stats",
//    schema = INFRA_CLIENT_STATS_SCHEMA,
//    version = SchemaVersion("v1.0.0", "Initial production schema", "2025-12-18"),
//    partitionKeys = Seq("dt", "hr"),
//    sortKeys = Some(Seq("ts", "device_serial", "client_mac")),
//    description = "Client-level connection and traffic statistics"
//  )
//
//  /**
//   * Infrastructure Neighbor Statistics - Neighboring AP metrics
//   */
//  val INFRA_NEIGHBOUR_STATS_SCHEMA: StructType = StructType(
//    Seq(
//      StructField("ts", TimestampType, nullable = false),
//      StructField("dt", DateType, nullable = false),
//      StructField("hr", ByteType, nullable = false),
//      StructField("org_id", IntegerType, nullable = false),
//      StructField("venue_id", IntegerType, nullable = false),
//      StructField("infra_id", IntegerType, nullable = false),
//      StructField("device_serial", StringType, nullable = false),
//      StructField("neighbor_bssid", StringType, nullable = false),
//      StructField("neighbor_ssid", StringType, nullable = true),
//      StructField("channel", IntegerType, nullable = true),
//      StructField("band", StringType, nullable = true),
//      StructField("rssi", IntegerType, nullable = true)
//    )
//  )
//
//  val INFRA_NEIGHBOUR_STATS = TableSchema(
//    tableName = "infra_neighbor_stats",
//    schema = INFRA_NEIGHBOUR_STATS_SCHEMA,
//    version = SchemaVersion("v1.0.0", "Initial production schema", "2025-12-18"),
//    partitionKeys = Seq("dt", "hr"),
//    sortKeys = Some(Seq("ts", "device_serial", "neighbor_bssid")),
//    description = "Neighboring access point detection and signal strength"
//  )
//
//  // =========================================================================
//  // SILVER LAYER SCHEMAS (Aggregated business metrics - 5min, 15min, 30min)
//  // =========================================================================
//
//  /**
//   * Organization State - Organization-level snapshot
//   */
//  val ORG_STATE_SCHEMA: StructType = StructType(
//    Seq(
//      StructField("ts", TimestampType, nullable = false),
//      StructField("dt", DateType, nullable = false),
//      StructField("hr", ByteType, nullable = false),
//      StructField("org_id", IntegerType, nullable = false),
//      StructField("org_name", StringType, nullable = true),
//      StructField("total_venues", IntegerType, nullable = true),
//      StructField("total_devices", IntegerType, nullable = true),
//      StructField("connected_devices", IntegerType, nullable = true),
//      StructField("disconnected_devices", IntegerType, nullable = true),
//      StructField("total_clients", IntegerType, nullable = true)
//    )
//  )
//
//  val ORG_STATE = TableSchema(
//    tableName = "org_state",
//    schema = ORG_STATE_SCHEMA,
//    version = SchemaVersion("v1.0.0", "Initial production schema", "2025-12-18"),
//    partitionKeys = Seq("dt", "hr"),
//    sortKeys = Some(Seq("ts", "org_id")),
//    description = "Organization-level state snapshot at aggregation interval"
//  )
//
//  /**
//   * Venue State - Venue-level snapshot
//   */
//  val VENUE_STATE_SCHEMA: StructType = StructType(
//    Seq(
//      StructField("ts", TimestampType, nullable = false),
//      StructField("dt", DateType, nullable = false),
//      StructField("hr", ByteType, nullable = false),
//      StructField("org_id", IntegerType, nullable = false),
//      StructField("venue_id", IntegerType, nullable = false),
//      StructField("venue_name", StringType, nullable = true),
//      StructField("total_devices", IntegerType, nullable = true),
//      StructField("connected_devices", IntegerType, nullable = true),
//      StructField("disconnected_devices", IntegerType, nullable = true),
//      StructField("total_clients", IntegerType, nullable = true),
//      StructField("total_aps", IntegerType, nullable = true),
//      StructField("total_switches", IntegerType, nullable = true),
//      StructField("total_gateways", IntegerType, nullable = true)
//    )
//  )
//
//  val VENUE_STATE = TableSchema(
//    tableName = "venue_state",
//    schema = VENUE_STATE_SCHEMA,
//    version = SchemaVersion("v1.0.0", "Initial production schema", "2025-12-18"),
//    partitionKeys = Seq("dt", "hr"),
//    sortKeys = Some(Seq("ts", "venue_id")),
//    description = "Venue-level state snapshot at aggregation interval"
//  )
//
//  /**
//   * Infrastructure State - Device-level snapshot
//   */
//  val INFRA_STATE_SCHEMA: StructType = StructType(
//    Seq(
//      StructField("ts", TimestampType, nullable = false),
//      StructField("dt", DateType, nullable = false),
//      StructField("hr", ByteType, nullable = false),
//      StructField("org_id", IntegerType, nullable = false),
//      StructField("venue_id", IntegerType, nullable = false),
//      StructField("infra_id", IntegerType, nullable = false),
//      StructField("device_serial", StringType, nullable = false),
//      StructField("infra_name", StringType, nullable = true),
//      StructField("infra_category", IntegerType, nullable = true),
//      StructField("device_status", StringType, nullable = true),
//      StructField("uptime", LongType, nullable = true),
//      StructField("total_clients", IntegerType, nullable = true),
//      StructField("memory_utilization", DoubleType, nullable = true),
//      StructField("is_active", BooleanType, nullable = true)
//    )
//  )
//
//  val INFRA_STATE = TableSchema(
//    tableName = "infra_state",
//    schema = INFRA_STATE_SCHEMA,
//    version = SchemaVersion("v1.0.0", "Initial production schema", "2025-12-18"),
//    partitionKeys = Seq("dt", "hr"),
//    sortKeys = Some(Seq("ts", "device_serial")),
//    description = "Infrastructure device state snapshot at aggregation interval"
//  )
//
//  /**
//   * Organization Statistics - Aggregated org metrics
//   */
//  val ORG_STATS_SCHEMA: StructType = StructType(
//    Seq(
//      StructField("ts", TimestampType, nullable = false),
//      StructField("dt", DateType, nullable = false),
//      StructField("hr", ByteType, nullable = false),
//      StructField("org_id", IntegerType, nullable = false),
//      StructField("total_rx_bytes", LongType, nullable = true),
//      StructField("total_tx_bytes", LongType, nullable = true),
//      StructField("total_rx_packets", LongType, nullable = true),
//      StructField("total_tx_packets", LongType, nullable = true),
//      StructField("avg_client_count", DoubleType, nullable = true),
//      StructField("peak_client_count", IntegerType, nullable = true),
//      StructField("total_unique_clients", IntegerType, nullable = true)
//    )
//  )
//
//  val ORG_STATS = TableSchema(
//    tableName = "org_stats",
//    schema = ORG_STATS_SCHEMA,
//    version = SchemaVersion("v1.0.0", "Initial production schema", "2025-12-18"),
//    partitionKeys = Seq("dt", "hr"),
//    sortKeys = Some(Seq("ts", "org_id")),
//    description = "Aggregated organization-level traffic and client statistics"
//  )
//
//  /**
//   * Venue Statistics - Aggregated venue metrics
//   */
//  val VENUE_STATS_SCHEMA: StructType = StructType(
//    Seq(
//      StructField("ts", TimestampType, nullable = false),
//      StructField("dt", DateType, nullable = false),
//      StructField("hr", ByteType, nullable = false),
//      StructField("org_id", IntegerType, nullable = false),
//      StructField("venue_id", IntegerType, nullable = false),
//      StructField("total_rx_bytes", LongType, nullable = true),
//      StructField("total_tx_bytes", LongType, nullable = true),
//      StructField("total_rx_packets", LongType, nullable = true),
//      StructField("total_tx_packets", LongType, nullable = true),
//      StructField("avg_client_count", DoubleType, nullable = true),
//      StructField("peak_client_count", IntegerType, nullable = true),
//      StructField("total_unique_clients", IntegerType, nullable = true)
//    )
//  )
//
//  val VENUE_STATS = TableSchema(
//    tableName = "venue_stats",
//    schema = VENUE_STATS_SCHEMA,
//    version = SchemaVersion("v1.0.0", "Initial production schema", "2025-12-18"),
//    partitionKeys = Seq("dt", "hr"),
//    sortKeys = Some(Seq("ts", "venue_id")),
//    description = "Aggregated venue-level traffic and client statistics"
//  )
//
//  /**
//   * Infrastructure Statistics - Aggregated device metrics
//   */
//  val INFRA_STATS_SCHEMA: StructType = StructType(
//    Seq(
//      StructField("ts", TimestampType, nullable = false),
//      StructField("dt", DateType, nullable = false),
//      StructField("hr", ByteType, nullable = false),
//      StructField("org_id", IntegerType, nullable = false),
//      StructField("venue_id", IntegerType, nullable = false),
//      StructField("infra_id", IntegerType, nullable = false),
//      StructField("device_serial", StringType, nullable = false),
//      StructField("total_rx_bytes", LongType, nullable = true),
//      StructField("total_tx_bytes", LongType, nullable = true),
//      StructField("total_rx_packets", LongType, nullable = true),
//      StructField("total_tx_packets", LongType, nullable = true),
//      StructField("avg_client_count", DoubleType, nullable = true),
//      StructField("peak_client_count", IntegerType, nullable = true),
//      StructField("avg_memory_utilization", DoubleType, nullable = true),
//      StructField("avg_load_1", DoubleType, nullable = true)
//    )
//  )
//
//  val INFRA_STATS = TableSchema(
//    tableName = "infra_stats",
//    schema = INFRA_STATS_SCHEMA,
//    version = SchemaVersion("v1.0.0", "Initial production schema", "2025-12-18"),
//    partitionKeys = Seq("dt", "hr"),
//    sortKeys = Some(Seq("ts", "device_serial")),
//    description = "Aggregated infrastructure device traffic and performance statistics"
//  )
//
//  /**
//   * Client State - Connected client snapshot
//   */
//  val CLIENT_STATE_SCHEMA: StructType = StructType(
//    Seq(
//      StructField("ts", TimestampType, nullable = false),
//      StructField("dt", DateType, nullable = false),
//      StructField("hr", ByteType, nullable = false),
//      StructField("org_id", IntegerType, nullable = false),
//      StructField("venue_id", IntegerType, nullable = false),
//      StructField("infra_id", IntegerType, nullable = false),
//      StructField("device_serial", StringType, nullable = false),
//      StructField("client_mac", StringType, nullable = false),
//      StructField("bssid", StringType, nullable = true),
//      StructField("ssid", StringType, nullable = true),
//      StructField("connection_state", StringType, nullable = true),
//      StructField("rssi", IntegerType, nullable = true),
//      StructField("band", StringType, nullable = true)
//    )
//  )
//
//  val CLIENT_STATE = TableSchema(
//    tableName = "client_state",
//    schema = CLIENT_STATE_SCHEMA,
//    version = SchemaVersion("v1.0.0", "Initial production schema", "2025-12-18"),
//    partitionKeys = Seq("dt", "hr"),
//    sortKeys = Some(Seq("ts", "client_mac")),
//    description = "Client connection state snapshot at aggregation interval"
//  )
//
//  /**
//   * Client Statistics - Aggregated client metrics
//   */
//  val CLIENT_STATS_SCHEMA: StructType = StructType(
//    Seq(
//      StructField("ts", TimestampType, nullable = false),
//      StructField("dt", DateType, nullable = false),
//      StructField("hr", ByteType, nullable = false),
//      StructField("org_id", IntegerType, nullable = false),
//      StructField("venue_id", IntegerType, nullable = false),
//      StructField("client_mac", StringType, nullable = false),
//      StructField("total_rx_bytes", LongType, nullable = true),
//      StructField("total_tx_bytes", LongType, nullable = true),
//      StructField("total_rx_packets", LongType, nullable = true),
//      StructField("total_tx_packets", LongType, nullable = true),
//      StructField("avg_rssi", DoubleType, nullable = true),
//      StructField("connection_duration", LongType, nullable = true)
//    )
//  )
//
//  val CLIENT_STATS = TableSchema(
//    tableName = "client_stats",
//    schema = CLIENT_STATS_SCHEMA,
//    version = SchemaVersion("v1.0.0", "Initial production schema", "2025-12-18"),
//    partitionKeys = Seq("dt", "hr"),
//    sortKeys = Some(Seq("ts", "client_mac")),
//    description = "Aggregated client-level traffic and connection statistics"
//  )
//
//  // =========================================================================
//  // SCHEMA REGISTRY AND LOOKUP
//  // =========================================================================
//
//  /**
//   * Central schema registry - all table schemas indexed by name
//   */
//  val ALL_SCHEMAS: Map[String, TableSchema] = ListMap(
//    // Bronze Layer (Raw)
//    "infra_connection_stats" -> INFRA_CONNECTION_STATS,
//    "infra_unit_stats" -> INFRA_UNIT_STATS,
//    "infra_radio_stats" -> INFRA_RADIO_STATS,
//    "infra_interfaces_stats" -> INFRA_INTERFACES_STATS,
//    "infra_ssids_stats" -> INFRA_SSIDS_STATS,
//    "infra_link_state_stats" -> INFRA_LINK_STATE_STATS,
//    "infra_client_stats" -> INFRA_CLIENT_STATS,
//    "infra_neighbor_stats" -> INFRA_NEIGHBOUR_STATS,
//
//    // Silver Layer (Aggregated)
//    "org_state" -> ORG_STATE,
//    "venue_state" -> VENUE_STATE,
//    "infra_state" -> INFRA_STATE,
//    "org_stats" -> ORG_STATS,
//    "venue_stats" -> VENUE_STATS,
//    "infra_stats" -> INFRA_STATS,
//    "client_state" -> CLIENT_STATE,
//    "client_stats" -> CLIENT_STATS
//  )
//
//  /**
//   * Get schema by table name
//   */
//  def getSchema(tableName: String): Option[TableSchema] = {
//    ALL_SCHEMAS.get(tableName)
//  }
//
//  /**
//   * Get schema for specific layer and aggregation
//   */
//  def getSchemasByLayer(layer: String): Seq[TableSchema] = {
//    layer.toLowerCase match {
//      case "bronze" => ALL_SCHEMAS.filter(_._1.startsWith("infra_")).values.toSeq
//      case "silver" => ALL_SCHEMAS.filterNot(_._1.startsWith("infra_")).values.toSeq
//      case _ => Seq.empty
//    }
//  }
//
//  /**
//   * Validate if a DataFrame matches the expected schema
//   */
//  def validateSchema(df: org.apache.spark.sql.DataFrame, tableName: String): Either[String, Unit] = {
//    getSchema(tableName) match {
//      case Some(tableSchema) =>
//        val expectedSchema = tableSchema.schema
//        val actualSchema = df.schema
//
//        // Check if all required fields exist with correct types
//        val missingFields = expectedSchema.fields.filterNot { expectedField =>
//          actualSchema.fields.exists { actualField =>
//            actualField.name == expectedField.name && actualField.dataType == expectedField.dataType
//          }
//        }
//
//        if (missingFields.isEmpty) {
//          Right(())
//        } else {
//          Left(s"Schema validation failed for table '$tableName'. Missing or incompatible fields: ${missingFields.map(f => s"${f.name}:${f.dataType}").mkString(", ")}")
//        }
//      case None =>
//        Left(s"No schema definition found for table: $tableName")
//    }
//  }
//
//  /**
//   * Get all table names
//   */
//  def getAllTableNames: Seq[String] = ALL_SCHEMAS.keys.toSeq
//
//  /**
//   * Print schema documentation
//   */
//  def printSchemaDoc(tableName: String): Unit = {
//    getSchema(tableName).foreach { ts =>
//      println(s"=== ${ts.tableName} ===")
//      println(s"Version: ${ts.version.version} (${ts.version.createdAt})")
//      println(s"Description: ${ts.description}")
//      println(s"Partition Keys: ${ts.partitionKeys.mkString(", ")}")
//      ts.sortKeys.foreach(keys => println(s"Sort Keys: ${keys.mkString(", ")}"))
//      println("\nFields:")
//      ts.schema.fields.foreach { field =>
//        val comment = field.metadata.getString("comment") match {
//          case c if c.nonEmpty => s" - $c"
//          case _ => ""
//        }
//        println(s"  ${field.name}: ${field.dataType}${if (!field.nullable) " (NOT NULL)" else ""}$comment")
//      }
//      println()
//    }
//  }
//}
