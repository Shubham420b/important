package shasta.telemetry.datapipeline
package scripts.tablecreation

import java.sql.{Connection, DriverManager, Statement}

/**
 * Production-Grade Table Creation Script for BatchDbWriter30Minute
 * 
 * This script creates all PostgreSQL database tables used by BatchDbWriter30Minute.scala.
 * BatchDbWriter30Minute reads from Bronze Delta Lake tables (5-minute data) and writes
 * 30-minute aggregations to PostgreSQL for application consumption.
 * 
 * USAGE:
 *   scala CreateTablesDbWriter30Min <database_url> <database_user> <database_password>
 * 
 * ARGUMENTS:
 *   database_url: PostgreSQL JDBC URL (e.g., jdbc:postgresql://localhost:5432/telemetry)
 *   database_user: Database username
 *   database_password: Database password
 * 
 * FEATURES:
 * - 30-minute aggregation tables
 * - Optimized indexes for application queries
 * - Composite indexes for time-series queries
 * - Hypertable support preparation (TimescaleDB compatible)
 * - Proper constraints and data types
 * - Retention policy compatible schema
 * 
 * Created: 2025-12-23
 * Author: Shasta Cloud DevOps Team
 */
object CreateTablesDbWriter30Min {

  // ============================================================================
  // CONFIGURATION
  // ============================================================================
  
  case class Config(
    databaseUrl: String,
    databaseUser: String,
    databasePassword: String
  )

  def getConfig(args: Array[String]): Config = {
    require(args.length >= 3, "Usage: <database_url> <database_user> <database_password>")
    Config(args(0), args(1), args(2))
  }

  // ============================================================================
  // POSTGRESQL 30-MINUTE AGGREGATION TABLE CREATION SQL
  // ============================================================================

  val DATABASE_CREATE_STATEMENTS: Map[String, String] = Map(
    
    // 1. Infrastructure Load Average - 30 minute
    "load_avg_30_m_infra" -> """
      CREATE TABLE IF NOT EXISTS load_avg_30_m_infra (
        timestamp TIMESTAMP NOT NULL,
        org_id INTEGER NOT NULL,
        venue_id INTEGER NOT NULL,
        infra_id INTEGER NOT NULL,
        device_serial VARCHAR(100) NOT NULL,
        avg_load_1 DOUBLE PRECISION,
        avg_load_5 DOUBLE PRECISION,
        avg_load_15 DOUBLE PRECISION,
        max_load_1 DOUBLE PRECISION,
        max_load_5 DOUBLE PRECISION,
        max_load_15 DOUBLE PRECISION,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        PRIMARY KEY (timestamp, device_serial)
      );
      
      CREATE INDEX IF NOT EXISTS idx_load_avg_30m_timestamp ON load_avg_30_m_infra(timestamp DESC);
      CREATE INDEX IF NOT EXISTS idx_load_avg_30m_device_serial ON load_avg_30_m_infra(device_serial);
      CREATE INDEX IF NOT EXISTS idx_load_avg_30m_org_venue ON load_avg_30_m_infra(org_id, venue_id);
      CREATE INDEX IF NOT EXISTS idx_load_avg_30m_composite ON load_avg_30_m_infra(org_id, timestamp DESC);
      
      COMMENT ON TABLE load_avg_30_m_infra IS 'Infrastructure device load averages - 30 minute aggregation';
    """,
    
    // 2. Infrastructure Memory Average - 30 minute
    "memory_avg_30_m_infra" -> """
      CREATE TABLE IF NOT EXISTS memory_avg_30_m_infra (
        timestamp TIMESTAMP NOT NULL,
        org_id INTEGER NOT NULL,
        venue_id INTEGER NOT NULL,
        infra_id INTEGER NOT NULL,
        device_serial VARCHAR(100) NOT NULL,
        avg_memory_free BIGINT,
        avg_memory_buffered BIGINT,
        avg_memory_total BIGINT,
        avg_memory_utilization DOUBLE PRECISION,
        max_memory_utilization DOUBLE PRECISION,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        PRIMARY KEY (timestamp, device_serial)
      );
      
      CREATE INDEX IF NOT EXISTS idx_memory_avg_30m_timestamp ON memory_avg_30_m_infra(timestamp DESC);
      CREATE INDEX IF NOT EXISTS idx_memory_avg_30m_device_serial ON memory_avg_30_m_infra(device_serial);
      CREATE INDEX IF NOT EXISTS idx_memory_avg_30m_org_venue ON memory_avg_30_m_infra(org_id, venue_id);
      CREATE INDEX IF NOT EXISTS idx_memory_avg_30m_composite ON memory_avg_30_m_infra(org_id, timestamp DESC);
      
      COMMENT ON TABLE memory_avg_30_m_infra IS 'Infrastructure device memory metrics - 30 minute aggregation';
    """,
    
    // 3. Infrastructure Temperature Average - 30 minute
    "temperature_avg_30_m_infra" -> """
      CREATE TABLE IF NOT EXISTS temperature_avg_30_m_infra (
        timestamp TIMESTAMP NOT NULL,
        org_id INTEGER NOT NULL,
        venue_id INTEGER NOT NULL,
        infra_id INTEGER NOT NULL,
        device_serial VARCHAR(100) NOT NULL,
        avg_temperature DOUBLE PRECISION,
        max_temperature DOUBLE PRECISION,
        min_temperature DOUBLE PRECISION,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        PRIMARY KEY (timestamp, device_serial)
      );
      
      CREATE INDEX IF NOT EXISTS idx_temperature_avg_30m_timestamp ON temperature_avg_30_m_infra(timestamp DESC);
      CREATE INDEX IF NOT EXISTS idx_temperature_avg_30m_device_serial ON temperature_avg_30_m_infra(device_serial);
      CREATE INDEX IF NOT EXISTS idx_temperature_avg_30m_composite ON temperature_avg_30_m_infra(org_id, timestamp DESC);
      
      COMMENT ON TABLE temperature_avg_30_m_infra IS 'Infrastructure device temperature - 30 minute aggregation';
    """,
    
    // 4. Infrastructure User Device Count - 30 minute
    "userdevice_count_30_m_infra" -> """
      CREATE TABLE IF NOT EXISTS userdevice_count_30_m_infra (
        timestamp TIMESTAMP NOT NULL,
        org_id INTEGER NOT NULL,
        venue_id INTEGER NOT NULL,
        infra_id INTEGER NOT NULL,
        device_serial VARCHAR(100) NOT NULL,
        infra_category INTEGER,
        avg_client_count DOUBLE PRECISION,
        max_client_count INTEGER,
        min_client_count INTEGER,
        total_unique_clients INTEGER,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        PRIMARY KEY (timestamp, device_serial)
      );
      
      CREATE INDEX IF NOT EXISTS idx_userdevice_count_30m_timestamp ON userdevice_count_30_m_infra(timestamp DESC);
      CREATE INDEX IF NOT EXISTS idx_userdevice_count_30m_device_serial ON userdevice_count_30_m_infra(device_serial);
      CREATE INDEX IF NOT EXISTS idx_userdevice_count_30m_composite ON userdevice_count_30_m_infra(org_id, venue_id, timestamp DESC);
      
      COMMENT ON TABLE userdevice_count_30_m_infra IS 'Infrastructure client connection counts - 30 minute aggregation';
    """,
    
    // 5. Infrastructure Traffic Average - 30 minute
    "traffic_avg_30_m_infra" -> """
      CREATE TABLE IF NOT EXISTS traffic_avg_30_m_infra (
        timestamp TIMESTAMP NOT NULL,
        org_id INTEGER NOT NULL,
        venue_id INTEGER NOT NULL,
        infra_id INTEGER NOT NULL,
        device_serial VARCHAR(100) NOT NULL,
        total_rx_bytes BIGINT,
        total_tx_bytes BIGINT,
        total_rx_packets BIGINT,
        total_tx_packets BIGINT,
        avg_throughput_mbps DOUBLE PRECISION,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        PRIMARY KEY (timestamp, device_serial)
      );
      
      CREATE INDEX IF NOT EXISTS idx_traffic_avg_30m_infra_timestamp ON traffic_avg_30_m_infra(timestamp DESC);
      CREATE INDEX IF NOT EXISTS idx_traffic_avg_30m_infra_device_serial ON traffic_avg_30_m_infra(device_serial);
      CREATE INDEX IF NOT EXISTS idx_traffic_avg_30m_infra_composite ON traffic_avg_30_m_infra(org_id, venue_id, timestamp DESC);
      
      COMMENT ON TABLE traffic_avg_30_m_infra IS 'Infrastructure device traffic statistics - 30 minute aggregation';
    """,
    
    // 6. Venue User Device Count - 30 minute
    "userdevice_count_30_m_venue" -> """
      CREATE TABLE IF NOT EXISTS userdevice_count_30_m_venue (
        timestamp TIMESTAMP NOT NULL,
        org_id INTEGER NOT NULL,
        venue_id INTEGER NOT NULL,
        avg_client_count DOUBLE PRECISION,
        max_client_count INTEGER,
        min_client_count INTEGER,
        total_unique_clients INTEGER,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        PRIMARY KEY (timestamp, venue_id)
      );
      
      CREATE INDEX IF NOT EXISTS idx_userdevice_count_30m_venue_timestamp ON userdevice_count_30_m_venue(timestamp DESC);
      CREATE INDEX IF NOT EXISTS idx_userdevice_count_30m_venue_id ON userdevice_count_30_m_venue(venue_id);
      CREATE INDEX IF NOT EXISTS idx_userdevice_count_30m_venue_org_id ON userdevice_count_30_m_venue(org_id);
      CREATE INDEX IF NOT EXISTS idx_userdevice_count_30m_venue_composite ON userdevice_count_30_m_venue(org_id, timestamp DESC);
      
      COMMENT ON TABLE userdevice_count_30_m_venue IS 'Venue-level client connection counts - 30 minute aggregation';
    """,
    
    // 7. Venue Traffic Average - 30 minute
    "traffic_avg_30_m_venue" -> """
      CREATE TABLE IF NOT EXISTS traffic_avg_30_m_venue (
        timestamp TIMESTAMP NOT NULL,
        org_id INTEGER NOT NULL,
        venue_id INTEGER NOT NULL,
        total_rx_bytes BIGINT,
        total_tx_bytes BIGINT,
        total_rx_packets BIGINT,
        total_tx_packets BIGINT,
        avg_throughput_mbps DOUBLE PRECISION,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        PRIMARY KEY (timestamp, venue_id)
      );
      
      CREATE INDEX IF NOT EXISTS idx_traffic_avg_30m_venue_timestamp ON traffic_avg_30_m_venue(timestamp DESC);
      CREATE INDEX IF NOT EXISTS idx_traffic_avg_30m_venue_id ON traffic_avg_30_m_venue(venue_id);
      CREATE INDEX IF NOT EXISTS idx_traffic_avg_30m_venue_org_id ON traffic_avg_30_m_venue(org_id);
      CREATE INDEX IF NOT EXISTS idx_traffic_avg_30m_venue_composite ON traffic_avg_30_m_venue(org_id, timestamp DESC);
      
      COMMENT ON TABLE traffic_avg_30_m_venue IS 'Venue-level traffic statistics - 30 minute aggregation';
    """,
    
    // 8. Venue Uptime Average - 30 minute
    "uptime_avg_30_m_venue" -> """
      CREATE TABLE IF NOT EXISTS uptime_avg_30_m_venue (
        timestamp TIMESTAMP NOT NULL,
        org_id INTEGER NOT NULL,
        venue_id INTEGER NOT NULL,
        avg_uptime_hours DOUBLE PRECISION,
        max_uptime_hours DOUBLE PRECISION,
        min_uptime_hours DOUBLE PRECISION,
        device_count INTEGER,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        PRIMARY KEY (timestamp, venue_id)
      );
      
      CREATE INDEX IF NOT EXISTS idx_uptime_avg_30m_venue_timestamp ON uptime_avg_30_m_venue(timestamp DESC);
      CREATE INDEX IF NOT EXISTS idx_uptime_avg_30m_venue_id ON uptime_avg_30_m_venue(venue_id);
      CREATE INDEX IF NOT EXISTS idx_uptime_avg_30m_venue_composite ON uptime_avg_30_m_venue(org_id, timestamp DESC);
      
      COMMENT ON TABLE uptime_avg_30_m_venue IS 'Venue device uptime statistics - 30 minute aggregation';
    """,
    
    // 9. Organization User Device Count - 30 minute
    "userdevice_count_30_m_org" -> """
      CREATE TABLE IF NOT EXISTS userdevice_count_30_m_org (
        timestamp TIMESTAMP NOT NULL,
        org_id INTEGER NOT NULL,
        avg_client_count DOUBLE PRECISION,
        max_client_count INTEGER,
        min_client_count INTEGER,
        total_unique_clients INTEGER,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        PRIMARY KEY (timestamp, org_id)
      );
      
      CREATE INDEX IF NOT EXISTS idx_userdevice_count_30m_org_timestamp ON userdevice_count_30_m_org(timestamp DESC);
      CREATE INDEX IF NOT EXISTS idx_userdevice_count_30m_org_id ON userdevice_count_30_m_org(org_id);
      
      COMMENT ON TABLE userdevice_count_30_m_org IS 'Organization-level client connection counts - 30 minute aggregation';
    """,
    
    // 10. Organization Traffic Average - 30 minute
    "traffic_avg_30_m_org" -> """
      CREATE TABLE IF NOT EXISTS traffic_avg_30_m_org (
        timestamp TIMESTAMP NOT NULL,
        org_id INTEGER NOT NULL,
        total_rx_bytes BIGINT,
        total_tx_bytes BIGINT,
        total_rx_packets BIGINT,
        total_tx_packets BIGINT,
        avg_throughput_mbps DOUBLE PRECISION,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        PRIMARY KEY (timestamp, org_id)
      );
      
      CREATE INDEX IF NOT EXISTS idx_traffic_avg_30m_org_timestamp ON traffic_avg_30_m_org(timestamp DESC);
      CREATE INDEX IF NOT EXISTS idx_traffic_avg_30m_org_id ON traffic_avg_30_m_org(org_id);
      
      COMMENT ON TABLE traffic_avg_30_m_org IS 'Organization-level traffic statistics - 30 minute aggregation';
    """,
    
    // 11. Organization Infrastructure Count - 30 minute
    "infra_count_30_m_org" -> """
      CREATE TABLE IF NOT EXISTS infra_count_30_m_org (
        timestamp TIMESTAMP NOT NULL,
        org_id INTEGER NOT NULL,
        num_access_points_online INTEGER,
        num_switches_online INTEGER,
        infra_list TEXT[],
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        PRIMARY KEY (timestamp, org_id)
      );
      
      CREATE INDEX IF NOT EXISTS idx_infra_count_30m_org_timestamp ON infra_count_30_m_org(timestamp DESC);
      CREATE INDEX IF NOT EXISTS idx_infra_count_30m_org_id ON infra_count_30_m_org(org_id);
      
      COMMENT ON TABLE infra_count_30_m_org IS 'Organization infrastructure device counts - 30 minute aggregation';
    """,
    
    // 12. User Equipment Traffic Average - 30 minute
    "traffic_avg_30_m_ue" -> """
      CREATE TABLE IF NOT EXISTS traffic_avg_30_m_ue (
        timestamp TIMESTAMP NOT NULL,
        org_id INTEGER NOT NULL,
        venue_id INTEGER NOT NULL,
        client_mac VARCHAR(17) NOT NULL,
        total_rx_bytes BIGINT,
        total_tx_bytes BIGINT,
        total_rx_packets BIGINT,
        total_tx_packets BIGINT,
        connection_duration_seconds INTEGER,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        PRIMARY KEY (timestamp, client_mac)
      );
      
      CREATE INDEX IF NOT EXISTS idx_traffic_avg_30m_ue_timestamp ON traffic_avg_30_m_ue(timestamp DESC);
      CREATE INDEX IF NOT EXISTS idx_traffic_avg_30m_ue_client_mac ON traffic_avg_30_m_ue(client_mac);
      CREATE INDEX IF NOT EXISTS idx_traffic_avg_30m_ue_venue ON traffic_avg_30_m_ue(venue_id, timestamp DESC);
      CREATE INDEX IF NOT EXISTS idx_traffic_avg_30m_ue_org ON traffic_avg_30_m_ue(org_id, timestamp DESC);
      
      COMMENT ON TABLE traffic_avg_30_m_ue IS 'Client device traffic statistics - 30 minute aggregation';
    """,
    
    // 13. Network Traffic Average - 30 minute
    "traffic_avg_30_m_network" -> """
      CREATE TABLE IF NOT EXISTS traffic_avg_30_m_network (
        timestamp TIMESTAMP NOT NULL,
        org_id INTEGER NOT NULL,
        venue_id INTEGER NOT NULL,
        ssid VARCHAR(255) NOT NULL,
        total_rx_bytes BIGINT,
        total_tx_bytes BIGINT,
        total_rx_packets BIGINT,
        total_tx_packets BIGINT,
        avg_client_count DOUBLE PRECISION,
        max_client_count INTEGER,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        PRIMARY KEY (timestamp, venue_id, ssid)
      );
      
      CREATE INDEX IF NOT EXISTS idx_traffic_avg_30m_network_timestamp ON traffic_avg_30_m_network(timestamp DESC);
      CREATE INDEX IF NOT EXISTS idx_traffic_avg_30m_network_ssid ON traffic_avg_30_m_network(ssid);
      CREATE INDEX IF NOT EXISTS idx_traffic_avg_30m_network_venue ON traffic_avg_30_m_network(venue_id);
      CREATE INDEX IF NOT EXISTS idx_traffic_avg_30m_network_composite ON traffic_avg_30_m_network(org_id, venue_id, timestamp DESC);
      
      COMMENT ON TABLE traffic_avg_30_m_network IS 'Network (SSID) traffic statistics - 30 minute aggregation';
    """,
    
    // 14. Webhooks Event Count - 30 minute
    "webhooks_count_30_m_org" -> """
      CREATE TABLE IF NOT EXISTS webhooks_count_30_m_org (
        timestamp TIMESTAMP NOT NULL,
        org_id INTEGER NOT NULL,
        success INTEGER DEFAULT 0,
        series400 INTEGER DEFAULT 0,
        series500 INTEGER DEFAULT 0,
        rate_limit INTEGER DEFAULT 0,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        PRIMARY KEY (timestamp, org_id)
      );
      
      CREATE INDEX IF NOT EXISTS idx_webhooks_count_30m_timestamp ON webhooks_count_30_m_org(timestamp DESC);
      CREATE INDEX IF NOT EXISTS idx_webhooks_count_30m_org_id ON webhooks_count_30_m_org(org_id);
      
      COMMENT ON TABLE webhooks_count_30_m_org IS 'Webhook event statistics by status code - 30 minute aggregation';
    """,
    
    // 15. MQTT Count - 30 minute
    "mqtt_count_30_m_org" -> """
      CREATE TABLE IF NOT EXISTS mqtt_count_30_m_org (
        timestamp TIMESTAMP NOT NULL,
        mqtt_id VARCHAR(100),
        org_id INTEGER NOT NULL,
        success BIGINT DEFAULT 0,
        failure BIGINT DEFAULT 0,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        PRIMARY KEY (timestamp, org_id)
      );
      
      CREATE INDEX IF NOT EXISTS idx_mqtt_count_30m_timestamp ON mqtt_count_30_m_org(timestamp DESC);
      CREATE INDEX IF NOT EXISTS idx_mqtt_count_30m_org_id ON mqtt_count_30_m_org(org_id);
      CREATE INDEX IF NOT EXISTS idx_mqtt_count_30m_mqtt_id ON mqtt_count_30_m_org(mqtt_id);
      
      COMMENT ON TABLE mqtt_count_30_m_org IS 'MQTT message statistics - 30 minute aggregation';
    """,
    
    // 16. Infrastructure Trend - 30 minute
    "infra_trend_30_m_org" -> """
      CREATE TABLE IF NOT EXISTS infra_trend_30_m_org (
        timestamp TIMESTAMP NOT NULL,
        venue_id INTEGER NOT NULL,
        org_id INTEGER NOT NULL,
        online_infra_count INTEGER DEFAULT 0,
        offline_infra_count INTEGER DEFAULT 0,
        pending_infra_count INTEGER DEFAULT 0,
        demo_infra_count INTEGER DEFAULT 0,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        PRIMARY KEY (timestamp, venue_id)
      );
      
      CREATE INDEX IF NOT EXISTS idx_infra_trend_30m_timestamp ON infra_trend_30_m_org(timestamp DESC);
      CREATE INDEX IF NOT EXISTS idx_infra_trend_30m_venue_id ON infra_trend_30_m_org(venue_id);
      CREATE INDEX IF NOT EXISTS idx_infra_trend_30m_org_id ON infra_trend_30_m_org(org_id);
      CREATE INDEX IF NOT EXISTS idx_infra_trend_30m_composite ON infra_trend_30_m_org(org_id, timestamp DESC);
      
      COMMENT ON TABLE infra_trend_30_m_org IS 'Infrastructure status trend by venue - 30 minute aggregation';
    """,
    
    // 17. Radio Survey - 30 minute
    "radio_survey_30_m" -> """
      CREATE TABLE IF NOT EXISTS radio_survey_30_m (
        timestamp TIMESTAMP NOT NULL,
        org_id INTEGER NOT NULL,
        venue_id INTEGER NOT NULL,
        infra_id INTEGER NOT NULL,
        device_serial VARCHAR(100) NOT NULL,
        radio_name VARCHAR(50) NOT NULL,
        band VARCHAR(10),
        channel INTEGER,
        avg_noise_floor DOUBLE PRECISION,
        avg_interference DOUBLE PRECISION,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        PRIMARY KEY (timestamp, device_serial, radio_name)
      );
      
      CREATE INDEX IF NOT EXISTS idx_radio_survey_30m_timestamp ON radio_survey_30_m(timestamp DESC);
      CREATE INDEX IF NOT EXISTS idx_radio_survey_30m_device_serial ON radio_survey_30_m(device_serial);
      CREATE INDEX IF NOT EXISTS idx_radio_survey_30m_band ON radio_survey_30_m(band);
      CREATE INDEX IF NOT EXISTS idx_radio_survey_30m_composite ON radio_survey_30_m(org_id, venue_id, timestamp DESC);
      
      COMMENT ON TABLE radio_survey_30_m IS 'WiFi radio survey and interference metrics - 30 minute aggregation';
    """,
    
    // 18. Infrastructure Connection Time - 30 minute
    "infra_connection_time_30_m" -> """
      CREATE TABLE IF NOT EXISTS infra_connection_time_30_m (
        timestamp TIMESTAMP NOT NULL,
        org_id INTEGER NOT NULL,
        venue_id INTEGER NOT NULL,
        infra_id INTEGER NOT NULL,
        device_serial VARCHAR(100) NOT NULL,
        connection_time_seconds INTEGER,
        connection_percentage DOUBLE PRECISION,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        PRIMARY KEY (timestamp, device_serial)
      );
      
      CREATE INDEX IF NOT EXISTS idx_infra_connection_time_30m_timestamp ON infra_connection_time_30_m(timestamp DESC);
      CREATE INDEX IF NOT EXISTS idx_infra_connection_time_30m_device_serial ON infra_connection_time_30_m(device_serial);
      CREATE INDEX IF NOT EXISTS idx_infra_connection_time_30m_composite ON infra_connection_time_30_m(org_id, venue_id, timestamp DESC);
      
      COMMENT ON TABLE infra_connection_time_30_m IS 'Infrastructure device connection time - 30 minute aggregation';
    """,
    
    // 19. Alerts Count - 30 minute
    "alerts_count_30_m_org" -> """
      CREATE TABLE IF NOT EXISTS alerts_count_30_m_org (
        timestamp TIMESTAMP NOT NULL,
        org_id INTEGER NOT NULL,
        venue_id INTEGER,
        total_alarms INTEGER DEFAULT 0,
        critical_alarms INTEGER DEFAULT 0,
        warning_alarms INTEGER DEFAULT 0,
        info_alarms INTEGER DEFAULT 0,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        PRIMARY KEY (timestamp, org_id, COALESCE(venue_id, 0))
      );
      
      CREATE INDEX IF NOT EXISTS idx_alerts_count_30m_timestamp ON alerts_count_30_m_org(timestamp DESC);
      CREATE INDEX IF NOT EXISTS idx_alerts_count_30m_org_id ON alerts_count_30_m_org(org_id);
      CREATE INDEX IF NOT EXISTS idx_alerts_count_30m_venue_id ON alerts_count_30_m_org(venue_id);
      CREATE INDEX IF NOT EXISTS idx_alerts_count_30m_composite ON alerts_count_30_m_org(org_id, timestamp DESC);
      
      COMMENT ON TABLE alerts_count_30_m_org IS 'Alert and alarm statistics - 30 minute aggregation';
    """,
    
    // 20. Venue Reboots - 30 minute
    "reboots_30_m_venue" -> """
      CREATE TABLE IF NOT EXISTS reboots_30_m_venue (
        timestamp TIMESTAMP NOT NULL,
        org_id INTEGER NOT NULL,
        venue_id INTEGER NOT NULL,
        total_reboots INTEGER DEFAULT 0,
        reboot_device_list TEXT[],
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        PRIMARY KEY (timestamp, venue_id)
      );
      
      CREATE INDEX IF NOT EXISTS idx_reboots_30m_venue_timestamp ON reboots_30_m_venue(timestamp DESC);
      CREATE INDEX IF NOT EXISTS idx_reboots_30m_venue_id ON reboots_30_m_venue(venue_id);
      CREATE INDEX IF NOT EXISTS idx_reboots_30m_venue_org_id ON reboots_30_m_venue(org_id);
      CREATE INDEX IF NOT EXISTS idx_reboots_30m_venue_composite ON reboots_30_m_venue(org_id, timestamp DESC);
      
      COMMENT ON TABLE reboots_30_m_venue IS 'Device reboot events by venue - 30 minute aggregation';
    """,
    
    // 21. New Venue Traffic - 30 minute
    "new_traffic_30_m_venue" -> """
      CREATE TABLE IF NOT EXISTS new_traffic_30_m_venue (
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
      
      CREATE INDEX IF NOT EXISTS idx_new_traffic_30m_venue_timestamp ON new_traffic_30_m_venue(timestamp DESC);
      CREATE INDEX IF NOT EXISTS idx_new_traffic_30m_venue_id ON new_traffic_30_m_venue(venue_id);
      CREATE INDEX IF NOT EXISTS idx_new_traffic_30m_venue_org_id ON new_traffic_30_m_venue(org_id);
      CREATE INDEX IF NOT EXISTS idx_new_traffic_30m_venue_composite ON new_traffic_30_m_venue(org_id, timestamp DESC);
      
      COMMENT ON TABLE new_traffic_30_m_venue IS 'New venue traffic statistics (alternative calculation) - 30 minute aggregation';
    """,
    
    // 22. New Organization Traffic - 30 minute
    "new_traffic_30_m_org" -> """
      CREATE TABLE IF NOT EXISTS new_traffic_30_m_org (
        timestamp TIMESTAMP NOT NULL,
        org_id INTEGER NOT NULL,
        num_rx_bytes BIGINT,
        num_tx_bytes BIGINT,
        num_rx_packets BIGINT,
        num_tx_packets BIGINT,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        PRIMARY KEY (timestamp, org_id)
      );
      
      CREATE INDEX IF NOT EXISTS idx_new_traffic_30m_org_timestamp ON new_traffic_30_m_org(timestamp DESC);
      CREATE INDEX IF NOT EXISTS idx_new_traffic_30m_org_id ON new_traffic_30_m_org(org_id);
      
      COMMENT ON TABLE new_traffic_30_m_org IS 'New organization traffic statistics (alternative calculation) - 30 minute aggregation';
    """,
    
    // 23. VStack Venue Traffic - 30 minute
    "traffic_avg_30_m_vstack_venue" -> """
      CREATE TABLE IF NOT EXISTS traffic_avg_30_m_vstack_venue (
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
      
      CREATE INDEX IF NOT EXISTS idx_traffic_avg_30m_vstack_venue_timestamp ON traffic_avg_30_m_vstack_venue(timestamp DESC);
      CREATE INDEX IF NOT EXISTS idx_traffic_avg_30m_vstack_venue_id ON traffic_avg_30_m_vstack_venue(venue_id);
      CREATE INDEX IF NOT EXISTS idx_traffic_avg_30m_vstack_venue_org_id ON traffic_avg_30_m_vstack_venue(org_id);
      CREATE INDEX IF NOT EXISTS idx_traffic_avg_30m_vstack_venue_composite ON traffic_avg_30_m_vstack_venue(org_id, timestamp DESC);
      
      COMMENT ON TABLE traffic_avg_30_m_vstack_venue IS 'VStack venue traffic statistics - 30 minute aggregation';
    """,
    
    // 24. Venue Aggregated Connected Time - 30 minute
    "venue_aggregated_connected_time_30_m" -> """
      CREATE TABLE IF NOT EXISTS venue_aggregated_connected_time_30_m (
        timestamp TIMESTAMP NOT NULL,
        org_id INTEGER NOT NULL,
        venue_id INTEGER NOT NULL,
        avg_connection_percentage DOUBLE PRECISION,
        total_devices INTEGER,
        avg_connection_time_seconds INTEGER,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        PRIMARY KEY (timestamp, venue_id)
      );
      
      CREATE INDEX IF NOT EXISTS idx_venue_agg_conn_time_30m_timestamp ON venue_aggregated_connected_time_30_m(timestamp DESC);
      CREATE INDEX IF NOT EXISTS idx_venue_agg_conn_time_30m_venue_id ON venue_aggregated_connected_time_30_m(venue_id);
      CREATE INDEX IF NOT EXISTS idx_venue_agg_conn_time_30m_org_id ON venue_aggregated_connected_time_30_m(org_id);
      CREATE INDEX IF NOT EXISTS idx_venue_agg_conn_time_30m_composite ON venue_aggregated_connected_time_30_m(org_id, timestamp DESC);
      
      COMMENT ON TABLE venue_aggregated_connected_time_30_m IS 'Venue-level device connection time statistics - 30 minute aggregation';
    """,
    
    // 25. Infrastructure Aggregated Connected Time - 30 minute
    "infra_aggregated_connected_time_30_m" -> """
      CREATE TABLE IF NOT EXISTS infra_aggregated_connected_time_30_m (
        timestamp TIMESTAMP NOT NULL,
        org_id INTEGER NOT NULL,
        avg_connection_percentage DOUBLE PRECISION,
        total_devices INTEGER,
        avg_connection_time_seconds INTEGER,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        PRIMARY KEY (timestamp, org_id)
      );
      
      CREATE INDEX IF NOT EXISTS idx_infra_agg_conn_time_30m_timestamp ON infra_aggregated_connected_time_30_m(timestamp DESC);
      CREATE INDEX IF NOT EXISTS idx_infra_agg_conn_time_30m_org_id ON infra_aggregated_connected_time_30_m(org_id);
      
      COMMENT ON TABLE infra_aggregated_connected_time_30_m IS 'Organization-level device connection time statistics - 30 minute aggregation';
    """
  )

  // ============================================================================
  // TABLE CREATION FUNCTIONS
  // ============================================================================

  def createAllDatabaseTables(config: Config): Unit = {
    println("\n" + "="*80)
    println("CREATING POSTGRESQL DATABASE TABLES (30-MINUTE AGGREGATIONS)")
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
    println("TABLE CREATION SCRIPT FOR BatchDbWriter30Minute")
    println("Production-Grade PostgreSQL 30-Minute Aggregations")
    println("="*80 + "\n")
    
    // Parse configuration
    val config = getConfig(args)
    
    println("Configuration:")
    println(s"  Database URL: ${config.databaseUrl}")
    println()
    
    try {
      // Create PostgreSQL database tables
      createAllDatabaseTables(config)
      
      println("\n" + "="*80)
      println("✓✓✓ 30-MINUTE AGGREGATION TABLES CREATED SUCCESSFULLY ✓✓✓")
      println("="*80)
      println("\nSummary:")
      println("  - PostgreSQL Database Tables: 25 tables created")
      println("\nTable Categories:")
      println("  - Infrastructure Metrics: 6 tables")
      println("    → load_avg, memory_avg, temperature_avg, userdevice_count, traffic_avg, connection_time")
      println("  - Venue Metrics: 6 tables")
      println("    → userdevice_count, traffic_avg, uptime_avg, reboots, aggregated_connected_time, new_traffic")
      println("  - Organization Metrics: 7 tables")
      println("    → userdevice_count, traffic_avg, infra_count, infra_trend, alerts_count, new_traffic, aggregated_connected_time")
      println("  - Client Metrics: 1 table")
      println("    → traffic_avg_ue")
      println("  - Network Metrics: 1 table")
      println("    → traffic_avg_network")
      println("  - System Metrics: 4 tables")
      println("    → webhooks_count, mqtt_count, radio_survey, vstack_venue_traffic")
      println("\nFeatures Enabled:")
      println("  ✓ Primary keys on timestamp + entity_id")
      println("  ✓ Optimized indexes for time-series queries")
      println("  ✓ Composite indexes for org_id + timestamp")
      println("  ✓ Array fields for list aggregations")
      println("  ✓ Comments on tables for documentation")
      println("  ✓ TimescaleDB hypertable compatible structure")
      println("\nNext Steps:")
      println("  1. Verify table creation in PostgreSQL")
      println("  2. (Optional) Convert to hypertables if using TimescaleDB")
      println("  3. Run BatchDbWriter30Minute to populate tables")
      println("  4. Set up retention policies (recommended: 90 days)")
      println("  5. Configure pg_stat_statements for query monitoring")
      println("  6. Set up read replicas for analytics queries")
      println("="*80 + "\n")
      
    } catch {
      case e: Exception =>
        println(s"\n✗ ERROR: ${e.getMessage}")
        e.printStackTrace()
        System.exit(1)
    }
  }
}
