//package shasta.telemetry.datapipeline.sparkJobs;
//package batch;
//
//import org.apache.spark.sql.DataFrame
//import org.apache.spark.sql.expressions.Window
//import org.apache.spark.sql.functions._
//import org.apache.spark.sql.types._
//import shasta.telemetry.datapipeline.configManager.AppConfig
//import shasta.telemetry.datapipeline.utilsManager.CustomUtils.{generateTableName, getTablePrefix}
//import shasta.telemetry.datapipeline.utilsManager.SparkManager
//
//import java.time.format.DateTimeFormatter
//import java.time.{LocalDateTime, ZoneOffset}
//import java.util.Properties;
//import batchTransformations._
//
//object Batch30Minute_backup extends AppConfig {
//  private final val WINDOW_TIME: String = WINDOW_TIME_30M
//  private final val deltalakeCheckpointPrefix: String = DELTALAKE_CHECKPOINT_PREFIX
//  val TABLE_PREFIX: String = getTablePrefix
//
//  private final val SOURCE_TIME_PREFIX: String = TIME_PREFIX_15M
//  private final val DESTINATION_TIME_PREFIX: String = TIME_PREFIX_30M
//
//  private val infraStatusSourceTableName: String = generateTableName(SILVER_BUCKET, TIME_PREFIX_15M, TABLE_PREFIX, "infra_connection_stats")
//  private val unitStatsSourceTableName: String = generateTableName(SILVER_BUCKET, TIME_PREFIX_15M, TABLE_PREFIX, "infra_unit_stats")
//  private val radioStatsSourceTableName: String = generateTableName(SILVER_BUCKET, TIME_PREFIX_15M, TABLE_PREFIX, "infra_radio_stats")
//  private val interfacesStatsSourceTableName: String = generateTableName(SILVER_BUCKET, TIME_PREFIX_15M, TABLE_PREFIX, "infra_interfaces_stats")
//  private val ssidsStatsSourceTableName: String = generateTableName(SILVER_BUCKET, TIME_PREFIX_15M, TABLE_PREFIX, "infra_ssids_stats")
//  private val linkstateStatsSourceTableName: String = generateTableName(SILVER_BUCKET, TIME_PREFIX_15M, TABLE_PREFIX, "infra_link_state_stats")
//  private val userdeviceStatsSourceTableName: String = generateTableName(SILVER_BUCKET, TIME_PREFIX_15M, TABLE_PREFIX, "infra_userdevice_stats")
//  private val orgStateSourceTableName: String = generateTableName(BRONZE_BUCKET, "/5m/", TABLE_PREFIX, "org_state")
//  private val venueStateSourceTableName: String = generateTableName(BRONZE_BUCKET, "/5m/", TABLE_PREFIX, "venue_state")
//  private val infraStateSourceTableName: String = generateTableName(BRONZE_BUCKET, "/5m/", TABLE_PREFIX, "infra_state")
//
//  private val infraStatusDestinationTableName: String = generateTableName(GOLD_BUCKET, TIME_PREFIX_30M, TABLE_PREFIX, "infra_connection_stats")
//  private val unitStatsDestinationTableName: String = generateTableName(GOLD_BUCKET, TIME_PREFIX_30M, TABLE_PREFIX, "infra_unit_stats")
//  private val radioStatsDestinationTableName: String = generateTableName(GOLD_BUCKET, TIME_PREFIX_30M, TABLE_PREFIX, "infra_radio_stats")
//  private val interfacesStatsDestinationTableName: String = generateTableName(GOLD_BUCKET, TIME_PREFIX_30M, TABLE_PREFIX, "infra_interfaces_stats")
//  private val ssidsStatsDestinationTableName: String = generateTableName(GOLD_BUCKET, TIME_PREFIX_30M, TABLE_PREFIX, "infra_ssids_stats")
//  private val linkstateStatsDestinationTableName: String = generateTableName(GOLD_BUCKET, TIME_PREFIX_30M, TABLE_PREFIX, "infra_link_state_stats")
//  private val userdeviceStatsDestinationTableName: String = generateTableName(GOLD_BUCKET, TIME_PREFIX_30M, TABLE_PREFIX, "infra_userdevice_stats")
//
//
//  def writeBatchToDeltaLake(dfToWrite: DataFrame, tablePath: String): Unit = {
//    dfToWrite
//      .write
//      .format("delta")
//      .mode("append")
//      .partitionBy("dt", "hr")
//      .option("mergeSchema", "true")
//      .option("checkpointLocation", tablePath + deltalakeCheckpointPrefix)
//      .save(tablePath)
//  }
//
//  def main(args: Array[String]): Unit = {
//    val sparkManagerObject = new SparkManager()
//    val sparkClient = sparkManagerObject.getOrCreateSparkSession()
//
//    val connectionProperties = new Properties()
//    connectionProperties.setProperty("user", DATABASE_USER)
//    connectionProperties.setProperty("password", DATABASE_PASSWORD)
//    connectionProperties.setProperty("Driver", "org.postgresql.Driver")
//    connectionProperties.setProperty("serverTimezone", "UTC")
//
//    val currentTimestamp = LocalDateTime.now(ZoneOffset.UTC)
//    val dateFormatter = DateTimeFormatter.ofPattern("yyyy-MM-dd")
//    val timestampFormatter = DateTimeFormatter.ofPattern(("yyyy-MM-dd HH:mm:ss"))
//    val _date = currentTimestamp.format(dateFormatter)
//    val _minute = currentTimestamp.getMinute
//    val upperBound = currentTimestamp.withMinute(0).withSecond(0).withNano(0).plusMinutes(
//      if (_minute >= 0 && _minute < 30) 0 else 30
//    )
//
//    val lowerBound = upperBound.minusMinutes(30)
//    val upperBoundString = upperBound.format(timestampFormatter)
//    val lowerBoundString = lowerBound.format(timestampFormatter)
//    val lowerBoundHour = lowerBound.getHour
//    println("current timestamp ", currentTimestamp)
//    println("date", _date)
//    println("typeof date ", _date.getClass)
//    println("upper bound", upperBound, "   ", lowerBound)
//    println("type ", upperBound.getClass, "  ", upperBoundString.getClass)
//
//
//    def writeBatchToDatabase(dfToWrite: DataFrame, tableName: String): Unit = {
//      println("Writing in database for table: ", tableName)
//      dfToWrite.write
//        .mode("append")
//        .jdbc(DATABASE_URL, tableName, connectionProperties)
//    }
//
//    def readBatchFromDatabase(query: String): DataFrame = {
//      val resultDF = sparkClient
//        .read
//        .jdbc(DATABASE_URL, query, connectionProperties)
//      resultDF
//    }
//
//    /*
//      ******************************************************************************************************************
//      * Alerts DataFrame (From Database)
//      ******************************************************************************************************************
//    */
//    val alertsQuery =
//      """(
//        |select org_id, venue_id, alert_id
//        |from alerts where alert_status = 'open' and alert_type = 'alarm'
//        |) AS alerts_table""".stripMargin
//
//    val databaseSnapshotForAlerts = readBatchFromDatabase(alertsQuery)
//    val alertsDF = databaseSnapshotForAlerts
//      .withColumn("ts", lit(lowerBoundString))
//      .select(
//        "*"
//      )
//
//    /*
//      ******************************************************************************************************************
//      * Load data from DeltaLake tables
//      ******************************************************************************************************************
//    */
//
//    val unitDeltaResult = sparkClient
//      .read
//      .format("delta")
//      .load(unitStatsSourceTableName)
//      .where(s"""dt = '${_date}' and hr = '${lowerBoundHour}' and ts >= '${lowerBoundString}' and ts < '${upperBoundString}'""")
//
//    val linkStateDeltaResult = sparkClient
//      .read
//      .format("delta")
//      .load(linkstateStatsSourceTableName)
//      .where(s"""dt = '${_date}' and hr = '${lowerBoundHour}' and ts >= '${lowerBoundString}' and ts < '${upperBoundString}'""")
//
//    val radiosDeltaResult = sparkClient
//      .read
//      .format("delta")
//      .load(radioStatsSourceTableName)
//      .where(s"""dt = '${_date}' and hr = '${lowerBoundHour}' and ts >= '${lowerBoundString}' and ts < '${upperBoundString}'""")
//
//    val interfaceDeltaResult = sparkClient
//      .read
//      .format("delta")
//      .load(interfacesStatsSourceTableName)
//      .where(s"""dt = '${_date}' and hr = '${lowerBoundHour}' and ts >= '${lowerBoundString}' and ts < '${upperBoundString}'""")
//
//    val SSIDsDeltaResult = sparkClient
//      .read
//      .format("delta")
//      .load(ssidsStatsSourceTableName)
//      .where(s"""dt = '${_date}' and hr = '${lowerBoundHour}' and ts >= '${lowerBoundString}' and ts < '${upperBoundString}'""")
//
//    val userdeviceDeltaResult = sparkClient
//      .read
//      .format("delta")
//      .load(userdeviceStatsSourceTableName)
//      .where(s"""dt = '${_date}' and hr = '${lowerBoundHour}' and ts >= '${lowerBoundString}' and ts < '${upperBoundString}'""")
//
//    val infraConnectionDeltaResult = sparkClient
//      .read
//      .format("delta")
//      .load(infraStatusSourceTableName)
//      .where(s"""dt = '${_date}' and hr = '${lowerBoundHour}' and ts >= '${lowerBoundString}' and ts < '${upperBoundString}'""")
//
//    val orgStateDeltaResult = sparkClient
//      .read
//      .format("delta")
//      .load(orgStateSourceTableName)
//      .where(s"""dt = '${_date}' and hr = '${lowerBoundHour}' and ts >= '${lowerBoundString}' and ts < '${upperBoundString}'""")
//
//    val venueStateDeltaResult = sparkClient
//      .read
//      .format("delta")
//      .load(venueStateSourceTableName)
//      .where(s"""dt = '${_date}' and hr = '${lowerBoundHour}' and ts >= '${lowerBoundString}' and ts < '${upperBoundString}'""")
//
//    val infraStateDeltaResult = sparkClient
//      .read
//      .format("delta")
//      .load(infraStateSourceTableName)
//      .where(s"""dt = '${_date}' and hr = '${lowerBoundHour}' and ts >= '${lowerBoundString}' and ts < '${upperBoundString}'""")
//
//
//    val statisticsDF = aggregateInfraStatistics30Minutes(unitDeltaResult)
//    val radiosDF = aggregateInfraRadios30Minutes(radiosDeltaResult)
//    val trafficDF = aggregateInfraTraffic30Minutes(linkStateDeltaResult)
//    val interfacesDF = aggregateInfraInterfaces30Minutes(interfaceDeltaResult)
//    val networksDF = aggregateInfraNetworks30Minutes(SSIDsDeltaResult)
//    val userdevicesDF = aggregateInfraUserdevices30Minutes(userdeviceDeltaResult)
//    val statusDF = aggregateInfraStatus30Minutes(infraConnectionDeltaResult)
//
//    val infraLoadDF = infraLoad(statisticsDF)
//    val infraMemoryDF = infraMemory(statisticsDF)
//    val infraUserdeviceDF = infraUserDevice(userdevicesDF)
//    val infraTrafficDF = infraTraffic(trafficDF, interfacesDF.filter(col("infra_category") === 2))
//    val infraStatusDF = infraStatus(statusDF)
//    val infraNetworksDF = infraNetworks(networksDF)
//    val infraRadiosDF = infraRadios(radiosDF)
//    val infraInterfacesDF = infraInterfaces(interfacesDF)
//
//    val venueTrafficDF = venueTraffic(infraTrafficDF)
//    val venueUserdeviceDF = venueUserDevice(userdevicesDF)
//    val venueRebootDF = venueReboot(statusDF)
//    val venueInfrastructureDF = venueInfrastructure(statusDF)
//    val venueAlarmsDF = venueAlarms(alertsDF)
//
//    val orgUserdeviceDF = orgUserDevice(userdevicesDF)
//    val orgTrafficDF = orgTraffic(infraTrafficDF)
//    val orgInfrastructureDF = orgInfrastructure(statusDF)
//    val orgAlarmsDF = orgAlarms(alertsDF)
//
//    val userdeviceTrafficDF = userdeviceStats(userdevicesDF)
//
//    val networkTrafficDF = networkTraffic(SSIDsDeltaResult)
//    val networkUserdeviceDf = networkUserDevice(userdevicesDF)
//    val bandNetworkDF = bandNetwork(networksDF)
//    val bandUserdeviceDF = bandUserDevice(userdevicesDF)
//
//
//    val dbInfraMemoryDF = infraMemoryDF.select("*")
//    val dbInfraLoadDF = infraLoadDF.select("*")
//    val dbInfraUserdeviceDF = infraUserdeviceDF
//      .select(
//        col("ts").alias("bucket_30_m"),
//        col("org_id"),
//        col("venue_id"),
//        col("infra_id"),
//        col("device_serial"),
//        (col("num_wireless_connected_clients") + col("num_wired_connected_clients")).alias("user_count"),
//        (array_union(col("wireless_userdevice_list"), col("wired_userdevice_list"))).alias("mac_list")
//      )
//    val dbInfraTrafficDF = infraTrafficDF
//      .select(
//        col("ts").alias("bucket_30_m"),
//        col("org_id"),
//        col("venue_id"),
//        col("infra_id"),
//        col("device_serial"),
//        col("avg_tx_bytes"),
//        col("avg_rx_bytes"),
//        col("traffic_type")
//      )
//
//    val dbVenueTrafficDF = venueTrafficDF
//      .select(
//        col("ts").alias("bucket_30_m"),
//        col("venue_id"),
//        col("avg_tx_bytes"),
//        col("avg_rx_bytes"),
//        col("traffic_type")
//      )
//
//    val dbVenueUserdeviceDF = venueUserdeviceDF
//      .select(
//        col("ts").alias("bucket_30_m"),
//        col("venue_id"),
//        (col("num_wireless_connected_clients") + col("num_wired_connected_clients")).alias("user_count"),
//        (array_union(col("wireless_userdevice_list"), col("wired_userdevice_list"))).alias("mac_list")
//      )
//
//    val dbVenueInfraRebootsDF = venueRebootDF
//      .select(
//        col("ts").alias("bucket_30_m"),
//        col("venue_id"),
//        col("num_connects").alias("total_reboot")
//      )
//
//    val dbOrgUserdeviceDF = orgUserdeviceDF
//      .select(
//        col("ts").alias("bucket_30_m"),
//        col("org_id"),
//        (col("num_wireless_connected_clients") + col("num_wired_connected_clients")).alias("user_count"),
//        (array_union(col("wireless_userdevice_list"), col("wired_userdevice_list"))).alias("mac_list")
//      )
//
//    val dbOrgTrafficDF = orgTrafficDF
//      .select(
//        col("ts").alias("bucket_30_m"),
//        col("org_id"),
//        col("avg_tx_bytes"),
//        col("avg_rx_bytes"),
//        col("traffic_type")
//      )
//
//    val dbOrgInfrastructureDF = orgInfrastructureDF
//      .select(
//        col("ts").alias("bucket_30_m"),
//        col("org_id"),
//        (col("num_access_points_online") + col("num_switches_online")).alias("infra_count"),
//        col("infra_list")
//      )
//
//    val dbOrgAlertsDF = orgAlarmsDF
//      .select(
//        col("ts").alias("bucket_30_m"),
//        col("org_id"),
//        col("num_venues_with_alert").alias("alerts_count_30_m_org")
//      )
//
//
//    val dbUserdeviceTrafficDF = userdeviceTrafficDF.
//      select(
//        col("ts").alias("bucket_30_m"),
//        col("mac"),
//        col("network_id"),
//        col("ssid"),
//        col("rssi_avg"),
//        col("tx_phyrate_avg"),
//        col("rx_phyrate_avg"),
//        col("avg_delta_tx"),
//        col("avg_delta_rx")
//      )
//
//    val dbNetworkTrafficDF = networkTrafficDF
//      .select(
//        col("ts").alias("bucket_30_m"),
//        col("org_id"),
//        col("venue_id"),
//        col("network_id"),
//        col("ssid"),
//        col("avg_delta_tx").alias("avg_tx_bytes"),
//        col("avg_delta_rx").alias("avg_rx_bytes")
//      )
//    dbInfraMemoryDF.show(1000)
//    dbInfraLoadDF.show(100)
//    dbInfraUserdeviceDF.show(100, truncate = false)
//    dbInfraTrafficDF.show(100)
//
//
////    writeBatchToDatabase(dbInfraMemoryDF, "memory_avg_30_m_infra")
////    writeBatchToDatabase(dbInfraLoadDF, "load_avg_30_m_infra")
////    writeBatchToDatabase(dbInfraUserdeviceDF, "userdevice_count_30_m_infra")
////    writeBatchToDatabase(dbInfraTrafficDF, "traffic_avg_30_m_infra")
//
//    writeBatchToDatabase(dbVenueUserdeviceDF, "userdevice_count_30_m_venue")
//    writeBatchToDatabase(dbVenueTrafficDF, "traffic_avg_30_m_venue")
//    writeBatchToDatabase(dbVenueInfraRebootsDF, "uptime_avg_30_m_venue")
//
//    writeBatchToDatabase(dbOrgUserdeviceDF, "userdevice_count_30_m_org")
//    writeBatchToDatabase(dbOrgTrafficDF, "traffic_avg_30_m_org")
//    writeBatchToDatabase(dbOrgInfrastructureDF, "infra_count_30_m_org")
//    writeBatchToDatabase(dbOrgAlertsDF, "alerts_count_30_m_org")
//
//    writeBatchToDatabase(dbUserdeviceTrafficDF, "traffic_avg_30_m_ue")
//    writeBatchToDatabase(dbNetworkTrafficDF, "traffic_avg_30_m_network")
//
//
//
//
//    val infraStatsDF = statisticsDF.alias("statisticsDF")
//      .join(
//        infraStatusDF.as("infraStatusDF"),
//        infraStatusDF("device_serial") === statisticsDF("device_serial") && infraStatusDF("infra_id") === statisticsDF("infra_id"),
//        "left_outer"
//      )
//      .join(
//        infraRadiosDF.as("infraRadiosDF"),
//        infraRadiosDF("device_serial") === statisticsDF("device_serial") && infraRadiosDF("infra_id") === statisticsDF("infra_id"),
//        "left_outer"
//      )
//      .join(
//        infraInterfacesDF.as("infraInterfacesDF"),
//        infraInterfacesDF("device_serial") === statisticsDF("device_serial") && infraInterfacesDF("infra_id") === statisticsDF("infra_id"),
//        "left_outer"
//      )
//      .join(
//        infraNetworksDF.as("infraNetworksDF"),
//        infraNetworksDF("device_serial") === statisticsDF("device_serial") && infraNetworksDF("infra_id") === statisticsDF("infra_id"),
//        "left_outer"
//      )
//      .join(
//        infraUserdeviceDF.select(col("device_serial"), col("infra_id"), col("num_wireless_connected_clients"), col("num_wired_connected_clients")).as("infraUserdeviceDF"),
//        infraUserdeviceDF("device_serial") === statisticsDF("device_serial") && infraUserdeviceDF("infra_id") === statisticsDF("infra_id"),
//        "left_outer"
//      )
//      .na.fill(
//        0,
//        Seq(
//          "num_wireless_connected_clients",
//          "num_wired_connected_clients"
//        )
//      )
//      .drop(
//        col("infraStatusDF.device_serial"),
//        col("infraStatusDF.infra_id"),
//        col("infraRadiosDF.device_serial"),
//        col("infraRadiosDF.infra_id"),
//        col("infraInterfacesDF.device_serial"),
//        col("infraInterfacesDF.infra_id"),
//        col("infraNetworksDF.device_serial"),
//        col("infraNetworksDF.infra_id"),
//        col("infraUserdeviceDF.device_serial"),
//        col("infraUserdeviceDF.infra_id")
//      )
//
//    val infraRadiosStatsDF = radiosDF.as("radiosDF")
//      .join(
//        bandNetworkDF.as("bandNetworkDF"),
//        bandNetworkDF("device_serial") === radiosDF("device_serial") && bandNetworkDF("infra_id") === radiosDF("infra_id") && bandNetworkDF("band") === radiosDF("band"),
//        "left_outer"
//      )
//      .join(
//        bandUserdeviceDF.as("bandUserdeviceDF"),
//        bandUserdeviceDF("device_serial") === radiosDF("device_serial") && bandUserdeviceDF("infra_id") === radiosDF("infra_id") && bandUserdeviceDF("band") === radiosDF("band"),
//        "left_outer"
//      )
//      .na.fill(
//        0,
//        Seq(
//          "num_connected_clients",
//          "num_ssids"
//        )
//      )
//      .drop(
//        col("bandNetworkDF.device_serial"),
//        col("bandNetworkDF.infra_id"),
//        col("bandNetworkDF.band"),
//        col("bandUserdeviceDF.device_serial"),
//        col("bandUserdeviceDF.infra_id"),
//        col("bandUserdeviceDF.band")
//      )
//
//    val infraNetworkStatsDF = networksDF.as("networksDF")
//      .join(
//        networkUserdeviceDf.as("networkUserdeviceDf"),
//        networkUserdeviceDf("device_serial") === networksDF("device_serial") && networkUserdeviceDf("infra_id") === networksDF("infra_id") && networkUserdeviceDf("network_id") === networksDF("network_id") && networkUserdeviceDf("band") === networksDF("band"),
//        "left_outer"
//      )
//      .na.fill(
//        0,
//        Seq("num_connected_clients")
//      )
//      .drop(
//        col("networkUserdeviceDf.device_serial"),
//        col("networkUserdeviceDf.infra_id"),
//        col("networkUserdeviceDf.network_id"),
//        col("networkUserdeviceDf.band")
//      )
//
//    val orgCategoryDF = orgStateDeltaResult
//      .select(
//        col("org_id"),
//        explode(col("children")).alias("child_org_id")
//      )
//      .dropDuplicates("org_id", "child_org_id")
//      .join(
//        orgStateDeltaResult.dropDuplicates("org_id").select("org_id", "org_type_id").alias("child_category"),
//        col("child_org_id") === col("child_category.org_id"),
//        "left_outer"
//      )
//      .filter(
//        col("org_type_id").isNotNull
//      )
//      .drop(col("child_category.org_id"))
//      .groupBy("org_id")
//      .agg(
//        count(col("*")).alias("num_child_orgs"),
//        sum(when(col("org_type_id") === 2, 1).otherwise(0)).alias("num_child_msp_orgs"),
//        sum(when(col("org_type_id") === 3, 1).otherwise(0)).alias("num_child_business_orgs")
//      )
//
//    val venueCategoryDF = venueStateDeltaResult
//      .select(
//        col("org_id"),
//        col("venue_id"),
//        col("venue_type_id"))
//      .join(
//        venueStateDeltaResult.select(col("venue_id"), explode(col("children")).as("child_venue_id")),
//        Seq("venue_id"),
//        "left_outer"
//      )
//      .dropDuplicates("venue_id", "child_venue_id")
//      .groupBy("org_id")
//      .agg(
//        countDistinct(col("venue_id")).alias("num_venues"),
//        countDistinct(when(col("venue_type_id") === 1, col("venue_id")).otherwise(lit(0))).alias("num_site_venues")
//      )
//
//    val orgListDF = orgStateDeltaResult
//      .select(
//        col("org_id")
//      ).dropDuplicates()
//
//    val orgStatsDF = orgListDF.as("orgListDF")
//      .join(
//        orgCategoryDF.as("orgCategoryDF"),
//        orgCategoryDF("org_id") === orgListDF("org_id"),
//        "left_outer"
//      )
//      .drop(
//        col("orgCategoryDF.org_id")
//      )
//      .join(
//        venueCategoryDF.as("venueCategoryDF"),
//        venueCategoryDF("org_id") === orgListDF("org_id"),
//        "left_outer"
//      )
//      .drop(
//        col("venueCategoryDF.org_id")
//      )
//      .join(
//        orgInfrastructureDF.as("orgInfrastructureDF"),
//        orgInfrastructureDF("org_id") === orgListDF("org_id"),
//        "left_outer"
//      )
//      .drop(
//        col("orgInfrastructureDF.org_id"),
//        col("orgInfrastructureDF.infra_list")
//      )
//      .join(
//        orgAlarmsDF.select(
//          col("org_id"),
//          col("num_active_alarms")
//        ).as("orgAlarmsDF"),
//        orgAlarmsDF("org_id") === orgListDF("org_id"),
//        "left_outer"
//      )
//      .drop(
//        col("orgAlarmsDF.org_id")
//      )
//      .join(
//        orgUserdeviceDF.select(
//          col("org_id"),
//          col("num_wireless_connected_clients"),
//          col("num_wired_connected_clients")
//        ).as("orgUserdeviceDF"),
//        orgUserdeviceDF("org_id") === orgListDF("org_id"),
//        "left_outer"
//      )
//      .drop(
//        col("orgUserdeviceDF.org_id")
//      )
//      .na.fill(
//        0,
//        Seq(
//          "num_child_orgs",
//          "num_child_msp_orgs",
//          "num_child_business_orgs",
//          "num_venues",
//          "num_site_venues",
//          "num_access_points_online",
//          "num_switches_online",
//          "num_active_alarms",
//          "num_wireless_connected_clients",
//          "num_wired_connected_clients"
//        )
//      )
//
//    val venueListDF = venueStateDeltaResult
//      .select(
//        col("org_id"),
//        col("venue_id"),
//        col("children")
//      ).dropDuplicates()
//
//    val venueStatsDF = venueListDF.as("venueListDF")
//      .join(
//        venueInfrastructureDF.as("venueInfrastructureDF"),
//        venueInfrastructureDF("venue_id") === venueListDF("venue_id"),
//        "left_outer"
//      )
//      .drop(
//        col("venueInfrastructureDF.venue_id"),
//        col("venueInfrastructureDF.infra_list")
//      )
//      .join(
//        venueAlarmsDF.as("venueAlarmsDF"),
//        venueAlarmsDF("venue_id") === venueListDF("venue_id"),
//        "left_outer"
//      )
//      .drop(
//        col("venueAlarmsDF.venue_id")
//      )
//      .join(
//        venueUserdeviceDF.select(
//          col("venue_id"),
//          col("num_wireless_connected_clients"),
//          col("num_wired_connected_clients")
//        ).as("venueUserdeviceDF"),
//        venueUserdeviceDF("venue_id") === venueListDF("venue_id"),
//        "left_outer"
//      )
//      .drop(
//        col("venueUserdeviceDF.venue_id")
//      )
//      .withColumn(
//        "num_child_venues",
//        size(coalesce(col("children"), array()))
//      )
//      .drop(
//        col("children")
//      )
//      .na.fill(
//        0,
//        Seq(
//          "num_access_points_online",
//          "num_switches_online",
//          "num_active_alarms",
//          "num_wireless_connected_clients",
//          "num_wired_connected_clients"
//        )
//      )
//
//
//
//
//
//    //
//    //
//    //
//    //
//    //
//    //    userdevicesDF.show(100)
//    //    userdevicesDF.printSchema()
//
//
//    //        val aggregatedOrgDF = orgStateDF.as("orgStateDF")
//    //          .join(
//    //            venueAggByOrgDF.as("venueAggByOrgDF"),
//    //            orgStateDF("org_id") === venueAggByOrgDF("org_id"),
//    //            "left_outer"
//    //          )
//    //          .join(
//    //            infraAggByOrgDF.as("infraAggByOrgDF"),
//    //            orgStateDF("org_id") === infraAggByOrgDF("org_id"),
//    //            "left_outer"
//    //          )
//    //          .join(
//    //            trafficAggByOrgDF.as("trafficAggByOrgDF"),
//    //            orgStateDF("org_id") === trafficAggByOrgDF("org_id"),
//    //            "left_outer"
//    //          )
//    //          .join(
//    //            userdeviceAggByOrgDF.as("userdeviceAggByOrgDF"),
//    //            orgStateDF("org_id") === userdeviceAggByOrgDF("org_id"),
//    //            "left_outer"
//    //          )
//    //          .withColumn("num_access_points_online", coalesce(col("num_access_points_online"), lit(0)))
//    //          .withColumn("num_switches_online", coalesce(col("num_switches_online"), lit(0)))
//    //          .withColumnRenamed("state", "last_state")
//    //          .withColumn("num_child_orgs", size(coalesce(col("children"), array())))
//    //          .drop(
//    //            col("children"),
//    //            col("location"),
//    //            col("name"),
//    //            col("infraAggBYOrgDF.org_id"),
//    //            col("venueAggByOrgDF.org_id"),
//    //            col("trafficAggByOrgDF.org_id"),
//    //            col("userdeviceAggByOrgDF.org_id")
//    //          )
//
//    //    println("total ", explodedOrgDF.count())
//    //    explodedOrgDF.show(1000)
//    //    explodedVenueDF.show(1000)
//
//
//    //    val infraStatusByOrgDF = statusDF
//    //      .filter(
//    //        col("org_id").isNotNull
//    //      )
//    //      .groupBy(
//    //        col("ts"),
//    //        col("org_id")
//    //      )
//    //      .agg(
//    //        countDistinct(
//    //          when(col("infra_category") === 1 && col("device_status") === "connected", col("device_serial"))
//    //        ).alias("num_access_points_online"),
//    //        countDistinct(
//    //          when(col("infra_category") === 2 && col("device_status") === "connected", col("device_serial"))
//    //        ).alias("num_switches_online"),
//    //        collect_set(
//    //          when(col("device_status") === "connected", col("device_serial"))
//    //        ).alias("infra_list")
//    //      )
//
//    //    val infraStatusByVenueDF = statusDF
//    //      .filter(
//    //        col("venue_id").isNotNull
//    //      )
//    //      .groupBy(
//    //        col("ts"),
//    //        col("venue_id")
//    //      )
//    //      .agg(
//    //        countDistinct(
//    //          when(col("infra_category") === 1 && col("device_status") === "connected", col("device_serial"))
//    //        ).alias("num_access_points_online"),
//    //        countDistinct(
//    //          when(col("infra_category") === 2 && col("device_status") === "connected", col("device_serial"))
//    //        ).alias("num_switches_online"),
//    //        collect_set(
//    //          when(col("device_status") === "connected", col("device_serial"))
//    //        ).alias("infra_list")
//    //      )
//
//    //    val trafficByOrgDF = trafficDF
//    //      .groupBy(
//    //        col("ts").cast(TimestampType).alias("bucket_30_m"),
//    //        col("org_id")
//    //      )
//    //      .agg(
//    //        format_number(sum(col("num_tx_bytes")) / (1000 * 1000), 4).cast(DoubleType).alias("avg_tx_bytes"),
//    //        format_number(sum(col("num_rx_bytes")) / (1000 * 1000), 4).cast(DoubleType).alias("avg_rx_bytes"),
//    //      )
//    //      .withColumn(
//    //        "traffic_type",
//    //        lit("up")
//    //      )
//
//    //    val trafficByVenueDF = trafficDF
//    //      .groupBy(
//    //        col("ts").cast(TimestampType).alias("bucket_30_m"),
//    //        col("venue_id")
//    //      )
//    //      .agg(
//    //        format_number(sum(col("num_tx_bytes")) / (1000 * 1000), 4).cast(DoubleType).alias("avg_tx_bytes"),
//    //        format_number(sum(col("num_rx_bytes")) / (1000 * 1000), 4).cast(DoubleType).alias("avg_rx_bytes"),
//    //      )
//    //      .withColumn(
//    //        "traffic_type",
//    //        lit("up")
//    //      )
//
//    //    val trafficByInfraDF = trafficDF
//    //      .groupBy(
//    //        col("ts").cast(TimestampType).alias("bucket_30_m"),
//    //        col("device_serial")
//    //      )
//    //      .agg(
//    //        format_number(sum(col("num_tx_bytes")) / (1000 * 1000), 4).cast(DoubleType).alias("avg_tx_bytes"),
//    //        format_number(sum(col("num_rx_bytes")) / (1000 * 1000), 4).cast(DoubleType).alias("avg_rx_bytes"),
//    //      )
//    //      .withColumn(
//    //        "traffic_type",
//    //        lit("up")
//    //      )
//
//    //    val userdeviceCountByInfraDF = userdevicesDF
//    //      .groupBy(
//    //        col("org_id"),
//    //        col("venue_id"),
//    //        col("device_serial")
//    //      )
//    //      .agg(
//    //        countDistinct(
//    //          when(col("connection_type") === "wireless", col("mac"))
//    //        ).alias("num_wireless_connected_clients"),
//    //        countDistinct(
//    //          when(col("connection_type") === "wired", col("mac"))
//    //        ).alias("num_wired_connected_clients"),
//    //        collect_set(
//    //          when(col("connection_type") === "wireless", col("mac"))
//    //        ).alias("wireless_userdevice_list"),
//    //        collect_set(
//    //          when(col("connection_type") === "wired", col("mac"))
//    //        ).alias("wired_userdevice_list")
//    //      )
//
//    //    val userdeviceCountByInfraBandDF = userdevicesDF
//    //      .filter(
//    //        col("connection_type") === "wireless"
//    //      )
//    //      .groupBy(
//    //        col("device_serial"),
//    //        col("band")
//    //      )
//    //      .agg(
//    //        countDistinct(col("mac")).alias("num_connected_clients")
//    //      )
//    //
//    //    val userdeviceCountByNetworkDF = userdevicesDF
//    //      .filter(
//    //        col("connection_type") === "wireless"
//    //      )
//    //      .groupBy(
//    //        col("device_serial"),
//    //        col("network_id"),
//    //        col("band")
//    //      )
//    //      .agg(
//    //        countDistinct(col("mac")).alias("num_connected_clients")
//    //      )
//
//    //    val userdeviceCountByVenueDF = userdevicesDF
//    //      .groupBy(
//    //        col("ts"),
//    //        col("venue_id")
//    //      )
//    //      .agg(
//    //        countDistinct(
//    //          when(col("connection_type") === "wireless", col("mac"))
//    //        ).alias("num_wireless_connected_clients"),
//    //        countDistinct(
//    //          when(col("connection_type") === "wired", col("mac"))
//    //        ).alias("num_wired_connected_clients"),
//    //        collect_set(
//    //          when(col("connection_type") === "wireless", col("mac"))
//    //        ).alias("wireless_userdevice_list"),
//    //        collect_set(
//    //          when(col("connection_type") === "wired", col("mac"))
//    //        ).alias("wired_userdevice_list")
//    //      )
//
//    //    val userdeviceCountByOrgDF = userdevicesDF
//    //      .groupBy(
//    //        col("ts"),
//    //        col("org_id")
//    //      )
//    //      .agg(
//    //        countDistinct(
//    //          when(col("connection_type") === "wireless", col("mac"))
//    //        ).alias("num_wireless_connected_clients"),
//    //        countDistinct(
//    //          when(col("connection_type") === "wired", col("mac"))
//    //        ).alias("num_wired_connected_clients"),
//    //        collect_set(
//    //          when(col("connection_type") === "wireless", col("mac"))
//    //        ).alias("wireless_userdevice_list"),
//    //        collect_set(
//    //          when(col("connection_type") === "wired", col("mac"))
//    //        ).alias("wired_userdevice_list")
//    //      )
//
//    //    val userdeviceStatisticsDF = userdevicesDF
//    //      .filter(
//    //        col("connection_type") === "wireless"
//    //      )
//    //      .groupBy(
//    //        col("ts"),
//    //        col("mac")
//    //      )
//    //      .agg(
//    //        last(col("network_id")).cast(IntegerType).alias("network_id"),
//    //        last(col("ssid")).alias("ssid"),
//    //        format_number(avg(col("rssi_avg")), 4).cast(IntegerType).alias("rssi_avg"),
//    //        format_number(avg(col("tx_phyrate_avg")) / (1000 * 1000), 4).cast(DoubleType).alias("tx_phyrate_avg"),
//    //        format_number(avg(col("rx_phyrate_avg")) / (1000 * 1000), 4).cast(DoubleType).alias("rx_phyrate_avg"),
//    //        format_number(avg(col("tx_bytes")) / (1000 * 1000), 4).cast(DoubleType).alias("avg_delta_tx"),
//    //        format_number(avg(col("rx_bytes")) / (1000 * 1000), 4).cast(DoubleType).alias("avg_delta_rx")
//    //      )
//
//    //    val networkCountByInfraBandDF = networksDF
//    //      .groupBy(
//    //        col("device_serial"),
//    //        col("band")
//    //      )
//    //      .agg(
//    //        count("*").alias("num_ssids")
//    //      )
//    //
//    //    val networkCountByInfraDF = networkCountByInfraBandDF
//    //      .groupBy("device_serial")
//    //      .agg(
//    //        sum(col("num_ssids")).alias("num_ssids")
//    //      )
//
//    //    val interfaceCountByInfraDF = interfacesDF
//    //      .groupBy("device_serial")
//    //      .agg(
//    //        countDistinct(col("interface_name")).alias("num_interfaces")
//    //      )
//    //
//    //    val radiosCountByInfraDF = radiosDF
//    //      .groupBy("device_serial")
//    //      .agg(
//    //        countDistinct(col("band")).alias("num_radios")
//    //      )
//    //
//    //    val infraStatusChangeDF = statusDF
//    //      .orderBy(
//    //        col("ts")
//    //      )
//    //      .groupBy(
//    //        col("device_serial")
//    //      )
//    //      .agg(
//    //        sum(col("status_change")).alias("num_connects"),
//    //        last(col("device_status")).alias("last_state")
//    //      )
//    //      .withColumn(
//    //        "is_connected",
//    //        when(col("last_state") === "connected", "true").otherwise(lit("false"))
//    //      )
//
//    //    val infraStatsDF1 = statisticsDF.as("statisticsDF")
//    //      .join(
//    //        infraStatusChangeDF.as("infraStatusChangeDF"),
//    //        statisticsDF("device_serial") === infraStatusChangeDF("device_serial"),
//    //        "left_outer"
//    //      )
//    //      .join(
//    //        radiosCountByInfraDF.as("radiosCountByInfraDF"),
//    //        statisticsDF("device_serial") === radiosCountByInfraDF("device_serial"),
//    //        "left_outer"
//    //      )
//    //      .join(
//    //        interfaceCountByInfraDF.as("interfaceCountByInfraDF"),
//    //        statisticsDF("device_serial") === interfaceCountByInfraDF("device_serial"),
//    //        "left_outer"
//    //      )
//    //      .join(
//    //        networkCountByInfraDF.as("networkCountByInfraDF"),
//    //        statisticsDF("device_serial") === networkCountByInfraDF("device_serial"),
//    //        "left_outer"
//    //      )
//    //      //      .join(
//    //      //        userdeviceCountByInfraDF.as("userdeviceCountByInfraDF"),
//    //      //        statisticsDF("device_serial") === userdeviceCountByInfraDF("device_serial"),
//    //      //        "left_outer"
//    //      //      )
//    //      .drop(
//    //        col("infraStatusChangeDF.device_serial"),
//    //        col("radiosCountByInfraDF.device_serial"),
//    //        col("interfaceCountByInfraDF.device_serial"),
//    //        col("networkCountByInfraDF.device_serial"),
//    //        col("userdeviceCountByInfraDF.device_serial")
//    //      )
//    //      .na.fill(0, Array("num_radios"))
//    //      .na.fill(0, Array("num_interfaces"))
//    //      .na.fill(0, Array("num_ssids"))
//    //      .na.fill(0, Array("num_wireless_connected_clients"))
//    //      .na.fill(0, Array("num_wired_connected_clients"))
//    //      .na.fill(0, Array("boot_time"))
//    //      .na.fill(0, Array("cpu_load"))
//    //
//    //    val infraRadioStatsDF1 = radiosDF.as("radiosDF")
//    //      .join(
//    //        networkCountByInfraBandDF.as("networkCountByInfraBandDF"),
//    //        radiosDF("device_serial") === networkCountByInfraBandDF("device_serial") &&
//    //          radiosDF("band") === networkCountByInfraBandDF("band"),
//    //        "left_outer"
//    //      )
//    //      .join(
//    //        userdeviceCountByInfraBandDF.as("userdeviceCountByInfraBandDF"),
//    //        radiosDF("device_serial") === userdeviceCountByInfraBandDF("device_serial") &&
//    //          radiosDF("band") === userdeviceCountByInfraBandDF("band"),
//    //        "left_outer"
//    //      )
//    //      .drop(
//    //        col("networkCountByInfraBandDF.device_serial"),
//    //        col("networkCountByInfraBandDF.band"),
//    //        col("userdeviceCountByInfraBandDF.device_serial"),
//    //        col("userdeviceCountByInfraBandDF.band")
//    //      )
//    //      .na.fill(0, Array("num_connected_clients"))
//    //      .na.fill(0, Array("num_ssids"))
//    //
//    //    val infraNetworkStatsDF1 = networksDF.as("networksDF")
//    //      .join(
//    //        userdeviceCountByNetworkDF.as("userdeviceCountByNetworkDF"),
//    //        userdeviceCountByNetworkDF("device_serial") === networksDF("device_serial") &&
//    //          userdeviceCountByNetworkDF("network_id") === networksDF("network_id") &&
//    //          userdeviceCountByNetworkDF("band") === networksDF("band"),
//    //        "left_outer"
//    //
//    //      )
//    //      .drop(
//    //        col("userdeviceCountByNetworkDF.device_serial"),
//    //        col("userdeviceCountByNetworkDF.network_id"),
//    //        col("userdeviceCountByNetworkDF.band")
//    //      )
//    //      .na.fill(0, Array("num_connected_clients"))
//
//
//    //    val dbInfraMemoryDF = infraStatsDF
//    //      .select(
//    //        col("device_serial"),
//    //        col("ts").cast(TimestampType).alias("bucket_30_m"),
//    //        format_number((col("total_memory") - col("free_memory")) / col("total_memory"), 3).cast(DoubleType).alias("avg_used_memory")
//    //      )
//    //
//    //    val dbInfraLoadDF = infraStatsDF
//    //      .select(
//    //        col("device_serial"),
//    //        col("ts").cast(TimestampType).alias("bucket_30_m"),
//    //        col("cpu_load").alias("avg_load").cast(DoubleType)
//    //      )
//    //
//    //    val dbInfraUserdeviceDF = infraStatsDF
//    //      .select(
//    //        col("device_serial"),
//    //        col("ts").cast(TimestampType).alias("bucket_30_m"),
//    //        col("num_wireless_connected_clients").alias("user_count"),
//    //        col("wireless_userdevice_list").alias("mac_list")
//    //      )
//
//
//    //    val dbUserdeviceTrafficDF = userdeviceStatisticsDF
//    //      .select(
//    //        col("mac"),
//    //        col("ts").alias("bucket_30_m"),
//    //        col("tx_traffic").alias("avg_delta_tx"),
//    //        col("rx_traffic").alias("avg_delta_rx"),
//    //        col("tx_phyrate_avg"),
//    //        col("rx_phyrate_avg"),
//    //        col("rssi_avg"),
//    //        col("network_id"),
//    //        col("ssid")
//    //      )
//
//    //    val dbOrgInfraCountDF = infraStatusByOrgDF
//    //      .select(
//    //        col("org_id"),
//    //        col("ts").cast(TimestampType).alias("bucket_30_m"),
//    //        (col("num_access_points_online") + col("num_switches_online")).cast(IntegerType).alias("infra_count"),
//    //      )
//
//    //    val dbOrgUserdeviceDF = userdeviceCountByOrgDF
//    //      .select(
//    //        col("org_id"),
//    //        col("ts").alias("bucket_30_m"),
//    //        col("num_wireless_connected_clients").alias("user_count"),
//    //        col("wireless_userdevice_list").alias("mac_list")
//    //      )
//
//    //    val dbVenueUserdeviceDF = userdeviceCountByVenueDF
//    //      .select(
//    //        col("venue_id"),
//    //        col("ts").alias("bucket_30_m"),
//    //        col("num_wireless_connected_clients").alias("user_count"),
//    //        col("wireless_userdevice_list").alias("mac_list")
//    //      )
//
//
//    //    val dbUserdeviceStatistics = userdeviceStatisticsDF
//    //      .withColumn(
//    //        "bucket_30_m",
//    //        col("ts").cast(TimestampType)
//    //      )
//    //      .drop(col("ts"))
//
//    //    val countVenueWithAlertDF = databaseSnapshotForAlerts
//    //      .withColumn(
//    //        "timestamp",
//    //        lit(lowerBoundString)
//    //      )
//    //      .groupBy(
//    //        window(col("timestamp"), WINDOW_TIME),
//    //        col("org_id")
//    //      )
//    //      .agg(
//    //        countDistinct(
//    //          col("venue_id")
//    //        ).alias("num_venues_with_alert"),
//    //        collect_set(
//    //          col("venue_id")
//    //        ).alias("venue_list")
//    //      )
//    //      .select(
//    //        col("window.start")
//    //          .alias("ts"),
//    //        to_date(col("ts"))
//    //          .alias("dt"),
//    //        hour(col("ts")).cast(ByteType)
//    //          .alias("hr"),
//    //        col("*")
//    //      )
//    //      .drop(
//    //        col("window")
//    //      )
//    //
//    //    val dbCountVenueWithAlertDF = countVenueWithAlertDF.select(
//    //      col("ts"),
//    //      col("org_id"),
//    //      col("venue_list")
//    //    )
//
//    //    dbCountVenueWithAlertDF.show(100)
//    //    statisticsDF.show(1000)
//    //dbInfraMemoryDF.show(200)
//    //    dbInfraLoadDF.show(200)
//    //    dbInfraUserdeviceDF.show(200)
//    //    trafficByInfraDF.show(200)
//    //    dbOrgUserdeviceDF.show(100)
//    //    trafficByOrgDF.show(100)
//    //    dbOrgInfraCountDF.show(100)
//    //    dbVenueUserdeviceDF.show(100)
//    //    trafficByVenueDF.show(100)
//    //    dbUserdeviceStatistics.show(100)
//
//    //            writeBatchToDatabase(dbInfraMemoryDF, "memory_avg_30_m_infra")
//    //            writeBatchToDatabase(dbInfraLoadDF, "load_avg_30_m_infra")
//    //            writeBatchToDatabase(dbInfraUserdeviceDF, "userdevice_count_30_m_infra")
//    //            writeBatchToDatabase(trafficByInfraDF, "traffic_avg_30_m_infra")
//    //
//    //            writeBatchToDatabase(dbOrgUserdeviceDF, "userdevice_count_30_m_org")
//    //            writeBatchToDatabase(trafficByOrgDF, "traffic_avg_30_m_org")
//    //            writeBatchToDatabase(dbOrgInfraCountDF, "infra_count_30_m_org")
//    //
//    //            writeBatchToDatabase(dbVenueUserdeviceDF, "userdevice_count_30_m_venue")
//    //            writeBatchToDatabase(trafficByVenueDF, "traffic_avg_30_m_venue")
//    //        writeBatchToDatabase(dbUserdeviceStatistics, "traffic_avg_30_m_ue")
//
//
//    //    aggregatedInfraUnit30MDF.printSchema()
//    //    aggregatedInfraUnit30MDF.show(100, truncate = false)
//    //    aggregatedInfraRadiosDF.printSchema()
//    //    aggregatedInfraRadiosDF.show(100, truncate = false)
//    //    numRadiosByInfraDF.show(100, truncate = false)
//    //    aggregatedInfraLinkStateDF.printSchema()
//    //    aggregatedInfraLinkStateDF.show(100, truncate = false)
//    //    aggregatedInfraInterfacesDF.printSchema()
//    //    interfaceDeltaResult.show(1000, truncate = false)
//    //    aggregatedInfraInterfacesDF.show(100, truncate = false)
//    //    numInterfaceByInfraDF.show(100, truncate = false)
//    //    aggregatedInfraSSIDDF.printSchema()
//    //    aggregatedInfraSSIDDF.show(100, truncate = false)
//    //    aggregatedInfraUserDevicesDF.printSchema()
//    //    aggregatedInfraUserDevicesDF.show(100, truncate = false)
//    //    aggregatedInfraConnectionDF.printSchema()
//    //    aggregatedInfraConnectionDF.show(100, truncate = false)
//    //    aggregateInfraConnectionByOrgDF.show(100, truncate = false)
//    //    aggregateInfraConnectionByVenueDF.show(100, truncate = false)
//    //    aggregateUserdeviceByInfraDF.show(100, truncate = false)
//    //    aggregateUserdeviceByVenueDF.show(100, truncate = false)
//    //    aggregateUserdeviceByOrgDF.show(100, truncate = false)
//    //    aggregateUserdeviceByMacDF.show(100, truncate = false)
//    //    aggregateSSIDByInfraDF.show(100, truncate = false)
//
//
//    //    /*
//    //      ******************************************************************************************************************
//    //      * Organization level 15 minute aggregation
//    //      ******************************************************************************************************************
//    //    */
//    //    var venueAggByOrgDF = venueStateDF
//    //      .select(
//    //        col("org_id"),
//    //        col("venue_id"),
//    //        col("venue_type"))
//    //      .join(
//    //        venueStateDF.select(col("venue_id"), explode(col("children")).as("child_venue_id")),
//    //        Seq("venue_id"),
//    //        "left_outer"
//    //      )
//    //      .groupBy("org_id")
//    //      .agg(
//    //        countDistinct(col("venue_id")).alias("num_venues"),
//    //        countDistinct(when(col("venue_type") === 1, col("venue_id")).otherwise(lit(0))).alias("num_site_venues")
//    //      )
//    //
//    //    val infraAggByOrgDF = infraConnectionDeltaResult
//    //      .groupBy(col("org_id"))
//    //      .agg(
//    //        countDistinct(when(col("infra_category") === 1 && col("device_status") === "connected", true)).alias("num_access_points_online"),
//    //        countDistinct(when(col("infra_category") === 2 && col("device_status") === "connected", true)).alias("num_switches_online"),
//    //      )
//    //
//    //    val trafficAggByOrgDF = linkStateDeltaResult
//    //      .groupBy(col("org_id"))
//    //      .agg(
//    //        (sum(col("num_rx_bytes")) / (1000 * 10000)).cast(DoubleType).alias("num_rx_bytes"),
//    //        (sum(col("num_tx_bytes")) / (1000 * 1000)).cast(DoubleType).alias("num_tx_bytes")
//    //      )
//    //
//    //    val userdeviceAggByOrgDF = userdeviceDeltaResult
//    //      .groupBy(col("org_id"))
//    //      .agg(
//    //        countDistinct(when(col("connection_type") === "wireless", true)).alias("num_wireless_connected_clients"),
//    //        countDistinct(when(col("connection_type") === "wired", true)).alias("num_wired_connected_clients"),
//    //        collect_list(col("mac")).alias("mac_list")
//    //      )
//    //
//    //    val explodedOrgDF = orgStateDF
//    //      .select(
//    //        col("org_id"),
//    //        explode(col("children")).alias("child_org_id")
//    //      )
//    //      .join(
//    //        orgStateDF.select("org_id", "org_type").alias("child_category"),
//    //        col("child_org_id") === col("child_category.org_id"),
//    //        "left_outer"
//    //      )
//    //      .drop(col("child_category.org_id"))
//    //      .groupBy("org_id")
//    //      .agg(
//    //        sum(when(col("org_type") === 2, 1).otherwise(0)).alias("num_child_msp_orgs"),
//    //        sum(when(col("org_type") === 3, 1).otherwise(0)).alias("num_child_business_orgs")
//    //      )
//    //
//    //    val aggregatedOrgDF = orgStateDF.as("orgStateDF")
//    //      .join(
//    //        venueAggByOrgDF.as("venueAggByOrgDF"),
//    //        orgStateDF("org_id") === venueAggByOrgDF("org_id"),
//    //        "left_outer"
//    //      )
//    //      .join(
//    //        infraAggByOrgDF.as("infraAggByOrgDF"),
//    //        orgStateDF("org_id") === infraAggByOrgDF("org_id"),
//    //        "left_outer"
//    //      )
//    //      .join(
//    //        trafficAggByOrgDF.as("trafficAggByOrgDF"),
//    //        orgStateDF("org_id") === trafficAggByOrgDF("org_id"),
//    //        "left_outer"
//    //      )
//    //      .join(
//    //        userdeviceAggByOrgDF.as("userdeviceAggByOrgDF"),
//    //        orgStateDF("org_id") === userdeviceAggByOrgDF("org_id"),
//    //        "left_outer"
//    //      )
//    //      .withColumn("num_access_points_online", coalesce(col("num_access_points_online"), lit(0)))
//    //      .withColumn("num_switches_online", coalesce(col("num_switches_online"), lit(0)))
//    //      .withColumnRenamed("state", "last_state")
//    //      .withColumn("num_child_orgs", size(coalesce(col("children"), array())))
//    //      .drop(
//    //        col("children"),
//    //        col("location"),
//    //        col("name"),
//    //        col("infraAggBYOrgDF.org_id"),
//    //        col("venueAggByOrgDF.org_id"),
//    //        col("trafficAggByOrgDF.org_id"),
//    //        col("userdeviceAggByOrgDF.org_id")
//    //      )
//    //
//    //    val orgStatsDF = aggregatedOrgDF.as("aggregatedOrgDF")
//    //      .join(
//    //        explodedOrgDF.as("explodedOrgDF"),
//    //        aggregatedOrgDF("org_id") === explodedOrgDF("org_id"),
//    //        "left_outer"
//    //      )
//    //      .drop(col("explodedOrgDF.org_id"))
//    //      .na.fill(0)
//    ////    orgStatsDF.printSchema()
//    ////    orgStatsDF.filter(col("num_wireless_connected_clients") > 0).show(100, truncate = false)
//    //
//    ////var org_ue = orgStatsDF.select(
//    ////  col("ts").alias("bucket_30_m"),
//    ////  col("org_id"),
//    ////  col("num_wireless_connected_clients").alias("user_count"),
//    ////  col("mac_list")
//    ////)
//    ////    var org_traffic = orgStatsDF.select(
//    ////      col("org_id"),
//    ////      col("ts").alias("bucket_30_m"),
//    ////      col("num_rx_bytes").alias("avg_rx_bytes"),
//    ////      col("num_tx_bytes").alias("avg_tx_bytes"),
//    ////      lit("up").alias("traffic_type")
//    ////    )
//    ////      .show()
//    ////
//    ////    var org_infra = orgStatsDF
//    ////      .select(
//    ////
//    ////      )
//    //    /*
//    //      ******************************************************************************************************************
//    //      * Venue level 15 minute aggregation
//    //      ******************************************************************************************************************
//    //    */
//    //    val infraAggByVenueDF = infraConnectionDeltaResult
//    //      .groupBy(col("venue_id"))
//    //      .agg(
//    //        countDistinct(when(col("infra_category") === 1 && col("device_status") === "connected", true)).as("num_access_points_online"),
//    //        countDistinct(when(col("infra_category") === 2 && col("device_status") === "connected", true)).as("num_switches_online"),
//    //      )
//    //
//    //    val trafficAggByVenueDF = linkStateDeltaResult
//    //      .groupBy(col("venue_id"))
//    //      .agg(
//    //        sum(col("num_rx_bytes")).cast(DoubleType).alias("num_rx_bytes"),
//    //        sum(col("num_tx_bytes")).cast(DoubleType).alias("num_tx_bytes")
//    //      )
//    //
//    //    val userdeviceAggByVenueDF = userdeviceDeltaResult
//    //      .groupBy(col("venue_id"))
//    //      .agg(
//    //        countDistinct(when(col("connection_type") === "wireless", true)).alias("num_wireless_connected_clients"),
//    //        countDistinct(when(col("connection_type") === "wired", true)).alias("num_wired_connected_clients")
//    //      )
//    //
//    //    val aggregatedVenueDF = venueStateDF.as("venueStateDF")
//    //      .join(
//    //        infraAggByVenueDF.as("infraAggByVenueDF"),
//    //        venueStateDF("venue_id") === infraAggByVenueDF("venue_id"),
//    //        "left_outer"
//    //      )
//    //      .join(
//    //        trafficAggByVenueDF.as("trafficAggByVenueDF"),
//    //        venueStateDF("venue_id") === trafficAggByVenueDF("venue_id"),
//    //        "left_outer"
//    //      )
//    //      .join(
//    //        userdeviceAggByVenueDF.as("userdeviceAggByVenueDF"),
//    //        venueStateDF("venue_id") === userdeviceAggByVenueDF("venue_id"),
//    //        "left_outer"
//    //      )
//    //      .withColumn("num_access_points_online", coalesce(col("num_access_points_online"), lit(0)))
//    //      .withColumn("num_switches_online", coalesce(col("num_switches_online"), lit(0)))
//    //      .withColumn("num_child_venues", size(coalesce(col("children"), array())))
//    //      .drop(
//    //        col("children"),
//    //        col("infraAggByVenueDF.venue_id"),
//    //        col("trafficAggByVenueDF.venue_id"),
//    //        col("trafficAggByVenueDF.venue_id"),
//    //        col("userdeviceAggByVenueDF.venue_id")
//    //      )
//    //
//    //    val venueStatsDF = aggregatedVenueDF.as("aggregatedVenueDF")
//    //      .drop(col("name"))
//    //      .drop(col("location"))
//    //      .drop(col("state"))
//    //      .na.fill(0)
//    //
//    //
//    //    /*
//    //      ******************************************************************************************************************
//    //      * Infrastructure level 15 minute aggregation
//    //      ******************************************************************************************************************
//    //    */
//    //    val unitAggByInfraDF = unitDeltaResult
//    //      .groupBy(col("device_serial"))
//    //      .agg(
//    //        max(col("boot_time")).alias("boot_time"),
//    //        avg(col("cpu_load")).alias("cpu_load"),
//    //        avg(col("load_1m")).alias("load_1m"),
//    //        avg(col("load_5m")).alias("load_5m"),
//    //        avg(col("load_15m")).alias("load_15m"),
//    //        avg(col("total_memory")).alias("total_memory"),
//    //        avg(col("buffered_memory")).alias("buffered_memory"),
//    //        avg(col("cached_memory")).alias("cached_memory"),
//    //        avg(col("free_memory")).alias("free_memory")
//    //      )
//    //
//    //
//    //    val interfaceAggByInfraDF = interfaceDeltaResult
//    //      .groupBy("device_serial")
//    //      .agg(
//    //        countDistinct(col("interface_name")).as("num_interfaces")
//    //      )
//    //
//    //    val radiosAggByInfraDF = infraRadiosDeltaResult
//    //      .groupBy("device_serial")
//    //      .agg(
//    //        countDistinct(col("band")).as("num_radios"),
//    //      )
//    //
//    //    val ssidsAggByInfraDF = SSIDDeltaResult
//    //      .groupBy("device_serial")
//    //      .agg(
//    //        countDistinct(col("network_id")).as("num_ssids")
//    //      )
//    //
//    //    val userdeviceAggByInfraDF = userdeviceDeltaResult
//    //      .groupBy(col("device_serial"))
//    //      .agg(
//    //        countDistinct(when(col("connection_type") === "wired", col("mac"))).alias("num_wired_connected_clients"),
//    //        countDistinct(when(col("connection_type") === "wireless", col("mac"))).alias("num_wireless_connected_clients"),
//    //      )
//    //
//    //    val userdeviceAggByNetworkDF = userdeviceDeltaResult
//    //      .groupBy(col("device_serial"),col("band"))
//    //      .agg(
//    //        countDistinct(when(col("connection_type") === "wireless", col("mac"))).alias("num_connected_clients"),
//    //      )
//    //
//    //    val infraReconnectsDF = infraConnectionDeltaResult
//    //      .withColumn(
//    //        "prev_status",
//    //        lag("device_status", 1).over(Window.partitionBy("device_serial").orderBy("ts"))
//    //      )
//    //      .withColumn(
//    //        "status_change",
//    //        when(col("device_status") === "connected" && col("prev_status") === "disconnected", 1).otherwise(0)
//    //      )
//    //      .groupBy("device_serial")
//    //      .agg(
//    //        sum(col("status_change")).as("num_connects"),
//    //        last(col("device_status")).as("last_state")
//    //      )
//    //      .withColumn(
//    //        "is_connected",
//    //        when(col("last_state") === "connected", "true").otherwise(lit("false"))
//    //      )
//    //
//    //    val aggregatedInfraDF = infraStateDF.as("infraStateDF")
//    //      .join(
//    //        unitAggByInfraDF.as("unitAggByInfraDF"),
//    //        unitAggByInfraDF("device_serial") === infraStateDF("device_serial"),
//    //        "left_outer"
//    //      )
//    //      .join(
//    //        interfaceAggByInfraDF.as("interfaceAggByInfraDF"),
//    //        infraStateDF("device_serial") === interfaceAggByInfraDF("device_serial"),
//    //        "left_outer"
//    //      )
//    //      .join(
//    //        radiosAggByInfraDF.as("radiosAggByInfraDF"),
//    //        radiosAggByInfraDF("device_serial") === infraStateDF("device_serial"),
//    //        "left_outer"
//    //      )
//    //      .join(
//    //        infraReconnectsDF.as("infraReconnectsDF"),
//    //        infraReconnectsDF("device_serial") === infraStateDF("device_serial"),
//    //        "left_outer"
//    //      )
//    //      .join(
//    //        userdeviceAggByInfraDF.as("userdeviceAggByInfraDF"),
//    //        userdeviceAggByInfraDF("device_serial") === infraStateDF("device_serial"),
//    //        "left_outer"
//    //      )
//    //      .join(
//    //        ssidsAggByInfraDF.as("ssidsAggByInfraDF"),
//    //        ssidsAggByInfraDF("device_serial") === infraStateDF("device_serial"),
//    //        "left_outer"
//    //      )
//    //      .drop(
//    //        col("userdeviceAggByInfraDF.device_serial"),
//    //        col("unitAggByInfraDF.infra_category"),
//    //        col("unitAggByInfraDF.device_serial"),
//    //        col("interfaceAggByInfraDF.device_serial"),
//    //        col("radiosAggByInfraDF.device_serial"),
//    //        col("infraReconnectsDF.device_serial"),
//    //        col("trafficAggByInfraDF.device_serial"),
//    //        col("ssidsAggByInfraDF.device_serial")
//    //      )
//    //
//    //    val infraStatsDF = aggregatedInfraDF
//    //      .withColumn("window", window(lit(lowerBound), "30 minute"))
//    //      .select(
//    //        col("window.start")
//    //          .alias("ts"),
//    //        to_date(col("ts"))
//    //          .alias("dt"),
//    //        hour(col("ts")).cast(ByteType)
//    //          .alias("hr"),
//    //        col("*")
//    //      )
//    //      .drop(
//    //        col("name"),
//    //        col("infra_category"),
//    //        col("real_infra"),
//    //        col("status"),
//    //        col("type"),
//    //        col("infra_type_id"),
//    //        col("prev_status"),
//    //        col("status_change"),
//    //        col("window")
//    //      )
//    //      .na.fill(0)
//    //
//    //
//    //
//    //    val radiosAggByInfraBandDF = infraRadiosDeltaResult
//    //      .groupBy(
//    //        col("device_serial"),
//    //        col("band")
//    //      )
//    //      .agg(
//    //        last(col("channel"))
//    //          .alias("channel"),
//    //        last(col("channel_width"))
//    //          .alias("channel_width"),
//    //        avg(col("tx_power")).cast(ShortType)
//    //          .alias("tx_power"),
//    //        avg(col("temperature")).cast(ShortType)
//    //          .alias("temperature")
//    //      )
//    //
//    //    val ssidAggByRadiosBandDF = SSIDDeltaResult
//    //      .groupBy("device_serial", "band")
//    //      .agg(
//    //        countDistinct(col("ssid")).as("num_ssids")
//    //      )
//    //
//    //    val aggregatedinfraRadioDf = radiosAggByInfraBandDF.as("radiosAggByInfraBandDF")
//    //      .join(
//    //        ssidAggByRadiosBandDF.as("ssidAggByRadiosBandDF"),
//    //        radiosAggByInfraBandDF("device_serial") === ssidAggByRadiosBandDF("device_serial") && radiosAggByInfraBandDF("band") === ssidAggByRadiosBandDF("band"),
//    //        "left_outer"
//    //      )
//    //      .join(
//    //        userdeviceAggByNetworkDF.as("userdeviceAggByNetworkDF"),
//    //        userdeviceAggByNetworkDF("device_serial") === radiosAggByInfraBandDF("device_serial") && userdeviceAggByNetworkDF("band") === radiosAggByInfraBandDF("band"),
//    //        "left_outer"
//    //      )
//    //      .drop(
//    //        col("userdeviceAggByNetworkDF.device_serial"),
//    //        col("ssidAggByRadiosBandDF.device_serial"),
//    //        col("ssidAggByRadiosBandDF.band"),
//    //        col("userdeviceAggByNetworkDF.band")
//    //      )
//    //
//    //      val infraRadioStatsDF =  infraStateDF.as("infraStateDF")
//    //        .join(
//    //          aggregatedinfraRadioDf.as("aggregatedinfraRadioDf"),
//    //          infraStateDF("device_serial") === aggregatedinfraRadioDf("device_serial"),
//    //          "left_outer"
//    //        )
//    //        .withColumn("window", window(lit(lowerBound), "30 minute"))
//    //        .select(
//    //          col("window.start")
//    //            .alias("ts"),
//    //          to_date(col("ts"))
//    //            .alias("dt"),
//    //          hour(col("ts")).cast(ByteType)
//    //            .alias("hr"),
//    //          col("*")
//    //        )
//    //        .drop(
//    //          col("window"),
//    //          col("aggregatedinfraRadioDf.device_serial")
//    //        )
//    //        .drop(col("ssidAggByRadiosBandDF.device_serial"), col("ssidAggByRadiosBandDF.band"))
//    ////    infraRadioStatsDF.printSchema()
//    ////    infraRadioStatsDF.show(1000, truncate = false)
//    //
//    //    val aggregatedInfraSSIDDF = SSIDDeltaResult
//    //      .groupBy(
//    //        col("org_id"),
//    //        col("venue_id"),
//    //        col("device_serial"),
//    //        col("network_id").alias("network_id"),
//    //        col("band"),
//    //      )
//    //      .agg(
//    //        last(col("mode"))
//    //          .alias("mode"),
//    //        last(col("ssid"))
//    //          .alias("ssid"),
//    //        sum(col("num_collisions"))
//    //          .alias("num_collisions"),
//    //        sum(col("num_multicast"))
//    //          .alias("num_multicast"),
//    //        sum(col("num_rx_packets"))
//    //          .alias("num_rx_packets"),
//    //        sum(col("num_rx_bytes"))
//    //          .alias("num_rx_bytes"),
//    //        sum(col("num_rx_dropped"))
//    //          .alias("num_rx_dropped"),
//    //        sum(col("num_rx_errors"))
//    //          .alias("num_rx_errors"),
//    //        sum(col("num_tx_packets"))
//    //          .alias("num_tx_packets"),
//    //        sum(col("num_tx_bytes"))
//    //          .alias("num_tx_bytes"),
//    //        sum(col("num_tx_dropped"))
//    //          .alias("num_tx_dropped"),
//    //        sum(col("num_tx_errors"))
//    //          .alias("num_tx_errors"),
//    //      )
//    //      .withColumn("window", window(lit(lowerBound), "30 minute"))
//    //      .select(
//    //        col("window.start")
//    //          .alias("ts"),
//    //        to_date(col("ts"))
//    //          .alias("dt"),
//    //        col("*")
//    //      )
//    //
//    //      .drop(
//    //        col("window"),
//    //        col("exploded_interfaces"),
//    //        col("exploded_ssid"),
//    //      )
//    //
//    //
//    //
//    //    val infraBSSIDStatsDF = infraStateDF.as("infraStateDF")
//    //      .join(
//    //        aggregatedInfraSSIDDF.as("aggregatedInfraSSIDDF"),
//    //        infraStateDF("device_serial") === aggregatedInfraSSIDDF("device_serial"),
//    //        "left_outer"
//    //      )
//    //      .drop(
//    //        col("aggregatedInfraSSIDDF.org_id"),
//    //        col("aggregatedInfraSSIDDF.venue_id"),
//    //        col("aggregatedInfraSSIDDF.infra_id"),
//    //        col("aggregatedInfraSSIDDF.device_serial")
//    //      )
//    ////    infraBSSIDStatsDF.printSchema()
//    ////    infraBSSIDStatsDF.show(100, truncate = false)
//    //
//    //
//    //    val aggreagtedInfraLinkstateDF = linkStateDeltaResult
//    //      .groupBy(
//    //        col("org_id"),
//    //        col("venue_id"),
//    //        col("device_serial")
//    //      )
//    //      .agg(
//    //        last(col("infra_category")).cast(ByteType)
//    //          .alias("infra_category"),
//    //        sum(col("num_rx_packets"))
//    //          .alias("num_rx_packets"),
//    //        sum(col("num_rx_bytes"))
//    //          .alias("num_rx_bytes"),
//    //        sum(col("num_rx_errors"))
//    //          .alias("num_rx_errors"),
//    //        sum(col("num_tx_packets"))
//    //          .alias("num_tx_packets"),
//    //        sum(col("num_tx_bytes"))
//    //          .alias("num_tx_bytes"),
//    //        sum(col("num_tx_errors"))
//    //          .alias("num_tx_errors"),
//    //      )
//    //      .withColumn("window", window(lit(lowerBound), "30 minute"))
//    //      .select(
//    //        col("window.start")
//    //          .alias("ts"),
//    //        to_date(col("ts"))
//    //          .alias("dt"),
//    //        col("*")
//    //      )
//    //      .drop(
//    //        col("window")
//    //      )
//    //
//    //    val infraLinkStateDF = infraStateDF.as("infraStateDF")
//    //      .join(
//    //        aggreagtedInfraLinkstateDF.as("aggreagtedInfraLinkstateDF"),
//    //        infraStateDF("device_serial") === aggreagtedInfraLinkstateDF("device_serial"),
//    //        "left_outer"
//    //      )
//    //      .drop(
//    //        col("aggreagtedInfraLinkstateDF.org_id"),
//    //        col("aggreagtedInfraLinkstateDF.venue_id"),
//    //        col("aggreagtedInfraLinkstateDF.device_serial"),
//    //        col("aggreagtedInfraLinkstateDF.infra_category")
//    //      )
//    //
//    ////    infraLinkStateDF.printSchema()
//    ////    infraLinkStateDF.show()
//    //
//    //    val aggregatedInfraUnitDF = aggregateStateUnit(unitDeltaResult)
//    //    val aggregatedInfraLinkStateDF = aggregateLinkStateDF(linkStateDeltaResult)
//    //    val aggregatedInfraRadiosDF = aggregateStateRadios(infraRadiosDeltaResult)
//    //    val aggregatedInfraInterfacesDF = aggregateStateInterfaces(interfaceDeltaResult)
//    ////    val aggregatedInfraSSIDDF = aggregateStateSSIDs(SSIDDeltaResult)
//    //    val aggregatedInfraUserDevicesDF = aggregateUserDevices(userdeviceDeltaResult)
//    //    val aggregatedInfraConnectionDF = aggregateInfraConnection(infraConnectionDeltaResult)
//    //
//    //    //    aggregatedInfraUnitDF.show(10, truncate = false)
//    //    //    aggregatedInfraLinkStateDF.show(10, truncate = false)
//    //    //    aggregatedInfraRadiosDF.show(10, truncate = false)
//    //    //    aggregatedInfraInterfacesDF.show(10, truncate = false)
//    //    //    aggregatedInfraSSIDDF.show(10, truncate = false)
//    //    //    aggregatedInfraUserDevicesDF.show(10, truncate = false)
//    //    //    aggregatedInfraConnectionDF.show(10, truncate = false)
//    //
//    //
//    //    //    writeBatchToDeltaLake(aggregatedInfraUnitDF, unitStatsDestinationTableName, unitStatsDestinationTableName + deltalakeCheckpointPrefix)
//    //    //    writeBatchToDeltaLake(aggregatedInfraLinkStateDF, linkstateStatsDestinationTableName, linkstateStatsDestinationTableName + deltalakeCheckpointPrefix)
//    //    //    writeBatchToDeltaLake(aggregatedInfraRadiosDF, radioStatsDestinationTableName, radioStatsDestinationTableName + deltalakeCheckpointPrefix)
//    //    //    writeBatchToDeltaLake(aggregatedInfraInterfacesDF, interfacesStatsDestinationTableName, interfacesStatsDestinationTableName + deltalakeCheckpointPrefix)
//    //    //    writeBatchToDeltaLake(aggregatedInfraSSIDDF, ssidsStatsDestinationTableName, ssidsStatsDestinationTableName + deltalakeCheckpointPrefix)
//    //    //    writeBatchToDeltaLake(aggregatedInfraUserDevicesDF, userdeviceStatsDestinationTableName, userdeviceStatsDestinationTableName + deltalakeCheckpointPrefix)
//    //    //    writeBatchToDeltaLake(aggregatedInfraConnectionDF, infraStatusDestinationTableName, infraStatusDestinationTableName + deltalakeCheckpointPrefix)
//  }
//}
