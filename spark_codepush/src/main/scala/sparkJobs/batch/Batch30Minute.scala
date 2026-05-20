package shasta.telemetry.datapipeline
package sparkJobs.batch

import java.time.format.DateTimeFormatter
import java.time.{LocalDateTime, ZoneOffset, ZonedDateTime}
import java.util.Properties
import org.apache.spark.sql.types._
import org.apache.spark.sql.functions.{col, _}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.storage.StorageLevel.MEMORY_AND_DISK_SER
import configManager.{AppConfig, DatabaseConfig, TimeBoundaries}
import utilsManager.SparkManager
import utilsManager.CustomUtils.{generateTableName, getDBConnectionProperties, getTablePrefix, writeBatchToDeltaLake}
import sparkJobs.batch.batchTransformations.transformationsBatch30Minute.{getInfraConnectionTime, _}

class Batch30Minute(val appConfig: AppConfig) {
  var jobStartTime: LocalDateTime = null

  private def getInfrastructureDatabaseSnapshot: DataFrame = {
    val infraStateQuery =
      """(
        |select infra_item_id as infra_id, public."Infrastructure".first_connected_at as created_at, public."Infrastructure".mac_address, public."Infrastructure".org_id, public."Infrastructure".venue_id
        |from public."Infrastructure" left join public."Organization" on (public."Infrastructure".org_id = public."Organization".org_id)
        | where public."Infrastructure".is_active = true and public."Infrastructure".enabled = true and public."Organization".org_type_id != 4
        |) AS infra_table""".stripMargin

    val infraStateDBSnapshot: DataFrame = readBatchFromDatabase(infraStateQuery)
    infraStateDBSnapshot
  }
  private def getDeviceConnectionDatabaseSnapshot(lowerBoundString: String): DataFrame = {
    val deviceConnectionQuery =
      f"""(
        |with v as (select infra_item_id as infra_id, public."Infrastructure".mac_address, public."Infrastructure".org_id, public."Infrastructure".venue_id
        |from public."Infrastructure" left join public."Organization" on (public."Infrastructure".org_id = public."Organization".org_id)
        | where public."Infrastructure".is_active = true and public."Infrastructure".enabled = true and public."Organization".org_type_id != 4 and public."Infrastructure".first_connected_at is not null),
        |
        |latest_connection as (
        |  select distinct on (device_serial) *
        |  from device_connection
        |  where org_id is not null and timestamp < '${lowerBoundString}'::timestamp and timestamp >= '${lowerBoundString}'::timestamp - INTERVAL '5 minutes'
        |  order by device_serial, timestamp desc
        |)
        |select v.mac_address as device_serial, coalesce(dc.device_status, 'disconnected') as device_connection_status, dc.timestamp
        |from v
        |left join latest_connection dc on v.mac_address = dc.device_serial
        |order by dc.timestamp desc
        |) as device_connection""".stripMargin

    val deviceConnectionDBSnapshot: DataFrame = readBatchFromDatabase(deviceConnectionQuery)
    deviceConnectionDBSnapshot
  }

  private def getInfraConnectionDatabaseSnapshot(lowerBoundString: String, upperBoundString: String): DataFrame = {
    // columns selected -> "ingestion_timestamp"	"timestamp"	"org_id"	"venue_id"	"device_serial"	"device_status"
    val infraConnectionStatusQuery =
      s"""(
        |select * from infra_connection_history where venue_id is not null and org_id is not null and timestamp >= '${lowerBoundString}'::timestamp and timestamp < '${upperBoundString}'::timestamp
        |) AS infra_connection_table""".stripMargin

    val infraConnectionStatusDBSnapshot: DataFrame = readBatchFromDatabase(infraConnectionStatusQuery)
    infraConnectionStatusDBSnapshot
  }

  private def getInfrastructureDatabaseSnapshotConnectivity(upperBoundString: String): DataFrame = {
    // columns selected -> "org_id" "venue_id" "infra_id"	"device_serial"	"first_connected_at"	"last_disconnected_at"	"last_connected_at"
    val infraStateQuery =
      s"""(
        |select i.org_id, venue_id, infra_item_id as infra_id, mac_address as device_serial, first_connected_at, last_disconnected_at, last_connected_at from "Infrastructure" i left join "Organization" o on i.org_id = o.org_id
        |where i.is_active = true and real_infra = true and status in ('connected', 'disconnected') and enabled = true and o.org_type_id != 4 and first_connected_at < '${upperBoundString}'::timestamp
        |) AS infra_table""".stripMargin

    val infraStateDBSnapshot: DataFrame = readBatchFromDatabase(infraStateQuery)
    infraStateDBSnapshot
  }

  def setJobStartTime(jobStartTime: LocalDateTime): Unit = {
    this.jobStartTime = jobStartTime
  }
  private def getTimeBoundaries: TimeBoundaries = {
    val isHalfHourAggRequired: Boolean = true
//    val currentTimestamp: LocalDateTime = LocalDateTime.now(ZoneOffset.UTC)
    val currentTimestamp: LocalDateTime = jobStartTime
    val dateFormatter: DateTimeFormatter = DateTimeFormatter.ofPattern("yyyy-MM-dd")
    val timestampFormatter: DateTimeFormatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")
    val minutesInCurrentTimestamp: Integer = currentTimestamp.getMinute

    val upperBound: LocalDateTime = currentTimestamp.withMinute(0).withSecond(0).withNano(0).plusMinutes(
      if (minutesInCurrentTimestamp >= 0 && minutesInCurrentTimestamp < 30) 0 else 30
    )

    val lowerBound: LocalDateTime = upperBound.minusMinutes(30)
    val upperBoundString: String = upperBound.format(timestampFormatter)
    val lowerBoundString: String = lowerBound.format(timestampFormatter)
    val dateToCheck: String = lowerBound.format(dateFormatter)
    val hourToCheck: Integer = lowerBound.getHour

    println(s"" +
      s"Current timestamp: ${currentTimestamp} | " +
      s"Lower bound timestamp: ${lowerBoundString} | " +
      s"Upper bound timestamp: ${upperBoundString} | " +
      s"Date to check: ${dateToCheck} | " +
      s"Hour to check: ${hourToCheck}"
    )
    TimeBoundaries(currentTimestamp = currentTimestamp, lowerBoundString, upperBoundString, dateToCheck, hourToCheck, isHalfHourAggRequired)
  }

  private def getDataFromDeltaLake(tableName: String, condition: Option[String]): DataFrame = {
    condition match {
      case Some(cond) => sparkClient.read.format("delta").load(tableName).where(cond)
      case None => sparkClient.read.format("delta").load(tableName)
    }
  }

  private def writeBatchToDatabase(dfToWrite: DataFrame, tableName: String): Unit = {
    println("Writing in database for table: ", tableName)
    dfToWrite.write
      .mode("append")
      .jdbc(appConfig.DATABASE_URL, tableName, connectionProperties)
  }

  private def readBatchFromDatabase(query: String): DataFrame = {
    val resultDF = sparkClient
      .read
      .jdbc(appConfig.DATABASE_URL, query, connectionProperties)
    resultDF
  }

  private val deltalakeCheckpointPrefix: String = appConfig.DELTALAKE_CHECKPOINT_PREFIX
  private val sourceBucketName: String = appConfig.BRONZE_BUCKET
  private val destinationBucketName: String = appConfig.SILVER_BUCKET
  private val sourceTimePrefix: String = appConfig.TIME_PREFIX_5M
  private val destinationTimePrefix: String = appConfig.TIME_PREFIX_30M

  private val infraConnectionTable: String = "infra_connection_stats"
  private val infraUnitTable: String = "infra_unit_stats"
  private val infraRadiosTable: String = "infra_radio_stats"
  private val infraInterfacesTable: String = "infra_interfaces_stats"
  private val infraSSIDsTable: String = "infra_ssids_stats"
  private val infraLinkStateTable: String = "infra_link_state_stats"
  private val infraUserdeviceTable: String = "infra_userdevice_stats"
  private val infraRadioSurveyTable: String = "infra_radio_survey_stats"
  private val infraRebootsTable: String = "infra_reboot_stats"
  private val venueTrafficTable: String = "new_venue_traffic_stats"
  private val orgTrafficTable: String = "new_org_traffic_stats"
  private val orgStateTable: String = "org_state"
  private val venueStateTable: String = "venue_state"
  private val infraStateTable: String = "infra_state"

  private val orgStatsTable: String = "org_stats"
  private val venueStatsTable: String = "venue_stats"
  private val infraStatsTable: String = "infra_stats"
  private val infraRadioStatsTable: String = "infra_radio_stats"
  private val infraBssidStatsTable: String  = "infra_bssid_stats"

  val tablePrefix: String = getTablePrefix(appConfig.DEPLOYMENT_ENV)

  private val sparkManagerObject = new SparkManager(appConfig)
  val sparkClient: SparkSession = sparkManagerObject.getOrCreateSparkSession()
  val connectionProperties: Properties = getDBConnectionProperties(DatabaseConfig(appConfig.DATABASE_URL, appConfig.DATABASE_USER, appConfig.DATABASE_PASSWORD))
//  private val timeBoundaries: TimeBoundaries = getTimeBoundaries

  val infraStatusSourceTableName: String = generateTableName(sourceBucketName, sourceTimePrefix, tablePrefix, infraConnectionTable)
  val unitStatsSourceTableName: String = generateTableName(sourceBucketName, sourceTimePrefix, tablePrefix, infraUnitTable)
  val radioStatsSourceTableName: String = generateTableName(sourceBucketName, sourceTimePrefix, tablePrefix, infraRadiosTable)
  val interfacesStatsSourceTableName: String = generateTableName(sourceBucketName, sourceTimePrefix, tablePrefix, infraInterfacesTable)
  val ssidsStatsSourceTableName: String = generateTableName(sourceBucketName, sourceTimePrefix, tablePrefix, infraSSIDsTable)
  val linkstateStatsSourceTableName: String = generateTableName(sourceBucketName, sourceTimePrefix, tablePrefix, infraLinkStateTable)
  val userdeviceStatsSourceTableName: String = generateTableName(sourceBucketName, sourceTimePrefix, tablePrefix, infraUserdeviceTable)
  val radioSurveyStatsSourceTableName: String = generateTableName(sourceBucketName, sourceTimePrefix, tablePrefix, infraRadioSurveyTable)
  val rebootsSourceTableName: String = generateTableName(sourceBucketName, sourceTimePrefix, tablePrefix, infraRebootsTable)
  val venueTrafficSourceTableName: String = generateTableName(sourceBucketName, sourceTimePrefix, tablePrefix, venueTrafficTable)
  val orgTrafficSourceTableName: String = generateTableName(sourceBucketName, sourceTimePrefix, tablePrefix, orgTrafficTable)
//  val orgStateSourceTableName: String = generateTableName(appConfig.BRONZE_BUCKET, appConfig.TIME_PREFIX_5M, tablePrefix, orgStateTable)
//  val venueStateSourceTableName: String = generateTableName(appConfig.BRONZE_BUCKET, appConfig.TIME_PREFIX_5M, tablePrefix, venueStateTable)
//  val infraStateSourceTableName: String = generateTableName(appConfig.BRONZE_BUCKET, appConfig.TIME_PREFIX_5M, tablePrefix, infraStateTable)

  val infraStatusDestinationTableName: String = generateTableName(destinationBucketName, destinationTimePrefix, tablePrefix, infraConnectionTable)
  val unitStatsDestinationTableName: String = generateTableName(destinationBucketName, destinationTimePrefix, tablePrefix, infraUnitTable)
  val radioStatsDestinationTableName: String = generateTableName(destinationBucketName, destinationTimePrefix, tablePrefix, infraRadiosTable)
  val interfacesStatsDestinationTableName: String = generateTableName(destinationBucketName, destinationTimePrefix, tablePrefix, infraInterfacesTable)
  val ssidsStatsDestinationTableName: String = generateTableName(destinationBucketName, destinationTimePrefix, tablePrefix, infraSSIDsTable)
  val linkstateStatsDestinationTableName: String = generateTableName(destinationBucketName, destinationTimePrefix, tablePrefix, infraLinkStateTable)
  val userdeviceStatsDestinationTableName: String = generateTableName(destinationBucketName, destinationTimePrefix, tablePrefix, infraUserdeviceTable)
  val radioSurveyStatsDestinationTableName: String = generateTableName(destinationBucketName, destinationTimePrefix, tablePrefix, infraRadioSurveyTable)

  val orgStatsDestinationTableName: String = generateTableName(destinationBucketName, destinationTimePrefix, tablePrefix, orgStatsTable)
  val venueStatsDestinationTableName: String = generateTableName(destinationBucketName, destinationTimePrefix, tablePrefix, venueStatsTable)
  val infraStatsDestinationTableName: String = generateTableName(destinationBucketName, destinationTimePrefix, tablePrefix, infraStatsTable)
  val infraRadioStatsDestinationTableName: String = generateTableName(destinationBucketName, destinationTimePrefix, tablePrefix, infraRadioStatsTable)
  val infraBssidStatsDestinationTableName: String = generateTableName(destinationBucketName, destinationTimePrefix, tablePrefix, infraBssidStatsTable)

  def startJob(): Unit = {
    val jobStartedAt = System.currentTimeMillis()
    val timeBoundaries: TimeBoundaries = getTimeBoundaries

    val sourceDeltalakeCondition =
      s"""
         |dt = '${timeBoundaries.dateToCheck}' and
         |hr = '${timeBoundaries.hourToCheck}' and
         |ts >= '${timeBoundaries.lowerBoundString}' and
         |ts < '${timeBoundaries.upperBoundString}'
         |"""
        .stripMargin

    var infraStateDatabseTempDF = getInfrastructureDatabaseSnapshot
      .where(col("created_at").isNotNull)

    var infraDBConnectivityDF = getInfrastructureDatabaseSnapshotConnectivity(timeBoundaries.upperBoundString)

    var infraConnectionHistoryDatabaseDF: DataFrame = getInfraConnectionDatabaseSnapshot(timeBoundaries.lowerBoundString, timeBoundaries.upperBoundString)
      .drop("ingestion_timestamp")
      .join(
        infraDBConnectivityDF.select("device_serial", "first_connected_at"),
        Seq("device_serial"),
        "left"
      )

    var infrasNotInConnectionHistoryDF = infraDBConnectivityDF.as("infraDBConnectivityDF")
      .join(
        infraConnectionHistoryDatabaseDF.as("infraConnectionHistoryDatabaseDF"),
        infraDBConnectivityDF("device_serial") === infraConnectionHistoryDatabaseDF("device_serial"),
        "left_anti"
      )

    var calculateInfraConnectionTime = getInfraConnectionTime(infraConnectionHistoryDatabaseDF, timeBoundaries, infrasNotInConnectionHistoryDF)
      .withColumn(
        "bucket_30_m", lit(timeBoundaries.lowerBoundString).cast(TimestampType)
      )

//    calculateInfraConnectionTime.show(20, false)

    var deviceConnectionStatusDF = getDeviceConnectionDatabaseSnapshot(timeBoundaries.lowerBoundString)

    val infraStateDatabaseDF = infraStateDatabseTempDF
      .drop("mac_address", "org_id", "venue_id", "created_at")

    // Loading data from deltalake tables
    var infraUnitDeltaResult: DataFrame = getDataFromDeltaLake(unitStatsSourceTableName, Some(sourceDeltalakeCondition))
    infraUnitDeltaResult = infraUnitDeltaResult.as("infraUnitDeltaResult")
      .join(
        infraStateDatabaseDF.as("infraStateDatabaseDF"),
        infraUnitDeltaResult("infra_id") === infraStateDatabaseDF("infra_id"),
        "inner"
      )
      .drop(col("infraStateDatabaseDF.infra_id"))

    var infraLinkStateDeltaResult: DataFrame = getDataFromDeltaLake(linkstateStatsSourceTableName, Some(sourceDeltalakeCondition))
      infraLinkStateDeltaResult = infraLinkStateDeltaResult.as("infraLinkStateDeltaResult")
      .join(
        infraStateDatabaseDF.as("infraStateDatabaseDF"),
        infraLinkStateDeltaResult("infra_id") === infraStateDatabaseDF("infra_id"),
        "inner"
      )
      .drop(col("infraStateDatabaseDF.infra_id"))

    var infraRadiosDeltaResult: DataFrame = getDataFromDeltaLake(radioStatsSourceTableName, Some(sourceDeltalakeCondition))
    infraRadiosDeltaResult = infraRadiosDeltaResult.as("infraRadiosDeltaResult")
      .join(
        infraStateDatabaseDF.as("infraStateDatabaseDF"),
        infraRadiosDeltaResult("infra_id") === infraStateDatabaseDF("infra_id"),
        "inner"
      )
      .drop(col("infraStateDatabaseDF.infra_id"))

    var infraInterfaceDeltaResult: DataFrame = getDataFromDeltaLake(interfacesStatsSourceTableName, Some(sourceDeltalakeCondition))
    infraInterfaceDeltaResult = infraInterfaceDeltaResult.as("infraInterfaceDeltaResult")
      .join(
        infraStateDatabaseDF.as("infraStateDatabaseDF"),
        infraInterfaceDeltaResult("infra_id") === infraStateDatabaseDF("infra_id"),
        "inner"
      )
      .drop(col("infraStateDatabaseDF.infra_id"))

    var infraSSIDsDeltaResult: DataFrame = getDataFromDeltaLake(ssidsStatsSourceTableName, Some(sourceDeltalakeCondition))
    infraSSIDsDeltaResult = infraSSIDsDeltaResult.as("infraSSIDsDeltaResult")
      .join(
        infraStateDatabaseDF.as("infraStateDatabaseDF"),
        infraSSIDsDeltaResult("infra_id") === infraStateDatabaseDF("infra_id"),
        "inner"
      )
      .drop(col("infraStateDatabaseDF.infra_id"))

    var infraUserdeviceDeltaResult: DataFrame = getDataFromDeltaLake(userdeviceStatsSourceTableName, Some(sourceDeltalakeCondition))
    infraUserdeviceDeltaResult = infraUserdeviceDeltaResult.as("infraUserdeviceDeltaResult")
      .join(
        infraStateDatabaseDF.as("infraStateDatabaseDF"),
        infraUserdeviceDeltaResult("infra_id") === infraStateDatabaseDF("infra_id"),
        "inner"
      )
      .drop(col("infraStateDatabaseDF.infra_id"))

    var infraRadioSurveyDeltaResult: DataFrame = getDataFromDeltaLake(radioSurveyStatsSourceTableName, Some(sourceDeltalakeCondition))
    infraRadioSurveyDeltaResult = infraRadioSurveyDeltaResult.as("infraRadioSurveyDeltaResult")
      .join(
        infraStateDatabaseDF.as("infraStateDatabaseDF"),
        infraRadioSurveyDeltaResult("infra_id") === infraStateDatabaseDF("infra_id"),
        "inner"
      )
      .drop(col("infraStateDatabaseDF.infra_id"))

    var infraConnectionDeltaResult: DataFrame = getDataFromDeltaLake(infraStatusSourceTableName, Some(sourceDeltalakeCondition))

//    var disconnectedInfraDf = infraStateDatabseTempDF.as("infraStateDatabaseDF")
//      .join(
//        infraConnectionDeltaResult.as("infraConnectionDeltaResult"),
//        infraStateDatabseTempDF("infra_id") === infraConnectionDeltaResult("infra_id"),
//        "left_anti"
//      )
//      .withColumnRenamed(
//        "mac_address",
//        "device_serial"
//      )

    infraStateDatabseTempDF = infraStateDatabseTempDF.drop("mac_address", "org_id", "venue_id")

    infraConnectionDeltaResult = infraConnectionDeltaResult.as("infraConnectionDeltaResult")
      .join(
        infraStateDatabseTempDF.as("infraStateDatabseTempDF"),
        infraConnectionDeltaResult("infra_id") === infraStateDatabseTempDF("infra_id"),
        "inner"
      )
      .drop(col("infraStateDatabseTempDF.infra_id"))

    val rebootsDeltaResult: DataFrame = getDataFromDeltaLake(rebootsSourceTableName, Some(sourceDeltalakeCondition))

    val venueTrafficDeltaResult: DataFrame = getDataFromDeltaLake(venueTrafficSourceTableName, Some(sourceDeltalakeCondition))
    val orgTrafficDeltaResult: DataFrame = getDataFromDeltaLake(orgTrafficSourceTableName, Some(sourceDeltalakeCondition))

//    val orgStateDeltaResult: DataFrame = getDataFromDeltaLake(orgStateSourceTableName, Some(sourceDeltalakeCondition))
//    val venueStateDeltaResult: DataFrame = getDataFromDeltaLake(venueStateSourceTableName, Some(sourceDeltalakeCondition))
//    val infraStateDeltaResult: DataFrame = getDataFromDeltaLake(infraStateSourceTableName, Some(sourceDeltalakeCondition))
    val deltaReadCompletedAt = System.currentTimeMillis()

    // Aggregating deltalake data
    val aggregatedInfraUnitDF: DataFrame = aggregateInfraStatistics30Minutes(infraUnitDeltaResult, appConfig.WINDOW_TIME_30M)
    val aggregatedInfraLinkStateDF: DataFrame = aggregateInfraTraffic30Minutes(infraLinkStateDeltaResult, appConfig.WINDOW_TIME_30M)
    val aggregatedInfraRadiosDF: DataFrame = aggregateInfraRadios30Minutes(infraRadiosDeltaResult, appConfig.WINDOW_TIME_30M)
    val aggregatedInfraInterfacesDF: DataFrame = aggregateInfraInterfaces30Minutes(infraInterfaceDeltaResult, appConfig.WINDOW_TIME_30M)
    val aggregatedInfraNetworksDF: DataFrame = aggregateInfraNetworks30Minutes(infraSSIDsDeltaResult, appConfig.WINDOW_TIME_30M)
    val aggregatedInfraUserdevicesDF: DataFrame = aggregateInfraUserdevices30Minutes(infraUserdeviceDeltaResult, appConfig.WINDOW_TIME_30M)
    val aggregatedInfraRadioSurveyDF: DataFrame = aggregateInfraRadioSurvey30Minutes(infraRadioSurveyDeltaResult, appConfig.WINDOW_TIME_30M)
    val aggregatedInfraRebootsDF: DataFrame = aggregateInfraReboots30Minutes(rebootsDeltaResult, appConfig.WINDOW_TIME_30M)
    val aggregatedVenueTrafficDF: DataFrame = aggregateVenueTraffic30Minutes(venueTrafficDeltaResult, appConfig.WINDOW_TIME_30M)
    val aggregatedOrgTrafficDF: DataFrame = aggregateOrgTraffic30Minutes(orgTrafficDeltaResult, appConfig.WINDOW_TIME_30M)
    var aggregatedInfraStatusDF: DataFrame = aggregateInfraStatus30Minutes(infraConnectionDeltaResult)

    aggregatedInfraStatusDF = aggregatedInfraStatusDF
      .join(
        deviceConnectionStatusDF,
        deviceConnectionStatusDF("device_serial") === aggregatedInfraStatusDF("device_serial"),
        "left"
      )
      .select(aggregatedInfraStatusDF("*"), deviceConnectionStatusDF("device_connection_status"))

//    val calculateInfraConnectionTime = getInfraConnectionTime(aggregatedInfraStatusDF, timeBoundaries, disconnectedInfraDf)
//      .withColumn(
//        "bucket_30_m", lit(timeBoundaries.lowerBoundString).cast(TimestampType)
//      )

    infraConnectionDeltaResult = infraConnectionDeltaResult.drop("created_at")
    aggregatedInfraStatusDF = aggregatedInfraStatusDF.drop("created_at")

    val aggregationCompletedAt = System.currentTimeMillis()

    aggregatedInfraUnitDF.persist(MEMORY_AND_DISK_SER)
    aggregatedInfraLinkStateDF.persist(MEMORY_AND_DISK_SER)
    aggregatedInfraRadiosDF.persist(MEMORY_AND_DISK_SER)
    aggregatedInfraInterfacesDF.persist(MEMORY_AND_DISK_SER)
    aggregatedInfraNetworksDF.persist(MEMORY_AND_DISK_SER)
    aggregatedInfraUserdevicesDF.persist(MEMORY_AND_DISK_SER)
    aggregatedInfraRadioSurveyDF.persist(MEMORY_AND_DISK_SER)
    aggregatedInfraRebootsDF.persist(MEMORY_AND_DISK_SER)
    aggregatedInfraStatusDF.persist(MEMORY_AND_DISK_SER)
    aggregatedVenueTrafficDF.persist(MEMORY_AND_DISK_SER)
    aggregatedOrgTrafficDF.persist(MEMORY_AND_DISK_SER)

    val infraCurrentStatusQuery = {
      """(
        |SELECT
        |    venue_table.venue_id,
        |    venue_table.org_id,
        |    COUNT(CASE WHEN infra_table.status = 'connected' AND infra_table.is_active = TRUE THEN 1 END) AS online_infra_count,
        |    COUNT(CASE WHEN infra_table.status = 'disconnected' AND infra_table.is_active = TRUE THEN 1 END) AS offline_infra_count,
        |    COUNT(CASE WHEN infra_table.status = 'pending' AND infra_table.is_active = TRUE THEN 1 END) AS pending_infra_count,
        |    COUNT(CASE WHEN infra_table.status = 'demo' AND infra_table.is_active = TRUE THEN 1 END) AS demo_infra_count
        |FROM
        |    public."Venue" venue_table
        |LEFT JOIN
        |    public."Infrastructure" infra_table ON venue_table.venue_id = infra_table.venue_id AND venue_table.org_id = infra_table.org_id
        |WHERE
        |    venue_table.is_active = TRUE
        |GROUP BY
        |    venue_table.venue_id,
        |    venue_table.org_id
        |) AS infra_trend_table""".stripMargin
    }

    val infraStatusDBSnapshot: DataFrame = readBatchFromDatabase(infraCurrentStatusQuery)

    val mqttQuery =
      s"""
        |(select timestamp, mqtt_id, org_id, success, failure
        | from mqtt_count_5_m_org where timestamp >= '${timeBoundaries.lowerBoundString}' and timestamp < '${timeBoundaries.upperBoundString}'
        | ) AS mqtt_table""".stripMargin
    val mqttCountDatabaseSnapshot = readBatchFromDatabase(mqttQuery)
    val mqttCountDatabaseDF = mqttCountDatabaseSnapshot
      .withColumn("timestamp", lit(timeBoundaries.lowerBoundString))
      .groupBy(
        col("timestamp").cast(TimestampType).alias("timestamp"),
        col("org_id"),
        col("mqtt_id")
      )
      .agg(
        sum("success").alias("success"),
        sum("failure").alias("failure")
      )
      .withColumn(
        "ingestion_ts",
        lit(LocalDateTime.now(ZoneOffset.UTC).format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"))).cast(TimestampType)
      )

    val alertsQuery =
      """(
        |select org_id, venue_id, alert_id
        |from alerts where alert_status = 'open' and alert_type = 'alarm'
        |) AS alerts_table""".stripMargin
    val alertsDatabaseSnapshot = readBatchFromDatabase(alertsQuery)
    val alertsDF = alertsDatabaseSnapshot
      .withColumn("ts", lit(timeBoundaries.lowerBoundString))
      .select(
        "*"
      )

    val venueUptimeQuery =
      s"""
         |(
         |select timestamp, venue_id, device_serial, uptime_delta, uptime
         |from infra_stats_history where timestamp >= '${timeBoundaries.lowerBoundString}' and timestamp < '${timeBoundaries.upperBoundString}'
         |) AS uptime_table""".stripMargin
    val venueUptimeDatabaseSnapshot = readBatchFromDatabase(venueUptimeQuery)
    val venueUptimeDF = venueUptimeDatabaseSnapshot
      .withColumn("timestamp", lit(timeBoundaries.lowerBoundString))
      .groupBy(
        col("timestamp"),
        col("venue_id")
      )
      .agg(
        sum("uptime_delta").alias("total_uptime_30_m"),
        countDistinct(col("device_serial")).alias("total_infra_30_m"),
        count(
          when(col("uptime_delta") === col("uptime"), true)
        ).alias("total_reboot")
      )

    val webhooksEventQuery =
      s"""
         |(
         |select org_id,
         |count(case when status_code >= 200 and status_code <300 then status_code end) as success,
         |count(case when status_code >= 400 and status_code < 500 then status_code end) as series400,
         |count(case when status_code >= 500 and status_code < 600 then status_code end) as series500,
         |count(case when status_code = 999 then status_code end) as rate_limit
         |from webhook_events where timestamp >= '${timeBoundaries.lowerBoundString}' and timestamp < '${timeBoundaries.upperBoundString}'
         |group by org_id
         |) as webhooks_table""".stripMargin

    val webhooksEventDatabaseSnapshot = readBatchFromDatabase(webhooksEventQuery)
    val webhooksEventDatabaseDF = webhooksEventDatabaseSnapshot
      .withColumn(
        "timestamp",
        lit(timeBoundaries.lowerBoundString).cast(TimestampType)
      )

    val infraUserdeviceDF = getInfraUserdevice(aggregatedInfraUserdevicesDF)
    val infraTrafficDF = getInfraTraffic(aggregatedInfraLinkStateDF, aggregatedInfraInterfacesDF.filter(col("infra_category") === 2))
    val infraStatusDF = getInfraStatus(aggregatedInfraStatusDF)
    val infraNetworksDF = getInfraNetworks(aggregatedInfraNetworksDF)
    val infraRadiosDF = getInfraRadios(aggregatedInfraRadiosDF)
    val infraInterfacesDF = getInfraInterfaces(aggregatedInfraInterfacesDF)
    val infraRadioSurveyDF = getInfraRadioSurvey(aggregatedInfraRadioSurveyDF)

    val venueTrafficDF = getVenueTraffic(infraTrafficDF)
    val venueUserdeviceDF = getVenueUserdevice(aggregatedInfraUserdevicesDF)
    val venueInfraRebootDF = getVenueInfraReboot(aggregatedInfraRebootsDF)
    val venueInfrastructureDF = getVenueInfrastructure(aggregatedInfraStatusDF)
    val venueAlarmsDF = getVenueAlarms(alertsDF)

    val orgUserdeviceDF = getOrgUserdevice(aggregatedInfraUserdevicesDF)
    val orgTrafficDF = getOrgTraffic(infraTrafficDF)
//    val orgInfrastructureDF = getOrgInfrastructure(aggregatedInfraStatusDF)
    val orgInfrastructureDF = if (appConfig.CGW_MODE!= "true")
    {
      getOrgInfrastructure(aggregatedInfraStatusDF)
    }
    else {
      val infraConnectionQuery =
        s"""
           |(
           |WITH ranked AS (
           |  SELECT
           |    org_id,
           |    device_serial,
           |    device_status,
           |    ROW_NUMBER() OVER (PARTITION BY device_serial ORDER BY timestamp DESC) AS rn
           |  FROM infra_connection_history
           |)
           |SELECT
           |  org_id,
           |  COUNT(*) AS num_access_points_online,
           |  0 AS num_switches_online,
           |  ARRAY_AGG(device_serial ORDER BY device_serial) AS infra_list
           |FROM ranked
           |WHERE rn = 1
           |  AND device_status = 'connected'
           |GROUP BY org_id
           |ORDER BY org_id
           |) as infra_connection_table
           |""".stripMargin

      val infraConnectionDatabaseSnapshot = readBatchFromDatabase(infraConnectionQuery)
      infraConnectionDatabaseSnapshot
        .withColumn(
          "ts",
          lit(timeBoundaries.lowerBoundString).cast(TimestampType)
        )
    }
    val orgAlarmsDF = getOrgAlarms(alertsDF)

    val userdeviceTrafficDF = getUserdeviceTraffic(aggregatedInfraUserdevicesDF)
    val ssidTrafficDF = getNetworkTraffic(infraSSIDsDeltaResult)

    // Infrastructure database write
    val infraLoadDatabaseDF = aggregatedInfraUnitDF
      .select(
        col("org_id"),
        col("venue_id"),
        col("infra_id"),
        col("device_serial"),
        col("ts").alias("bucket_30_m"),
        when(col("infra_category") === 2, col("load_1m") * 100)
          .otherwise(col("cpu_load")).alias("avg_load").cast(DoubleType),
        when(col("infra_category") === 2, col("min_load_1m") * 100)
          .otherwise(col("min_load")).alias("min_load").cast(DoubleType),
        when(col("infra_category") === 2, col("max_load_1m") * 100)
          .otherwise(col("max_load")).alias("max_load").cast(DoubleType)
      )
      .withColumn(
        "ingestion_ts",
        lit(LocalDateTime.now(ZoneOffset.UTC).format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"))).cast(TimestampType)
      )
    val infraMemoryDatabaseDF = aggregatedInfraUnitDF
      .select(
        col("org_id"),
        col("venue_id"),
        col("infra_id"),
        col("device_serial"),
        col("ts").alias("bucket_30_m"),
        round((col("total_memory") - col("free_memory")) * 100 / col("total_memory").cast(DoubleType), 4).alias("avg_used_memory")
      )
      .withColumn(
        "ingestion_ts",
        lit(LocalDateTime.now(ZoneOffset.UTC).format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"))).cast(TimestampType)
      )
    val infraTemperatureDatabaseDF = aggregatedInfraUnitDF
      .select(
        col("org_id"),
        col("venue_id"),
        col("infra_id"),
        col("device_serial"),
        col("ts").alias("bucket_30_m"),
        col("min_temperature").alias("min_temperature").cast(DoubleType),
        col("temperature").alias("avg_temperature").cast(DoubleType),
        col("max_temperature").alias("max_temperature").cast(DoubleType)
      )
      .withColumn(
        "ingestion_ts",
        lit(LocalDateTime.now(ZoneOffset.UTC).format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"))).cast(TimestampType)
      )
    val infraUserdeviceDatabaseDF = infraUserdeviceDF
      .select(
        col("ts").alias("bucket_30_m"),
        col("org_id"),
        col("venue_id"),
        col("infra_id"),
        col("infra_category"),
        col("device_serial"),
        when(col("infra_category") === 1, col("num_wireless_connected_clients"))
          .when(col("infra_category") === 2, col("num_wired_connected_clients"))
          .otherwise(lit(0)).alias("user_count"),

        when(col("infra_category") === 1, col("wireless_client_list"))
          .when(col("infra_category") === 2, col("wired_client_list"))
          .alias("user_count").alias("mac_list")
      )
      .withColumn(
        "ingestion_ts",
        lit(LocalDateTime.now(ZoneOffset.UTC).format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"))).cast(TimestampType)
      )
      .drop(col("infra_category"))
    val infraTrafficDatabaseDF = infraTrafficDF
      .select(
        col("ts").alias("bucket_30_m"),
        col("org_id"),
        col("venue_id"),
        col("infra_id"),
        col("device_serial"),
        col("avg_tx_bytes"),
        col("avg_rx_bytes"),
        col("traffic_type"),
        col("min_rx_bytes"),
        col("max_rx_bytes"),
        col("min_tx_bytes"),
        col("max_tx_bytes")
      )
      .withColumn(
        "ingestion_ts",
        lit(LocalDateTime.now(ZoneOffset.UTC).format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"))).cast(TimestampType)
      )
    val infraRadioSurveyDatabaseDF = infraRadioSurveyDF
      .select(
        col("ts").alias("bucket_30_m"),
        col("org_id"),
        col("venue_id"),
        col("infra_id"),
        col("device_serial").alias("mac_address"),
        col("band"),
        col("busy_ms"),
        col("active_ms"),
        col("busy_rx_ms"),
        col("busy_tx_ms"),
        col("channels")
      )
      .withColumn(
        "ingestion_ts",
        lit(LocalDateTime.now(ZoneOffset.UTC).format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"))).cast(TimestampType)
      )


    // Venue database write
    val venueTrafficDatabaseDF = venueTrafficDF
      .select(
        col("ts").alias("bucket_30_m"),
        col("venue_id"),
        col("avg_tx_bytes"),
        col("avg_rx_bytes"),
        col("traffic_type"),
        col("min_rx_bytes"),
        col("max_rx_bytes"),
        col("min_tx_bytes"),
        col("max_tx_bytes")
      )
      .withColumn(
        "ingestion_ts",
        lit(LocalDateTime.now(ZoneOffset.UTC).format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"))).cast(TimestampType)
      )
    val newVenueTrafficDatabaseDF = aggregatedVenueTrafficDF
      .select(
        col("ts").alias("bucket_30_m"),
        col("venue_id"),
        col("min_rx_bytes"),
        col("avg_rx_bytes"),
        col("max_rx_bytes"),
        col("min_tx_bytes"),
        col("avg_tx_bytes"),
        col("max_tx_bytes"),
        col("total_rx_bytes"),
        col("total_tx_bytes")
      )
      .withColumn(
        "ingestion_ts",
        lit(LocalDateTime.now(ZoneOffset.UTC).format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"))).cast(TimestampType)
      )
    val newOrgTrafficDatabaseDF = aggregatedOrgTrafficDF
      .select(
        col("ts").alias("bucket_30_m"),
        col("org_id"),
        col("min_rx_bytes"),
        col("avg_rx_bytes"),
        col("max_rx_bytes"),
        col("min_tx_bytes"),
        col("avg_tx_bytes"),
        col("max_tx_bytes"),
        col("total_rx_bytes"),
        col("total_tx_bytes")
      )
      .withColumn(
        "ingestion_ts",
        lit(LocalDateTime.now(ZoneOffset.UTC).format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"))).cast(TimestampType)
      )
    val venueUserdeviceDatabaseDF = venueUserdeviceDF
      .select(
        col("ts").alias("bucket_30_m"),
        col("venue_id"),
        col("num_wireless_connected_clients").alias("user_count"),
        col("wireless_client_list").alias("mac_list")
      )
      .withColumn(
        "ingestion_ts",
        lit(LocalDateTime.now(ZoneOffset.UTC).format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"))).cast(TimestampType)
      )
    val venueUptimeDatabaseDF = venueUptimeDF
      .select(
        col("timestamp").cast(TimestampType).alias("bucket_30_m"),
        col("venue_id"),
        col("total_uptime_30_m"),
        col("total_infra_30_m"),
        (col("total_uptime_30_m") / col("total_infra_30_m")).cast(DoubleType).alias("avg_uptime"),
        col("total_reboot").alias("total_reboot"),
      )
      .withColumn(
        "ingestion_ts",
        lit(LocalDateTime.now(ZoneOffset.UTC).format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"))).cast(TimestampType)
      )
    val venueRebootsDatabaseDF = venueInfraRebootDF
      .select(
        col("ts").alias("bucket_30_m"),
        col("venue_id"),
        col("total_reboots"),
        col("factory_reboots"),
        col("admin_reboots"),
        col("upgrade_reboots"),
        col("transfer_reboots"),
        col("certupdate_reboots"),
        col("fixedconfig_reboots"),
        col("bdfupdated_reboots"),
        col("shasta_wd_reboots"),
        col("upgradefailed_reboots"),
        col("crashlog_reboots"),
        col("coldboot_reboots")
      )
      .withColumn(
        "ingestion_ts",
        lit(LocalDateTime.now(ZoneOffset.UTC).format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"))).cast(TimestampType)
      )

    // Organization database write
    val orgUserdeviceDatabaseDF = orgUserdeviceDF
      .select(
        col("ts").alias("bucket_30_m"),
        col("org_id"),
        col("num_wireless_connected_clients").alias("user_count"),
        col("wireless_client_list").alias("mac_list")
      )
      .withColumn(
        "ingestion_ts",
        lit(LocalDateTime.now(ZoneOffset.UTC).format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"))).cast(TimestampType)
      )

    val orgTrafficDatabaseDF = orgTrafficDF
      .select(
        col("ts").alias("bucket_30_m"),
        col("org_id"),
        col("avg_tx_bytes"),
        col("avg_rx_bytes"),
        col("traffic_type"),
        col("min_rx_bytes"),
        col("max_rx_bytes"),
        col("min_tx_bytes"),
        col("max_tx_bytes")
      )
      .withColumn(
        "ingestion_ts",
        lit(LocalDateTime.now(ZoneOffset.UTC).format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"))).cast(TimestampType)
      )
    val orgInfrastructureDatabaseDF = orgInfrastructureDF
      .select(
        col("ts").alias("bucket_30_m"),
        col("org_id"),
        (col("num_access_points_online") + col("num_switches_online")).alias("infra_count"),
        col("infra_list")
      )
      .withColumn(
        "ingestion_ts",
        lit(LocalDateTime.now(ZoneOffset.UTC).format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"))).cast(TimestampType)
      )
    val orgInfraTrendDatabaseDF = infraStatusDBSnapshot
      .withColumn(
        "bucket_30_m", lit(timeBoundaries.lowerBoundString).cast(TimestampType))
      .select(
        col("bucket_30_m"),
        col("org_id"),
        col("venue_id"),
        col("online_infra_count"),
        col("offline_infra_count"),
        col("pending_infra_count"),
        col("demo_infra_count")
      )
    val orgAlertsDatabaseDF = orgAlarmsDF
      .select(
        col("ts").cast(TimestampType).alias("bucket_30_m"),
        col("org_id"),
        col("venue_id")
      )
      .withColumn(
        "ingestion_ts",
        lit(LocalDateTime.now(ZoneOffset.UTC).format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"))).cast(TimestampType)
      )

    // Userdevice database write
    val ueTrafficDatabaseDF = userdeviceTrafficDF.
      select(
        col("ts").alias("bucket_30_m"),
        col("org_id"),
        col("mac"),
        col("network_id"),
        col("ssid"),
        col("rssi_avg"),
        col("tx_phyrate_avg"),
        col("rx_phyrate_avg"),
        col("avg_delta_tx"),
        col("avg_delta_rx"),
        col("min_rx_bytes"),
        col("max_rx_bytes"),
        col("min_tx_bytes"),
        col("max_tx_bytes"),
        col("min_rssi"),
        col("max_rssi"),
        col("min_tx_phyrate"),
        col("max_tx_phyrate"),
        col("min_rx_phyrate"),
        col("max_rx_phyrate")
      )
      .withColumn(
        "ingestion_ts",
        lit(LocalDateTime.now(ZoneOffset.UTC).format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"))).cast(TimestampType)
      )

    // Network database write
    val networkTrafficDatabaseDF = ssidTrafficDF
      .select(
        col("ts").alias("bucket_30_m"),
        col("org_id"),
        col("venue_id"),
        col("network_id"),
        col("ssid"),
        col("avg_delta_tx").alias("avg_tx_bytes"),
        col("avg_delta_rx").alias("avg_rx_bytes"),
        col("min_rx_bytes"),
        col("max_rx_bytes"),
        col("min_tx_bytes"),
        col("max_tx_bytes")
      )
      .withColumn(
        "ingestion_ts",
        lit(LocalDateTime.now(ZoneOffset.UTC).format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"))).cast(TimestampType)
      )
    val deltaWriteCompletedAt = System.currentTimeMillis()

//    infraLoadDatabaseDF.show(1000, truncate = false)
//    infraMemoryDatabaseDF.show(100, truncate = false)
//    infraTrafficDatabaseDF.show(100, truncate =false)
    writeBatchToDatabase(infraLoadDatabaseDF, "load_avg_30_m_infra")
    writeBatchToDatabase(infraMemoryDatabaseDF, "memory_avg_30_m_infra")
    writeBatchToDatabase(infraTemperatureDatabaseDF, "temperature_avg_30_m_infra")
    writeBatchToDatabase(infraUserdeviceDatabaseDF, "userdevice_count_30_m_infra")
    writeBatchToDatabase(infraTrafficDatabaseDF, "traffic_avg_30_m_infra")
    writeBatchToDatabase(venueUserdeviceDatabaseDF, "userdevice_count_30_m_venue")
    writeBatchToDatabase(venueTrafficDatabaseDF, "traffic_avg_30_m_venue")
    writeBatchToDatabase(venueUptimeDatabaseDF, "uptime_avg_30_m_venue")
    writeBatchToDatabase(orgUserdeviceDatabaseDF, "userdevice_count_30_m_org")
    writeBatchToDatabase(orgTrafficDatabaseDF, "traffic_avg_30_m_org")
    writeBatchToDatabase(orgInfrastructureDatabaseDF, "infra_count_30_m_org")
    writeBatchToDatabase(ueTrafficDatabaseDF, "traffic_avg_30_m_ue")
    writeBatchToDatabase(networkTrafficDatabaseDF, "traffic_avg_30_m_network")
    writeBatchToDatabase(webhooksEventDatabaseDF, "webhooks_count_30_m_org")
    writeBatchToDatabase(mqttCountDatabaseDF, "mqtt_count_30_m_org")
    writeBatchToDatabase(orgInfraTrendDatabaseDF, "infra_trend_30_m_org")
    writeBatchToDatabase(infraRadioSurveyDatabaseDF, "radio_survey_30_m")
    writeBatchToDatabase(calculateInfraConnectionTime, "infra_connection_time_30_m")
    writeBatchToDatabase(orgAlertsDatabaseDF, "alerts_count_30_m_org")
    writeBatchToDatabase(venueRebootsDatabaseDF, "reboots_30_m_venue")
    writeBatchToDatabase(newVenueTrafficDatabaseDF, "new_traffic_30_m_venue")
    writeBatchToDatabase(newOrgTrafficDatabaseDF, "new_traffic_30_m_org")
    val dbWriteCompletedAt = System.currentTimeMillis()

    val venueSnapshot =
      s"""
         |(
         |select org_id, venue_id, name, time_zone from "Venue" where is_active = true
         |) as venue_table""".stripMargin

    val venueDatabaseSnapshot = readBatchFromDatabase(venueSnapshot)

    val currentUtcTime = ZonedDateTime.now(ZoneOffset.UTC).toLocalDateTime.toString

    val currentUtcDF = venueDatabaseSnapshot
      .withColumn(
        "current_utc_time",
        lit(currentUtcTime).cast("timestamp")
      )

    val venueWithLocalTimeDF = currentUtcDF
      .withColumn(
        "venue_local_time",
        from_utc_timestamp(col("current_utc_time"), col("time_zone"))
      )

    val filteredVenuesDF = venueWithLocalTimeDF
      .filter(
        date_format(col("venue_local_time"), "HH:mm:ss").between("00:00:00", "00:30:00")
      )
      .withColumn(
        "start_of_day",
        date_trunc("minute", (unix_timestamp(col("current_utc_time")) - (minute(col("current_utc_time")) % 30) * 60).cast("timestamp"))
      )
      .withColumn(
        "start_of_prev_day",
        col("start_of_day") - expr("INTERVAL 1 DAY")
      )

    val venueIds = filteredVenuesDF
      .select(col("venue_id"))
      .collect()
      .map(_.getAs[Integer]("venue_id"))

    val venueIdsString = if (venueIds.nonEmpty) venueIds.mkString("(", ",", ")") else "(NULL)"

    val infraConnectionTimeQuery =
      s"""
         |(
         |select * from infra_connection_time_30_m where venue_id in $venueIdsString
         |) as infra_connection_time_table""".stripMargin

    var infraConnectionTimeSnapshot = readBatchFromDatabase(infraConnectionTimeQuery)

    infraConnectionTimeSnapshot = infraConnectionTimeSnapshot
      .join(
        filteredVenuesDF.select("venue_id", "start_of_day", "start_of_prev_day", "venue_local_time"),
        Seq("venue_id"),
        "left"
      )
      .filter(
        col("bucket_30_m") >= col("start_of_prev_day") && col("bucket_30_m") < col("start_of_day")
      )

    val venueAggregatedConnectedTime = infraConnectionTimeSnapshot
      .groupBy("org_id", "venue_id")
      .agg(
        (sum("connected_time") / countDistinct("device_serial")).cast("int").alias("connected_time"),
        (sum("total_time") / countDistinct("device_serial")).cast("int").alias("total_time"),
        last("venue_local_time").alias("bucket_30_m")
      )
      .withColumn(
        "bucket_1_day",
        date_sub(to_date(col("bucket_30_m")), 1)
      )
      .drop("bucket_30_m")

    val infraAggregatedConnectedTime = infraConnectionTimeSnapshot
      .groupBy("org_id", "venue_id", "device_serial")
      .agg(
        sum("connected_time").alias("connected_time"),
        sum("total_time").alias("total_time"),
        last("venue_local_time").alias("bucket_30_m")
      )
      .withColumn(
        "bucket_1_day",
        date_sub(to_date(col("bucket_30_m")), 1)
      )
      .drop("bucket_30_m")

    writeBatchToDatabase(venueAggregatedConnectedTime, "venue_connection_time_1_day")
    writeBatchToDatabase(infraAggregatedConnectedTime, "infra_connection_time_1_day")

    val finishedAt = System.currentTimeMillis()

    println(
      f"Total time taken: ${(finishedAt - jobStartedAt)/1000} sec | " +
        f"Time taken in delta read: ${(deltaReadCompletedAt - jobStartedAt)/1000} sec | " +
        f"Time taken in aggregation: ${(aggregationCompletedAt - deltaReadCompletedAt)/1000} sec | " +
        f"Time taken in delta write: ${(deltaWriteCompletedAt - aggregationCompletedAt)/1000} sec | " +
        f"Time taken in database write: ${(dbWriteCompletedAt - deltaWriteCompletedAt)/1000} sec | "
    )
    println("Successfully completed 30 minute batch spark job execution")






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
//      .withColumn(
//        "ts",
//        lit(timeBoundaries.lowerBoundString).cast(TimestampType)
//      )
//
//    val venueListDF = venueStateDeltaResult
//      .select(
//        col("org_id"),
//        col("venue_id"),
//        col("children")
//      ).dropDuplicates()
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
//      .withColumn(
//        "ts",
//        lit(timeBoundaries.lowerBoundString).cast(TimestampType)
//      )
//
//    val bandNetworkDF = getBandNetwork(aggregatedInfraNetworksDF)
//    val bandUserdeviceDF = getBandUserdevice(infraUserdeviceDeltaResult)
//    val networkUserdeviceDf = getNetworkUserdevice(aggregatedInfraUserdevicesDF)
//
//
//    val networkCountByBandDF = getBandNetwork(aggregatedInfraNetworksDF)
//    val userdeviceCountByBandDF = getBandUserdevice(infraUserdeviceDeltaResult)
//    val userdeviceCountPerNetworkDF = getNetworkUserdevice(aggregatedInfraUserdevicesDF)
//
//
//    val infraStatsDF = aggregatedInfraUnitDF.alias("aggregatedInfraUnitDF")
//      .join(
//        infraStatusDF.as("infraStatusDF"),
//        infraStatusDF("device_serial") === aggregatedInfraUnitDF("device_serial") &&
//          infraStatusDF("infra_id") === aggregatedInfraUnitDF("infra_id"),
//        "left_outer"
//      )
//      .join(
//        infraRadiosDF.as("infraRadiosDF"),
//        infraRadiosDF("device_serial") === aggregatedInfraUnitDF("device_serial") &&
//          infraRadiosDF("infra_id") === aggregatedInfraUnitDF("infra_id"),
//        "left_outer"
//      )
//      .join(
//        infraInterfacesDF.as("infraInterfacesDF"),
//        infraInterfacesDF("device_serial") === aggregatedInfraUnitDF("device_serial") &&
//          infraInterfacesDF("infra_id") === aggregatedInfraUnitDF("infra_id"),
//        "left_outer"
//      )
//      .join(
//        infraNetworksDF.as("infraNetworksDF"),
//        infraNetworksDF("device_serial") === aggregatedInfraUnitDF("device_serial") &&
//          infraNetworksDF("infra_id") === aggregatedInfraUnitDF("infra_id"),
//        "left_outer"
//      )
//      .join(
//        infraUserdeviceDF.select(
//          col("device_serial"),
//          col("infra_id"),
//          col("num_wireless_connected_clients"),
//          col("num_wired_connected_clients")
//        ).as("infraUserdeviceDF"),
//        infraUserdeviceDF("device_serial") === aggregatedInfraUnitDF("device_serial") &&
//          infraUserdeviceDF("infra_id") === aggregatedInfraUnitDF("infra_id"),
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
//    val infraRadiosStatsDF = aggregatedInfraRadiosDF.as("aggregatedInfraRadiosDF")
//      .join(
//        bandNetworkDF.as("bandNetworkDF"),
//        bandNetworkDF("device_serial") === aggregatedInfraRadiosDF("device_serial") && bandNetworkDF("infra_id") === aggregatedInfraRadiosDF("infra_id") && bandNetworkDF("band") === aggregatedInfraRadiosDF("band"),
//        "left_outer"
//      )
//      .join(
//        bandUserdeviceDF.as("bandUserdeviceDF"),
//        bandUserdeviceDF("device_serial") === aggregatedInfraRadiosDF("device_serial") && bandUserdeviceDF("infra_id") === aggregatedInfraRadiosDF("infra_id") && bandUserdeviceDF("band") === aggregatedInfraRadiosDF("band"),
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
//    val infraNetworkStatsDF = aggregatedInfraNetworksDF.as("aggregatedInfraNetworksDF")
//      .join(
//        networkUserdeviceDf.as("networkUserdeviceDf"),
//        networkUserdeviceDf("device_serial") === aggregatedInfraNetworksDF("device_serial") &&
//          networkUserdeviceDf("infra_id") === aggregatedInfraNetworksDF("infra_id") && networkUserdeviceDf("network_id") === aggregatedInfraNetworksDF("network_id") && networkUserdeviceDf("band") === aggregatedInfraNetworksDF("band"),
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
    //    val orgUserdeviceDF = orgUserDevice(aggregatedInfraUserdevicesDF)
    //    val orgTrafficDF = orgTraffic(infraTrafficDF)
    //    val orgInfrastructureDF = orgInfrastructure(aggregatedInfraStatusDF)
    //    //        val orgAlarmsDF = orgAlarms(alertsDF)
    //
    //    val userdeviceTrafficDF = userdeviceStats(aggregatedInfraUserdevicesDF)
    //
    //    val networkTrafficDF = networkTraffic(infraSSIDsDeltaResult)
    //    val networkUserdeviceDf = networkUserDevice(aggregatedInfraUserdevicesDF)
    //    val bandNetworkDF = bandNetwork(aggregatedInfraNetworksDF)
    //    val bandUserdeviceDF = bandUserDevice(infraUserdeviceDeltaResult)
    //    val dbInfraMemoryDF = infraMemoryDF.select("*")
    //    val dbInfraLoadDF = infraLoadDF.select("*")

    //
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
    //    writeBatchToDatabase(dbInfraMemoryDF, "memory_avg_30_m_infra")
    //    writeBatchToDatabase(dbInfraLoadDF, "load_avg_30_m_infra")
    //    writeBatchToDatabase(dbInfraUserdeviceDF, "userdevice_count_30_m_infra")
    //    writeBatchToDatabase(dbInfraTrafficDF, "traffic_avg_30_m_infra")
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


  }















  //  def main(args: Array[String]): Unit = {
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
  //    val statisticsDF = aggregateInfraStatistics30Minutes(unitDeltaResult)
  //    val radiosDF = aggregateInfraRadios30Minutes(radiosDeltaResult)
  //    val trafficDF = aggregateInfraTraffic30Minutes(linkStateDeltaResult)
  //    val interfacesDF = aggregateInfraInterfaces30Minutes(interfaceDeltaResult)
  //    val networksDF = aggregateInfraNetworks30Minutes(SSIDsDeltaResult)
  //    val userdevicesDF = aggregateInfraUserdevices30Minutes(userdeviceDeltaResult)
  //    val statusDF = aggregateInfraStatus30Minutes(infraConnectionDeltaResult)
  //
  //    val infraLoadDF = infraLoad(statisticsDF)
  //    val infraMemoryDF = infraMemory(statisticsDF)aggregatedInfraLinkStateDF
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
  //    writeBatchToDatabase(dbInfraMemoryDF, "memory_avg_30_m_infra")
  //    writeBatchToDatabase(dbInfraLoadDF, "load_avg_30_m_infra")
  //    writeBatchToDatabase(dbInfraUserdeviceDF, "userdevice_count_30_m_infra")
  //    writeBatchToDatabase(dbInfraTrafficDF, "traffic_avg_30_m_infra")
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
}
