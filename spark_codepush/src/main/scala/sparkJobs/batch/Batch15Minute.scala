package shasta.telemetry.datapipeline;
package sparkJobs.batch;

import java.time.format.DateTimeFormatter
import java.time.{LocalDateTime, ZoneOffset}
import java.util.Properties;
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions.{col, countDistinct, current_timestamp, lit, struct, sum, to_timestamp, when, last}
import org.opensearch.spark.sql.sparkDatasetFunctions
import org.apache.spark.sql.types._

import configManager.{AppConfig, DatabaseConfig, TimeBoundaries}
import utilsManager.SparkManager
import utilsManager.CustomUtils.{generateTableName, getDBConnectionProperties, getTablePrefix, writeBatchToDeltaLake}
import sparkJobs.batch.batchTransformations.transformationsBatch15Minute._
import sparkJobs.batch.batchTransformations.transformationsBatch30Minute.getInfraTraffic

class Batch15Minute(val appConfig: AppConfig) {
  println("Initializing 15 minute batch spark job")
  private var jobStartTime: LocalDateTime = null

  def setJobStartTime(jobStartTime: LocalDateTime): Unit = {
    this.jobStartTime = jobStartTime
  }
  private def getTimeBoundaries: TimeBoundaries = {
    var is30MinuteAggRequired: Boolean = false
//    val currentTimestamp: LocalDateTime = LocalDateTime.now(ZoneOffset.UTC)
    val currentTimestamp: LocalDateTime = this.jobStartTime
    val dateFormatter: DateTimeFormatter = DateTimeFormatter.ofPattern("yyyy-MM-dd")
    val timestampFormatter: DateTimeFormatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")
    val minutesInCurrentTimestamp: Integer = currentTimestamp.getMinute
    if (minutesInCurrentTimestamp >= 30 && minutesInCurrentTimestamp < 45 || minutesInCurrentTimestamp >= 0 && minutesInCurrentTimestamp < 15) is30MinuteAggRequired = true

    val upperBound: LocalDateTime = currentTimestamp.withMinute(0).withSecond(0).withNano(0).plusMinutes(
      if (minutesInCurrentTimestamp >= 0 && minutesInCurrentTimestamp < 15) 0
      else if (minutesInCurrentTimestamp >= 15 && minutesInCurrentTimestamp < 30) 15
      else if (minutesInCurrentTimestamp >= 30 && minutesInCurrentTimestamp < 45) 30
      else 45
    )

    val lowerBound: LocalDateTime = upperBound.minusMinutes(15)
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
    TimeBoundaries(currentTimestamp = currentTimestamp, lowerBoundString = lowerBoundString, upperBoundString = upperBoundString, dateToCheck = dateToCheck, hourToCheck = hourToCheck, is30MinuteAggRequired = is30MinuteAggRequired)
  }

//  def checkFor30MinuteJob: Boolean = {
//    this.timeBoundaries.is30MinuteAggRequired
//  }

  private def getDataFromDeltaLake(tableName: String, condition: Option[String]): DataFrame = {
    condition match {
      case Some(cond) => sparkClient.read.format("delta").load(tableName).where(cond)
      case None => sparkClient.read.format("delta").load(tableName)
    }
  }

  private def readDataFromDatabase(databaseQuery: String): DataFrame = {
    sparkClient
      .read
      .jdbc(
        appConfig.DATABASE_URL, databaseQuery, connectionProperties
      )
  }

  private def closeSparkConnection(): Unit = {
    this.sparkClient.close()
  }

  private val deltalakeCheckpointPrefix: String = appConfig.DELTALAKE_CHECKPOINT_PREFIX
  private val sourceBucketName: String = appConfig.BRONZE_BUCKET
  private val destinationBucketName: String = appConfig.SILVER_BUCKET
  private val sourceTimePrefix: String = appConfig.TIME_PREFIX_5M
  private val destinationTimePrefix: String = appConfig.TIME_PREFIX_15M
  private val infraConnectionTable: String = "infra_connection_stats"
  private val infraUnitTable: String = "infra_unit_stats"
  private val infraRadiosTable: String = "infra_radio_stats"
  private val infraInterfacesTable: String = "infra_interfaces_stats"
  private val infraSSIDsTable: String = "infra_ssids_stats"
  private val infraLinkStateTable: String = "infra_link_state_stats"
  private val infraUserdeviceTable: String = "infra_userdevice_stats"
  private val tablePrefix: String = getTablePrefix(appConfig.DEPLOYMENT_ENV)
  private val connectionProperties: Properties = getDBConnectionProperties(DatabaseConfig(appConfig.DATABASE_URL, appConfig.DATABASE_USER, appConfig.DATABASE_PASSWORD))

  private val sparkManagerObject = new SparkManager(appConfig)
  private val sparkClient: SparkSession = sparkManagerObject.getOrCreateSparkSession()
//  private val timeBoundaries1: TimeBoundaries = getTimeBoundaries
//  var timeBoundaries: TimeBoundaries = null

  private val infraStatusSourceTableName: String = generateTableName(sourceBucketName, sourceTimePrefix, tablePrefix, infraConnectionTable)
  private val unitStatsSourceTableName: String = generateTableName(sourceBucketName, sourceTimePrefix, tablePrefix, infraUnitTable)
  private val radioStatsSourceTableName: String = generateTableName(sourceBucketName, sourceTimePrefix, tablePrefix, infraRadiosTable)
  private val interfacesStatsSourceTableName: String = generateTableName(sourceBucketName, sourceTimePrefix, tablePrefix, infraInterfacesTable)
  private val ssidsStatsSourceTableName: String = generateTableName(sourceBucketName, sourceTimePrefix, tablePrefix, infraSSIDsTable)
  private val linkstateStatsSourceTableName: String = generateTableName(sourceBucketName, sourceTimePrefix, tablePrefix, infraLinkStateTable)
  private val userdeviceStatsSourceTableName: String = generateTableName(sourceBucketName, sourceTimePrefix, tablePrefix, infraUserdeviceTable)

  private val infraStatusDestinationTableName: String = generateTableName(destinationBucketName, destinationTimePrefix, tablePrefix, infraConnectionTable)
  private val unitStatsDestinationTableName: String = generateTableName(destinationBucketName, destinationTimePrefix, tablePrefix, infraUnitTable)
  private val radioStatsDestinationTableName: String = generateTableName(destinationBucketName, destinationTimePrefix, tablePrefix, infraRadiosTable)
  private val interfacesStatsDestinationTableName: String = generateTableName(destinationBucketName, destinationTimePrefix, tablePrefix, infraInterfacesTable)
  private val ssidsStatsDestinationTableName: String = generateTableName(destinationBucketName, destinationTimePrefix, tablePrefix, infraSSIDsTable)
  private val linkstateStatsDestinationTableName: String = generateTableName(destinationBucketName, destinationTimePrefix, tablePrefix, infraLinkStateTable)
  private val userdeviceStatsDestinationTableName: String = generateTableName(destinationBucketName, destinationTimePrefix, tablePrefix, infraUserdeviceTable)

  private def writeBatchToDatabase(dfToWrite: DataFrame, tableName: String): Unit = {
    dfToWrite
      .write
      .mode("append")
      .jdbc(appConfig.DATABASE_URL, tableName, connectionProperties)
  }

  def startJob(): Unit = {
    val jobStartedAt = System.currentTimeMillis()
    println("Starting 15 minute batch spark job execution at: ", jobStartedAt)
    val timeBoundaries: TimeBoundaries = getTimeBoundaries

    val sourceDeltalakeCondition =
      s"""
         |dt = '${timeBoundaries.dateToCheck}' and
         |hr = '${timeBoundaries.hourToCheck}' and
         |ts >= '${timeBoundaries.lowerBoundString}' and
         |ts < '${timeBoundaries.upperBoundString}'
         |"""
        .stripMargin

    // Loading data from deltalake tables
    println("Fetching data from deltalake")
    val infraUnitDeltaResult: DataFrame = getDataFromDeltaLake(unitStatsSourceTableName, Some(sourceDeltalakeCondition))
    val infraLinkStateDeltaResult: DataFrame = getDataFromDeltaLake(linkstateStatsSourceTableName, Some(sourceDeltalakeCondition))
    val infraRadiosDeltaResult: DataFrame = getDataFromDeltaLake(radioStatsSourceTableName, Some(sourceDeltalakeCondition))
    val infraInterfaceDeltaResult: DataFrame = getDataFromDeltaLake(interfacesStatsSourceTableName, Some(sourceDeltalakeCondition))
    val infraSSIDsDeltaResult: DataFrame = getDataFromDeltaLake(ssidsStatsSourceTableName, Some(sourceDeltalakeCondition))
    val infraUserdeviceDeltaResult: DataFrame = getDataFromDeltaLake(userdeviceStatsSourceTableName, Some(sourceDeltalakeCondition))
    val infraConnectionDeltaResult: DataFrame = getDataFromDeltaLake(infraStatusSourceTableName, Some(sourceDeltalakeCondition))
    val deltaReadCompletedAt = System.currentTimeMillis()

    // Aggregating deltalake data
    val aggregatedInfraUnitDF: DataFrame = aggregateInfraStatistics15Minutes(infraUnitDeltaResult, appConfig.WINDOW_TIME_15M)
    val aggregatedInfraLinkStateDF: DataFrame = aggregateInfraTraffic15Minutes(infraLinkStateDeltaResult, appConfig.WINDOW_TIME_15M)
    val aggregatedInfraRadiosDF: DataFrame = aggregateInfraRadios15Minutes(infraRadiosDeltaResult, appConfig.WINDOW_TIME_15M)
    val aggregatedInfraInterfacesDF: DataFrame = aggregateInfraInterfaces15Minutes(infraInterfaceDeltaResult, appConfig.WINDOW_TIME_15M)
    val aggregatedInfraSSIDDF: DataFrame = aggregateInfraNetworks15Minutes(infraSSIDsDeltaResult, appConfig.WINDOW_TIME_15M)
    val aggregatedInfraUserDevicesDF: DataFrame = aggregateInfraUserdevices15Minutes(infraUserdeviceDeltaResult, appConfig.WINDOW_TIME_15M)
    val aggregatedInfraConnectionDF: DataFrame = aggregateInfraStatus15Minutes(infraConnectionDeltaResult)
    val aggregationCompletedAt = System.currentTimeMillis()

    // Write data to deltalake tables
    println("Writing result dataframes to deltalake")
    writeBatchToDeltaLake(aggregatedInfraUnitDF, Seq("dt", "hr"), unitStatsDestinationTableName, deltalakeCheckpointPrefix)
    writeBatchToDeltaLake(aggregatedInfraLinkStateDF, Seq("dt", "hr"), linkstateStatsDestinationTableName, deltalakeCheckpointPrefix)
    writeBatchToDeltaLake(aggregatedInfraRadiosDF, Seq("dt", "hr"), radioStatsDestinationTableName, deltalakeCheckpointPrefix)
    writeBatchToDeltaLake(aggregatedInfraInterfacesDF, Seq("dt", "hr"), interfacesStatsDestinationTableName, deltalakeCheckpointPrefix)
    writeBatchToDeltaLake(aggregatedInfraSSIDDF, Seq("dt", "hr"), ssidsStatsDestinationTableName, deltalakeCheckpointPrefix)
    writeBatchToDeltaLake(aggregatedInfraUserDevicesDF, Seq("dt", "hr"), userdeviceStatsDestinationTableName, deltalakeCheckpointPrefix)
    writeBatchToDeltaLake(aggregatedInfraConnectionDF, Seq("dt", "hr"), infraStatusDestinationTableName, deltalakeCheckpointPrefix)
    val deltaWriteCompletedAt = System.currentTimeMillis()

    println("Writing result dataframes to database")
    writeBatchToDatabase(aggregatedInfraUnitDF, "unit_15_m")
    writeBatchToDatabase(aggregatedInfraRadiosDF, "radios_15_m")
    writeBatchToDatabase(aggregatedInfraSSIDDF, "ssid_15_m")
    writeBatchToDatabase(aggregatedInfraInterfacesDF, "interface_15_m")
    writeBatchToDatabase(aggregatedInfraLinkStateDF, "link_state_15_m")
    writeBatchToDatabase(aggregatedInfraUserDevicesDF, "ue_15_m")
    writeBatchToDatabase(aggregatedInfraConnectionDF, "infra_status_15_m")
    val dbWriteCompletedAt = System.currentTimeMillis()

    val infraStateQuery =
      """(
        |with infra_status as (
        | select mac_address as device_serial, status from public."Infrastructure" where is_active = true
        |)
        |
        |select 1 as id, demo.count as demo_infra, pending.count as pending_infra, connected.count as online_infra, disconnected.count as offline_infra from
        | (select count(*) from infra_status where status = 'connected') as connected,
        | (Select count(*) from infra_status where status = 'disconnected') as disconnected,
        | (select count(*) from infra_status where status = 'demo') as demo,
        | (select count(*) from infra_status where status = 'pending') as pending
        |) AS infra_table""".stripMargin

    val infraStateDBSnapshot: DataFrame = readDataFromDatabase(infraStateQuery)

    val shastaUptimeQuery =
      s"""
         |(
         |select 1 as id, device_serial, uptime_delta
         |from infra_stats_history where timestamp >= '${timeBoundaries.lowerBoundString}' and timestamp < '${timeBoundaries.upperBoundString}'
         |) AS uptime_table""".stripMargin

    val shastaUptimeDatabaseSnapshot = readDataFromDatabase(shastaUptimeQuery)
    val shastaUptimeDF = shastaUptimeDatabaseSnapshot
      .withColumn("timestamp", lit(timeBoundaries.upperBoundString))
      .groupBy(
        col("timestamp")
      )
      .agg(
        last(col("id")).alias("id"),
        sum("uptime_delta").alias("total_uptime_30_m"),
        countDistinct(col("device_serial")).alias("total_infra_30_m")
      )
      .select(
        col("id"),
        (col("total_uptime_30_m") / col("total_infra_30_m")).cast(DoubleType).alias("average_uptime"),
        col("timestamp")
      )

    var shastaTrafficDF = getInfraTraffic(aggregatedInfraLinkStateDF, aggregatedInfraInterfacesDF.filter(col("infra_category") === 2)).filter(col("org_id").isNotNull)
    shastaTrafficDF = shastaTrafficDF
      .agg(
        (sum(col("avg_tx_bytes"))*(1000*1000)).alias("traffic_bytes_upload"),
        (sum(col("avg_rx_bytes"))*(1000*1000)).alias("traffic_bytes_download")
      )
      .withColumn(
        "id",
        lit(1)
      )

    val shastaUserdeviceDF = aggregatedInfraUserDevicesDF
      .filter(
        col("org_id").isNotNull
      )
      .agg(
        countDistinct(
          when(col("connection_type") === "wireless", col("mac"))
        ).alias("ue_count")
      )
      .withColumn(
        "id",
        lit(1)
      )

    val shastaStatsDF = infraStateDBSnapshot.as("infraStateDBSnapshot")
      .join(
        shastaTrafficDF.as("shastaTrafficDF"),
        infraStateDBSnapshot("id") === shastaTrafficDF("id"),
        "inner"
      )
      .join(
        shastaUserdeviceDF.as("shastaUserdeviceDF"),
        infraStateDBSnapshot("id") === shastaUserdeviceDF("id"),
        "inner"
      )
      .join(
        shastaUptimeDF.as("shastaUptimeDF"),
        infraStateDBSnapshot("id") === shastaUptimeDF("id"),
        "inner"
      )
      .withColumn(
        "env",
        lit(appConfig.DEPLOYMENT_ENV)
      )
      .withColumn(
        "total_infra",
        col("demo_infra") + col("pending_infra") + col("online_infra") + col("offline_infra")
      )
      .drop(
        col("shastaTrafficDF.id"),
        col("shastaUserdeviceDF.id"),
        col("infraStateDBSnapshot.id"),
        col("shastaUptimeDF.id")
      )

    val openSearchDfToSend = shastaStatsDF
      .withColumn("total", struct(
        col("demo_infra").cast("int").as("demo_infra"),
        col("online_infra").cast("int").as("online_infra"),
        col("offline_infra").cast("int").as("offline_infra"),
        col("pending_infra").cast("int").as("pending_infra"),
        col("total_infra").cast("int").as("total_infra"),
        col("traffic_bytes_upload").cast("double").as("traffic_bytes_upload"),
        col("traffic_bytes_download").cast("double").as("traffic_bytes_download"),
        col("ue_count").cast("int").as("ue_count"),
        col("average_uptime").cast("double").as("average_uptime")
      ))
      .select("total")
      .withColumn(
        "env",
        lit(appConfig.ENV)
      )
      .withColumn(
        "timestamp",
        lit(to_timestamp(current_timestamp(), "yyyy-MM-dd'T'HH:mm:ss.SSSXXX"))
      )
    openSearchDfToSend.show(10, truncate = false)
    openSearchDfToSend.saveToOpenSearch("shasta-combined-events")
    println("Successfully sent payload document to opensearch")
    val finishedAt = System.currentTimeMillis()

    println("Successfully completed 15 minute batch spark job execution")
    println(
      f"Total time taken: ${(finishedAt - jobStartedAt)/1000} sec | " +
        f"Time taken in delta read: ${(deltaReadCompletedAt - jobStartedAt)/1000} sec | " +
        f"Time taken in aggregation: ${(aggregationCompletedAt - deltaReadCompletedAt)/1000} sec | " +
        f"Time taken in delta write: ${(deltaWriteCompletedAt - aggregationCompletedAt)/1000} sec | " +
        f"Time taken in database write: ${(dbWriteCompletedAt - deltaWriteCompletedAt)/1000} sec"
    )
    println("Successfully completed 15 minute batch spark job execution")
  }
}
