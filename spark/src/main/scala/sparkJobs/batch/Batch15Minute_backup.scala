//package shasta.telemetry.datapipeline;
//package sparkJobs.batch;
//
//import configManager.AppConfig
//import org.apache.spark.sql.DataFrame
//import shasta.telemetry.datapipeline.sparkJobs.batch.batchTransformations.{aggregateInfraInterfaces15Minutes, aggregateInfraNetworks15Minutes, aggregateInfraRadios15Minutes, aggregateInfraStatistics15Minutes, aggregateInfraStatus15Minutes, aggregateInfraTraffic15Minutes, aggregateInfraUserdevices15Minutes}
//import shasta.telemetry.datapipeline.utilsManager.CustomUtils.{generateTableName, getTablePrefix}
//import shasta.telemetry.datapipeline.utilsManager.SparkManager
//
//import java.time.format.DateTimeFormatter
//import java.time.{LocalDateTime, ZoneOffset}
//import java.util.Properties;
//
//object Batch15Minute_backup extends AppConfig {
//  private final val WINDOW_TIME: String = WINDOW_TIME_15M
//  private final val deltalakeCheckpointPrefix: String = DELTALAKE_CHECKPOINT_PREFIX
//  val TABLE_PREFIX: String = getTablePrefix
//
//  private val infraStatusSourceTableName: String = generateTableName(BRONZE_BUCKET, TIME_PREFIX_5M, TABLE_PREFIX, "infra_connection_stats")
//  private val unitStatsSourceTableName: String = generateTableName(BRONZE_BUCKET, TIME_PREFIX_5M, TABLE_PREFIX, "infra_unit_stats")
//  private val radioStatsSourceTableName: String = generateTableName(BRONZE_BUCKET, TIME_PREFIX_5M, TABLE_PREFIX, "infra_radio_stats")
//  private val interfacesStatsSourceTableName: String = generateTableName(BRONZE_BUCKET, TIME_PREFIX_5M, TABLE_PREFIX, "infra_interfaces_stats")
//  private val ssidsStatsSourceTableName: String = generateTableName(BRONZE_BUCKET, TIME_PREFIX_5M, TABLE_PREFIX, "infra_ssids_stats")
//  private val linkstateStatsSourceTableName: String = generateTableName(BRONZE_BUCKET, TIME_PREFIX_5M, TABLE_PREFIX, "infra_link_state_stats")
//  private val userdeviceStatsSourceTableName: String = generateTableName(BRONZE_BUCKET, TIME_PREFIX_5M, TABLE_PREFIX, "infra_userdevice_stats")
//
//  private val infraStatusDestinationTableName: String = generateTableName(SILVER_BUCKET, TIME_PREFIX_15M, TABLE_PREFIX, "infra_connection_stats")
//  private val unitStatsDestinationTableName: String = generateTableName(SILVER_BUCKET, TIME_PREFIX_15M, TABLE_PREFIX, "infra_unit_stats")
//  private val radioStatsDestinationTableName: String = generateTableName(SILVER_BUCKET, TIME_PREFIX_15M, TABLE_PREFIX, "infra_radio_stats")
//  private val interfacesStatsDestinationTableName: String = generateTableName(SILVER_BUCKET, TIME_PREFIX_15M, TABLE_PREFIX, "infra_interfaces_stats")
//  private val ssidsStatsDestinationTableName: String = generateTableName(SILVER_BUCKET, TIME_PREFIX_15M, TABLE_PREFIX, "infra_ssids_stats")
//  private val linkstateStatsDestinationTableName: String = generateTableName(SILVER_BUCKET, TIME_PREFIX_15M, TABLE_PREFIX, "infra_link_state_stats")
//  private val userdeviceStatsDestinationTableName: String = generateTableName(SILVER_BUCKET, TIME_PREFIX_15M, TABLE_PREFIX, "infra_userdevice_stats")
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
//    val timestampFormatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")
//    val _date = currentTimestamp.format(dateFormatter)
//    val _minute = currentTimestamp.getMinute
//    val upperBound = currentTimestamp.withMinute(0).withSecond(0).withNano(0).plusMinutes(
//      if (_minute >= 0 && _minute < 15) 0
//      else if (_minute >= 15 && _minute < 30) 15
//      else if (_minute >= 30 && _minute < 45) 30
//      else 45
//    )
//
//    val lowerBound = upperBound.minusMinutes(15)
//    val upperBoundString = upperBound.format(timestampFormatter)
//    val lowerBoundString = lowerBound.format(timestampFormatter)
//    val lowerBoundHour = lowerBound.getHour
//    println("current timestamp ", currentTimestamp)
//    println("date", _date)
//    println("typeof date ", _date.getClass)
//    println("upper bound", upperBound, "   ", lowerBound)
//    println("type ", upperBound.getClass, "  ", upperBoundString.getClass)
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
//    val infraRadiosDeltaResult = sparkClient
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
//    val SSIDDeltaResult = sparkClient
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
//    val aggregatedInfraUnitDF = aggregateInfraStatistics15Minutes(unitDeltaResult)
//    val aggregatedInfraLinkStateDF = aggregateInfraTraffic15Minutes(linkStateDeltaResult)
//    val aggregatedInfraRadiosDF = aggregateInfraRadios15Minutes(infraRadiosDeltaResult)
//    val aggregatedInfraInterfacesDF = aggregateInfraInterfaces15Minutes(interfaceDeltaResult)
//    val aggregatedInfraSSIDDF = aggregateInfraNetworks15Minutes(SSIDDeltaResult)
//    val aggregatedInfraUserDevicesDF = aggregateInfraUserdevices15Minutes(userdeviceDeltaResult)
//    val aggregatedInfraConnectionDF = aggregateInfraStatus15Minutes(infraConnectionDeltaResult)
//
//    aggregatedInfraUnitDF.show(100, truncate = false)
//    aggregatedInfraLinkStateDF.show(100, truncate = false)
//    aggregatedInfraRadiosDF.show(100, truncate = false)
//    aggregatedInfraInterfacesDF.show(100, truncate = false)
//    aggregatedInfraSSIDDF.show(100, truncate = false)
//    aggregatedInfraUserDevicesDF.show(100, truncate = false)
//    aggregatedInfraConnectionDF.show(100, truncate = false)
//
//    aggregatedInfraUnitDF.printSchema()
//    aggregatedInfraLinkStateDF.printSchema()
//    aggregatedInfraRadiosDF.printSchema()
//    aggregatedInfraInterfacesDF.printSchema()
//    aggregatedInfraSSIDDF.printSchema()
//    aggregatedInfraUserDevicesDF.printSchema()
//    aggregatedInfraConnectionDF.printSchema()
//
//    writeBatchToDeltaLake(aggregatedInfraUnitDF, unitStatsDestinationTableName)
//    writeBatchToDeltaLake(aggregatedInfraLinkStateDF, linkstateStatsDestinationTableName)
//    writeBatchToDeltaLake(aggregatedInfraRadiosDF, radioStatsDestinationTableName)
//    writeBatchToDeltaLake(aggregatedInfraInterfacesDF, interfacesStatsDestinationTableName)
//    writeBatchToDeltaLake(aggregatedInfraSSIDDF, ssidsStatsDestinationTableName)
//    writeBatchToDeltaLake(aggregatedInfraUserDevicesDF, userdeviceStatsDestinationTableName)
//    writeBatchToDeltaLake(aggregatedInfraConnectionDF, infraStatusDestinationTableName)
//  }
//}