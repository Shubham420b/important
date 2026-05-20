//package shasta.telemetry.datapipeline
//package jobs.batch
//
//import java.time.format.DateTimeFormatter
//import java.time.{LocalDateTime, ZoneOffset, ZonedDateTime}
//import java.util.Properties
//import Slf4jLogger.concurrent.{Await, Future}
//import Slf4jLogger.concurrent.duration._
//import Slf4jLogger.concurrent.ExecutionContext.Implicits.global
//import org.apache.spark.sql.types._
//import org.apache.spark.sql.functions.{col, _}
//import org.apache.spark.sql.{DataFrame, SparkSession}
//import org.apache.spark.storage.StorageLevel.MEMORY_AND_DISK_SER
//import configManager.{AppConfig, DatabaseConfig, TimeBoundaries, TableNames}
//import utilsManager.{
//  SparkManager,
//  DatabaseUtils,
//  WriteUtils,
//  ReadUtils,
//  PipelineLogger,
//  LoggingUtils
//}
//import utilsManager.CustomUtils.{
//  deltaTablePath,
//  generateTableName,
//  getDBConnectionProperties,
//  getTablePrefix,
//  writeBatchToDeltaLake,
//  get30MinutesTimeBoundaries
//}
//import sparkJobs.batch.batchTransformations.transformationsBatch30Minute.{
//  getInfraConnectionTime,
//  _
//}
//import utils.logging.PipelineLogger
//
//class Batch30Minute(
//    val appConfig: AppConfig,
//    val jobStartTimestamp: LocalDateTime
//) {
//  var jobStartTime: LocalDateTime = null
//  private val timeBoundaries: TimeBoundaries = get30MinutesTimeBoundaries(
//    jobStartTimestamp
//  )
//  private val deltalakeCheckpointPrefix: String =
//    appConfig.DELTALAKE_CHECKPOINT_PREFIX
//  private val sourceBucketName: String = appConfig.BRONZE_BUCKET
//  private val destinationBucketName: String = appConfig.SILVER_BUCKET
//  private val sourceTimePrefix: String = appConfig.TIME_PREFIX_5M
//  private val destinationTimePrefix: String = appConfig.TIME_PREFIX_30M
//  val tablePrefix: String = getTablePrefix(appConfig.DEPLOYMENT_ENV)
//  private val sparkManagerObject = new SparkManager(appConfig)
//  val sparkClient: SparkSession = sparkManagerObject.getOrCreateSparkSession()
//
//  private val log = PipelineLogger("Batch30Minute")
//
//  private val connectionProperties: Properties = getDBConnectionProperties(
//    DatabaseConfig(
//      appConfig.DATABASE_URL,
//      appConfig.DATABASE_USER,
//      appConfig.DATABASE_PASSWORD
//    )
//  )
//
//  // Use centralized DatabaseUtils methods
//  private def getInfrastructureDatabaseSnapshot: DataFrame = {
//    DatabaseUtils.getEnabledInfraState(
//      sparkClient,
//      connectionProperties,
//      appConfig.DATABASE_URL
//    )
//  }
//
//  private def getDeviceConnectionDatabaseSnapshot(
//      lowerBoundString: String
//  ): DataFrame = {
//    DatabaseUtils.getHistoricalInfraState(
//      sparkClient,
//      connectionProperties,
//      appConfig.DATABASE_URL,
//      lowerBoundString
//    )
//  }
//
//  // Bronze layer (source) tables - 5 minute aggregated data
//  private object BronzeTables {
//    val connectionStats: String =
//      TableNames.DeltaLake5MinInternal.INFRA_CONNECTION_STATS
//    val unitStats: String = TableNames.DeltaLake5MinInternal.INFRA_UNIT_STATS
//    val radioStats: String = TableNames.DeltaLake5MinInternal.INFRA_RADIO_STATS
//    val interfacesStats: String =
//      TableNames.DeltaLake5MinInternal.INFRA_INTERFACES_STATS
//    val ssidsStats: String = TableNames.DeltaLake5MinInternal.INFRA_SSIDS_STATS
//    val linkstateStats: String =
//      TableNames.DeltaLake5MinInternal.INFRA_LINK_STATE_STATS
//    val userdeviceStats: String =
//      TableNames.DeltaLake5MinInternal.INFRA_CLIENT_STATS
//    val neighbourStats: String =
//      TableNames.DeltaLake5MinInternal.INFRA_NEIGHBOUR_STATS
//    val radioSurveyStats: String =
//      TableNames.DeltaLake5MinInternal.INFRA_RADIO_SURVEY_STATS
//    val rebootsStats: String =
//      TableNames.DeltaLake5MinInternal.INFRA_REBOOT_STATS
//    val venueTrafficStats: String =
//      TableNames.DeltaLake5MinInternal.VENUE_TRAFFIC_STATS
//    val orgTrafficStats: String =
//      TableNames.DeltaLake5MinInternal.ORG_TRAFFIC_STATS
//  }
//
//  // Silver layer (destination) tables
//  private object SilverTables {
//    val orgState: String = TableNames.DeltaLake5Min.ORG_STATE
//    val venueState: String = TableNames.DeltaLake5Min.VENUE_STATE
//    val infraState: String = TableNames.DeltaLake5Min.INFRA_STATE
//    val orgStats: String = TableNames.DeltaLake5Min.ORG_STATS
//    val venueStats: String = TableNames.DeltaLake5Min.VENUE_STATS
//    val infraStats: String = TableNames.DeltaLake5Min.INFRA_STATS
//    val infraRadioStats: String = TableNames.DeltaLake5Min.INFRA_RADIO_STATS
//    val infraBssidStats: String = TableNames.DeltaLake5Min.INFRA_BSSID_STATS
//    val networkStats: String = TableNames.DeltaLake5Min.NETWORK_STATS
//    val networkStatsByBand: String =
//      TableNames.DeltaLake5Min.NETWORK_STATS_BY_BAND
//    val networkStatsByInfraBand: String =
//      TableNames.DeltaLake5Min.NETWORK_STATS_BY_INFRA_BAND
//    val networkStatsByVenue: String =
//      TableNames.DeltaLake5Min.NETWORK_STATS_BY_VENUE
//    val clientState: String = TableNames.DeltaLake5Min.CLIENT_STATE
//    val clientStats: String = TableNames.DeltaLake5Min.CLIENT_STATS
//    val infraNeighbourStats: String =
//      TableNames.DeltaLake5Min.INFRA_NEIGHBOUR_STATS
//  }
//
//  private def getDataFromDeltaLake(
//      tableName: String,
//      condition: Option[String]
//  ): DataFrame = {
//    condition match {
//      case Some(cond) =>
//        sparkClient.read.format("delta").load(tableName).where(cond)
//      case None => sparkClient.read.format("delta").load(tableName)
//    }
//  }
//
//  // Bronze Delta Table Configuration
//  private val bronzeDeltaTableConfig =
//    utilsManager.CustomUtils.DeltaTableConfig(
//      bucketName = sourceBucketName,
//      timePrefix = sourceTimePrefix,
//      tablePrefix = getTablePrefix(appConfig.DEPLOYMENT_ENV)
//    )
//
//  val sourceDeltaTableConfig = bronzeDeltaTableConfig
//
//  // Silver Delta Table Configuration
//  private val destinationDeltaTableConfig =
//    utilsManager.CustomUtils.DeltaTableConfig(
//      bucketName = destinationBucketName,
//      timePrefix = destinationTimePrefix,
//      tablePrefix = getTablePrefix(appConfig.DEPLOYMENT_ENV)
//    )
//
//  // Source paths (Bronze layer - S3) - 5-minute aggregated data
//  private val connectionStatsSourcePath: String = deltaTablePath(
//    sourceDeltaTableConfig,
//    BronzeTables.connectionStats
//  )
//  // Alias for legacy code compatibility
//  private val infraConnectionSourcePath: String = connectionStatsSourcePath
//
//  private val unitStatsSourcePath: String = deltaTablePath(
//    sourceDeltaTableConfig,
//    BronzeTables.unitStats
//  )
//  private val radioStatsSourcePath: String = deltaTablePath(
//    sourceDeltaTableConfig,
//    BronzeTables.radioStats
//  )
//  private val interfacesStatsSourcePath: String = deltaTablePath(
//    sourceDeltaTableConfig,
//    BronzeTables.interfacesStats
//  )
//  private val ssidsStatsSourcePath: String = deltaTablePath(
//    sourceDeltaTableConfig,
//    BronzeTables.ssidsStats
//  )
//  private val linkstateStatsSourcePath: String = deltaTablePath(
//    sourceDeltaTableConfig,
//    BronzeTables.linkstateStats
//  )
//  private val userdeviceStatsSourcePath: String = deltaTablePath(
//    sourceDeltaTableConfig,
//    BronzeTables.userdeviceStats
//  )
//  private val neighbourStatsSourcePath: String = deltaTablePath(
//    sourceDeltaTableConfig,
//    BronzeTables.neighbourStats
//  )
//  private val radioSurveyStatsSourcePath: String = deltaTablePath(
//    sourceDeltaTableConfig,
//    BronzeTables.radioSurveyStats
//  )
//  private val rebootsSourcePath: String = deltaTablePath(
//    sourceDeltaTableConfig,
//    BronzeTables.rebootsStats
//  )
//  private val venueTrafficSourcePath: String = deltaTablePath(
//    sourceDeltaTableConfig,
//    BronzeTables.venueTrafficStats
//  )
//  private val orgTrafficSourcePath: String = deltaTablePath(
//    sourceDeltaTableConfig,
//    BronzeTables.orgTrafficStats
//  )
//
//  // Destination paths (Silver layer - S3)
//  private val orgStateDestPath: String = deltaTablePath(
//    destinationDeltaTableConfig,
//    SilverTables.orgState
//  )
//  private val venueStateDestPath: String = deltaTablePath(
//    destinationDeltaTableConfig,
//    SilverTables.venueState
//  )
//  private val infraStateDestPath: String = deltaTablePath(
//    destinationDeltaTableConfig,
//    SilverTables.infraState
//  )
//  private val orgStatsDestPath: String = deltaTablePath(
//    destinationDeltaTableConfig,
//    SilverTables.orgStats
//  )
//  private val venueStatsDestPath: String = deltaTablePath(
//    destinationDeltaTableConfig,
//    SilverTables.venueStats
//  )
//  private val infraStatsDestPath: String = deltaTablePath(
//    destinationDeltaTableConfig,
//    SilverTables.infraStats
//  )
//  private val infraRadioStatsDestPath: String = deltaTablePath(
//    destinationDeltaTableConfig,
//    SilverTables.infraRadioStats
//  )
//  private val infraBssidStatsDestPath: String = deltaTablePath(
//    destinationDeltaTableConfig,
//    SilverTables.infraBssidStats
//  )
//  private val networkStatsDestPath: String = deltaTablePath(
//    destinationDeltaTableConfig,
//    SilverTables.networkStats
//  )
//  private val networkStatsByBandDestPath: String = deltaTablePath(
//    destinationDeltaTableConfig,
//    SilverTables.networkStatsByBand
//  )
//  private val networkStatsByInfraBandDestPath: String = deltaTablePath(
//    destinationDeltaTableConfig,
//    SilverTables.networkStatsByInfraBand
//  )
//  private val networkStatsByVenueDestPath: String = deltaTablePath(
//    destinationDeltaTableConfig,
//    SilverTables.networkStatsByVenue
//  )
//  private val clientStateDestPath: String = deltaTablePath(
//    destinationDeltaTableConfig,
//    SilverTables.clientState
//  )
//  private val clientStatsDestPath: String = deltaTablePath(
//    destinationDeltaTableConfig,
//    SilverTables.clientStats
//  )
//  private val infraNeighbourStatsDestPath: String = deltaTablePath(
//    destinationDeltaTableConfig,
//    SilverTables.infraNeighbourStats
//  )
//
//  // Use centralized DatabaseUtils methods
//  private def writeBatchToDatabase(
//      dfToWrite: DataFrame,
//      tableName: String
//  ): Unit = {
//    DatabaseUtils.writeBatchToDatabase(
//      dfToWrite,
//      tableName,
//      connectionProperties,
//      appConfig.DATABASE_URL
//    )
//  }
//
//  private def readBatchFromDatabase(query: String): DataFrame = {
//    DatabaseUtils.readBatchFromDatabase(
//      sparkClient,
//      query,
//      connectionProperties,
//      appConfig.DATABASE_URL
//    )
//  }
//
//  def startExecution(): Unit = {
//    val jobStartedAt = System.currentTimeMillis()
//    val timeBoundaries: TimeBoundaries = get30MinutesTimeBoundaries(
//      jobStartTimestamp
//    )
//
//    log.logInfo(
//      "Batch30Minute execution started: startTime={}, timeWindow={}, date={}, hour={}",
//      jobStartTimestamp.toString,
//      s"${timeBoundaries.lowerBoundString} to ${timeBoundaries.upperBoundString}",
//      timeBoundaries.dateToCheck,
//      timeBoundaries.hourToCheck
//    )
//
//    val sourceDeltalakeCondition =
//      s"""
//        |dt = '${timeBoundaries.dateToCheck}' and
//        |hr = '${timeBoundaries.hourToCheck}' and
//        |ts >= '${timeBoundaries.lowerBoundString}' and
//        |ts < '${timeBoundaries.upperBoundString}'
//        |""".stripMargin
//
//    log.logInfo("Loading infrastructure state from database: Phase=DB Read")
//    val dbReadStart = System.currentTimeMillis()
//    var infraStateDatabseTempDF = getInfrastructureDatabaseSnapshot
//      .where(col("created_at").isNotNull)
//
//    var deviceConnectionStatusDF = getDeviceConnectionDatabaseSnapshot(
//      timeBoundaries.lowerBoundString
//    )
//
//    val infraStateDatabaseDF = infraStateDatabseTempDF
//      .drop("mac_address", "org_id", "venue_id", "created_at")
//
//    log.logInfo(
//      "Database reads completed: durationSec={}",
//      (System.currentTimeMillis() - dbReadStart) / 1000
//    )
//
//    // OPTIMIZATION: Parallel Delta Lake reads with thread pool
//    LoggingUtils.separator()
//
//    log.logInfo(
//      "Starting PARALLEL Delta Lake reads from Bronze layer: Phase=Delta Reads"
//    )
//    LoggingUtils.separator()
//
//    val deltaReadStart = System.currentTimeMillis()
//
//    // Custom thread pool for I/O bound operations (more threads for parallel S3 reads)
//    implicit val ec = Slf4jLogger.concurrent.ExecutionContext.fromExecutor(
//      java.util.concurrent.Executors.newFixedThreadPool(12)
//    )
//
//    // Define all Delta Lake reads as futures for parallel execution
//    val futures = Map(
//      "unitStats" -> Future {
//        val df = ReadUtils.readFromDeltaLakeWithRepartition(
//          sparkClient,
//          unitStatsSourcePath,
//          sourceDeltalakeCondition,
//          "InfraUnit30m"
//        )
//        df.as("infraUnitDeltaResult")
//          .join(
//            infraStateDatabaseDF.as("infraStateDatabaseDF"),
//            df("infra_id") === infraStateDatabaseDF("infra_id"),
//            "inner"
//          )
//          .drop(col("infraStateDatabaseDF.infra_id"))
//          .persist(MEMORY_AND_DISK_SER)
//      },
//      "linkstateStats" -> Future {
//        val df = ReadUtils.readFromDeltaLakeWithRepartition(
//          sparkClient,
//          linkstateStatsSourcePath,
//          sourceDeltalakeCondition,
//          "InfraLinkState30m"
//        )
//        df.as("infraLinkStateDeltaResult")
//          .join(
//            infraStateDatabaseDF.as("infraStateDatabaseDF"),
//            df("infra_id") === infraStateDatabaseDF("infra_id"),
//            "inner"
//          )
//          .drop(col("infraStateDatabaseDF.infra_id"))
//          .persist(MEMORY_AND_DISK_SER)
//      },
//      "radioStats" -> Future {
//        val df = ReadUtils.readFromDeltaLakeWithRepartition(
//          sparkClient,
//          radioStatsSourcePath,
//          sourceDeltalakeCondition,
//          "InfraRadios30m"
//        )
//        df.as("infraRadiosDeltaResult")
//          .join(
//            infraStateDatabaseDF.as("infraStateDatabaseDF"),
//            df("infra_id") === infraStateDatabaseDF("infra_id"),
//            "inner"
//          )
//          .drop(col("infraStateDatabaseDF.infra_id"))
//          .persist(MEMORY_AND_DISK_SER)
//      },
//      "interfacesStats" -> Future {
//        val df = ReadUtils.readFromDeltaLakeWithRepartition(
//          sparkClient,
//          interfacesStatsSourcePath,
//          sourceDeltalakeCondition,
//          "InfraInterfaces30m"
//        )
//        df.as("infraInterfaceDeltaResult")
//          .join(
//            infraStateDatabaseDF.as("infraStateDatabaseDF"),
//            df("infra_id") === infraStateDatabaseDF("infra_id"),
//            "inner"
//          )
//          .drop(col("infraStateDatabaseDF.infra_id"))
//          .persist(MEMORY_AND_DISK_SER)
//      },
//      "ssidsStats" -> Future {
//        val df = ReadUtils.readFromDeltaLakeWithRepartition(
//          sparkClient,
//          ssidsStatsSourcePath,
//          sourceDeltalakeCondition,
//          "InfraSSIDs30m"
//        )
//        df.as("infraSSIDsDeltaResult")
//          .join(
//            infraStateDatabaseDF.as("infraStateDatabaseDF"),
//            df("infra_id") === infraStateDatabaseDF("infra_id"),
//            "inner"
//          )
//          .drop(col("infraStateDatabaseDF.infra_id"))
//          .persist(MEMORY_AND_DISK_SER)
//      },
//      "clientStats" -> Future {
//        val df = ReadUtils.readFromDeltaLakeWithRepartition(
//          sparkClient,
//          userdeviceStatsSourcePath,
//          sourceDeltalakeCondition,
//          "InfraUserdevice30m"
//        )
//        df.as("infraUserdeviceDeltaResult")
//          .join(
//            infraStateDatabaseDF.as("infraStateDatabaseDF"),
//            df("infra_id") === infraStateDatabaseDF("infra_id"),
//            "inner"
//          )
//          .drop(col("infraStateDatabaseDF.infra_id"))
//          .persist(MEMORY_AND_DISK_SER)
//      },
//      "radioSurveyStats" -> Future {
//        val df = ReadUtils.readFromDeltaLakeWithRepartition(
//          sparkClient,
//          radioSurveyStatsSourcePath,
//          sourceDeltalakeCondition,
//          "InfraRadioSurvey30m"
//        )
//        df.as("infraRadioSurveyDeltaResult")
//          .join(
//            infraStateDatabaseDF.as("infraStateDatabaseDF"),
//            df("infra_id") === infraStateDatabaseDF("infra_id"),
//            "inner"
//          )
//          .drop(col("infraStateDatabaseDF.infra_id"))
//          .persist(MEMORY_AND_DISK_SER)
//      },
//      "connectionStats" -> Future {
//        val df = ReadUtils.readFromDeltaLakeWithRepartition(
//          sparkClient,
//          infraConnectionSourcePath,
//          sourceDeltalakeCondition,
//          "InfraConnection30m"
//        )
//        df.persist(MEMORY_AND_DISK_SER)
//      },
//      "rebootsStats" -> Future {
//        ReadUtils
//          .readFromDeltaLakeWithRepartition(
//            sparkClient,
//            rebootsSourcePath,
//            sourceDeltalakeCondition,
//            "InfraReboots30m"
//          )
//          .persist(MEMORY_AND_DISK_SER)
//      },
//      "venueTrafficStats" -> Future {
//        ReadUtils
//          .readFromDeltaLakeWithRepartition(
//            sparkClient,
//            venueTrafficSourcePath,
//            sourceDeltalakeCondition,
//            "VenueTraffic30m"
//          )
//          .persist(MEMORY_AND_DISK_SER)
//      },
//      "orgTrafficStats" -> Future {
//        ReadUtils
//          .readFromDeltaLakeWithRepartition(
//            sparkClient,
//            orgTrafficSourcePath,
//            sourceDeltalakeCondition,
//            "OrgTraffic30m"
//          )
//          .persist(MEMORY_AND_DISK_SER)
//      }
//    )
//
//    // Parallel await with timeout protection
//    log.logInfo("Fetching tables in parallel: tables={}", futures.size.toString)
//    var infraUnitDeltaResult = Await.result(futures("unitStats"), 10.minutes)
//    var infraLinkStateDeltaResult =
//      Await.result(futures("linkstateStats"), 10.minutes)
//    var infraRadiosDeltaResult = Await.result(futures("radioStats"), 10.minutes)
//    var infraInterfaceDeltaResult =
//      Await.result(futures("interfacesStats"), 10.minutes)
//    var infraSSIDsDeltaResult = Await.result(futures("ssidsStats"), 10.minutes)
//    var infraUserdeviceDeltaResult =
//      Await.result(futures("clientStats"), 10.minutes)
//    var infraRadioSurveyDeltaResult =
//      Await.result(futures("radioSurveyStats"), 10.minutes)
//    var infraConnectionDeltaResult =
//      Await.result(futures("connectionStats"), 10.minutes)
//    val rebootsDeltaResult = Await.result(futures("rebootsStats"), 10.minutes)
//    val venueTrafficDeltaResult =
//      Await.result(futures("venueTrafficStats"), 10.minutes)
//    val orgTrafficDeltaResult =
//      Await.result(futures("orgTrafficStats"), 10.minutes)
//
//    // Process disconnected infrastructure (devices not in connection stats)
//    var disconnectedInfraDf = infraStateDatabseTempDF
//      .as("infraStateDatabaseDF")
//      .join(
//        infraConnectionDeltaResult.as("infraConnectionDeltaResult"),
//        infraStateDatabseTempDF("infra_id") === infraConnectionDeltaResult(
//          "infra_id"
//        ),
//        "left_anti"
//      )
//      .withColumnRenamed(
//        "mac_address",
//        "device_serial"
//      )
//
//    infraStateDatabseTempDF =
//      infraStateDatabseTempDF.drop("mac_address", "org_id", "venue_id")
//
//    // Unpersist old connection result before reassignment to prevent memory leak
//    val oldInfraConnectionDeltaResult = infraConnectionDeltaResult
//    infraConnectionDeltaResult = infraConnectionDeltaResult
//      .as("infraConnectionDeltaResult")
//      .join(
//        infraStateDatabseTempDF.as("infraStateDatabseTempDF"),
//        infraConnectionDeltaResult("infra_id") === infraStateDatabseTempDF(
//          "infra_id"
//        ),
//        "inner"
//      )
//      .drop(col("infraStateDatabseTempDF.infra_id"))
//      .persist(MEMORY_AND_DISK_SER)
//    oldInfraConnectionDeltaResult.unpersist()
//
//    val deltaReadCompletedAt = System.currentTimeMillis()
//    val deltaReadTime = (deltaReadCompletedAt - deltaReadStart) / 1000.0
//
//    log.logInfo(
//      "Parallel Delta Lake reads completed: durationSec={}, throughputTablesPerSec={}",
//      f"$deltaReadTime%.2f",
//      f"${(futures.size.toDouble / deltaReadTime)}%.2f"
//    )
//    LoggingUtils.separator()
//
//    // OPTIMIZATION: Parallel aggregations using AggregationEngine
//    LoggingUtils.separator()
//    log.logInfo(
//      "Starting 30-minute aggregations in PARALLEL: Phase=Aggregations"
//    )
//    LoggingUtils.separator()
//
//    val aggregationStart = System.currentTimeMillis()
//
//    // Make SparkSession available implicitly
//    implicit val spark: SparkSession = sparkClient
//
//    // Define all aggregations as parallel operations
//    val aggregations = Map(
//      "infraUnit" -> (() => {
//        val startTime = System.currentTimeMillis()
//        val result = aggregateInfraStatistics30Minutes(
//          infraUnitDeltaResult,
//          appConfig.WINDOW_TIME_30M
//        )
//          .persist(MEMORY_AND_DISK_SER)
//        val metrics = AggregationEngine.AggregationMetrics(
//          "InfraUnit30m",
//          System.currentTimeMillis() - startTime,
//          result.rdd.getNumPartitions
//        )
//        (result, metrics)
//      }),
//      "infraLinkState" -> (() => {
//        val startTime = System.currentTimeMillis()
//        val result = aggregateInfraTraffic30Minutes(
//          infraLinkStateDeltaResult,
//          appConfig.WINDOW_TIME_30M
//        )
//          .persist(MEMORY_AND_DISK_SER)
//        val metrics = AggregationEngine.AggregationMetrics(
//          "InfraLinkState30m",
//          System.currentTimeMillis() - startTime,
//          result.rdd.getNumPartitions
//        )
//        (result, metrics)
//      }),
//      "infraRadios" -> (() => {
//        val startTime = System.currentTimeMillis()
//        val result = aggregateInfraRadios30Minutes(
//          infraRadiosDeltaResult,
//          appConfig.WINDOW_TIME_30M
//        )
//          .persist(MEMORY_AND_DISK_SER)
//        val metrics = AggregationEngine.AggregationMetrics(
//          "InfraRadios30m",
//          System.currentTimeMillis() - startTime,
//          result.rdd.getNumPartitions
//        )
//        (result, metrics)
//      }),
//      "infraInterfaces" -> (() => {
//        val startTime = System.currentTimeMillis()
//        val result = aggregateInfraInterfaces30Minutes(
//          infraInterfaceDeltaResult,
//          appConfig.WINDOW_TIME_30M
//        )
//          .persist(MEMORY_AND_DISK_SER)
//        val metrics = AggregationEngine.AggregationMetrics(
//          "InfraInterfaces30m",
//          System.currentTimeMillis() - startTime,
//          result.rdd.getNumPartitions
//        )
//        (result, metrics)
//      }),
//      "infraNetworks" -> (() => {
//        val startTime = System.currentTimeMillis()
//        val result = aggregateInfraNetworks30Minutes(
//          infraSSIDsDeltaResult,
//          appConfig.WINDOW_TIME_30M
//        )
//          .persist(MEMORY_AND_DISK_SER)
//        val metrics = AggregationEngine.AggregationMetrics(
//          "InfraNetworks30m",
//          System.currentTimeMillis() - startTime,
//          result.rdd.getNumPartitions
//        )
//        (result, metrics)
//      }),
//      "infraUserdevices" -> (() => {
//        val startTime = System.currentTimeMillis()
//        val result = aggregateInfraUserdevices30Minutes(
//          infraUserdeviceDeltaResult,
//          appConfig.WINDOW_TIME_30M
//        )
//          .persist(MEMORY_AND_DISK_SER)
//        val metrics = AggregationEngine.AggregationMetrics(
//          "InfraUserdevices30m",
//          System.currentTimeMillis() - startTime,
//          result.rdd.getNumPartitions
//        )
//        (result, metrics)
//      }),
//      "infraRadioSurvey" -> (() => {
//        val startTime = System.currentTimeMillis()
//        val result = aggregateInfraRadioSurvey30Minutes(
//          infraRadioSurveyDeltaResult,
//          appConfig.WINDOW_TIME_30M
//        )
//          .persist(MEMORY_AND_DISK_SER)
//        val metrics = AggregationEngine.AggregationMetrics(
//          "InfraRadioSurvey30m",
//          System.currentTimeMillis() - startTime,
//          result.rdd.getNumPartitions
//        )
//        (result, metrics)
//      }),
//      "infraReboots" -> (() => {
//        val startTime = System.currentTimeMillis()
//        val result = aggregateInfraReboots30Minutes(
//          rebootsDeltaResult,
//          appConfig.WINDOW_TIME_30M
//        )
//          .persist(MEMORY_AND_DISK_SER)
//        val metrics = AggregationEngine.AggregationMetrics(
//          "InfraReboots30m",
//          System.currentTimeMillis() - startTime,
//          result.rdd.getNumPartitions
//        )
//        (result, metrics)
//      }),
//      "venueTraffic" -> (() => {
//        val startTime = System.currentTimeMillis()
//        val result = aggregateVenueTraffic30Minutes(
//          venueTrafficDeltaResult,
//          appConfig.WINDOW_TIME_30M
//        )
//          .persist(MEMORY_AND_DISK_SER)
//        val metrics = AggregationEngine.AggregationMetrics(
//          "VenueTraffic30m",
//          System.currentTimeMillis() - startTime,
//          result.rdd.getNumPartitions
//        )
//        (result, metrics)
//      }),
//      "orgTraffic" -> (() => {
//        val startTime = System.currentTimeMillis()
//        val result = aggregateOrgTraffic30Minutes(
//          orgTrafficDeltaResult,
//          appConfig.WINDOW_TIME_30M
//        )
//          .persist(MEMORY_AND_DISK_SER)
//        val metrics = AggregationEngine.AggregationMetrics(
//          "OrgTraffic30m",
//          System.currentTimeMillis() - startTime,
//          result.rdd.getNumPartitions
//        )
//        (result, metrics)
//      }),
//      "infraStatus" -> (() => {
//        val startTime = System.currentTimeMillis()
//        val result = aggregateInfraStatus30Minutes(infraConnectionDeltaResult)
//          .persist(MEMORY_AND_DISK_SER)
//        val metrics = AggregationEngine.AggregationMetrics(
//          "InfraStatus30m",
//          System.currentTimeMillis() - startTime,
//          result.rdd.getNumPartitions
//        )
//        (result, metrics)
//      })
//    )
//
//    // Execute all aggregations in parallel
//    log.logInfo(
//      "Executing aggregations in parallel: totalAggregations={}",
//      aggregations.size.toString
//    )
//    val aggregationResults =
//      AggregationEngine.executeAggregationsInParallel(aggregations)
//
//    // Extract aggregation results
//    val aggregatedInfraUnitDF = aggregationResults
//      .get("infraUnit")
//      .map(_._1)
//      .getOrElse(sparkClient.emptyDataFrame)
//    val aggregatedInfraLinkStateDF = aggregationResults
//      .get("infraLinkState")
//      .map(_._1)
//      .getOrElse(sparkClient.emptyDataFrame)
//    val aggregatedInfraRadiosDF = aggregationResults
//      .get("infraRadios")
//      .map(_._1)
//      .getOrElse(sparkClient.emptyDataFrame)
//    val aggregatedInfraInterfacesDF = aggregationResults
//      .get("infraInterfaces")
//      .map(_._1)
//      .getOrElse(sparkClient.emptyDataFrame)
//    val aggregatedInfraNetworksDF = aggregationResults
//      .get("infraNetworks")
//      .map(_._1)
//      .getOrElse(sparkClient.emptyDataFrame)
//    val aggregatedInfraUserdevicesDF = aggregationResults
//      .get("infraUserdevices")
//      .map(_._1)
//      .getOrElse(sparkClient.emptyDataFrame)
//    val aggregatedInfraRadioSurveyDF = aggregationResults
//      .get("infraRadioSurvey")
//      .map(_._1)
//      .getOrElse(sparkClient.emptyDataFrame)
//    val aggregatedInfraRebootsDF = aggregationResults
//      .get("infraReboots")
//      .map(_._1)
//      .getOrElse(sparkClient.emptyDataFrame)
//    val aggregatedVenueTrafficDF = aggregationResults
//      .get("venueTraffic")
//      .map(_._1)
//      .getOrElse(sparkClient.emptyDataFrame)
//    val aggregatedOrgTrafficDF = aggregationResults
//      .get("orgTraffic")
//      .map(_._1)
//      .getOrElse(sparkClient.emptyDataFrame)
//    var aggregatedInfraStatusDF = aggregationResults
//      .get("infraStatus")
//      .map(_._1)
//      .getOrElse(sparkClient.emptyDataFrame)
//
//    // Post-aggregation transformations
//    // Unpersist old status result before reassignment to prevent memory leak
//    val oldAggregatedInfraStatusDF = aggregatedInfraStatusDF
//    aggregatedInfraStatusDF = aggregatedInfraStatusDF
//      .join(
//        deviceConnectionStatusDF,
//        deviceConnectionStatusDF("device_serial") === aggregatedInfraStatusDF(
//          "device_serial"
//        ),
//        "left"
//      )
//      .select(
//        aggregatedInfraStatusDF("*"),
//        deviceConnectionStatusDF("device_connection_status")
//      )
//      .persist(MEMORY_AND_DISK_SER)
//    oldAggregatedInfraStatusDF.unpersist()
//
//    val calculateInfraConnectionTime = getInfraConnectionTime(
//      aggregatedInfraStatusDF,
//      timeBoundaries,
//      disconnectedInfraDf
//    )
//      .withColumn(
//        "bucket_30_m",
//        lit(timeBoundaries.lowerBoundString).cast(TimestampType)
//      )
//
//    infraConnectionDeltaResult = infraConnectionDeltaResult.drop("created_at")
//    aggregatedInfraStatusDF = aggregatedInfraStatusDF.drop("created_at")
//
//    val aggregationCompletedAt = System.currentTimeMillis()
//    val pureAggregationTime =
//      (aggregationCompletedAt - aggregationStart) / 1000.0
//
//    LoggingUtils.separator()
//    log.logInfo(
//      "Aggregations completed: phase=Aggregations, durationSec={}, totalAggregations={}, avgSecPerAggregation={}",
//      f"$pureAggregationTime%.2f",
//      f"${aggregations.size.toString}",
//      f"${pureAggregationTime / aggregations.size}%.2f"
//    )
//    LoggingUtils.separator()
//
//    val infraCurrentStatusQuery = {
//      """(
//       |SELECT
//       |    venue_table.venue_id,
//       |    venue_table.org_id,
//       |    COUNT(CASE WHEN infra_table.status = 'connected' AND infra_table.is_active = TRUE THEN 1 END) AS online_infra_count,
//       |    COUNT(CASE WHEN infra_table.status = 'disconnected' AND infra_table.is_active = TRUE THEN 1 END) AS offline_infra_count,
//       |    COUNT(CASE WHEN infra_table.status = 'pending' AND infra_table.is_active = TRUE THEN 1 END) AS pending_infra_count,
//       |    COUNT(CASE WHEN infra_table.status = 'demo' AND infra_table.is_active = TRUE THEN 1 END) AS demo_infra_count
//       |FROM
//       |    public."Venue" venue_table
//       |LEFT JOIN
//       |    public."Infrastructure" infra_table ON venue_table.venue_id = infra_table.venue_id AND venue_table.org_id = infra_table.org_id
//       |WHERE
//       |    venue_table.is_active = TRUE
//       |GROUP BY
//       |    venue_table.venue_id,
//       |    venue_table.org_id
//       |) AS infra_trend_table""".stripMargin
//    }
//
//    val infraStatusDBSnapshot: DataFrame = readBatchFromDatabase(
//      infraCurrentStatusQuery
//    )
//
//    val mqttQuery =
//      s"""
//       |(select timestamp, mqtt_id, org_id, success, failure
//       | from mqtt_count_5_m_org where timestamp >= '${timeBoundaries.lowerBoundString}' and timestamp < '${timeBoundaries.upperBoundString}'
//       | ) AS mqtt_table""".stripMargin
//
//    // Use safe read method to handle missing table gracefully
//    val mqttCountDatabaseSnapshotOpt = DatabaseUtils.readBatchFromDatabaseSafe(
//      sparkClient,
//      mqttQuery,
//      "mqtt_count_5_m_org",
//      connectionProperties,
//      appConfig.DATABASE_URL
//    )
//
//    val mqttCountDatabaseDF = mqttCountDatabaseSnapshotOpt match {
//      case Some(mqttCountDatabaseSnapshot) =>
//        log.logInfo("MQTT count data found - proceeding with aggregation")
//        mqttCountDatabaseSnapshot
//          .withColumn("timestamp", lit(timeBoundaries.lowerBoundString))
//          .groupBy(
//            col("timestamp").cast(TimestampType).alias("timestamp"),
//            col("org_id"),
//            col("mqtt_id")
//          )
//          .agg(
//            sum("success").alias("success"),
//            sum("failure").alias("failure")
//          )
//          .withColumn(
//            "ingestion_ts",
//            lit(
//              LocalDateTime
//                .now(ZoneOffset.UTC)
//                .format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"))
//            ).cast(TimestampType)
//          )
//
//      case None =>
//        log.logWarn(
//          "MQTT count aggregation skipped - no data available for the specified time window"
//        )
//        // Return empty DataFrame with correct schema
//        import sparkClient.implicits._
//        Seq
//          .empty[
//            (java.sql.Timestamp, Long, String, Long, Long, java.sql.Timestamp)
//          ]
//          .toDF(
//            "timestamp",
//            "org_id",
//            "mqtt_id",
//            "success",
//            "failure",
//            "ingestion_ts"
//          )
//    }
//
//    val alertsQuery =
//      """(
//       |select org_id, venue_id, alert_id
//       |from alerts where alert_status = 'open' and alert_type = 'alarm'
//       |) AS alerts_table""".stripMargin
//    val alertsDatabaseSnapshot = readBatchFromDatabase(alertsQuery)
//    val alertsDF = alertsDatabaseSnapshot
//      .withColumn("ts", lit(timeBoundaries.lowerBoundString))
//      .select(
//        "*"
//      )
//
//    val venueUptimeQuery =
//      s"""
//        |(
//        |select timestamp, venue_id, device_serial, uptime_delta, uptime
//        |from infra_stats_history where timestamp >= '${timeBoundaries.lowerBoundString}' and timestamp < '${timeBoundaries.upperBoundString}'
//        |) AS uptime_table""".stripMargin
//    val venueUptimeDatabaseSnapshot = readBatchFromDatabase(venueUptimeQuery)
//    val venueUptimeDF = venueUptimeDatabaseSnapshot
//      .withColumn("timestamp", lit(timeBoundaries.lowerBoundString))
//      .groupBy(
//        col("timestamp"),
//        col("venue_id")
//      )
//      .agg(
//        sum("uptime_delta").alias("total_uptime_30_m"),
//        countDistinct(col("device_serial")).alias("total_infra_30_m"),
//        count(
//          when(col("uptime_delta") === col("uptime"), true)
//        ).alias("total_reboot")
//      )
//
//    val webhooksEventQuery =
//      s"""
//        |(
//        |select org_id,
//        |count(case when status_code >= 200 and status_code <300 then status_code end) as success,
//        |count(case when status_code >= 400 and status_code < 500 then status_code end) as series400,
//        |count(case when status_code >= 500 and status_code < 600 then status_code end) as series500,
//        |count(case when status_code = 999 then status_code end) as rate_limit
//        |from webhook_events where timestamp >= '${timeBoundaries.lowerBoundString}' and timestamp < '${timeBoundaries.upperBoundString}'
//        |group by org_id
//        |) as webhooks_table""".stripMargin
//
//    val webhooksEventDatabaseSnapshot = readBatchFromDatabase(
//      webhooksEventQuery
//    )
//    val webhooksEventDatabaseDF = webhooksEventDatabaseSnapshot
//      .withColumn(
//        "timestamp",
//        lit(timeBoundaries.lowerBoundString).cast(TimestampType)
//      )
//
//    val infraUserdeviceDF = getInfraUserdevice(aggregatedInfraUserdevicesDF)
//    val infraTrafficDF = getInfraTraffic(
//      aggregatedInfraLinkStateDF,
//      aggregatedInfraInterfacesDF.filter(col("infra_category") === 2)
//    )
//    val infraStatusDF = getInfraStatus(aggregatedInfraStatusDF)
//    val infraNetworksDF = getInfraNetworks(aggregatedInfraNetworksDF)
//    val infraRadiosDF = getInfraRadios(aggregatedInfraRadiosDF)
//    val infraInterfacesDF = getInfraInterfaces(aggregatedInfraInterfacesDF)
//    val infraRadioSurveyDF = getInfraRadioSurvey(aggregatedInfraRadioSurveyDF)
//
//    val venueTrafficDF = getVenueTraffic(infraTrafficDF)
//    val venueUserdeviceDF = getVenueUserdevice(aggregatedInfraUserdevicesDF)
//    val venueInfraRebootDF = getVenueInfraReboot(aggregatedInfraRebootsDF)
//    val venueInfrastructureDF = getVenueInfrastructure(aggregatedInfraStatusDF)
//    val venueAlarmsDF = getVenueAlarms(alertsDF)
//
//    val orgUserdeviceDF = getOrgUserdevice(aggregatedInfraUserdevicesDF)
//    val orgTrafficDF = getOrgTraffic(infraTrafficDF)
////    val orgInfrastructureDF = getOrgInfrastructure(aggregatedInfraStatusDF)
//    val orgInfrastructureDF = if (appConfig.CGW_MODE != "true") {
//      getOrgInfrastructure(aggregatedInfraStatusDF)
//    } else {
//      val infraConnectionQuery =
//        s"""
//          |(
//          |WITH ranked AS (
//          |  SELECT
//          |    org_id,
//          |    device_serial,
//          |    device_status,
//          |    ROW_NUMBER() OVER (PARTITION BY device_serial ORDER BY timestamp DESC) AS rn
//          |  FROM infra_connection_history
//          |)
//          |SELECT
//          |  org_id,
//          |  COUNT(*) AS num_access_points_online,
//          |  0 AS num_switches_online,
//          |  ARRAY_AGG(device_serial ORDER BY device_serial) AS infra_list
//          |FROM ranked
//          |WHERE rn = 1
//          |  AND device_status = 'connected'
//          |GROUP BY org_id
//          |ORDER BY org_id
//          |) as infra_connection_table
//          |""".stripMargin
//
//      val infraConnectionDatabaseSnapshot = readBatchFromDatabase(
//        infraConnectionQuery
//      )
//      infraConnectionDatabaseSnapshot
//        .withColumn(
//          "ts",
//          lit(timeBoundaries.lowerBoundString).cast(TimestampType)
//        )
//    }
//    val orgAlarmsDF = getOrgAlarms(alertsDF)
//
//    val userdeviceTrafficDF = getUserdeviceTraffic(aggregatedInfraUserdevicesDF)
//    val ssidTrafficDF = getNetworkTraffic(infraSSIDsDeltaResult)
//
//    // Infrastructure database write
//    val infraLoadDatabaseDF = aggregatedInfraUnitDF
//      .select(
//        col("org_id"),
//        col("venue_id"),
//        col("infra_id"),
//        col("device_serial"),
//        col("ts").alias("bucket_30_m"),
//        when(col("infra_category") === 2, col("load_1m") * 100)
//          .otherwise(col("cpu_load"))
//          .alias("avg_load")
//          .cast(DoubleType),
//        when(col("infra_category") === 2, col("min_load_1m") * 100)
//          .otherwise(col("min_load"))
//          .alias("min_load")
//          .cast(DoubleType),
//        when(col("infra_category") === 2, col("max_load_1m") * 100)
//          .otherwise(col("max_load"))
//          .alias("max_load")
//          .cast(DoubleType)
//      )
//      .withColumn(
//        "ingestion_ts",
//        lit(
//          LocalDateTime
//            .now(ZoneOffset.UTC)
//            .format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"))
//        ).cast(TimestampType)
//      )
//    val infraMemoryDatabaseDF = aggregatedInfraUnitDF
//      .select(
//        col("org_id"),
//        col("venue_id"),
//        col("infra_id"),
//        col("device_serial"),
//        col("ts").alias("bucket_30_m"),
//        round(
//          (col("total_memory") - col("free_memory")) * 100 / col("total_memory")
//            .cast(DoubleType),
//          4
//        ).alias("avg_used_memory")
//      )
//      .withColumn(
//        "ingestion_ts",
//        lit(
//          LocalDateTime
//            .now(ZoneOffset.UTC)
//            .format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"))
//        ).cast(TimestampType)
//      )
//    val infraTemperatureDatabaseDF = aggregatedInfraUnitDF
//      .select(
//        col("org_id"),
//        col("venue_id"),
//        col("infra_id"),
//        col("device_serial"),
//        col("ts").alias("bucket_30_m"),
//        col("min_temperature").alias("min_temperature").cast(DoubleType),
//        col("temperature").alias("avg_temperature").cast(DoubleType),
//        col("max_temperature").alias("max_temperature").cast(DoubleType)
//      )
//      .withColumn(
//        "ingestion_ts",
//        lit(
//          LocalDateTime
//            .now(ZoneOffset.UTC)
//            .format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"))
//        ).cast(TimestampType)
//      )
//    val infraUserdeviceDatabaseDF = infraUserdeviceDF
//      .select(
//        col("ts").alias("bucket_30_m"),
//        col("org_id"),
//        col("venue_id"),
//        col("infra_id"),
//        col("infra_category"),
//        col("device_serial"),
//        when(col("infra_category") === 1, col("num_wireless_connected_clients"))
//          .when(col("infra_category") === 2, col("num_wired_connected_clients"))
//          .otherwise(lit(0))
//          .alias("user_count"),
//        when(col("infra_category") === 1, col("wireless_client_list"))
//          .when(col("infra_category") === 2, col("wired_client_list"))
//          .alias("user_count")
//          .alias("mac_list")
//      )
//      .withColumn(
//        "ingestion_ts",
//        lit(
//          LocalDateTime
//            .now(ZoneOffset.UTC)
//            .format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"))
//        ).cast(TimestampType)
//      )
//      .drop(col("infra_category"))
//    val infraTrafficDatabaseDF = infraTrafficDF
//      .select(
//        col("ts").alias("bucket_30_m"),
//        col("org_id"),
//        col("venue_id"),
//        col("infra_id"),
//        col("device_serial"),
//        col("avg_tx_bytes"),
//        col("avg_rx_bytes"),
//        col("traffic_type"),
//        col("min_rx_bytes"),
//        col("max_rx_bytes"),
//        col("min_tx_bytes"),
//        col("max_tx_bytes")
//      )
//      .withColumn(
//        "ingestion_ts",
//        lit(
//          LocalDateTime
//            .now(ZoneOffset.UTC)
//            .format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"))
//        ).cast(TimestampType)
//      )
//    val infraRadioSurveyDatabaseDF = infraRadioSurveyDF
//      .select(
//        col("ts").alias("bucket_30_m"),
//        col("org_id"),
//        col("venue_id"),
//        col("infra_id"),
//        col("device_serial").alias("mac_address"),
//        col("band"),
//        col("busy_ms"),
//        col("active_ms"),
//        col("busy_rx_ms"),
//        col("busy_tx_ms"),
//        col("channels")
//      )
//      .withColumn(
//        "ingestion_ts",
//        lit(
//          LocalDateTime
//            .now(ZoneOffset.UTC)
//            .format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"))
//        ).cast(TimestampType)
//      )
//
//    // Venue database write
//    val venueTrafficDatabaseDF = venueTrafficDF
//      .select(
//        col("ts").alias("bucket_30_m"),
//        col("venue_id"),
//        col("avg_tx_bytes"),
//        col("avg_rx_bytes"),
//        col("traffic_type"),
//        col("min_rx_bytes"),
//        col("max_rx_bytes"),
//        col("min_tx_bytes"),
//        col("max_tx_bytes")
//      )
//      .withColumn(
//        "ingestion_ts",
//        lit(
//          LocalDateTime
//            .now(ZoneOffset.UTC)
//            .format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"))
//        ).cast(TimestampType)
//      )
//    val newVenueTrafficDatabaseDF = aggregatedVenueTrafficDF
//      .select(
//        col("ts").alias("bucket_30_m"),
//        col("venue_id"),
//        col("min_rx_bytes"),
//        col("avg_rx_bytes"),
//        col("max_rx_bytes"),
//        col("min_tx_bytes"),
//        col("avg_tx_bytes"),
//        col("max_tx_bytes")
//      )
//      .withColumn(
//        "ingestion_ts",
//        lit(
//          LocalDateTime
//            .now(ZoneOffset.UTC)
//            .format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"))
//        ).cast(TimestampType)
//      )
//    val newOrgTrafficDatabaseDF = aggregatedOrgTrafficDF
//      .select(
//        col("ts").alias("bucket_30_m"),
//        col("org_id"),
//        col("min_rx_bytes"),
//        col("avg_rx_bytes"),
//        col("max_rx_bytes"),
//        col("min_tx_bytes"),
//        col("avg_tx_bytes"),
//        col("max_tx_bytes")
//      )
//      .withColumn(
//        "ingestion_ts",
//        lit(
//          LocalDateTime
//            .now(ZoneOffset.UTC)
//            .format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"))
//        ).cast(TimestampType)
//      )
//    val venueUserdeviceDatabaseDF = venueUserdeviceDF
//      .select(
//        col("ts").alias("bucket_30_m"),
//        col("venue_id"),
//        col("num_wireless_connected_clients").alias("user_count"),
//        col("wireless_client_list").alias("mac_list")
//      )
//      .withColumn(
//        "ingestion_ts",
//        lit(
//          LocalDateTime
//            .now(ZoneOffset.UTC)
//            .format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"))
//        ).cast(TimestampType)
//      )
//    val venueUptimeDatabaseDF = venueUptimeDF
//      .select(
//        col("timestamp").cast(TimestampType).alias("bucket_30_m"),
//        col("venue_id"),
//        col("total_uptime_30_m"),
//        col("total_infra_30_m"),
//        (col("total_uptime_30_m") / col("total_infra_30_m"))
//          .cast(DoubleType)
//          .alias("avg_uptime"),
//        col("total_reboot").alias("total_reboot")
//      )
//      .withColumn(
//        "ingestion_ts",
//        lit(
//          LocalDateTime
//            .now(ZoneOffset.UTC)
//            .format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"))
//        ).cast(TimestampType)
//      )
//    val venueRebootsDatabaseDF = venueInfraRebootDF
//      .select(
//        col("ts").alias("bucket_30_m"),
//        col("venue_id"),
//        col("total_reboots"),
//        col("factory_reboots"),
//        col("admin_reboots"),
//        col("upgrade_reboots"),
//        col("transfer_reboots"),
//        col("certupdate_reboots"),
//        col("fixedconfig_reboots"),
//        col("bdfupdated_reboots"),
//        col("shasta_wd_reboots"),
//        col("upgradefailed_reboots"),
//        col("crashlog_reboots"),
//        col("coldboot_reboots")
//      )
//      .withColumn(
//        "ingestion_ts",
//        lit(
//          LocalDateTime
//            .now(ZoneOffset.UTC)
//            .format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"))
//        ).cast(TimestampType)
//      )
//
//    // Organization database write
//    val orgUserdeviceDatabaseDF = orgUserdeviceDF
//      .select(
//        col("ts").alias("bucket_30_m"),
//        col("org_id"),
//        col("num_wireless_connected_clients").alias("user_count"),
//        col("wireless_client_list").alias("mac_list")
//      )
//      .withColumn(
//        "ingestion_ts",
//        lit(
//          LocalDateTime
//            .now(ZoneOffset.UTC)
//            .format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"))
//        ).cast(TimestampType)
//      )
//
//    val orgTrafficDatabaseDF = orgTrafficDF
//      .select(
//        col("ts").alias("bucket_30_m"),
//        col("org_id"),
//        col("avg_tx_bytes"),
//        col("avg_rx_bytes"),
//        col("traffic_type"),
//        col("min_rx_bytes"),
//        col("max_rx_bytes"),
//        col("min_tx_bytes"),
//        col("max_tx_bytes")
//      )
//      .withColumn(
//        "ingestion_ts",
//        lit(
//          LocalDateTime
//            .now(ZoneOffset.UTC)
//            .format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"))
//        ).cast(TimestampType)
//      )
//    val orgInfrastructureDatabaseDF = orgInfrastructureDF
//      .select(
//        col("ts").alias("bucket_30_m"),
//        col("org_id"),
//        (col("num_access_points_online") + col("num_switches_online"))
//          .alias("infra_count"),
//        col("infra_list")
//      )
//      .withColumn(
//        "ingestion_ts",
//        lit(
//          LocalDateTime
//            .now(ZoneOffset.UTC)
//            .format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"))
//        ).cast(TimestampType)
//      )
//    val orgInfraTrendDatabaseDF = infraStatusDBSnapshot
//      .withColumn(
//        "bucket_30_m",
//        lit(timeBoundaries.lowerBoundString).cast(TimestampType)
//      )
//      .select(
//        col("bucket_30_m"),
//        col("org_id"),
//        col("venue_id"),
//        col("online_infra_count"),
//        col("offline_infra_count"),
//        col("pending_infra_count"),
//        col("demo_infra_count")
//      )
//    val orgAlertsDatabaseDF = orgAlarmsDF
//      .select(
//        col("ts").cast(TimestampType).alias("bucket_30_m"),
//        col("org_id"),
//        col("venue_id")
//      )
//      .withColumn(
//        "ingestion_ts",
//        lit(
//          LocalDateTime
//            .now(ZoneOffset.UTC)
//            .format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"))
//        ).cast(TimestampType)
//      )
//
//    // Userdevice database write
//    val ueTrafficDatabaseDF = userdeviceTrafficDF
//      .select(
//        col("ts").alias("bucket_30_m"),
//        col("org_id"),
//        col("mac"),
//        col("network_id"),
//        col("ssid"),
//        col("rssi_avg"),
//        col("tx_phyrate_avg"),
//        col("rx_phyrate_avg"),
//        col("avg_delta_tx"),
//        col("avg_delta_rx"),
//        col("min_rx_bytes"),
//        col("max_rx_bytes"),
//        col("min_tx_bytes"),
//        col("max_tx_bytes"),
//        col("min_rssi"),
//        col("max_rssi"),
//        col("min_tx_phyrate"),
//        col("max_tx_phyrate"),
//        col("min_rx_phyrate"),
//        col("max_rx_phyrate")
//      )
//      .withColumn(
//        "ingestion_ts",
//        lit(
//          LocalDateTime
//            .now(ZoneOffset.UTC)
//            .format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"))
//        ).cast(TimestampType)
//      )
//
//    // Network database write
//    val networkTrafficDatabaseDF = ssidTrafficDF
//      .select(
//        col("ts").alias("bucket_30_m"),
//        col("org_id"),
//        col("venue_id"),
//        col("network_id"),
//        col("ssid"),
//        col("avg_delta_tx").alias("avg_tx_bytes"),
//        col("avg_delta_rx").alias("avg_rx_bytes"),
//        col("min_rx_bytes"),
//        col("max_rx_bytes"),
//        col("min_tx_bytes"),
//        col("max_tx_bytes")
//      )
//      .withColumn(
//        "ingestion_ts",
//        lit(
//          LocalDateTime
//            .now(ZoneOffset.UTC)
//            .format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"))
//        ).cast(TimestampType)
//      )
//    val deltaWriteCompletedAt = System.currentTimeMillis()
//
//    // OPTIMIZATION: Parallel database writes using WriteUtils.executeParallel
//    LoggingUtils.separator()
//    log.logInfo("Starting parallel database writes to PostgreSQL")
//    LoggingUtils.separator()
//    val dbWriteStart = System.currentTimeMillis()
//
//    // Define all database write operations
//    val writeOperations = List(
//      () =>
//        WriteUtils.writeToDatabase(infraLoadDatabaseDF, "load_avg_30_m_infra"),
//      () =>
//        WriteUtils
//          .writeToDatabase(infraMemoryDatabaseDF, "memory_avg_30_m_infra"),
//      () =>
//        WriteUtils.writeToDatabase(
//          infraTemperatureDatabaseDF,
//          "temperature_avg_30_m_infra"
//        ),
//      () =>
//        WriteUtils.writeToDatabase(
//          infraUserdeviceDatabaseDF,
//          "userdevice_count_30_m_infra"
//        ),
//      () =>
//        WriteUtils
//          .writeToDatabase(infraTrafficDatabaseDF, "traffic_avg_30_m_infra"),
//      () =>
//        WriteUtils.writeToDatabase(
//          venueUserdeviceDatabaseDF,
//          "userdevice_count_30_m_venue"
//        ),
//      () =>
//        WriteUtils
//          .writeToDatabase(venueTrafficDatabaseDF, "traffic_avg_30_m_venue"),
//      () =>
//        WriteUtils
//          .writeToDatabase(venueUptimeDatabaseDF, "uptime_avg_30_m_venue"),
//      () =>
//        WriteUtils.writeToDatabase(
//          orgUserdeviceDatabaseDF,
//          "userdevice_count_30_m_org"
//        ),
//      () =>
//        WriteUtils
//          .writeToDatabase(orgTrafficDatabaseDF, "traffic_avg_30_m_org"),
//      () =>
//        WriteUtils
//          .writeToDatabase(orgInfrastructureDatabaseDF, "infra_count_30_m_org"),
//      () =>
//        WriteUtils.writeToDatabase(ueTrafficDatabaseDF, "traffic_avg_30_m_ue"),
//      () =>
//        WriteUtils.writeToDatabase(
//          networkTrafficDatabaseDF,
//          "traffic_avg_30_m_network"
//        ),
//      () =>
//        WriteUtils
//          .writeToDatabase(webhooksEventDatabaseDF, "webhooks_count_30_m_org"),
//      () =>
//        WriteUtils.writeToDatabase(mqttCountDatabaseDF, "mqtt_count_30_m_org"),
//      () =>
//        WriteUtils
//          .writeToDatabase(orgInfraTrendDatabaseDF, "infra_trend_30_m_org"),
//      () =>
//        WriteUtils
//          .writeToDatabase(infraRadioSurveyDatabaseDF, "radio_survey_30_m"),
//      () =>
//        WriteUtils.writeToDatabase(
//          calculateInfraConnectionTime,
//          "infra_connection_time_30_m"
//        ),
//      () =>
//        WriteUtils
//          .writeToDatabase(orgAlertsDatabaseDF, "alerts_count_30_m_org"),
//      () =>
//        WriteUtils
//          .writeToDatabase(venueRebootsDatabaseDF, "reboots_30_m_venue"),
//      () =>
//        WriteUtils
//          .writeToDatabase(newVenueTrafficDatabaseDF, "new_traffic_30_m_venue"),
//      () =>
//        WriteUtils.writeToDatabase(
//          newOrgTrafficDatabaseDF,
//          "new_traffic_30_m_org"
//        )
//    )
//
//    // Execute all database writes in parallel
//    log.logInfo(
//      "Executing database writes in parallel: totalWrites={}",
//      writeOperations.size.toString
//    )
//    val writeSummary = WriteUtils.executeParallel(writeOperations)
//
//    val dbWriteCompletedAt = System.currentTimeMillis()
//    val dbWriteTime = (dbWriteCompletedAt - dbWriteStart) / 1000.0
//
//    log.logInfo(
//      "Database writes completed: phase=DBWrites, durationSec={}, dbType=PostgreSQL, totalTables={}, successfulWrites={}",
//      f"$dbWriteTime%.2f",
//      f"${writeOperations.size.toString}",
//      f"${writeSummary.successfulOperations}/${writeOperations.size}"
//    )
//    LoggingUtils.separator()
//
//    // Print detailed write summary
//    writeSummary.printSummary()
//
//    val venueSnapshot =
//      s"""
//        |(
//        |select org_id, venue_id, name, time_zone from "Venue" where is_active = true
//        |) as venue_table""".stripMargin
//
//    val venueDatabaseSnapshot = readBatchFromDatabase(venueSnapshot)
//
//    val currentUtcTime =
//      ZonedDateTime.now(ZoneOffset.UTC).toLocalDateTime.toString
//
//    val currentUtcDF = venueDatabaseSnapshot
//      .withColumn(
//        "current_utc_time",
//        lit(currentUtcTime).cast("timestamp")
//      )
//
//    val venueWithLocalTimeDF = currentUtcDF
//      .withColumn(
//        "venue_local_time",
//        from_utc_timestamp(col("current_utc_time"), col("time_zone"))
//      )
//
//    val filteredVenuesDF = venueWithLocalTimeDF
//      .filter(
//        date_format(col("venue_local_time"), "HH:mm:ss")
//          .between("00:00:00", "00:30:00")
//      )
//      .withColumn(
//        "start_of_day",
//        date_trunc(
//          "minute",
//          (unix_timestamp(col("current_utc_time")) - (minute(
//            col("current_utc_time")
//          ) % 30) * 60).cast("timestamp")
//        )
//      )
//      .withColumn(
//        "start_of_prev_day",
//        col("start_of_day") - expr("INTERVAL 1 DAY")
//      )
//
//    val venueIds = filteredVenuesDF
//      .select(col("venue_id"))
//      .collect()
//      .map(_.getAs[Integer]("venue_id"))
//
//    val venueIdsString =
//      if (venueIds.nonEmpty) venueIds.mkString("(", ",", ")") else "(NULL)"
//
//    val infraConnectionTimeQuery =
//      s"""
//        |(
//        |select * from infra_connection_time_30_m where venue_id in $venueIdsString
//        |) as infra_connection_time_table""".stripMargin
//
//    var infraConnectionTimeSnapshot = readBatchFromDatabase(
//      infraConnectionTimeQuery
//    )
//
//    infraConnectionTimeSnapshot = infraConnectionTimeSnapshot
//      .join(
//        filteredVenuesDF.select(
//          "venue_id",
//          "start_of_day",
//          "start_of_prev_day",
//          "venue_local_time"
//        ),
//        Seq("venue_id"),
//        "left"
//      )
//      .filter(
//        col("bucket_30_m") >= col("start_of_prev_day") && col(
//          "bucket_30_m"
//        ) < col("start_of_day")
//      )
//
//    val venueAggregatedConnectedTime = infraConnectionTimeSnapshot
//      .groupBy("org_id", "venue_id")
//      .agg(
//        (sum("connected_time") / countDistinct("device_serial"))
//          .cast("int")
//          .alias("connected_time"),
//        (sum("total_time") / countDistinct("device_serial"))
//          .cast("int")
//          .alias("total_time"),
//        last("venue_local_time").alias("bucket_30_m")
//      )
//      .withColumn(
//        "bucket_1_day",
//        date_sub(to_date(col("bucket_30_m")), 1)
//      )
//      .drop("bucket_30_m")
//
//    val infraAggregatedConnectedTime = infraConnectionTimeSnapshot
//      .groupBy("org_id", "venue_id", "device_serial")
//      .agg(
//        sum("connected_time").alias("connected_time"),
//        sum("total_time").alias("total_time"),
//        last("venue_local_time").alias("bucket_30_m")
//      )
//      .withColumn(
//        "bucket_1_day",
//        date_sub(to_date(col("bucket_30_m")), 1)
//      )
//      .drop("bucket_30_m")
//
//    // OPTIMIZATION: Parallel writes for connection time aggregations
//    log.logInfo("Starting parallel writes for connection time aggregations")
//    val connectionTimeWriteStart = System.currentTimeMillis()
//
//    val connectionTimeWriteOperations = List(
//      () =>
//        WriteUtils.writeToDatabase(
//          venueAggregatedConnectedTime,
//          "venue_connection_time_1_day"
//        ),
//      () =>
//        WriteUtils.writeToDatabase(
//          infraAggregatedConnectedTime,
//          "infra_connection_time_1_day"
//        )
//    )
//
//    val connectionTimeWriteSummary =
//      WriteUtils.executeParallel(connectionTimeWriteOperations)
//    val connectionTimeWriteTime =
//      (System.currentTimeMillis() - connectionTimeWriteStart) / 1000.0
//    log.logInfo(
//      "Connection time writes completed: durationSec={}",
//      f"$connectionTimeWriteTime%.2f"
//    )
//    connectionTimeWriteSummary.printSummary()
//
//    // MEMORY CLEANUP: Unpersist all cached DataFrames to free memory
//    log.logDebug("Starting memory cleanup of cached DataFrames: phase=Cleanup")
//    val cleanupStart = System.currentTimeMillis()
//
//    // Unpersist Delta Lake read results (from parallel reads)
//    infraUnitDeltaResult.unpersist()
//    infraLinkStateDeltaResult.unpersist()
//    infraRadiosDeltaResult.unpersist()
//    infraInterfaceDeltaResult.unpersist()
//    infraSSIDsDeltaResult.unpersist()
//    infraUserdeviceDeltaResult.unpersist()
//    infraRadioSurveyDeltaResult.unpersist()
//    infraConnectionDeltaResult.unpersist()
//    rebootsDeltaResult.unpersist()
//    venueTrafficDeltaResult.unpersist()
//    orgTrafficDeltaResult.unpersist()
//
//    // Unpersist aggregation results (from parallel aggregations)
//    aggregatedInfraUnitDF.unpersist()
//    aggregatedInfraLinkStateDF.unpersist()
//    aggregatedInfraRadiosDF.unpersist()
//    aggregatedInfraInterfacesDF.unpersist()
//    aggregatedInfraNetworksDF.unpersist()
//    aggregatedInfraUserdevicesDF.unpersist()
//    aggregatedInfraRadioSurveyDF.unpersist()
//    aggregatedInfraRebootsDF.unpersist()
//    aggregatedVenueTrafficDF.unpersist()
//    aggregatedOrgTrafficDF.unpersist()
//    aggregatedInfraStatusDF.unpersist()
//
//    val cleanupTime = (System.currentTimeMillis() - cleanupStart) / 1000.0
//    log.logDebug(
//      "Memory cleanup completed: phase=Cleanup, durationSec={}",
//      f"$cleanupTime%.2f"
//    )
//
//    val finishedAt = System.currentTimeMillis()
//
//    // Calculate comprehensive timing metrics
//    val totalExecutionTime = (finishedAt - jobStartedAt) / 1000.0
//    val dbInitTime = (dbReadStart - jobStartedAt) / 1000.0
//    val dbReadTimeSeconds = (deltaReadStart - dbReadStart) / 1000.0
//    val deltaReadTimeSeconds = (deltaReadCompletedAt - deltaReadStart) / 1000.0
//    val aggTime = pureAggregationTime
//    val transformTime =
//      (deltaWriteCompletedAt - aggregationCompletedAt) / 1000.0
//    val dbWriteTimeTotal =
//      (dbWriteCompletedAt - deltaWriteCompletedAt) / 1000.0 + connectionTimeWriteTime
//
//    LoggingUtils.separator()
//    // logger.info("Batch30Minute job complete", Map(
//    //   "status" -> "SUCCESS",
//    //   "totalTimeSec" -> f"$totalExecutionTime%.2f",
//    //   "dbMetadataReadSec" -> f"$dbReadTimeSeconds%.2f",
//    //   "dbMetadataReadPct" -> f"${dbReadTimeSeconds/totalExecutionTime*100}%.1f%%",
//    //   "bronzeDeltaReadSec" -> f"$deltaReadTimeSeconds%.2f",
//    //   "bronzeDeltaReadPct" -> f"${deltaReadTimeSeconds/totalExecutionTime*100}%.1f%%",
//    //   "bronzeDeltaTables" -> "11 5-min tables",
//    //   "aggregationSec" -> f"$aggTime%.2f",
//    //   "aggregationPct" -> f"${aggTime/totalExecutionTime*100}%.1f%%",
//    //   "aggregationCount" -> "11 30-min aggregations",
//    //   "transformationSec" -> f"$transformTime%.2f",
//    //   "transformationPct" -> f"${transformTime/totalExecutionTime*100}%.1f%%",
//    //   "dbWriteSec" -> f"$dbWriteTimeTotal%.2f",
//    //   "dbWritePct" -> f"${dbWriteTimeTotal/totalExecutionTime*100}%.1f%%",
//    //   "dbWriteTables" -> s"${writeOperations.size + connectionTimeWriteOperations.size} tables",
//    //   "readThroughput" -> f"${11.0 / deltaReadTimeSeconds}%.2f tables/sec",
//    //   "writeSuccessRate" -> f"${(writeSummary.successfulOperations + connectionTimeWriteSummary.successfulOperations).toDouble / (writeOperations.size + connectionTimeWriteOperations.size) * 100}%.1f%%",
//    //   "writeSuccessCount" -> s"${writeSummary.successfulOperations + connectionTimeWriteSummary.successfulOperations}/${writeOperations.size + connectionTimeWriteOperations.size}",
//    //   "avgAggregationSec" -> f"${aggTime / aggregations.size}%.3f",
//    //   "timeWindow" -> s"${timeBoundaries.lowerBoundString} to ${timeBoundaries.upperBoundString}",
//    //   "date" -> timeBoundaries.dateToCheck,
//    //   "hour" -> timeBoundaries.hourToCheck.toString
//    // ))
//    log.logInfo(
//      "Batch30Minute job finished successfully: status=SUCCESS, totalTimeSec={}, dbMetadataReadSec={}, dbMetadataReadPct={}, bronzeDeltaReadSec={}, bronzeDeltaReadPct={}, bronzeDeltaTables={}, aggregationSec={}, aggregationPct={}, aggregationCount={}, transformationSec={}, transformationPct={}, dbWriteSec={}, dbWritePct={}, dbWriteTables={}, readThroughput={}, writeSuccessRate={}, writeSuccessCount={}, avgAggregationSec={}, timeWindow={}, date={}, hour={}",
//      f"$totalExecutionTime%.2f",
//      f"$dbReadTimeSeconds%.2f",
//      f"${dbReadTimeSeconds / totalExecutionTime * 100}%.1f%%",
//      f"$deltaReadTimeSeconds%.2f",
//      f"${deltaReadTimeSeconds / totalExecutionTime * 100}%.1f%%",
//      "11 5-min tables",
//      f"$aggTime%.2f",
//      f"${aggTime / totalExecutionTime * 100}%.1f%%",
//      "11 30-min aggregations",
//      f"$transformTime%.2f",
//      f"${transformTime / totalExecutionTime * 100}%.1f%%",
//      f"$dbWriteTimeTotal%.2f",
//      f"${dbWriteTimeTotal / totalExecutionTime * 100}%.1f%%",
//      s"${writeOperations.size + connectionTimeWriteOperations.size} tables",
//      f"${11.0 / deltaReadTimeSeconds}%.2f",
//      f"${(writeSummary.successfulOperations + connectionTimeWriteSummary.successfulOperations).toDouble / (writeOperations.size + connectionTimeWriteOperations.size) * 100}%.1f%%",
//      s"${writeSummary.successfulOperations + connectionTimeWriteSummary.successfulOperations}/${writeOperations.size + connectionTimeWriteOperations.size}",
//      f"${aggTime / aggregations.size}%.3f",
//      s"${timeBoundaries.lowerBoundString} to ${timeBoundaries.upperBoundString}",
//      timeBoundaries.dateToCheck,
//      timeBoundaries.hourToCheck.toString
//    )
//    LoggingUtils.separator()
//  }
//}
