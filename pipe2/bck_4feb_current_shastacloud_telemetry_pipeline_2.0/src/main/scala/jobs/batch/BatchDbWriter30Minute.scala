package shasta.telemetry.datapipeline
package jobs.batch

import java.time.format.DateTimeFormatter
import java.time.{LocalDateTime, ZoneOffset, ZonedDateTime}
import scala.concurrent.{Await, Future}
import org.apache.spark.sql.types._
import org.apache.spark.sql.functions.{col, _}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.storage.StorageLevel.MEMORY_AND_DISK_SER

import utils.logging.{LogSep, PipelineLogger}

import org.slf4j.Logger
import core.services.ParallelExecutor
import core.services.aggregations.{AggregationEngine, BatchAggregations}
import di.Container
import infrastructure.config.EnvConfig
import infrastructure.repositories.database.{AlertRepository, ClientRepository, DatabaseClient, InfrastructureRepository, OrganizationRepository, VenueRepository}
import infrastructure.repositories.delta.{DeltaClient, DeltaLocation, DeltaPathRegistry}
import infrastructure.repositories.delta.DeltaTableCatalog.{DeltaLake5Min, DeltaLake5MinInternal, deltaPath, deltaPrefix}
import utils.common.TimeBucket
import utils.logging.PipelineLoggerExtensions.{LoggerOps, RichLogger}
import utils.logging.Slf4jLogger._

import scala.concurrent.duration.DurationInt
import scala.concurrent.{Await, ExecutionContextExecutor, Future}
import core.services.aggregations.TransformationsBatch30Minute

class BatchDbWriter30Minute(container: Container) {
  val log: Logger = container.log.forName("[DbWriter30Min]")
  // val log: Logger = container.log.forName("DBWriter-30Min")

  val jobSubmittedAt: LocalDateTime = container.jobSubmittedAt
  val envConfig: EnvConfig = container.envConfig
  val spark: SparkSession = container.spark
  val dbClient: DatabaseClient = container.dbClient
  val deltaClient: DeltaClient = container.deltaClient
  val deltaCheckpointPrefix: String = envConfig.DELTALAKE_CHECKPOINT_PREFIX
  val agg = TransformationsBatch30Minute(container)
  val aggEngine = AggregationEngine(container.config)
  val parallelExec = ParallelExecutor(container.config)

  private val sourceBucketName: String = envConfig.BRONZE_BUCKET
  private val sourceTimePrefix: String = envConfig.TIME_PREFIX_5M
  private val cacheBucketName: String = envConfig.CACHE_BUCKET
  private val cacheTimePrefix: String = envConfig.TIME_PREFIX_5M
  private val destinationBucketName: String = envConfig.SILVER_BUCKET
  private val destinationTimePrefix: String = envConfig.TIME_PREFIX_30M

  private val timeBoundaries: TimeBucket = TimeBucket.timeBoundaries(jobSubmittedAt, "30-minute database", 30)

  // Bronze layer (source) tables
  private object BronzeTables {
    val connectionStats: String = DeltaLake5MinInternal.INFRA_CONNECTION_STATS
    val unitStats: String = DeltaLake5MinInternal.INFRA_UNIT_STATS
    val radioStats: String = DeltaLake5MinInternal.INFRA_RADIO_STATS
    val interfacesStats: String = DeltaLake5MinInternal.INFRA_INTERFACES_STATS
    val ssidsStats: String = DeltaLake5MinInternal.INFRA_SSIDS_STATS
    val linkstateStats: String = DeltaLake5MinInternal.INFRA_LINK_STATE_STATS
    val userdeviceStats: String = DeltaLake5MinInternal.INFRA_CLIENT_STATS
    val neighbourStats: String = DeltaLake5MinInternal.INFRA_NEIGHBOUR_STATS
    val radioSurveyStats: String = DeltaLake5MinInternal.INFRA_RADIO_SURVEY_STATS
    val rebootStats: String = DeltaLake5MinInternal.INFRA_REBOOT_STATS
    val venueTrafficStats: String = DeltaLake5MinInternal.VENUE_TRAFFIC_STATS
    val orgTrafficStats: String = DeltaLake5MinInternal.ORG_TRAFFIC_STATS
    val vstackVenueTrafficStats: String = DeltaLake5MinInternal.VSTACK_VENUE_TRAFFIC_STATS
  }

  // Silver layer (destination) tables
  private object SilverTables {
    val orgState: String = DeltaLake5Min.ORG_STATE
    val venueState: String = DeltaLake5Min.VENUE_STATE
    val infraState: String = DeltaLake5Min.INFRA_STATE
    val orgStats: String = DeltaLake5Min.ORG_STATS
    val venueStats: String = DeltaLake5Min.VENUE_STATS
    val infraStats: String = DeltaLake5Min.INFRA_STATS
    val infraRadioStats: String = DeltaLake5Min.INFRA_RADIO_STATS
    val infraBssidStats: String = DeltaLake5Min.INFRA_BSSID_STATS
    val networkStats: String = DeltaLake5Min.NETWORK_STATS
    val networkStatsByBand: String = DeltaLake5Min.NETWORK_STATS_BY_BAND
    val networkStatsByInfraBand: String = DeltaLake5Min.NETWORK_STATS_BY_INFRA_BAND
    val networkStatsByVenue: String = DeltaLake5Min.NETWORK_STATS_BY_VENUE
    val clientState: String = DeltaLake5Min.CLIENT_STATE
    val clientStats: String = DeltaLake5Min.CLIENT_STATS
    val infraNeighbourStats: String = DeltaLake5Min.INFRA_NEIGHBOUR_STATS
  }

  // Delta Table Configuration for Bronze layer
  private val sourceDeltaLocation = DeltaLocation(
    bucketName = sourceBucketName,
    timePrefix = sourceTimePrefix,
    tablePrefix = deltaPrefix(envConfig.DEPLOYMENT_ENV)
  )

  // Delta Table Configuration for Destination layer
  private val destinationDeltaLocation = DeltaLocation(
    bucketName = destinationBucketName,
    timePrefix = destinationTimePrefix,
    tablePrefix = deltaPrefix(envConfig.DEPLOYMENT_ENV)
  )

  // ============================================================================
  // DELTA PATH REGISTRY - Centralized path management (eliminates 28+ lines of duplication)
  // ============================================================================
  
  private val sourcePathRegistry = DeltaPathRegistry(
    sourceDeltaLocation,
    None // No cache for 30-minute job
  )
  
  private val destinationPathRegistry = DeltaPathRegistry(
    destinationDeltaLocation,
    None
  )
  
  // Convenient access to paths
  private val sourcePaths = sourcePathRegistry.bronzePaths
  private val silverPaths = destinationPathRegistry.silverPaths

  val organizationRepo: OrganizationRepository = container.repos.orgRepo
  val venueRepo: VenueRepository = container.repos.venueRepo
  val infraRepo: InfrastructureRepository = container.repos.infraRepo
  val clientRepo: ClientRepository = container.repos.clientRepo
  val alertsRepo: AlertRepository = container.repos.alertRepo

  val historyOrgMqttStatsDB: DataFrame = organizationRepo.fetchHistoricalMqttStats(timeBoundaries)
  var enabledInfraStateSourceDB: DataFrame = infraRepo.fetchEnabledInfraState
  val venueInfraStatusDB: DataFrame = infraRepo.fetchInfraStatusByVenue
  val historyInfraStateDB: DataFrame = infraRepo.fetchHistoricalInfraState(timeBoundaries.lowerBoundString)
  val historyInfraStatsDB: DataFrame = infraRepo.fetchHistoricalInfraStats(timeBoundaries)
  val historyInfraStateCGWDB: DataFrame = infraRepo.fetchHistoricalInfraStateCGW
  val historyInfraStateCGWByRangeDB: DataFrame = infraRepo.fetchHistoricalInfraStateCGWByWindow(timeBoundaries)
  val activeAlarmsDB : DataFrame = alertsRepo.fetchActiveAlarms
  val historicalWebhooksEventDB: DataFrame = alertsRepo.fetchHistoricalWebhookEvents(timeBoundaries)
  
  enabledInfraStateSourceDB = enabledInfraStateSourceDB
  .withColumn(
    "device_serial",
    col("mac_address")
  )

  val enabledInfraStateDB = enabledInfraStateSourceDB
  .select(
    col("org_id"),
    col("venue_id"),
    col("infra_id"),
    col("created_at"),
    col("mac_address"),
    col("device_serial")
  )

  def startExecution(): Unit = {
    val jobTimer = log.startTimer("DatabaseWriter 30-Minute Job")
    val window = s"${timeBoundaries.lowerBoundString} to ${timeBoundaries.upperBoundString}"
    log.logJobStart("DatabaseWriter 30-minute batch", window)
    val executionStartedAt = System.currentTimeMillis()

    val sourceDeltalakeCondition =
      s"""
        |dt = '${timeBoundaries.dateToCheck}' and
        |hr = '${timeBoundaries.hourToCheck}' and
        |ts >= '${timeBoundaries.lowerBoundString}' and
        |ts < '${timeBoundaries.upperBoundString}'
        |""".stripMargin

    log.logInfo("Loading infrastructure state from database >> Phase: DB Read")
    val dbReadStart = System.currentTimeMillis()
    var infraStateDatabseTempDF = enabledInfraStateDB
      .where(col("created_at").isNotNull)

    var infraDBConnectivityDF = enabledInfraStateSourceDB
      .filter(col("is_real") === true)
      .filter(col("infra_status") === lit("connected") || col("infra_status") === lit("disconnected"))
      .filter(col("first_connected_at") < lit(timeBoundaries.upperBoundString))


    var infraConnectionHistoryDatabaseDF: DataFrame = historyInfraStateCGWByRangeDB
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

    var calculateInfraConnectionTime = agg.getInfraConnectionTime(infraConnectionHistoryDatabaseDF, timeBoundaries, infrasNotInConnectionHistoryDF)
      .withColumn(
        "bucket_30_m", lit(timeBoundaries.lowerBoundString).cast(TimestampType)
      )

//    calculateInfraConnectionTime.show(20, false)


    val deviceConnectionStatusDF = historyInfraStateDB

    val infraStateDatabaseDF = infraStateDatabseTempDF
      .drop("mac_address", "org_id", "venue_id", "created_at", "device_serial")

    log.logInfo(
      """Database reads completed
        |  >> duration: {} sec""".stripMargin,
      (System.currentTimeMillis() - dbReadStart) / 1000
    )

    // OPTIMIZATION: Parallel Delta Lake reads with thread pool
    LogSep.section()

    log.logInfo("Starting PARALLEL Delta Lake reads from Bronze layer >> Phase: Delta Reads")
    LogSep.section()

    val deltaReadStart = System.currentTimeMillis()

    implicit val ec: ExecutionContextExecutor =
      scala.concurrent.ExecutionContext.fromExecutor(
        java.util.concurrent.Executors.newFixedThreadPool(16)
      ) // More threads for I/O

    // Define all Delta Lake reads as futures for parallel execution
    val futures = Map(
      "unitStats" -> Future {
        val dfOpt = deltaClient.readFromDeltaLakeSafeWithRepartition(
          sourcePaths.unitStats,
          sourceDeltalakeCondition,
          "InfraUnit30m"
        )
        dfOpt.map { df =>
          df.as("infraUnitDeltaResult")
            .join(
              infraStateDatabaseDF.as("infraStateDatabaseDF"),
              df("infra_id") === infraStateDatabaseDF("infra_id"),
              "inner"
            )
            .drop(col("infraStateDatabaseDF.infra_id"))
            .persist(MEMORY_AND_DISK_SER)
        }.getOrElse(spark.emptyDataFrame)
      },
      "linkstateStats" -> Future {
        val dfOpt = deltaClient.readFromDeltaLakeSafeWithRepartition(
          sourcePaths.linkstateStats,
          sourceDeltalakeCondition,
          "InfraLinkState30m"
        )
        dfOpt.map { df =>
          df.as("infraLinkStateDeltaResult")
            .join(
              infraStateDatabaseDF.as("infraStateDatabaseDF"),
              df("infra_id") === infraStateDatabaseDF("infra_id"),
              "inner"
            )
            .drop(col("infraStateDatabaseDF.infra_id"))
            .persist(MEMORY_AND_DISK_SER)
        }.getOrElse(spark.emptyDataFrame)
      },
      "radioStats" -> Future {
        val dfOpt = deltaClient.readFromDeltaLakeSafeWithRepartition(
          sourcePaths.radioStats,
          sourceDeltalakeCondition,
          "InfraRadios30m"
        )
        dfOpt.map { df =>
          df.as("infraRadiosDeltaResult")
            .join(
              infraStateDatabaseDF.as("infraStateDatabaseDF"),
              df("infra_id") === infraStateDatabaseDF("infra_id"),
              "inner"
            )
            .drop(col("infraStateDatabaseDF.infra_id"))
            .persist(MEMORY_AND_DISK_SER)
        }.getOrElse(spark.emptyDataFrame)
      },
      "interfacesStats" -> Future {
        val dfOpt = deltaClient.readFromDeltaLakeSafeWithRepartition(
          sourcePaths.interfacesStats,
          sourceDeltalakeCondition,
          "InfraInterfaces30m"
        )
        dfOpt.map { df =>
          df.as("infraInterfaceDeltaResult")
            .join(
              infraStateDatabaseDF.as("infraStateDatabaseDF"),
              df("infra_id") === infraStateDatabaseDF("infra_id"),
              "inner"
            )
            .drop(col("infraStateDatabaseDF.infra_id"))
            .persist(MEMORY_AND_DISK_SER)
        }.getOrElse(spark.emptyDataFrame)
      },
      "ssidsStats" -> Future {
        val dfOpt = deltaClient.readFromDeltaLakeSafeWithRepartition(
          sourcePaths.ssidsStats,
          sourceDeltalakeCondition,
          "InfraSSIDs30m"
        )
        dfOpt.map { df =>
          df.as("infraSSIDsDeltaResult")
            .join(
              infraStateDatabaseDF.as("infraStateDatabaseDF"),
              df("infra_id") === infraStateDatabaseDF("infra_id"),
              "inner"
            )
            .drop(col("infraStateDatabaseDF.infra_id"))
            .persist(MEMORY_AND_DISK_SER)
        }.getOrElse(spark.emptyDataFrame)
      },
      "clientStats" -> Future {
        val dfOpt = deltaClient.readFromDeltaLakeSafeWithRepartition(
          sourcePaths.clientStats,
          sourceDeltalakeCondition,
          "InfraUserdevice30m"
        )
        dfOpt.map { df =>
          df.as("infraUserdeviceDeltaResult")
            .join(
              infraStateDatabaseDF.as("infraStateDatabaseDF"),
              df("infra_id") === infraStateDatabaseDF("infra_id"),
              "inner"
            )
            .drop(col("infraStateDatabaseDF.infra_id"))
            .persist(MEMORY_AND_DISK_SER)
        }.getOrElse(spark.emptyDataFrame)
      },
      "radioSurveyStats" -> Future {
        val dfOpt = deltaClient.readFromDeltaLakeSafeWithRepartition(
          sourcePaths.radioSurveyStats,
          sourceDeltalakeCondition,
          "InfraRadioSurvey30m"
        )
        dfOpt.map { df =>
          df.as("infraRadioSurveyDeltaResult")
            .join(
              infraStateDatabaseDF.as("infraStateDatabaseDF"),
              df("infra_id") === infraStateDatabaseDF("infra_id"),
              "inner"
            )
            .drop(col("infraStateDatabaseDF.infra_id"))
            .persist(MEMORY_AND_DISK_SER)
        }.getOrElse(spark.emptyDataFrame)
      },
      "connectionStats" -> Future {
        val dfOpt = deltaClient.readFromDeltaLakeSafeWithRepartition(
          sourcePaths.connectionStats,
          sourceDeltalakeCondition,
          "InfraConnection30m"
        )
        dfOpt.map(_.persist(MEMORY_AND_DISK_SER)).getOrElse(spark.emptyDataFrame)
      },
      "rebootsStats" -> Future {
        deltaClient.readFromDeltaLakeSafeWithRepartition(
            sourcePaths.rebootStats,
            sourceDeltalakeCondition,
            "InfraReboots30m"
          )
          .map(_.persist(MEMORY_AND_DISK_SER))
          .getOrElse(spark.emptyDataFrame)
      },
      "venueTrafficStats" -> Future {
        deltaClient.readFromDeltaLakeSafeWithRepartition(
            sourcePaths.venueTrafficStats,
            sourceDeltalakeCondition,
            "VenueTraffic30m"
          )
          .map(_.persist(MEMORY_AND_DISK_SER))
          .getOrElse(spark.emptyDataFrame)
      },
      "orgTrafficStats" -> Future {
        deltaClient.readFromDeltaLakeSafeWithRepartition(
            sourcePaths.orgTrafficStats,
            sourceDeltalakeCondition,
            "OrgTraffic30m"
          )
          .map(_.persist(MEMORY_AND_DISK_SER))
          .getOrElse(spark.emptyDataFrame)
      },

      "vstackVenueTrafficStats" -> Future {
        deltaClient.readFromDeltaLakeSafeWithRepartition(
            sourcePaths.vstackVenueTrafficStats,
            sourceDeltalakeCondition,
            "VstackVenueTraffic30m"
          )
          .map(_.persist(MEMORY_AND_DISK_SER))
          .getOrElse(spark.emptyDataFrame)
      }
    )

    // Parallel await with timeout protection
    log.logInfo(
      """Fetching Delta tables in parallel
        |  >> total_tables: {}""".stripMargin,
      futures.size.toString
    )
    var infraUnitDeltaResult =        Await.result(futures("unitStats"), 10.minutes)
    var infraLinkStateDeltaResult =   Await.result(futures("linkstateStats"), 10.minutes)
    var infraRadiosDeltaResult =      Await.result(futures("radioStats"), 10.minutes)
    var infraInterfaceDeltaResult =   Await.result(futures("interfacesStats"), 10.minutes)
    var infraSSIDsDeltaResult =       Await.result(futures("ssidsStats"), 10.minutes)
    var infraUserdeviceDeltaResult =  Await.result(futures("clientStats"), 10.minutes)
    var infraRadioSurveyDeltaResult = Await.result(futures("radioSurveyStats"), 10.minutes)
    var infraConnectionDeltaResult =  Await.result(futures("connectionStats"), 10.minutes)
    val rebootsDeltaResult =          Await.result(futures("rebootsStats"), 10.minutes)
    val venueTrafficDeltaResult =     Await.result(futures("venueTrafficStats"), 10.minutes)
    val orgTrafficDeltaResult =       Await.result(futures("orgTrafficStats"), 10.minutes)
    val vstackVenueTrafficDeltaResult = Await.result(futures("vstackVenueTrafficStats"), 10.minutes)

    // Process disconnected infrastructure (devices not in connection stats)
    // var disconnectedInfraDf = infraStateDatabseTempDF
    //   .as("infraStateDatabaseDF")
    //   .join(
    //     infraConnectionDeltaResult.as("infraConnectionDeltaResult"),
    //     infraStateDatabseTempDF("infra_id") === infraConnectionDeltaResult(
    //       "infra_id"
    //     ),
    //     "left_anti"
    //   )
    //   .withColumnRenamed(
    //     "mac_address",
    //     "device_serial"
    //   )

    infraStateDatabseTempDF = infraStateDatabseTempDF.drop("mac_address", "org_id", "venue_id", "device_serial")

    // Unpersist old connection result before reassignment to prevent memory leak
    val oldInfraConnectionDeltaResult = infraConnectionDeltaResult
    infraConnectionDeltaResult = infraConnectionDeltaResult
      .as("infraConnectionDeltaResult")
      .join(
        infraStateDatabseTempDF.as("infraStateDatabseTempDF"),
        infraConnectionDeltaResult("infra_id") === infraStateDatabseTempDF(
          "infra_id"
        ),
        "inner"
      )
      .drop(col("infraStateDatabseTempDF.infra_id"))
      .persist(MEMORY_AND_DISK_SER)
    oldInfraConnectionDeltaResult.unpersist()

    val deltaReadCompletedAt = System.currentTimeMillis()
    val deltaReadTime = (deltaReadCompletedAt - deltaReadStart) / 1000.0

    log.logInfo(
      """Parallel Delta Lake reads completed
        |  >> duration: {} sec
        |  >> throughput: {} tables/sec""".stripMargin,
      f"$deltaReadTime%.2f",
      f"${(futures.size.toDouble / deltaReadTime)}%.2f"
    )
    LogSep.section()

    // OPTIMIZATION: Parallel aggregations using AggregationEngine
    LogSep.section()
    log.logInfo("Starting 30-minute aggregations in PARALLEL >> Phase: Aggregations")
    LogSep.section()

    val aggregationStart = System.currentTimeMillis()

    // Define all aggregations as parallel operations
    val aggregations = Map(
      "infraUnit" -> (() => {
        val startTime = System.currentTimeMillis()
        val result = agg.aggregateInfraStatistics30Minutes(
          infraUnitDeltaResult,
          envConfig.WINDOW_TIME_30M
        ).persist(MEMORY_AND_DISK_SER)
        val metrics = AggregationEngine.AggregationMetrics(
          "InfraUnit30m",
          System.currentTimeMillis() - startTime,
          result.rdd.getNumPartitions
        )
        (result, metrics)
      }),
      "infraLinkState" -> (() => {
        val startTime = System.currentTimeMillis()
        val result = agg.aggregateInfraTraffic30Minutes(
          infraLinkStateDeltaResult,
          envConfig.WINDOW_TIME_30M
        ).persist(MEMORY_AND_DISK_SER)
        val metrics = AggregationEngine.AggregationMetrics(
          "InfraLinkState30m",
          System.currentTimeMillis() - startTime,
          result.rdd.getNumPartitions
        )
        (result, metrics)
      }),
      "infraRadios" -> (() => {
        val startTime = System.currentTimeMillis()
        val result = agg.aggregateInfraRadios30Minutes(
          infraRadiosDeltaResult,
          envConfig.WINDOW_TIME_30M
        ).persist(MEMORY_AND_DISK_SER)
        val metrics = AggregationEngine.AggregationMetrics(
          "InfraRadios30m",
          System.currentTimeMillis() - startTime,
          result.rdd.getNumPartitions
        )
        (result, metrics)
      }),
      "infraInterfaces" -> (() => {
        val startTime = System.currentTimeMillis()
        val result = agg.aggregateInfraInterfaces30Minutes(
          infraInterfaceDeltaResult,
          envConfig.WINDOW_TIME_30M
        ).persist(MEMORY_AND_DISK_SER)
        val metrics = AggregationEngine.AggregationMetrics(
          "InfraInterfaces30m",
          System.currentTimeMillis() - startTime,
          result.rdd.getNumPartitions
        )
        (result, metrics)
      }),
      "infraNetworks" -> (() => {
        val startTime = System.currentTimeMillis()
        val result = agg.aggregateInfraNetworks30Minutes(
          infraSSIDsDeltaResult,
          envConfig.WINDOW_TIME_30M
        ).persist(MEMORY_AND_DISK_SER)
        val metrics = AggregationEngine.AggregationMetrics(
          "InfraNetworks30m",
          System.currentTimeMillis() - startTime,
          result.rdd.getNumPartitions
        )
        (result, metrics)
      }),
      "infraUserdevices" -> (() => {
        val startTime = System.currentTimeMillis()
        val result = agg.aggregateInfraUserdevices30Minutes(
          infraUserdeviceDeltaResult,
          envConfig.WINDOW_TIME_30M
        ).persist(MEMORY_AND_DISK_SER)
        val metrics = AggregationEngine.AggregationMetrics(
          "InfraUserdevices30m",
          System.currentTimeMillis() - startTime,
          result.rdd.getNumPartitions
        )
        (result, metrics)
      }),
      "infraRadioSurvey" -> (() => {
        val startTime = System.currentTimeMillis()
        val result = agg.aggregateInfraRadioSurvey30Minutes(
          infraRadioSurveyDeltaResult,
          envConfig.WINDOW_TIME_30M
        ).persist(MEMORY_AND_DISK_SER)
        val metrics = AggregationEngine.AggregationMetrics(
          "InfraRadioSurvey30m",
          System.currentTimeMillis() - startTime,
          result.rdd.getNumPartitions
        )
        (result, metrics)
      }),
      "infraReboots" -> (() => {
        val startTime = System.currentTimeMillis()
        val result = agg.aggregateInfraReboots30Minutes(
          rebootsDeltaResult,
          envConfig.WINDOW_TIME_30M
        ).persist(MEMORY_AND_DISK_SER)
        val metrics = AggregationEngine.AggregationMetrics(
          "InfraReboots30m",
          System.currentTimeMillis() - startTime,
          result.rdd.getNumPartitions
        )
        (result, metrics)
      }),
      "venueTraffic" -> (() => {
        val startTime = System.currentTimeMillis()
        val result = agg.aggregateVenueTraffic30Minutes(
          venueTrafficDeltaResult,
          envConfig.WINDOW_TIME_30M
        ).persist(MEMORY_AND_DISK_SER)
        val metrics = AggregationEngine.AggregationMetrics(
          "VenueTraffic30m",
          System.currentTimeMillis() - startTime,
          result.rdd.getNumPartitions
        )
        (result, metrics)
      }),
      "orgTraffic" -> (() => {
        val startTime = System.currentTimeMillis()
        val result = agg.aggregateOrgTraffic30Minutes(
          orgTrafficDeltaResult,
          envConfig.WINDOW_TIME_30M
        ).persist(MEMORY_AND_DISK_SER)
        val metrics = AggregationEngine.AggregationMetrics(
          "OrgTraffic30m",
          System.currentTimeMillis() - startTime,
          result.rdd.getNumPartitions
        )
        (result, metrics)
      }),
      "vstackVenueTraffic" -> (() => {
        val startTime = System.currentTimeMillis()
        val result = agg.aggregateVstackVenueTraffic30Minutes(
          vstackVenueTrafficDeltaResult,
          envConfig.WINDOW_TIME_30M
        ).persist(MEMORY_AND_DISK_SER)
        val metrics = AggregationEngine.AggregationMetrics(
          "VstackVenueTraffic30m",
          System.currentTimeMillis() - startTime,
          result.rdd.getNumPartitions
        )
        (result, metrics)
      }),
      "infraStatus" -> (() => {
        val startTime = System.currentTimeMillis()
        val result = agg.aggregateInfraStatus30Minutes(
            infraConnectionDeltaResult
          ).persist(MEMORY_AND_DISK_SER)
        val metrics = AggregationEngine.AggregationMetrics(
          "InfraStatus30m",
          System.currentTimeMillis() - startTime,
          result.rdd.getNumPartitions
        )
        (result, metrics)
      })
    )

    // Execute all aggregations in parallel
    log.logInfo(
      """Executing aggregations in parallel
        |  >> total_aggregations: {}""".stripMargin,
      aggregations.size.toString
    )
    val aggregationResults = aggEngine.executeAggregationsInParallel(aggregations)

    // Extract aggregation results
    val aggregatedInfraUnitDF = aggregationResults
      .get("infraUnit")
      .map(_._1)
      .getOrElse(spark.emptyDataFrame)
    val aggregatedInfraLinkStateDF = aggregationResults
      .get("infraLinkState")
      .map(_._1)
      .getOrElse(spark.emptyDataFrame)
    val aggregatedInfraRadiosDF = aggregationResults
      .get("infraRadios")
      .map(_._1)
      .getOrElse(spark.emptyDataFrame)
    val aggregatedInfraInterfacesDF = aggregationResults
      .get("infraInterfaces")
      .map(_._1)
      .getOrElse(spark.emptyDataFrame)
    val aggregatedInfraNetworksDF = aggregationResults
      .get("infraNetworks")
      .map(_._1)
      .getOrElse(spark.emptyDataFrame)
    val aggregatedInfraUserdevicesDF = aggregationResults
      .get("infraUserdevices")
      .map(_._1)
      .getOrElse(spark.emptyDataFrame)
    val aggregatedInfraRadioSurveyDF = aggregationResults
      .get("infraRadioSurvey")
      .map(_._1)
      .getOrElse(spark.emptyDataFrame)
    val aggregatedInfraRebootsDF = aggregationResults
      .get("infraReboots")
      .map(_._1)
      .getOrElse(spark.emptyDataFrame)
    val aggregatedVenueTrafficDF = aggregationResults
      .get("venueTraffic")
      .map(_._1)
      .getOrElse(spark.emptyDataFrame)
    val aggregatedOrgTrafficDF = aggregationResults
      .get("orgTraffic")
      .map(_._1)
      .getOrElse(spark.emptyDataFrame)
    val aggregatedVstackVenueTrafficDF = aggregationResults
      .get("vstackVenueTraffic")
      .map(_._1)
      .getOrElse(spark.emptyDataFrame)
    var aggregatedInfraStatusDF = aggregationResults
      .get("infraStatus")
      .map(_._1)
      .getOrElse(spark.emptyDataFrame)

    // Post-aggregation transformations
    // Unpersist old status result before reassignment to prevent memory leak
    val oldAggregatedInfraStatusDF = aggregatedInfraStatusDF
    aggregatedInfraStatusDF = aggregatedInfraStatusDF
      .join(
        deviceConnectionStatusDF,
        deviceConnectionStatusDF("device_serial") === aggregatedInfraStatusDF(
          "device_serial"
        ),
        "left"
      )
      .select(
        aggregatedInfraStatusDF("*"),
        deviceConnectionStatusDF("device_connection_status")
      )
      .persist(MEMORY_AND_DISK_SER)
    oldAggregatedInfraStatusDF.unpersist()

    // val calculateInfraConnectionTime = agg.getInfraConnectionTime(
    //   aggregatedInfraStatusDF,
    //   timeBoundaries,
    //   disconnectedInfraDf
    // )
    //   .withColumn(
    //     "bucket_30_m",
    //     lit(timeBoundaries.lowerBoundString).cast(TimestampType)
    //   )

    infraConnectionDeltaResult = infraConnectionDeltaResult.drop("created_at")
    aggregatedInfraStatusDF = aggregatedInfraStatusDF.drop("created_at")

    val aggregationCompletedAt = System.currentTimeMillis()
    val pureAggregationTime = (aggregationCompletedAt - aggregationStart) / 1000.0

    LogSep.section()
    log.logInfo(
      """Aggregations completed >> Phase: Aggregations
        |  >> duration: {} sec
        |  >> total_aggregations: {}
        |  >> avg_per_aggregation: {} sec""".stripMargin,
      f"$pureAggregationTime%.2f",
      aggregations.size.toString,
      f"${pureAggregationTime / aggregations.size}%.2f"
    )
    LogSep.section()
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
//    val infraStatusDBSnapshot: DataFrame = dbClient.readFromDatabase(
//      infraCurrentStatusQuery,
//      "Infrastructure"
//    )

//    val mqttQuery =
//      s"""
//       |(select timestamp, mqtt_id, org_id, success, failure
//       | from mqtt_count_5_m_org where timestamp >= '${timeBoundaries.lowerBoundString}' and timestamp < '${timeBoundaries.upperBoundString}'
//       | ) AS mqtt_table""".stripMargin

//    // Read mqtt count data (may be empty if table doesn't exist or no data)
//    val mqttCountDatabaseSnapshot = dbClient.readFromDatabase(
//      mqttQuery,
//      "mqtt_count_5_m_org"
//    )

    val mqttCountDatabaseDF = if (historyOrgMqttStatsDB.isEmpty) {
        log.logWarn(
          """MQTT count aggregation skipped
            |  >> reason: No data available for time window""".stripMargin
        )
        // Return empty DataFrame with correct schema
        import spark.implicits._
        Seq
          .empty[
            (java.sql.Timestamp, Long, String, Long, Long, java.sql.Timestamp)
          ]
          .toDF(
            "timestamp",
            "org_id",
            "mqtt_id",
            "success",
            "failure",
            "ingestion_ts"
          )
    } else {
        log.logInfo("MQTT count data found >> Proceeding with aggregation")
        historyOrgMqttStatsDB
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
            lit(
              LocalDateTime
                .now(ZoneOffset.UTC)
                .format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"))
            ).cast(TimestampType)
          )
    }

//    val alertsQuery =
//      """(
//       |select org_id, venue_id, alert_id
//       |from alerts where alert_status = 'open' and alert_type = 'alarm'
//       |) AS alerts_table""".stripMargin
//    val alertsDatabaseSnapshot = dbClient.readFromDatabase(
//      alertsQuery,
//      "alerts"
//    )
    val alarmsDF = activeAlarmsDB
      .withColumn("ts", lit(timeBoundaries.lowerBoundString))
      .select(
        "*"
      )

//    val venueUptimeQuery =
//      s"""
//        |(
//        |select timestamp, venue_id, device_serial, uptime_delta, uptime
//        |from infra_stats_history where timestamp >= '${timeBoundaries.lowerBoundString}' and timestamp < '${timeBoundaries.upperBoundString}'
//        |) AS uptime_table""".stripMargin
//    val venueUptimeDatabaseSnapshot = dbClient.readFromDatabase(
//      venueUptimeQuery,
//      "infra_stats_history"
//    )

    // Check if historyInfraStatsDB has data before aggregation
    val venueUptimeDF = if (historyInfraStatsDB.isEmpty) {
      log.logWarn("Venue uptime aggregation skipped >> No infrastructure stats data available")
      import spark.implicits._
      // Return empty DataFrame with expected schema
      Seq.empty[(
        java.sql.Timestamp,  // timestamp
        Long,                // venue_id
        Long,                // total_uptime_30_m
        Long,                // total_infra_30_m
        Long                 // total_reboot
      )].toDF(
        "timestamp",
        "venue_id",
        "total_uptime_30_m",
        "total_infra_30_m",
        "total_reboot"
      )
    } else {
      historyInfraStatsDB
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
    }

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
//    val webhooksEventDatabaseSnapshot = dbClient.readFromDatabase(
//      webhooksEventQuery,
//      "webhook_events"
//    )
    val webhooksEventDatabaseDF = historicalWebhooksEventDB
      .withColumn(
        "timestamp",
        lit(timeBoundaries.lowerBoundString).cast(TimestampType)
      )

    val infraUserdeviceDF = agg.getInfraUserdevice(aggregatedInfraUserdevicesDF)
    val infraTrafficDF = agg.getInfraTraffic(
      aggregatedInfraLinkStateDF,
      aggregatedInfraInterfacesDF.filter(col("infra_category") === 2)
    )
    val infraStatusDF = agg.getInfraStatus(aggregatedInfraStatusDF)
    val infraNetworksDF = agg.getInfraNetworks(aggregatedInfraNetworksDF)
    val infraRadiosDF = agg.getInfraRadios(aggregatedInfraRadiosDF)
    val infraInterfacesDF = agg.getInfraInterfaces(aggregatedInfraInterfacesDF)
    val infraRadioSurveyDF = agg.getInfraRadioSurvey(aggregatedInfraRadioSurveyDF)

    val venueTrafficDF = agg.getVenueTraffic(infraTrafficDF)
    val venueUserdeviceDF = agg.getVenueUserdevice(aggregatedInfraUserdevicesDF)
    val venueInfraRebootDF = agg.getVenueInfraReboot(aggregatedInfraRebootsDF)
    val venueInfrastructureDF = agg.getVenueInfrastructure(aggregatedInfraStatusDF)
    val venueAlarmsDF = agg.getVenueAlarms(alarmsDF)

    val orgUserdeviceDF = agg.getOrgUserdevice(aggregatedInfraUserdevicesDF)
    val orgTrafficDF = agg.getOrgTraffic(infraTrafficDF)
//    val orgInfrastructureDF = getOrgInfrastructure(aggregatedInfraStatusDF)
    val orgInfrastructureDF = if (envConfig.CGW_MODE != "true") {
      agg.getOrgInfrastructure(aggregatedInfraStatusDF)
    } else {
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
//      val infraConnectionDatabaseSnapshot = dbClient.readFromDatabase(
//        infraConnectionQuery,
//        "infra_connection_history"
//      )

      historyInfraStateCGWDB
        .withColumn(
          "ts",
          lit(timeBoundaries.lowerBoundString).cast(TimestampType)
        )
    }

    val orgAlarmsDF = agg.getOrgAlarms(alarmsDF)

    val userdeviceTrafficDF = agg.getUserdeviceTraffic(aggregatedInfraUserdevicesDF)
    val ssidTrafficDF = agg.getNetworkTraffic(infraSSIDsDeltaResult)

    // Infrastructure database write
    val infraLoadDatabaseDF = aggregatedInfraUnitDF
      .select(
        col("org_id"),
        col("venue_id"),
        col("infra_id"),
        col("device_serial"),
        col("ts").alias("bucket_30_m"),
        when(col("infra_category") === 2, col("load_1m") * 100)
          .otherwise(col("cpu_load"))
          .alias("avg_load")
          .cast(DoubleType),
        when(col("infra_category") === 2, col("min_load_1m") * 100)
          .otherwise(col("min_load"))
          .alias("min_load")
          .cast(DoubleType),
        when(col("infra_category") === 2, col("max_load_1m") * 100)
          .otherwise(col("max_load"))
          .alias("max_load")
          .cast(DoubleType)
      )
      .withColumn(
        "ingestion_ts",
        lit(
          LocalDateTime
            .now(ZoneOffset.UTC)
            .format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"))
        ).cast(TimestampType)
      )
    val infraMemoryDatabaseDF = aggregatedInfraUnitDF
      .select(
        col("org_id"),
        col("venue_id"),
        col("infra_id"),
        col("device_serial"),
        col("ts").alias("bucket_30_m"),
        round(
          (col("total_memory") - col("free_memory")) * 100 / col("total_memory")
            .cast(DoubleType),
          4
        ).alias("avg_used_memory")
      )
      .withColumn(
        "ingestion_ts",
        lit(
          LocalDateTime
            .now(ZoneOffset.UTC)
            .format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"))
        ).cast(TimestampType)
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
        lit(
          LocalDateTime
            .now(ZoneOffset.UTC)
            .format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"))
        ).cast(TimestampType)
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
          .otherwise(lit(0))
          .alias("user_count"),
        when(col("infra_category") === 1, col("wireless_client_list"))
          .when(col("infra_category") === 2, col("wired_client_list"))
          .alias("user_count")
          .alias("mac_list")
      )
      .withColumn(
        "ingestion_ts",
        lit(
          LocalDateTime
            .now(ZoneOffset.UTC)
            .format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"))
        ).cast(TimestampType)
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
        lit(
          LocalDateTime
            .now(ZoneOffset.UTC)
            .format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"))
        ).cast(TimestampType)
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
        lit(
          LocalDateTime
            .now(ZoneOffset.UTC)
            .format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"))
        ).cast(TimestampType)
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
        lit(
          LocalDateTime
            .now(ZoneOffset.UTC)
            .format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"))
        ).cast(TimestampType)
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
        lit(
          LocalDateTime
            .now(ZoneOffset.UTC)
            .format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"))
        ).cast(TimestampType)
      )
      .withColumn(
        "traffic_type",
        lit("up")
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
        lit(
          LocalDateTime
            .now(ZoneOffset.UTC)
            .format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"))
        ).cast(TimestampType)
      )
      .withColumn(
        "traffic_type",
        lit("up")
      )


    val vstackVenueTrafficDatabaseDF = aggregatedVstackVenueTrafficDF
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
        lit(
          LocalDateTime
            .now(ZoneOffset.UTC)
            .format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"))
        ).cast(TimestampType)
      )
      .withColumn(
        "traffic_type",
        lit("up")
      )


//    println("====================")
//    aggregatedVstackVenueTrafficDF.show(1000, truncate = false)
//    println("====================")
//    println("====================")
//    vstackVenueTrafficDatabaseDF.show(1000, truncate = false)
//    println("====================")

    val venueUserdeviceDatabaseDF = venueUserdeviceDF
      .select(
        col("ts").alias("bucket_30_m"),
        col("venue_id"),
        col("num_wireless_connected_clients").alias("user_count"),
        col("wireless_client_list").alias("mac_list")
      )
      .withColumn(
        "ingestion_ts",
        lit(
          LocalDateTime
            .now(ZoneOffset.UTC)
            .format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"))
        ).cast(TimestampType)
      )
    val venueUptimeDatabaseDF = venueUptimeDF
      .select(
        col("timestamp").cast(TimestampType).alias("bucket_30_m"),
        col("venue_id"),
        col("total_uptime_30_m"),
        col("total_infra_30_m"),
        (col("total_uptime_30_m") / col("total_infra_30_m"))
          .cast(DoubleType)
          .alias("avg_uptime"),
        col("total_reboot").alias("total_reboot")
      )
      .withColumn(
        "ingestion_ts",
        lit(
          LocalDateTime
            .now(ZoneOffset.UTC)
            .format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"))
        ).cast(TimestampType)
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
        lit(
          LocalDateTime
            .now(ZoneOffset.UTC)
            .format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"))
        ).cast(TimestampType)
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
        lit(
          LocalDateTime
            .now(ZoneOffset.UTC)
            .format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"))
        ).cast(TimestampType)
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
        lit(
          LocalDateTime
            .now(ZoneOffset.UTC)
            .format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"))
        ).cast(TimestampType)
      )
    val orgInfrastructureDatabaseDF = orgInfrastructureDF
      .select(
        col("ts").alias("bucket_30_m"),
        col("org_id"),
        (col("num_access_points_online") + col("num_switches_online"))
          .alias("infra_count"),
        col("infra_list")
      )
      .withColumn(
        "ingestion_ts",
        lit(
          LocalDateTime
            .now(ZoneOffset.UTC)
            .format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"))
        ).cast(TimestampType)
      )
    val orgInfraTrendDatabaseDF = venueInfraStatusDB
      .withColumn(
        "bucket_30_m",
        lit(timeBoundaries.lowerBoundString).cast(TimestampType)
      )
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
        lit(
          LocalDateTime
            .now(ZoneOffset.UTC)
            .format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"))
        ).cast(TimestampType)
      )

    // Userdevice database write
    val ueTrafficDatabaseDF = userdeviceTrafficDF
      .select(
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
        lit(
          LocalDateTime
            .now(ZoneOffset.UTC)
            .format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"))
        ).cast(TimestampType)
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
        lit(
          LocalDateTime
            .now(ZoneOffset.UTC)
            .format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"))
        ).cast(TimestampType)
      )
    val deltaWriteCompletedAt = System.currentTimeMillis()

    // OPTIMIZATION: Parallel database writes using WriteUtils.executeParallel
    LogSep.section()
    log.logInfo("Starting parallel database writes to PostgreSQL")
    LogSep.section()
    val dbWriteStart = System.currentTimeMillis()

    // Define all database write operations
    val writeOperations = List(
      () =>
        dbClient.writeToDatabase(
          infraLoadDatabaseDF,
          "load_avg_30_m_infra"
        ),
      () =>
        dbClient.writeToDatabase(
          infraMemoryDatabaseDF,
          "memory_avg_30_m_infra"
        ),
      () =>
        dbClient.writeToDatabase(
          infraTemperatureDatabaseDF,
          "temperature_avg_30_m_infra"
        ),
      () =>
        dbClient.writeToDatabase(
          infraUserdeviceDatabaseDF,
          "userdevice_count_30_m_infra"
        ),
      () =>
        dbClient.writeToDatabase(
          infraTrafficDatabaseDF,
          "traffic_avg_30_m_infra"
        ),
      () =>
        dbClient.writeToDatabase(
          venueUserdeviceDatabaseDF,
          "userdevice_count_30_m_venue"
        ),
      () =>
        dbClient.writeToDatabase(
          venueTrafficDatabaseDF,
          "traffic_avg_30_m_venue"
        ),
      () =>
        dbClient.writeToDatabase(
          venueUptimeDatabaseDF,
          "uptime_avg_30_m_venue"
        ),
      () =>
        dbClient.writeToDatabase(
          orgUserdeviceDatabaseDF,
          "userdevice_count_30_m_org"
        ),
      () =>
        dbClient.writeToDatabase(
          orgTrafficDatabaseDF,
          "traffic_avg_30_m_org"
        ),
      () =>
        dbClient.writeToDatabase(
          orgInfrastructureDatabaseDF,
          "infra_count_30_m_org"
        ),
      () =>
        dbClient.writeToDatabase(
          ueTrafficDatabaseDF,
          "traffic_avg_30_m_ue"
        ),
      () =>
        dbClient.writeToDatabase(
          networkTrafficDatabaseDF,
          "traffic_avg_30_m_network"
        ),
      () =>
        dbClient.writeToDatabase(
          webhooksEventDatabaseDF,
          "webhooks_count_30_m_org"
        ),
      () =>
        dbClient.writeToDatabase(
          mqttCountDatabaseDF,
          "mqtt_count_30_m_org"
        ),
      () =>
        dbClient
          .writeToDatabase(
            orgInfraTrendDatabaseDF,
            "infra_trend_30_m_org"
          ),
      () =>
        dbClient.writeToDatabase(
          infraRadioSurveyDatabaseDF,
          "radio_survey_30_m"
        ),
      () =>
        dbClient.writeToDatabase(
          calculateInfraConnectionTime,
          "infra_connection_time_30_m"
        ),
      () =>
        dbClient.writeToDatabase(
          orgAlertsDatabaseDF,
          "alerts_count_30_m_org"
        ),
      () =>
        dbClient.writeToDatabase(
          venueRebootsDatabaseDF,
          "reboots_30_m_venue"
        ),
      () =>
        dbClient.writeToDatabase(
          newVenueTrafficDatabaseDF,
          "new_traffic_30_m_venue"
        ),
      () =>
        dbClient.writeToDatabase(
          newOrgTrafficDatabaseDF,
          "new_traffic_30_m_org"
        ),
      () =>
        dbClient.writeToDatabase(
          vstackVenueTrafficDatabaseDF,
          "traffic_avg_30_m_vstack_venue"
        )
    )

    // Execute all database writes in parallel
    log.logInfo(
      """Executing database writes in parallel
        |  >> total_writes: {}""".stripMargin,
      writeOperations.size.toString
    )
    val writeSummary = parallelExec.executeParallel(writeOperations)

    val dbWriteCompletedAt = System.currentTimeMillis()
    val dbWriteTime = (dbWriteCompletedAt - dbWriteStart) / 1000.0

    log.logInfo(
      """Database writes completed >> Phase: DBWrites
        |  >> duration: {} sec
        |  >> db_type: PostgreSQL
        |  >> total_tables: {}
        |  >> successful_writes: {}""".stripMargin,
      f"$dbWriteTime%.2f",
      writeOperations.size.toString,
      f"${writeSummary.successfulOperations}/${writeOperations.size}"
    )
    LogSep.section()

    // Print detailed write summary
    writeSummary.printSummary(log)

    val venueSnapshot =
      s"""
        |(
        |select org_id, venue_id, name, time_zone from "Venue" where is_active = true
        |) as venue_table""".stripMargin

    val venueDatabaseSnapshot = dbClient.readFromDatabase(venueSnapshot, "Venue")

    val currentUtcTime =
      ZonedDateTime.now(ZoneOffset.UTC).toLocalDateTime.toString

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
        date_format(col("venue_local_time"), "HH:mm:ss")
          .between("00:00:00", "00:30:00")
      )
      .withColumn(
        "start_of_day",
        date_trunc(
          "minute",
          (unix_timestamp(col("current_utc_time")) - (minute(
            col("current_utc_time")
          ) % 30) * 60).cast("timestamp")
        )
      )
      .withColumn(
        "start_of_prev_day",
        col("start_of_day") - expr("INTERVAL 1 DAY")
      )

    val venueIds = filteredVenuesDF
      .select(col("venue_id"))
      .collect()
      .map(_.getAs[Integer]("venue_id"))

    val venueIdsString =
      if (venueIds.nonEmpty) venueIds.mkString("(", ",", ")") else "(NULL)"

    val infraConnectionTimeQuery =
      s"""
        |(
        |select * from infra_connection_time_30_m where venue_id in $venueIdsString
        |) as infra_connection_time_table""".stripMargin

    var infraConnectionTimeSnapshot = dbClient.readFromDatabase(
      infraConnectionTimeQuery,
      "infra_connection_time_30_m"
    )

    infraConnectionTimeSnapshot = infraConnectionTimeSnapshot
      .join(
        filteredVenuesDF.select(
          "venue_id",
          "start_of_day",
          "start_of_prev_day",
          "venue_local_time"
        ),
        Seq("venue_id"),
        "left"
      )
      .filter(
        col("bucket_30_m") >= col("start_of_prev_day") && col(
          "bucket_30_m"
        ) < col("start_of_day")
      )

    // Check if infraConnectionTimeSnapshot has data before aggregation
    val venueAggregatedConnectedTime = if (infraConnectionTimeSnapshot.isEmpty) {
      log.logWarn("Venue connection time aggregation skipped >> No data available")
      import spark.implicits._
      Seq.empty[(
        Long,                // org_id
        Long,                // venue_id
        Int,                 // connected_time
        Int,                 // total_time
        java.sql.Date        // bucket_1_day
      )].toDF(
        "org_id",
        "venue_id",
        "connected_time",
        "total_time",
        "bucket_1_day"
      )
    } else {
      infraConnectionTimeSnapshot
        .groupBy("org_id", "venue_id")
        .agg(
          (sum("connected_time") / countDistinct("device_serial"))
            .cast("int")
            .alias("connected_time"),
          (sum("total_time") / countDistinct("device_serial"))
            .cast("int")
            .alias("total_time"),
          last("venue_local_time").alias("bucket_30_m")
        )
        .withColumn(
          "bucket_1_day",
          date_sub(to_date(col("bucket_30_m")), 1)
        )
        .drop("bucket_30_m")
    }

    val infraAggregatedConnectedTime = if (infraConnectionTimeSnapshot.isEmpty) {
      log.logWarn("Infra connection time aggregation skipped >> No data available")
      import spark.implicits._
      Seq.empty[(
        Long,                // org_id
        Long,                // venue_id
        String,              // device_serial
        Long,                // connected_time
        Long,                // total_time
        java.sql.Date        // bucket_1_day
      )].toDF(
        "org_id",
        "venue_id",
        "device_serial",
        "connected_time",
        "total_time",
        "bucket_1_day"
      )
    } else {
      infraConnectionTimeSnapshot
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
    }

    // OPTIMIZATION: Parallel writes for connection time aggregations
    log.logInfo("Starting parallel writes for connection time aggregations")
    val connectionTimeWriteStart = System.currentTimeMillis()

    val connectionTimeWriteOperations = List(
      () =>
        dbClient.writeToDatabase(
          venueAggregatedConnectedTime,
          "venue_connection_time_1_day"
        ),
      () =>
        dbClient.writeToDatabase(
          infraAggregatedConnectedTime,
          "infra_connection_time_1_day"
        )
    )

    val connectionTimeWriteSummary =
      parallelExec.executeParallel(connectionTimeWriteOperations)
    val connectionTimeWriteTime =
      (System.currentTimeMillis() - connectionTimeWriteStart) / 1000.0
    log.logInfo(
      """Connection time writes completed
        |  >> duration: {} sec""".stripMargin,
      f"$connectionTimeWriteTime%.2f"
    )
    connectionTimeWriteSummary.printSummary(log)

    // MEMORY CLEANUP: Unpersist all cached DataFrames to free memory
    log.logDebug("Starting memory cleanup of cached DataFrames: phase=Cleanup")
    val cleanupStart = System.currentTimeMillis()

    // Unpersist Delta Lake read results (from parallel reads)
    infraUnitDeltaResult.unpersist()
    infraLinkStateDeltaResult.unpersist()
    infraRadiosDeltaResult.unpersist()
    infraInterfaceDeltaResult.unpersist()
    infraSSIDsDeltaResult.unpersist()
    infraUserdeviceDeltaResult.unpersist()
    infraRadioSurveyDeltaResult.unpersist()
    infraConnectionDeltaResult.unpersist()
    rebootsDeltaResult.unpersist()
    venueTrafficDeltaResult.unpersist()
    orgTrafficDeltaResult.unpersist()

    // Unpersist aggregation results (from parallel aggregations)
    aggregatedInfraUnitDF.unpersist()
    aggregatedInfraLinkStateDF.unpersist()
    aggregatedInfraRadiosDF.unpersist()
    aggregatedInfraInterfacesDF.unpersist()
    aggregatedInfraNetworksDF.unpersist()
    aggregatedInfraUserdevicesDF.unpersist()
    aggregatedInfraRadioSurveyDF.unpersist()
    aggregatedInfraRebootsDF.unpersist()
    aggregatedVenueTrafficDF.unpersist()
    aggregatedOrgTrafficDF.unpersist()
    aggregatedVstackVenueTrafficDF.unpersist()
    aggregatedInfraStatusDF.unpersist()

    val cleanupTime = (System.currentTimeMillis() - cleanupStart) / 1000.0
    log.logDebug(
      "Memory cleanup completed: phase=Cleanup, durationSec={}",
      f"$cleanupTime%.2f"
    )

    val finishedAt = System.currentTimeMillis()

    // Calculate comprehensive timing metrics
    val totalExecutionTime = (finishedAt - executionStartedAt) / 1000.0
    val dbInitTime = (dbReadStart - executionStartedAt) / 1000.0
    val dbReadTimeSeconds = (deltaReadStart - dbReadStart) / 1000.0
    val deltaReadTimeSeconds = (deltaReadCompletedAt - deltaReadStart) / 1000.0
    val aggTime = pureAggregationTime
    val transformTime =
      (deltaWriteCompletedAt - aggregationCompletedAt) / 1000.0
    val dbWriteTimeTotal =
      (dbWriteCompletedAt - deltaWriteCompletedAt) / 1000.0 + connectionTimeWriteTime

    LogSep.section()
    // logger.info("Batch30Minute job complete", Map(
    //   "status" -> "SUCCESS",
    //   "totalTimeSec" -> f"$totalExecutionTime%.2f",
    //   "dbMetadataReadSec" -> f"$dbReadTimeSeconds%.2f",
    //   "dbMetadataReadPct" -> f"${dbReadTimeSeconds/totalExecutionTime*100}%.1f%%",
    //   "bronzeDeltaReadSec" -> f"$deltaReadTimeSeconds%.2f",
    //   "bronzeDeltaReadPct" -> f"${deltaReadTimeSeconds/totalExecutionTime*100}%.1f%%",
    //   "bronzeDeltaTables" -> "11 5-min tables",
    //   "aggregationSec" -> f"$aggTime%.2f",
    //   "aggregationPct" -> f"${aggTime/totalExecutionTime*100}%.1f%%",
    //   "aggregationCount" -> "11 30-min aggregations",
    //   "transformationSec" -> f"$transformTime%.2f",
    //   "transformationPct" -> f"${transformTime/totalExecutionTime*100}%.1f%%",
    //   "dbWriteSec" -> f"$dbWriteTimeTotal%.2f",
    //   "dbWritePct" -> f"${dbWriteTimeTotal/totalExecutionTime*100}%.1f%%",
    //   "dbWriteTables" -> s"${writeOperations.size + connectionTimeWriteOperations.size} tables",
    //   "readThroughput" -> f"${11.0 / deltaReadTimeSeconds}%.2f tables/sec",
    //   "writeSuccessRate" -> f"${(writeSummary.successfulOperations + connectionTimeWriteSummary.successfulOperations).toDouble / (writeOperations.size + connectionTimeWriteOperations.size) * 100}%.1f%%",
    //   "writeSuccessCount" -> s"${writeSummary.successfulOperations + connectionTimeWriteSummary.successfulOperations}/${writeOperations.size + connectionTimeWriteOperations.size}",
    //   "avgAggregationSec" -> f"${aggTime / aggregations.size}%.3f",
    //   "timeWindow" -> s"${timeBoundaries.lowerBoundString} to ${timeBoundaries.upperBoundString}",
    //   "date" -> timeBoundaries.dateToCheck,
    //   "hour" -> timeBoundaries.hourToCheck.toString
    // ))
    log.logInfo(
      """═══════════════════════════════════════════════════════════════════════
        |Batch30Minute job finished successfully [OK]
        |═══════════════════════════════════════════════════════════════════════
        |
        | EXECUTION TIMING:
        |  >> total_duration: {} sec
        |  >> time_window: {}
        |  >> date: {} | hour: {}
        |
        | DATABASE METADATA READ:
        |  >> duration: {} sec ({} of total)
        |
        | BRONZE DELTA LAKE READS:
        |  >> duration: {} sec ({} of total)
        |  >> tables_read: {}
        |  >> throughput: {} tables/sec
        |
        | AGGREGATIONS (30-minute):
        |  >> duration: {} sec ({} of total)
        |  >> total_aggregations: {}
        |  >> avg_per_aggregation: {} sec
        |
        | TRANSFORMATIONS:
        |  >> duration: {} sec ({} of total)
        |
        | DATABASE WRITES (PostgreSQL):
        |  >> duration: {} sec ({} of total)
        |  >> tables_written: {}
        |  >> success_rate: {} ({})
        |
        |═══════════════════════════════════════════════════════════════════════""".stripMargin,
      f"$totalExecutionTime%.2f",
      s"${timeBoundaries.lowerBoundString} to ${timeBoundaries.upperBoundString}",
      timeBoundaries.dateToCheck,
      timeBoundaries.hourToCheck.toString,
      f"$dbReadTimeSeconds%.2f",
      f"${dbReadTimeSeconds / totalExecutionTime * 100}%.1f%%",
      f"$deltaReadTimeSeconds%.2f",
      f"${deltaReadTimeSeconds / totalExecutionTime * 100}%.1f%%",
      "11 5-min tables",
      f"${11.0 / deltaReadTimeSeconds}%.2f",
      f"$aggTime%.2f",
      f"${aggTime / totalExecutionTime * 100}%.1f%%",
      "11 30-min aggregations",
      f"${aggTime / aggregations.size}%.3f",
      f"$transformTime%.2f",
      f"${transformTime / totalExecutionTime * 100}%.1f%%",
      f"$dbWriteTimeTotal%.2f",
      f"${dbWriteTimeTotal / totalExecutionTime * 100}%.1f%%",
      s"${writeOperations.size + connectionTimeWriteOperations.size} tables",
      f"${(writeSummary.successfulOperations + connectionTimeWriteSummary.successfulOperations).toDouble / (writeOperations.size + connectionTimeWriteOperations.size) * 100}%.1f%%",
      s"${writeSummary.successfulOperations + connectionTimeWriteSummary.successfulOperations}/${writeOperations.size + connectionTimeWriteOperations.size}"
    )
    LogSep.section()
  }
}
