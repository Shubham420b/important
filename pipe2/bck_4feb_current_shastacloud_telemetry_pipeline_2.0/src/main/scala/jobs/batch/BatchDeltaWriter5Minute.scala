package shasta.telemetry.datapipeline;
package jobs.batch;

import org.slf4j.Logger
import java.time.LocalDateTime
import org.apache.spark.sql.types._
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions.{col, hour, lit, to_date}
import org.apache.spark.sql.catalyst.util.DateTimeUtils.currentTimestamp

import scala.concurrent.{Await, ExecutionContextExecutor, Future}
import scala.concurrent.duration._

import di.Container
import utils.common.TimeBucket
import utils.logging.Slf4jLogger._
import utils.logging.LogSep
import utils.logging.PipelineLoggerExtensions.{LoggerOps, RichLogger}
import infrastructure.config.EnvConfig
import infrastructure.repositories.database.DatabaseClient
import infrastructure.repositories.delta.{
  CacheMetadata,
  DeltaLocation,
  DeltaClient,
  DeltaTableCatalog,
  DeltaPathRegistry
}
import DeltaTableCatalog.{
  DeltaLake5MinInternal,
  DeltaLake5Min,
  deltaPath,
  deltaPrefix,
  deltaTable
}
import infrastructure.repositories.database.{
  OrganizationRepository,
  VenueRepository,
  InfrastructureRepository,
  ClientRepository,
  AlertRepository
}
import core.services.ParallelExecutor
import core.services.aggregations.{AggregationEngine, BatchAggregations}

class BatchDeltaWriter5Minute(container: Container) {
  val log: Logger = container.log.forName("[DeltaWriter5Min]")
  val jobSubmittedAt: LocalDateTime = container.jobSubmittedAt
  val envConfig: EnvConfig = container.envConfig
  val spark: SparkSession = container.spark
  val dbClient: DatabaseClient = container.dbClient
  val deltaClient: DeltaClient = container.deltaClient
  val deltaCheckpointPrefix: String = envConfig.DELTALAKE_CHECKPOINT_PREFIX
  val deltaBatchAgg = BatchAggregations(container)
  val aggEngine = AggregationEngine(container.config)
  val parallelExec = ParallelExecutor(container.config)

  private val sourceBucketName: String = envConfig.BRONZE_BUCKET
  private val sourceTimePrefix: String = envConfig.TIME_PREFIX_5M
  private val cacheBucketName: String = envConfig.CACHE_BUCKET
  private val cacheTimePrefix: String = envConfig.TIME_PREFIX_5M
  private val destinationBucketName: String = envConfig.SILVER_BUCKET
  private val destinationTimePrefix: String = envConfig.TIME_PREFIX_5M

  private val timeBoundaries: TimeBucket = TimeBucket.timeBoundaries(jobSubmittedAt, "5-minute delta", 5)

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

  // Delta Table Configuration for Cache layer
  private val cacheDeltaLocation = DeltaLocation(
    bucketName = cacheBucketName,
    timePrefix = cacheTimePrefix,
    tablePrefix = s"cache_${deltaPrefix(envConfig.DEPLOYMENT_ENV)}"
  )

  // Delta Table Configuration for Destination layer
  private val destinationDeltaLocation = DeltaLocation(
    bucketName = destinationBucketName,
    timePrefix = destinationTimePrefix,
    tablePrefix = deltaPrefix(envConfig.DEPLOYMENT_ENV)
  )
  
  private val sourcePathRegistry = DeltaPathRegistry(
    sourceDeltaLocation,
    Some(cacheDeltaLocation)
  )
  
  private val destinationPathRegistry = DeltaPathRegistry(
    destinationDeltaLocation,
    None
  )
  
  private val sourcePaths = sourcePathRegistry.bronzePaths
  private val cachePaths = sourcePathRegistry.cachePaths
  private val silverPaths = destinationPathRegistry.silverPaths

  val organizationRepo: OrganizationRepository = container.repos.orgRepo
  val venueRepo: VenueRepository = container.repos.venueRepo
  val infraRepo: InfrastructureRepository = container.repos.infraRepo
  val clientRepo: ClientRepository = container.repos.clientRepo
  val alertsRepo: AlertRepository = container.repos.alertRepo

  val currentOrgStateDB: DataFrame = organizationRepo.fetchCurrentOrgState
  val currentVenueStateDB: DataFrame = venueRepo.fetchCurrentVenueState
  val currentInfraStateDB: DataFrame = infraRepo.fetchCurrentInfraState
  val clientNicknameDB: DataFrame = clientRepo.fetchClientNickname
  val activeAlarmsDB: DataFrame = alertsRepo.fetchActiveAlarms

  def startExecution(
      cachedBronzeData: Option[Map[String, DataFrame]] = None,
      overrideSourceConfig: Option[DeltaLocation] = None
  ): Unit = {
    val jobTimer = log.startTimer("DeltaWriter 5-Minute Job")
    val window =
      s"${timeBoundaries.lowerBoundString} to ${timeBoundaries.upperBoundString}"

    log.logJobStart("DeltaWriter 5-minute batch", window)

    val executionStartedAt = System.currentTimeMillis()

    val activeSourceConfig = overrideSourceConfig.getOrElse(sourceDeltaLocation)
    val usingCacheConfig = overrideSourceConfig.isDefined
    val usingCacheData = cachedBronzeData.isDefined

    if (usingCacheData) {
      log.logInfo(
        "Using in-memory cached DataFrame objects (cache optimization enabled)"
      )
    } else if (usingCacheConfig) {
      log.logInfo("Reading from Delta Lake cache bucket >> Cache path override")
    }

    val sourceDeltalakeCondition =
      s"""
         |dt = '${timeBoundaries.dateToCheck}' and
         |hr = '${timeBoundaries.hourToCheck}' and
         |ts >= '${timeBoundaries.lowerBoundString}' and
         |ts < '${timeBoundaries.upperBoundString}'
         |""".stripMargin

    val deltaReadTimer = log.startTimer("Delta Lake Reads")
    val deltaReadStart = System.currentTimeMillis()
    log.logMemoryUsage("pre-delta-read")

    val (
      infraUnitDeltaResult,
      infraLinkStateDeltaResult,
      infraRadiosDeltaResult,
      infraInterfaceDeltaResult,
      infraSSIDsDeltaResult,
      infraUserdeviceDeltaResult,
      infraConnectionDeltaResult,
      infraNeighbourDeltaResult
    ) = cachedBronzeData match {
      case Some(cache) =>
        log.logInfo("Loading Bronze data from in-memory cache")
        (
          cache.getOrElse("infraUnit", spark.emptyDataFrame),
          cache.getOrElse("infraLinkState", spark.emptyDataFrame),
          cache.getOrElse("infraRadios", spark.emptyDataFrame),
          cache.getOrElse("infraInterfaces", spark.emptyDataFrame),
          cache.getOrElse("infraSSIDs", spark.emptyDataFrame),
          cache.getOrElse("infraUserdevice", spark.emptyDataFrame),
          cache.getOrElse("infraConnection", spark.emptyDataFrame),
          cache.getOrElse("infraNeighbour", spark.emptyDataFrame)
        )

      case None =>
        log.logInfo(
          "Fetching Bronze data from Delta Lake: source={}",
          if (usingCacheConfig) "cache bucket" else "bronze bucket"
        )
        implicit val ec: ExecutionContextExecutor =
          scala.concurrent.ExecutionContext.fromExecutor(
            java.util.concurrent.Executors.newFixedThreadPool(16)
          )

        val futures = Map(
          "unitStats" -> Future {
            deltaClient
              .readFromDeltaLakeSafeWithRepartition(
                deltaPath(activeSourceConfig, BronzeTables.unitStats),
                sourceDeltalakeCondition,
                "InfraUnit"
              )
              .getOrElse(spark.emptyDataFrame)
          },
          "linkstateStats" -> Future {
            deltaClient
              .readFromDeltaLakeSafeWithRepartition(
                deltaPath(activeSourceConfig, BronzeTables.linkstateStats),
                sourceDeltalakeCondition,
                "InfraLinkState"
              )
              .getOrElse(spark.emptyDataFrame)
          },
          "radioStats" -> Future {
            deltaClient
              .readFromDeltaLakeSafeWithRepartition(
                deltaPath(activeSourceConfig, BronzeTables.radioStats),
                sourceDeltalakeCondition,
                "InfraRadios"
              )
              .getOrElse(spark.emptyDataFrame)
          },
          "interfacesStats" -> Future {
            deltaClient
              .readFromDeltaLakeSafeWithRepartition(
                deltaPath(activeSourceConfig, BronzeTables.interfacesStats),
                sourceDeltalakeCondition,
                "InfraInterface"
              )
              .getOrElse(spark.emptyDataFrame)
          },
          "ssidsStats" -> Future {
            deltaClient
              .readFromDeltaLakeSafeWithRepartition(
                deltaPath(activeSourceConfig, BronzeTables.ssidsStats),
                sourceDeltalakeCondition,
                "InfraSSIDs"
              )
              .getOrElse(spark.emptyDataFrame)
          },
          "clientStats" -> Future {
            deltaClient
              .readFromDeltaLakeSafeWithRepartition(
                deltaPath(activeSourceConfig, BronzeTables.userdeviceStats),
                sourceDeltalakeCondition,
                "InfraUserdevice"
              )
              .getOrElse(spark.emptyDataFrame)
          },
          "connectionStats" -> Future {
            deltaClient
              .readFromDeltaLakeSafeWithRepartition(
                deltaPath(activeSourceConfig, BronzeTables.connectionStats),
                sourceDeltalakeCondition,
                "InfraConnection"
              )
              .getOrElse(spark.emptyDataFrame)
          },
          "neighbourStats" -> Future {
            deltaClient
              .readFromDeltaLakeSafeWithRepartition(
                deltaPath(activeSourceConfig, BronzeTables.neighbourStats),
                sourceDeltalakeCondition,
                "InfraNeighbour"
              )
              .getOrElse(spark.emptyDataFrame)
          }
        )

        // Parallel await with timeout protection
        val infraUnitDeltaResult =
          Await.result(futures("unitStats"), 10.minutes)
        val infraLinkStateDeltaResult =
          Await.result(futures("linkstateStats"), 10.minutes)
        val infraRadiosDeltaResult =
          Await.result(futures("radioStats"), 10.minutes)
        val infraInterfaceDeltaResult =
          Await.result(futures("interfacesStats"), 10.minutes)
        val infraSSIDsDeltaResult =
          Await.result(futures("ssidsStats"), 10.minutes)
        val infraUserdeviceDeltaResult =
          Await.result(futures("clientStats"), 10.minutes)
        val infraConnectionDeltaResult =
          Await.result(futures("connectionStats"), 10.minutes)
        val infraNeighbourDeltaResult =
          Await.result(futures("neighbourStats"), 10.minutes)

        (
          infraUnitDeltaResult,
          infraLinkStateDeltaResult,
          infraRadiosDeltaResult,
          infraInterfaceDeltaResult,
          infraSSIDsDeltaResult,
          infraUserdeviceDeltaResult,
          infraConnectionDeltaResult,
          infraNeighbourDeltaResult
        )
    }

    deltaReadTimer.stop()
    val deltaReadCompletedAt = System.currentTimeMillis()
    val deltaReadTimeSeconds = deltaReadTimer.elapsed() / 1000.0

    if (usingCacheData) {
      log.logInfo(
        "Bronze data loaded from in-memory cache (skipped Delta Lake reads)"
      )
    } else {
      val source = if (usingCacheConfig) "cache bucket" else "Bronze bucket"
      val throughput =
        if (deltaReadTimeSeconds > 0) (8.0 / deltaReadTimeSeconds) else 0.0
      log.logInfo(
        "Delta Lake read summary: source={}, tables=8, durationSec={}, throughputTablesPerSec={}",
        source,
        f"$deltaReadTimeSeconds%.2f",
        f"$throughput%.1f"
      )
    }
    log.logMemoryUsage("post-delta-read")

    val dbReadTimer = log.startTimer("Database Metadata Reads")
    log.logInfo("Fetching metadata from database >> Tables: 5")

    val dbReadStart = System.currentTimeMillis()

    val orgStateDF: DataFrame = currentOrgStateDB
      .withColumn(
        "ts",
        lit(currentTimestamp).cast(TimestampType)
      )
      .select(
        to_date(col("ts")).alias("dt"),
        hour(col("ts")).cast(ByteType).alias("hr"),
        col("*")
      )

    val venueStateDF: DataFrame = currentVenueStateDB
      .withColumn(
        "ts",
        lit(currentTimestamp).cast(TimestampType)
      )
      .select(
        to_date(col("ts")).alias("dt"),
        hour(col("ts")).cast(ByteType).alias("hr"),
        col("*")
      )

    val infraStateDF: DataFrame = currentInfraStateDB
      .withColumn(
        "infra_category",
        col("infra_category").cast(ByteType)
      )
      .withColumn(
        "ts",
        lit(currentTimestamp).cast(TimestampType)
      )
      .select(
        to_date(col("ts")).alias("dt"),
        hour(col("ts")).cast(ByteType).alias("hr"),
        col("*")
      )

    var clientNicknameDF: DataFrame = clientNicknameDB
      .select("*")

    var activeAlarmsDF: DataFrame = activeAlarmsDB
      .withColumn(
        "ts",
        lit(timeBoundaries.lowerBoundString).cast(TimestampType)
      )
      .select(
        "*"
      )

    dbReadTimer.stop()
    log.logInfo(
      "Metadata database read summary: tables=5, durationSec={}",
      f"${dbReadTimer.elapsed() / 1000.0}%.2f"
    )

    LogSep.section("PARALLEL AGGREGATIONS - BatchAggregations")
    log.logInfo(
      "Running parallel aggregations: implementation=BatchAggregations, threadSafe=true, stateless=true"
    )

    val aggregationStart = System.currentTimeMillis()

    val aggContext = BatchAggregations.AggregationContext(
      infraUnitDF = infraUnitDeltaResult,
      infraLinkStateDF = infraLinkStateDeltaResult,
      infraRadiosDF = infraRadiosDeltaResult,
      infraInterfacesDF = infraInterfaceDeltaResult,
      infraSSIDsDF = infraSSIDsDeltaResult,
      infraUserdeviceDF = infraUserdeviceDeltaResult,
      infraConnectionDF = infraConnectionDeltaResult,
      infraNeighbourDF = infraNeighbourDeltaResult,
      orgStateDF = orgStateDF,
      venueStateDF = venueStateDF,
      infraStateDF = infraStateDF,
      activeAlarmsDF = activeAlarmsDF,
      clientNicknameDF = clientNicknameDF,
      windowTime = envConfig.WINDOW_TIME_5M,
      timeBoundaries = timeBoundaries
    )(spark)

    log.logInfo("Step 1: Executing base aggregations in parallel")
    val baseAggregationStart = System.currentTimeMillis()
    val baseAggTimer = log.startTimer("Base Aggregations")

    val aggregations = Map(
      "infraUnit" -> (() => {
        val startTime = System.currentTimeMillis()
        val result = deltaBatchAgg.aggregateInfrastructureUnit(
          infraUnitDeltaResult,
          envConfig.WINDOW_TIME_5M
        )
        val elapsed = System.currentTimeMillis() - startTime
        val metrics = AggregationEngine.AggregationMetrics(
          "InfraUnit",
          elapsed,
          result.rdd.getNumPartitions
        )
        log.logDebug("InfraUnit aggregation completed: durationMs={}", elapsed)
        (result, metrics)
      }),
      "infraLinkState" -> (() => {
        val startTime = System.currentTimeMillis()
        val result = deltaBatchAgg.aggregateInfrastructureLinkState(
          infraLinkStateDeltaResult,
          envConfig.WINDOW_TIME_5M
        )
        val elapsed = System.currentTimeMillis() - startTime
        val metrics = AggregationEngine.AggregationMetrics(
          "InfraLinkState",
          elapsed,
          result.rdd.getNumPartitions
        )
        log.logDebug(
          "InfraLinkState aggregation completed: durationMs={}",
          elapsed
        )
        (result, metrics)
      }),
      "infraRadios" -> (() => {
        val startTime = System.currentTimeMillis()
        val result = deltaBatchAgg.aggregateInfrastructureRadios(
          infraRadiosDeltaResult,
          envConfig.WINDOW_TIME_5M
        )
        val elapsed = System.currentTimeMillis() - startTime
        val metrics = AggregationEngine.AggregationMetrics(
          "InfraRadios",
          elapsed,
          result.rdd.getNumPartitions
        )
        log.logDebug(
          "InfraRadios aggregation completed: durationMs={}",
          elapsed
        )
        (result, metrics)
      }),
      "infraInterfaces" -> (() => {
        val startTime = System.currentTimeMillis()
        val result = deltaBatchAgg.aggregateInfrastructureInterfaces(
          infraInterfaceDeltaResult,
          envConfig.WINDOW_TIME_5M
        )
        val elapsed = System.currentTimeMillis() - startTime
        val metrics = AggregationEngine.AggregationMetrics(
          "InfraInterfaces",
          elapsed,
          result.rdd.getNumPartitions
        )
        log.logDebug(
          "InfraInterfaces aggregation completed: durationMs={}",
          elapsed
        )
        (result, metrics)
      }),
      "infraSSIDs" -> (() => {
        val startTime = System.currentTimeMillis()
        val result = deltaBatchAgg.aggregateInfrastructureSSIDs(
          infraSSIDsDeltaResult,
          envConfig.WINDOW_TIME_5M
        )
        val elapsed = System.currentTimeMillis() - startTime
        val metrics = AggregationEngine.AggregationMetrics(
          "InfraSSIDs",
          elapsed,
          result.rdd.getNumPartitions
        )
        log.logDebug("InfraSSIDs aggregation completed: durationMs={}", elapsed)
        (result, metrics)
      }),
      "infraUserdevices" -> (() => {
        val startTime = System.currentTimeMillis()
        val result = deltaBatchAgg.aggregateInfrastructureUserdevices(
          infraUserdeviceDeltaResult,
          clientNicknameDF,
          envConfig.WINDOW_TIME_5M
        )
        val elapsed = System.currentTimeMillis() - startTime
        val metrics = AggregationEngine.AggregationMetrics(
          "InfraUserdevices",
          elapsed,
          result.rdd.getNumPartitions
        )
        log.logDebug(
          "InfraUserdevices aggregation completed: durationMs={}",
          elapsed
        )
        (result, metrics)
      }),
      "infraConnection" -> (() => {
        val startTime = System.currentTimeMillis()
        val result = deltaBatchAgg.aggregateInfrastructureStatus(
          infraConnectionDeltaResult
        )
        val elapsed = System.currentTimeMillis() - startTime
        val metrics = AggregationEngine.AggregationMetrics(
          "InfraConnection",
          elapsed,
          result.rdd.getNumPartitions
        )
        log.logDebug(
          "InfraConnection aggregation completed: durationMs={}",
          elapsed
        )
        (result, metrics)
      }),
      "infraNeighbour" -> (() => {
        val startTime = System.currentTimeMillis()
        val result = deltaBatchAgg.aggregateInfrastructureNeighbour(
          infraNeighbourDeltaResult,
          envConfig.WINDOW_TIME_5M
        )
        val elapsed = System.currentTimeMillis() - startTime
        val metrics = AggregationEngine.AggregationMetrics(
          "InfraNeighbour",
          elapsed,
          result.rdd.getNumPartitions
        )
        log.logDebug(
          "InfraNeighbour aggregation completed: durationMs={}",
          elapsed
        )
        (result, metrics)
      })
    )

    val baseAggregationResults = aggEngine.executeAggregationsInParallel(aggregations)

    val aggregatedInfraUnitDF = baseAggregationResults
      .get("infraUnit")
      .map(_._1)
      .getOrElse(spark.emptyDataFrame)
    val aggregatedInfraLinkStateDF = baseAggregationResults
      .get("infraLinkState")
      .map(_._1)
      .getOrElse(spark.emptyDataFrame)
    val aggregatedInfraRadiosDF = baseAggregationResults
      .get("infraRadios")
      .map(_._1)
      .getOrElse(spark.emptyDataFrame)
    val aggregatedInfraInterfacesDF = baseAggregationResults
      .get("infraInterfaces")
      .map(_._1)
      .getOrElse(spark.emptyDataFrame)
    val aggregatedInfraSSIDsDF = baseAggregationResults
      .get("infraSSIDs")
      .map(_._1)
      .getOrElse(spark.emptyDataFrame)
    val aggregatedInfraUserDevicesDF = baseAggregationResults
      .get("infraUserdevices")
      .map(_._1)
      .getOrElse(spark.emptyDataFrame)
    val aggregatedInfraConnectionDF = baseAggregationResults
      .get("infraConnection")
      .map(_._1)
      .getOrElse(spark.emptyDataFrame)
    val aggregatedInfraNeighbourDF = baseAggregationResults
      .get("infraNeighbour")
      .map(_._1)
      .getOrElse(spark.emptyDataFrame)

    baseAggTimer.stop()
    val baseAggregationEnd = System.currentTimeMillis()
    log.logInfo(
      "Base aggregation summary: aggregations={}, durationSec={}",
      aggregations.size,
      f"${baseAggTimer.elapsed() / 1000.0}%.2f"
    )
    log.logMemoryUsage("post-base-aggregations")

    log.logInfo("Step 2: Building final stats from base aggregations >> Phase: Transformation")
    val finalStatsTimer = log.startTimer("Final Stats")
    val finalStatsStart = System.currentTimeMillis()

    val finalStatsAggregations = Map(
      "orgStats" -> (() => {
        val startTime = System.currentTimeMillis()
        val result = deltaBatchAgg.getOrganizationStats(
          orgStateDF,
          venueStateDF,
          aggregatedInfraConnectionDF,
          aggregatedInfraUserDevicesDF,
          activeAlarmsDF,
          envConfig.WINDOW_TIME_5M,
          timeBoundaries
        )
        val metrics = AggregationEngine.AggregationMetrics(
          "OrganizationStats",
          System.currentTimeMillis() - startTime,
          result.rdd.getNumPartitions
        )
        (result, metrics)
      }),
      "venueStats" -> (() => {
        val startTime = System.currentTimeMillis()
        val result = deltaBatchAgg.getVenueStats(
          venueStateDF,
          aggregatedInfraConnectionDF,
          aggregatedInfraUserDevicesDF,
          activeAlarmsDF,
          timeBoundaries
        )
        val metrics = AggregationEngine.AggregationMetrics(
          "VenueStats",
          System.currentTimeMillis() - startTime,
          result.rdd.getNumPartitions
        )
        (result, metrics)
      }),
      "infraStats" -> (() => {
        val startTime = System.currentTimeMillis()
        val result = deltaBatchAgg.getInfrastructureStats(
          aggregatedInfraUnitDF,
          aggregatedInfraConnectionDF,
          aggregatedInfraRadiosDF,
          aggregatedInfraInterfacesDF,
          aggregatedInfraSSIDsDF,
          aggregatedInfraUserDevicesDF,
          infraStateDF
        )
        val metrics = AggregationEngine.AggregationMetrics(
          "InfrastructureStats",
          System.currentTimeMillis() - startTime,
          result.rdd.getNumPartitions
        )
        (result, metrics)
      }),
      "infraRadioStats" -> (() => {
        val startTime = System.currentTimeMillis()
        val result = deltaBatchAgg.getInfrastructureRadioStats(
          aggregatedInfraRadiosDF,
          aggregatedInfraSSIDsDF,
          aggregatedInfraUserDevicesDF
        )
        val metrics = AggregationEngine.AggregationMetrics(
          "InfraRadioStats",
          System.currentTimeMillis() - startTime,
          result.rdd.getNumPartitions
        )
        (result, metrics)
      }),
      "infraBssidStats" -> (() => {
        val startTime = System.currentTimeMillis()
        val result = deltaBatchAgg.getInfrastructureBSSIDsStats(
          aggregatedInfraSSIDsDF,
          aggregatedInfraUserDevicesDF,
          venueStateDF
        )
        val metrics = AggregationEngine.AggregationMetrics(
          "InfraBSSIDStats",
          System.currentTimeMillis() - startTime,
          result.rdd.getNumPartitions
        )
        (result, metrics)
      }),
      "networkStats" -> (() => {
        val startTime = System.currentTimeMillis()
        val result = deltaBatchAgg.getNetworkStatsDF(
          aggregatedInfraSSIDsDF,
          aggregatedInfraUserDevicesDF,
          venueStateDF
        )
        val metrics = AggregationEngine.AggregationMetrics(
          "NetworkStats",
          System.currentTimeMillis() - startTime,
          result.rdd.getNumPartitions
        )
        (result, metrics)
      }),
      "networkStatsByBand" -> (() => {
        val startTime = System.currentTimeMillis()
        val result = deltaBatchAgg.getNetworkStatsByBandDF(
          aggregatedInfraSSIDsDF,
          aggregatedInfraUserDevicesDF,
          venueStateDF
        )
        val metrics = AggregationEngine.AggregationMetrics(
          "NetworkStatsByBand",
          System.currentTimeMillis() - startTime,
          result.rdd.getNumPartitions
        )
        (result, metrics)
      }),
      "networkStatsByInfraBand" -> (() => {
        val startTime = System.currentTimeMillis()
        val result = deltaBatchAgg.getNetworkStatsByInfraBandDF(
          aggregatedInfraSSIDsDF,
          aggregatedInfraUserDevicesDF,
          venueStateDF
        )
        val metrics = AggregationEngine.AggregationMetrics(
          "NetworkStatsByInfraBand",
          System.currentTimeMillis() - startTime,
          result.rdd.getNumPartitions
        )
        (result, metrics)
      }),
      "networkStatsByVenue" -> (() => {
        val startTime = System.currentTimeMillis()
        val result = deltaBatchAgg.getNetworkStatsByVenuesDF(
          aggregatedInfraSSIDsDF,
          aggregatedInfraUserDevicesDF,
          venueStateDF
        )
        val metrics = AggregationEngine.AggregationMetrics(
          "NetworkStatsByVenue",
          System.currentTimeMillis() - startTime,
          result.rdd.getNumPartitions
        )
        (result, metrics)
      }),
      "clientState" -> (() => {
        val startTime = System.currentTimeMillis()
        val result = deltaBatchAgg.getUserDeviceState(
          aggregatedInfraUserDevicesDF
        )
        val metrics = AggregationEngine.AggregationMetrics(
          "ClientState",
          System.currentTimeMillis() - startTime,
          result.rdd.getNumPartitions
        )
        (result, metrics)
      }),
      "clientStats" -> (() => {
        val startTime = System.currentTimeMillis()
        val result = deltaBatchAgg.getUserDeviceStats(
          aggregatedInfraUserDevicesDF
        )
        val metrics = AggregationEngine.AggregationMetrics(
          "ClientStats",
          System.currentTimeMillis() - startTime,
          result.rdd.getNumPartitions
        )
        (result, metrics)
      }),
      "infraNeighbourStats" -> (() => {
        val result = aggregatedInfraNeighbourDF
        val metrics = AggregationEngine.AggregationMetrics(
          "InfraNeighbourStats",
          0L,
          result.rdd.getNumPartitions
        )
        (result, metrics)
      })
    )

    val finalStatsResults = aggEngine.executeAggregationsInParallel(finalStatsAggregations)

    val organizationStatsDF = finalStatsResults
      .get("orgStats")
      .map(_._1)
      .getOrElse(spark.emptyDataFrame)
    val venueStatsDF = finalStatsResults
      .get("venueStats")
      .map(_._1)
      .getOrElse(spark.emptyDataFrame)
    val infraStatsDF = finalStatsResults
      .get("infraStats")
      .map(_._1)
      .getOrElse(spark.emptyDataFrame)
    val infraStatsByRadioDF = finalStatsResults
      .get("infraRadioStats")
      .map(_._1)
      .getOrElse(spark.emptyDataFrame)
    val infraStatsByBSSIDsDF = finalStatsResults
      .get("infraBssidStats")
      .map(_._1)
      .getOrElse(spark.emptyDataFrame)
    val networkStatsDF = finalStatsResults
      .get("networkStats")
      .map(_._1)
      .getOrElse(spark.emptyDataFrame)
    val networkStatsByBandDF = finalStatsResults
      .get("networkStatsByBand")
      .map(_._1)
      .getOrElse(spark.emptyDataFrame)
    val networkStatsByInfraBandDF = finalStatsResults
      .get("networkStatsByInfraBand")
      .map(_._1)
      .getOrElse(spark.emptyDataFrame)
    val networkStatsByVenuesDF = finalStatsResults
      .get("networkStatsByVenue")
      .map(_._1)
      .getOrElse(spark.emptyDataFrame)
    val clientStateDF = finalStatsResults
      .get("clientState")
      .map(_._1)
      .getOrElse(spark.emptyDataFrame)
    val clientStatsDF = finalStatsResults
      .get("clientStats")
      .map(_._1)
      .getOrElse(spark.emptyDataFrame)
    val infraNeighbourStatsDF = finalStatsResults
      .get("infraNeighbourStats")
      .map(_._1)
      .getOrElse(spark.emptyDataFrame)

    finalStatsTimer.stop()
    val finalStatsEnd = System.currentTimeMillis()
    log.logInfo(
      "Final stats summary: aggregations={}, durationSec={}",
      finalStatsAggregations.size,
      f"${finalStatsTimer.elapsed() / 1000.0}%.2f"
    )

    val aggregationEnd = System.currentTimeMillis()
    val pureAggregationTime = (aggregationEnd - aggregationStart) / 1000.0

    LogSep.subsection("AGGREGATION PHASE COMPLETE")

    log.logInfo(
      "Aggregation time summary: totalSec={}, step1BaseAggSec={}, step2DerivedAggSec={}, totalAggregations={}",
      f"$pureAggregationTime%.2f",
      f"${(baseAggregationEnd - baseAggregationStart) / 1000.0}%.2f",
      f"${(finalStatsEnd - finalStatsStart) / 1000.0}%.2f",
      aggregations.size
    )

    log.logMemoryUsage("post-all-aggregations")

    val aggregationCompletedAt = System.currentTimeMillis()

    LogSep.subsection("WRITE PHASE - Delta Lake Silver Layer")

    log.logInfo("Delta Lake Silver layer write operations starting >> Tables: 2")
    val writeTimer = log.startTimer("Silver Write")
    val writeStart = System.currentTimeMillis()

    val writeOperations = List(
      () => deltaClient.writeToDeltaSilver(infraStatsDF, silverPaths.infraStats),
      () => deltaClient.writeToDeltaSilver(clientStatsDF, silverPaths.clientStats)
      // () =>
      //   batchWriteToDeltaLake(
      //     orgStateDF,
      //     Seq("dt", "hr"),
      //     orgStateDestPath,
      //     SilverTables.orgState,
      //     deltalakeCheckpointPrefix
      //   ),
      // () =>
      //   batchWriteToDeltaLake(
      //     venueStateDF,
      //     Seq("dt", "hr"),
      //     venueStateDestPath,
      //     SilverTables.currentVenueStateDB,
      //     deltalakeCheckpointPrefix
      //   ),
      // () =>
      //   batchWriteToDeltaLake(
      //     infraStateDF,
      //     Seq("dt", "hr"),
      //     infraStateDestPath,
      //     SilverTables.currentInfraStateDB,
      //     deltalakeCheckpointPrefix
      //   ),
      // () =>
      //   batchWriteToDeltaLake(
      //     organizationStatsDF,
      //     Seq("dt", "hr"),
      //     orgStatsDestPath,
      //     SilverTables.orgStats,
      //     deltalakeCheckpointPrefix
      //   ),
      // () =>
      //   batchWriteToDeltaLake(
      //     venueStatsDF,
      //     Seq("dt", "hr"),
      //     venueStatsDestPath,
      //     SilverTables.venueStats,
      //     deltalakeCheckpointPrefix
      //   ),
      // () =>
      //   batchWriteToDeltaLake(
      //     infraStatsByRadioDF,
      //     Seq("dt", "hr"),
      //     infraRadioStatsDestPath,
      //     SilverTables.infraRadioStats,
      //     deltalakeCheckpointPrefix
      //   ),
      // () =>
      //   batchWriteToDeltaLake(
      //     infraStatsByBSSIDsDF,
      //     Seq("dt", "hr"),
      //     infraBssidStatsDestPath,
      //     SilverTables.infraBssidStats,
      //     deltalakeCheckpointPrefix
      //   ),
      // () =>
      //   batchWriteToDeltaLake(
      //     networkStatsDF,
      //     Seq("dt", "hr"),
      //     networkStatsDestPath,
      //     SilverTables.networkStats,
      //     deltalakeCheckpointPrefix
      //   ),
      // () =>
      //   batchWriteToDeltaLake(
      //     networkStatsByBandDF,
      //     Seq("dt", "hr"),
      //     networkStatsByBandDestPath,
      //     SilverTables.networkStatsByBand,
      //     deltalakeCheckpointPrefix
      //   ),
      // () =>
      //   batchWriteToDeltaLake(
      //     networkStatsByInfraBandDF,
      //     Seq("dt", "hr"),
      //     networkStatsByInfraBandDestPath,
      //     SilverTables.networkStatsByInfraBand,
      //     deltalakeCheckpointPrefix
      //   ),
      // () =>
      //   batchWriteToDeltaLake(
      //     networkStatsByVenuesDF,
      //     Seq("dt", "hr"),
      //     networkStatsByVenueDestPath,
      //     SilverTables.networkStatsByVenue,
      //     deltalakeCheckpointPrefix
      //   ),
      // () =>
      //   batchWriteToDeltaLake(
      //     clientStateDF,
      //     Seq("dt", "hr"),
      //     clientStateDestPath,
      //     SilverTables.clientState,
      //     deltalakeCheckpointPrefix
      //   ),
      // () =>
      //   batchWriteToDeltaLake(
      //     infraNeighbourStatsDF,
      //     Seq("dt", "hr"),
      //     infraNeighbourStatsDestPath,
      //     SilverTables.infraNeighbourStats,
      //     deltalakeCheckpointPrefix
      //   )
    )

    val writeSummary = parallelExec.executeParallel(writeOperations)

    val deltaWriteCompletedAt = System.currentTimeMillis()
    writeTimer.stop()
    val silverWriteTime = writeTimer.elapsed() / 1000.0

    log.logInfo(
      "Silver write summary: tables={}, successful={}, failed={}, durationSec={}",
      writeOperations.size,
      writeSummary.successfulOperations,
      writeSummary.failedOperations,
      f"$silverWriteTime%.2f"
    )

    writeSummary.printSummary(log)

    val successCount = writeSummary.successfulOperations
    val failureCount = writeSummary.failedOperations

    jobTimer.stop()
    val executionCompletedAt = System.currentTimeMillis()

    val totalExecutionTime = jobTimer.elapsed() / 1000.0
    val deltaReadTime =
      if (usingCacheData) 0.0
      else (deltaReadCompletedAt - deltaReadStart) / 1000.0
    val dbReadTime = (aggregationStart - deltaReadCompletedAt) / 1000.0
    val aggTime = pureAggregationTime
    val writeTime = silverWriteTime

    LogSep.section("JOB SUMMARY - DeltaWriter 5-Minute")
    val cacheStatus =
      if (usingCacheData) "in-memory cache"
      else if (usingCacheConfig) "cache bucket"
      else "bronze bucket"
    log.logJobComplete("DeltaWriter 5-Minute Job", jobTimer.elapsed())
    log.logInfo(
      """Job execution breakdown [OK]
        |  >> totalExecution: {} sec
        |  >> deltaRead: {} sec
        |  >> dbRead: {} sec
        |  >> aggregation: {} sec
        |  >> silverWrite: {} sec
        |  >> cacheSource: {}""".stripMargin,
      f"$totalExecutionTime%.2f",
      f"$deltaReadTime%.2f",
      f"$dbReadTime%.2f",
      f"$aggTime%.2f",
      f"$writeTime%.2f",
      cacheStatus
    )
    log.logMemoryUsage("pipeline-end")
  }

  def executeWithCache(cacheMetadata: Option[CacheMetadata]): Unit = {
    cacheMetadata match {
      case Some(meta) if !meta.isExpired =>
        log.logInfo(
          "Using Delta Lake cache: ageMinutes={}, cacheId={}",
          meta.ageMinutes,
          meta.cacheId
        )
        startExecution(
          cachedBronzeData = None,
          overrideSourceConfig = Some(cacheDeltaLocation)
        )

      case Some(meta) =>
        log.logWarn(
          "Cache expired - ageMinutes={}, ttlMinutes={}",
          meta.ageMinutes,
          120
        )
        startExecution()

      case None =>
        log.logInfo("No cache available >> Using Bronze Delta Tables")
        startExecution()
    }
  }
}
