package shasta.telemetry.datapipeline
package jobs.batch

import software.amazon.awssdk.regions.Region
import org.slf4j.Logger
import org.apache.spark.sql.functions._

import java.time.LocalDateTime
import scala.concurrent.ExecutionContext.Implicits.global
import scala.concurrent.Future
import org.apache.spark.sql.streaming.Trigger
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.storage.StorageLevel.MEMORY_AND_DISK_SER
import di.Container
import utils.logging.{LogSep, PipelineLoggerExtensions}
import utils.logging.Slf4jLogger._

import PipelineLoggerExtensions._
import infrastructure.config.EnvConfig
import infrastructure.repositories.delta.{CacheMetadata, DeltaClient, DeltaLocation, DeltaPathRegistry, DeltaTableCatalog}
import infrastructure.repositories.database.{DatabaseClient, DatabaseTableCatalog, InfrastructureRepository, VenueRepository}

import DatabaseTableCatalog.Database5Min
import core.services.ParallelExecutor
import core.services.aggregations.{AggregationEngine, KafkaAggregations}

import DeltaTableCatalog.{DeltaLake5MinInternal, deltaPath, deltaPrefix, deltaTable, BronzeTables5Min, DatabaseTables5Min}
import utils.common.TimeBucket
import infrastructure.messaging.kafka.MskBootstrapResolver
import core.schema.CommonSchema.{CLOUD_HEADER_SCHEMA_CGW, KAFKA_RAW_SCHEMA}
import core.schema.StateSchema.{STATE_PAYLOAD_PARAMS_SCHEMA_CGW, STATE_PAYLOAD_SCHEMA_CGW, STATE_SCHEMA, STATE_SCHEMA_CGW}

import org.apache.spark.sql.types.{ByteType, TimestampType}

class BatchKafkaSource5Minute(container: Container) {
  val log: Logger = container.log.forName("[KafkaSource5Min]")
  val jobSubmittedAt: LocalDateTime = container.jobSubmittedAt
  val envConfig: EnvConfig = container.envConfig
  val spark: SparkSession = container.spark
  val dbClient: DatabaseClient = container.dbClient
  val deltaClient: DeltaClient = container.deltaClient
  val deltaCheckpointPrefix: String = envConfig.DELTALAKE_CHECKPOINT_PREFIX
  val kafkaBatchAgg = KafkaAggregations(container.config)
  val aggEngine = AggregationEngine(container.config)
  val parallelExec = ParallelExecutor(container.config)

  private val destinationBucketName: String = envConfig.BRONZE_BUCKET
  private val destinationTimePrefix: String = envConfig.TIME_PREFIX_5M
  private val cacheBucketName: String = envConfig.CACHE_BUCKET
  private val cacheTimePrefix: String = envConfig.TIME_PREFIX_5M
  private var kafkaStreamState: DataFrame = _
  private var kafkaStreamConnection: DataFrame = _
  var totalStatePayloadProcessed: BigInt = 0
  var totalConnectionPayloadProcessed: BigInt = 0

  private var totalBatchesProcessed: Int = 0
  private var totalWriteFailures: Int = 0
  private var avgBatchProcessingTimeMs: Long = 0
  private var maxBatchProcessingTimeMs: Long = 0

  private val timeBoundaries: TimeBucket = TimeBucket.timeBoundaries(jobSubmittedAt, "5-minute kafka", 5)

  private case class BatchMetrics(
      batchId: Long,
      recordCount: Long,
      totalTimeMs: Long,
      aggregationTimeMs: Long,
      writeTimeMs: Long,
      successfulWrites: Int,
      failedWrites: Int
  ) {
    def logMetrics(): Unit = {
      println(s"""Batch performance metrics:
  batchId=$batchId
  recordsProcessed=$recordCount
  totalTimeMs=$totalTimeMs
  totalTimeSec=${f"${totalTimeMs / 1000.0}%.2f"}
  aggregationTimeMs=$aggregationTimeMs
  aggregationTimeSec=${f"${aggregationTimeMs / 1000.0}%.2f"}
  writeTimeMs=$writeTimeMs
  writeTimeSec=${f"${writeTimeMs / 1000.0}%.2f"}
  successfulWrites=$successfulWrites
  failedWrites=$failedWrites
  throughputRecSec=${if (totalTimeMs > 0) (recordCount * 1000.0 / totalTimeMs).toInt else 0}""")
    }

    def logToMetricsSystem(): Unit = {
      // Integration point for CloudWatch, Prometheus, OTel, etc.
    }
  }

  // Delta Table Configuration for Bronze layer
  private val deltaLocation = DeltaLocation(
    bucketName = destinationBucketName,
    timePrefix = destinationTimePrefix,
    tablePrefix = deltaPrefix(envConfig.DEPLOYMENT_ENV)
  )

  // Delta Table Configuration for Cache layer (temporary fast storage)
  private val cacheDeltaLocation = DeltaLocation(
    bucketName = cacheBucketName,
    timePrefix = cacheTimePrefix, // Same structure as Bronze
    tablePrefix = s"cache_${deltaPrefix(envConfig.DEPLOYMENT_ENV)}" // Prefix to distinguish cache
  )

  private val pathRegistry = DeltaPathRegistry(deltaLocation, Some(cacheDeltaLocation))
  private val bronzePaths = pathRegistry.bronzePaths
  private val cachePaths = pathRegistry.cachePaths.getOrElse(
    throw new IllegalStateException("Cache location not configured")
  )

  val infraRepo: InfrastructureRepository = container.repos.infraRepo
  var currentInfraStateDB: DataFrame = {
    val fetchedDF = infraRepo.fetchCurrentInfraState

    // Handle empty DataFrame case (when database is not available)
    if (fetchedDF.isEmpty || fetchedDF.schema.isEmpty) {
      println("Infrastructure database table is empty or unavailable - creating empty DataFrame with proper schema")
      import org.apache.spark.sql.types._
      val schema = StructType(Array(
        StructField("org_id", IntegerType, nullable = true),
        StructField("venue_id", IntegerType, nullable = true),
        StructField("infra_id", IntegerType, nullable = true),
        StructField("infra_category", ByteType, nullable = true),
        StructField("mac_address", StringType, nullable = true),
        StructField("device_status", StringType, nullable = true)
      ))
      spark.createDataFrame(spark.sparkContext.emptyRDD[org.apache.spark.sql.Row], schema)
    } else {
      fetchedDF.select(
        col("org_id"),
        col("venue_id"),
        col("infra_id"),
        col("infra_category"),
        col("mac_address"),
        col("last_state").alias("device_status")
      )
    }
  }

  private val kafkaCheckpointLocation: String = {
    val timePrefix =
      if (envConfig.TIME_PREFIX_5M.startsWith("/"))
        envConfig.TIME_PREFIX_5M.substring(1)
      else envConfig.TIME_PREFIX_5M
    // Changed from S3 to local file system for testing
    s"/tmp/kafka_checkpoints/${envConfig.DEPLOYMENT_ENV}/${timePrefix}/batch_5min"
  }

  val venueRepo: VenueRepository = container.repos.venueRepo

  val vstackVenueDB: DataFrame = venueRepo.fetchCurrentVenueState
    .select(
      col("org_id"),
      col("venue_id"),
      col("vstack")
    )
    .filter(col("vstack") === "true")
    .drop(col("vstack"))

  def startExecution(writeToCache: Boolean = false): Option[CacheMetadata] = {
    val jobTimer = log.startTimer("Kafka 5-Minute Job")
    val window =
      s"${timeBoundaries.lowerBoundString} to ${timeBoundaries.upperBoundString}"

    println(s"[JobStart] Kafka 5-minute batch | window: $window")

    if (writeToCache) {
      val timePrefix =
        if (cacheTimePrefix.startsWith("/")) cacheTimePrefix.substring(1)
        else cacheTimePrefix
      val cachePath = s"s3a://$cacheBucketName/$timePrefix/"

      val cleanupTimer = log.startTimer("Cache Cleanup")
      println(s"Cleaning old cache before starting: cachePath=$cachePath")
      deltaClient.deleteCache(cachePath)
      cleanupTimer.stop()
    }

    var cacheMetadataResult: Option[CacheMetadata] = None
    val executionStartedAt = System.currentTimeMillis()
    val kafkaBrokerList: String = envConfig.KAFKA_TYPE match {
      case "msk" =>
        MskBootstrapResolver.resolve(
          envConfig.MSK_CLUSTER_ARN,
          Region.of(envConfig.REGION)
        )
      case "kafka" => envConfig.KAFKA_URL
      case other =>
        println(s"[ERROR] Unsupported KAFKA_TYPE: type=$other")
        throw new IllegalArgumentException(
          s"Unsupported KAFKA_TYPE='$other'. Expected 'msk' or 'kafka'."
        )
    }
    val securityProtocol: String =
      if (envConfig.KAFKA_TYPE == "msk") "SSL" else "PLAINTEXT"
    val startingOffset: String = "earliest"  // Changed from "latest" to process all messages from beginning

    println(s"""[Kafka Config]
  type: ${envConfig.KAFKA_TYPE}
  totalBrokers: ${kafkaBrokerList.split(",").length}
  security: $securityProtocol
  checkpointLocation: $kafkaCheckpointLocation
  startingOffsets: $startingOffset""")

    // Common Kafka reader options
    def baseKafkaOptions(
        topic: String,
        groupPrefix: String
    ): Map[String, String] = Map(
      "kafka.bootstrap.servers" -> kafkaBrokerList,
      "kafka.security.protocol" -> securityProtocol,
      "subscribe" -> topic,
      "includeHeaders" -> "true",
      "startingOffsets" -> startingOffset,
      "failOnDataLoss" -> "false",
      "groupIdPrefix" -> groupPrefix,
      "maxOffsetsPerTrigger" -> "1000000",
      "fetchOffset.numRetries" -> "3",
      "fetchOffset.retryIntervalMs" -> "1000",
      "minPartitions" -> "50",
      "kafka.fetch.min.bytes" -> "10485760",
      "kafka.fetch.max.wait.ms" -> "500",
      "kafka.max.partition.fetch.bytes" -> "52428800",
      "kafka.receive.buffer.bytes" -> "65536",
      "kafka.request.timeout.ms" -> "120000",
      "kafka.session.timeout.ms" -> "60000"
    )

    def buildStateStream(): DataFrame = {
      val kafkaOpts = baseKafkaOptions(
        envConfig.STATE_TOPIC,
        "schedule_spark5m_state_"
      )

      val rawStream = spark.readStream
        .format("kafka")
        .options(kafkaOpts)
        .load()

      println("rawstream read")

      if (envConfig.CGW_MODE == "true") {
        println("CGW MODE enabled - using CGW-specific state schema")
        rawStream
          .select(
            from_json(
              col("value").cast("string"),
              STATE_SCHEMA_CGW
            ).alias("state_data")
          )
          .select(
            from_json(
              col("state_data.cloud-header"),
              CLOUD_HEADER_SCHEMA_CGW
            ).alias("cloud_header"),
            from_json(
              col("state_data.payload").cast("string"),
              STATE_PAYLOAD_SCHEMA_CGW
            ).alias("state_payload_data")
          )
          .select(
            col("cloud_header"),
            from_json(
              col("state_payload_data.params").cast("string"),
              STATE_PAYLOAD_PARAMS_SCHEMA_CGW
            ).alias("state_payload_params_data")
          )
          .select(
            col("cloud_header.shasta-org").alias("org_id"),
            col("cloud_header.shasta-venue").alias("venue_id"),
            col("cloud_header.shasta-infra").alias("infra_id"),
            col("cloud_header.shasta-infra-category").alias("infra_category"),
            col("state_payload_params_data.state").alias("state"),
            lower(
              regexp_replace(col("state_payload_params_data.serial"), ":", "")
            ).alias("device_serial")
          )
          .withColumn(
            "timestamp",
            from_unixtime(col("state.unit.localtime"))
          )
          .withColumn(
            "dt",
            to_date(col("timestamp"))
          )
      } else {
        println("CGW MODE disabled - using controller-specific state schema")
        rawStream
          .select(
            from_json(
              col("value").cast("string"),
              STATE_SCHEMA
            ).alias("state_data")
          )
          .select(
            col("state_data.payload.cloud-header.shasta-org").alias("org_id"),
            col("state_data.payload.cloud-header.shasta-venue").alias(
              "venue_id"
            ),
            col("state_data.payload.cloud-header.shasta-infra").alias(
              "infra_id"
            ),
            col("state_data.payload.cloud-header.shasta-infra-category").alias(
              "infra_category"
            ),
            col("state_data.payload.state").alias("state"),
            lower(col("state_data.payload.serial")).alias("device_serial")
          )
          .withColumn(
            "timestamp",
            from_unixtime(col("state.unit.localtime"))
          )
          .withColumn(
            "dt",
            to_date(col("timestamp"))
          )
      }
    }

    def buildConnectionStream(): DataFrame = {
      val kafkaOpts = baseKafkaOptions(
        envConfig.CONNECTION_TOPIC,
        "schedule_spark5m_connection_"
      )
      spark.readStream
        .format("kafka")
        .options(kafkaOpts)
        .load()
        .select(
          from_json(
            col("value").cast("string"),
            KAFKA_RAW_SCHEMA
          ).alias("data")
        )
        .select(
          col("data.payload")
        )
    }

    kafkaStreamState = buildStateStream()
    
    // Only build connection stream for non-CGW environments
    if (envConfig.CGW_MODE != "true") {
      kafkaStreamConnection = buildConnectionStream()
      println("Kafka streams initialized (state + connection) - starting foreachBatch processing: trigger=AvailableNow, mode=one-time batch execution")
    } else {
      println("CGW MODE: Only state stream initialized - connection stream skipped for CGW environments")
    }
    println("[MemoryUsage] pre-kafka-stream")

    val stateWriteStream = kafkaStreamState.writeStream
      .trigger(Trigger.AvailableNow())
      .foreachBatch((batchDF: DataFrame, batchId: Long) => {
        if (!batchDF.isEmpty) {
          val batchTimer = log.startTimer(s"State Batch $batchId")
          val getBatchAt = System.currentTimeMillis()

          val recordCount = batchDF.count()
          println(s"[KafkaBatch] topic=${envConfig.STATE_TOPIC}, batchId=$batchId, recordCount=$recordCount")

          val optimalPartitions =
            Math.max(5, Math.min(recordCount / 1000, 200).toInt)

          val optimizedBatchDF = if (recordCount < 5000) {
            batchDF.coalesce(optimalPartitions).persist(MEMORY_AND_DISK_SER)
          } else {
            batchDF.repartition(optimalPartitions).persist(MEMORY_AND_DISK_SER)
          }

          println(s"Batch optimization applied: records=$recordCount, partitions=$optimalPartitions, recordsPerPartition=${recordCount / optimalPartitions}, strategy=${if (recordCount < 5000) "coalesce" else "repartition"}")

          val shufflePartitions =
            Math.max(10, Math.min(recordCount / 2000, 100).toInt)
          spark.conf
            .set("spark.sql.shuffle.partitions", shufflePartitions.toString)
          println(s"Shuffle partitions set to $shufflePartitions")

          totalStatePayloadProcessed = totalStatePayloadProcessed + recordCount

          LogSep.subsection(s"PARALLEL KAFKA AGGREGATIONS - Batch $batchId")

          println(s"Starting base aggregations for batch $batchId: records=$recordCount")

          val aggregationStart = System.currentTimeMillis()

          val baseAggregations = Map(
            "infraStats" -> (() => {
              val startTime = System.currentTimeMillis()
              val result = kafkaBatchAgg
                .aggregateInfraStatistics5Minutes(
                  optimizedBatchDF,
                  envConfig.WINDOW_TIME_5M
                )
                .persist(MEMORY_AND_DISK_SER)
              val executionTime = System.currentTimeMillis() - startTime
              val metrics = AggregationEngine.AggregationMetrics(
                "InfraStats",
                executionTime,
                result.rdd.getNumPartitions
              )
              println(s"InfraStats aggregation completed: durationMs=$executionTime")
              (result, metrics)
            }),
            "infraTraffic" -> (() => {
              val startTime = System.currentTimeMillis()
              val result = kafkaBatchAgg
                .aggregateInfraTraffic5Minutes(
                  optimizedBatchDF,
                  envConfig.WINDOW_TIME_5M
                )
                .persist(MEMORY_AND_DISK_SER)
              val executionTime = System.currentTimeMillis() - startTime
              val metrics = AggregationEngine.AggregationMetrics(
                "InfraTraffic",
                executionTime,
                result.rdd.getNumPartitions
              )
              println(s"InfraTraffic aggregation completed: durationMs=$executionTime")

              (result, metrics)
            }),
            "infraRadios" -> (() => {
              val startTime = System.currentTimeMillis()
              val result = kafkaBatchAgg
                .aggregateInfraRadios5Minutes(
                  optimizedBatchDF,
                  envConfig.WINDOW_TIME_5M
                )
                .persist(MEMORY_AND_DISK_SER)
              val executionTime = System.currentTimeMillis() - startTime
              val metrics = AggregationEngine.AggregationMetrics(
                "InfraRadios",
                executionTime,
                result.rdd.getNumPartitions
              )
              println(s"InfraRadios aggregation completed: durationMs=$executionTime")
              (result, metrics)
            }),
            "infraInterfaces" -> (() => {
              val startTime = System.currentTimeMillis()
              val result = kafkaBatchAgg
                .aggregateInfraInterfaces5Minutes(
                  optimizedBatchDF,
                  envConfig.WINDOW_TIME_5M
                )
                .persist(MEMORY_AND_DISK_SER)
              val executionTime = System.currentTimeMillis() - startTime
              val metrics = AggregationEngine.AggregationMetrics(
                "InfraInterfaces",
                executionTime,
                result.rdd.getNumPartitions
              )
              println(s"InfraInterfaces aggregation completed: durationMs=$executionTime")
              (result, metrics)
            }),
            "infraSSIDs" -> (() => {
              val startTime = System.currentTimeMillis()
              val result = kafkaBatchAgg
                .aggregateInfraNetworks5Minutes(
                  optimizedBatchDF,
                  envConfig.WINDOW_TIME_5M
                )
                .persist(MEMORY_AND_DISK_SER)
              val executionTime = System.currentTimeMillis() - startTime
              val metrics = AggregationEngine.AggregationMetrics(
                "InfraSSIDs",
                executionTime,
                result.rdd.getNumPartitions
              )
              println(s"InfraSSIDs aggregation completed: durationMs=$executionTime")
              (result, metrics)
            }),
            "infraUserdevice" -> (() => {
              val startTime = System.currentTimeMillis()
              val result = kafkaBatchAgg
                .aggregateInfraUserdevices5Minutes(
                  optimizedBatchDF,
                  envConfig.WINDOW_TIME_5M
                )
                .persist(MEMORY_AND_DISK_SER)
              val executionTime = System.currentTimeMillis() - startTime
              val metrics = AggregationEngine.AggregationMetrics(
                "InfraUserdevice",
                executionTime,
                result.rdd.getNumPartitions
              )
              println(s"InfraUserdevice aggregation completed: durationMs=$executionTime")
              (result, metrics)
            }),
            "infraNeighbour" -> (() => {
              val startTime = System.currentTimeMillis()
              val result = kafkaBatchAgg
                .aggregateInfraNeighbour5Minutes(
                  optimizedBatchDF,
                  envConfig.WINDOW_TIME_5M
                )
                .persist(MEMORY_AND_DISK_SER)
              val executionTime = System.currentTimeMillis() - startTime
              val metrics = AggregationEngine.AggregationMetrics(
                "InfraNeighbour",
                executionTime,
                result.rdd.getNumPartitions
              )
              println(s"InfraNeighbour aggregation completed: durationMs=$executionTime")
              (result, metrics)
            }),
            "infraRadioSurvey" -> (() => {
              val startTime = System.currentTimeMillis()
              val result = kafkaBatchAgg
                .aggregateInfraRadioSurvey5Minutes(
                  optimizedBatchDF,
                  envConfig.WINDOW_TIME_5M
                )
                .persist(MEMORY_AND_DISK_SER)
              val executionTime = System.currentTimeMillis() - startTime
              val metrics = AggregationEngine.AggregationMetrics(
                "InfraRadioSurvey",
                executionTime,
                result.rdd.getNumPartitions
              )
              println(s"InfraRadioSurvey aggregation completed: durationMs=$executionTime")
              (result, metrics)
            })
          )

          println(s"Executing base aggregations in parallel: count=${baseAggregations.size}")
          val baseResults =
            aggEngine.executeAggregationsInParallel(baseAggregations)

          // Extract base aggregation results
          val aggregatedInfraUnitDF = baseResults
            .get("infraStats")
            .map(_._1)
            .getOrElse(spark.emptyDataFrame)
          val aggregatedInfraLinkStateDF = baseResults
            .get("infraTraffic")
            .map(_._1)
            .getOrElse(spark.emptyDataFrame)
          val aggregatedInfraRadiosDF = baseResults
            .get("infraRadios")
            .map(_._1)
            .getOrElse(spark.emptyDataFrame)
          val aggregatedInfraInterfacesDF = baseResults
            .get("infraInterfaces")
            .map(_._1)
            .getOrElse(spark.emptyDataFrame)
          aggregatedInfraInterfacesDF.show(100, truncate = false)
          val aggregatedInfraSSIDDF = baseResults
            .get("infraSSIDs")
            .map(_._1)
            .getOrElse(spark.emptyDataFrame)
          val aggregatedInfraClientDF = baseResults
            .get("infraUserdevice")
            .map(_._1)
            .getOrElse(spark.emptyDataFrame)
          val aggregatedInfraNeighbourDF = baseResults
            .get("infraNeighbour")
            .map(_._1)
            .getOrElse(spark.emptyDataFrame)
          val aggregatedInfraRadioSurveyDF = baseResults
            .get("infraRadioSurvey")
            .map(_._1)
            .getOrElse(spark.emptyDataFrame)

          // Process traffic 1-minute aggregation separately (returns TUPLE)
          println("Processing 1-minute traffic aggregation")
          val traffic1MinStart = System.currentTimeMillis()
          val (venueTraffic1mDF, orgTraffic1mDF, vstackVenueTrafficDF) =
            kafkaBatchAgg.newAggregateTraffic1Minute(
              optimizedBatchDF,
              vstackVenueDB,
              envConfig.WINDOW_TIME_1M
            )
                    
          val venueTraffic1mPersisted = venueTraffic1mDF
          val orgTraffic1mPersisted = orgTraffic1mDF
          val vstackVenueTraffic1mPersisted = vstackVenueTrafficDF
          
          val traffic1MinTime = System.currentTimeMillis() - traffic1MinStart
          println(s"Traffic 1-minute aggregation completed: durationMs=$traffic1MinTime")

          println("Starting derived aggregations: types=venue traffic, org traffic")

          val derivedAggregations = Map(
            "venueTraffic" -> (() => {
              val startTime = System.currentTimeMillis()
              val result = kafkaBatchAgg
                .aggregateVenueTraffic5Minutes(
                  venueTraffic1mPersisted,
                  envConfig.WINDOW_TIME_5M
                )
                .persist(MEMORY_AND_DISK_SER)
              val executionTime = System.currentTimeMillis() - startTime
              val metrics = AggregationEngine.AggregationMetrics(
                "VenueTraffic",
                executionTime,
                result.rdd.getNumPartitions
              )
              println(s"VenueTraffic aggregation completed: durationMs=$executionTime")
              (result, metrics)
            }),
            "orgTraffic" -> (() => {
              val startTime = System.currentTimeMillis()
              val result = kafkaBatchAgg
                .aggregateOrgTraffic5Minutes(
                  orgTraffic1mPersisted,
                  envConfig.WINDOW_TIME_5M
                )
                .persist(MEMORY_AND_DISK_SER)
              val executionTime = System.currentTimeMillis() - startTime
              val metrics = AggregationEngine.AggregationMetrics(
                "OrgTraffic",
                executionTime,
                result.rdd.getNumPartitions
              )
              println(s"OrgTraffic aggregation completed: durationMs=$executionTime")
              (result, metrics)
            }),
            "vstackVenueTraffic" -> (() => {
              val startTime = System.currentTimeMillis()
              val result = kafkaBatchAgg
                .aggregateVenueVstackTraffic5Minutes(
                  vstackVenueTraffic1mPersisted,
                  envConfig.WINDOW_TIME_5M
                )
                .persist(MEMORY_AND_DISK_SER)
              val executionTime = System.currentTimeMillis() - startTime
              val metrics = AggregationEngine.AggregationMetrics(
                "VstackVenueTraffic",
                executionTime,
                result.rdd.getNumPartitions
              )
              println(s"VstackVenueTraffic aggregation completed: durationMs=$executionTime")
              (result, metrics)
            })
          )

          // Execute derived aggregations in PARALLEL
          val derivedResults =
            aggEngine.executeAggregationsInParallel(derivedAggregations)

          val aggregatedVenueTrafficDF = derivedResults
            .get("venueTraffic")
            .map(_._1)
            .getOrElse(spark.emptyDataFrame)
          val aggregatedOrgTrafficDF = derivedResults
            .get("orgTraffic")
            .map(_._1)
            .getOrElse(spark.emptyDataFrame)
          val aggregatedVstackVenueTrafficDF = derivedResults
            .get("vstackVenueTraffic")
            .map(_._1)
            .getOrElse(spark.emptyDataFrame)

          val aggregationCompletedAt = System.currentTimeMillis()
          val pureAggregationTime = (aggregationCompletedAt - aggregationStart) / 1000.0

          LogSep.subsection("AGGREGATION PHASE COMPLETE")
          println(s"All aggregations completed: totalDurationSec=${f"${pureAggregationTime}%.2f"}, baseAggregations=${baseAggregations.size}, trafficAggregations=1, derivedAggregations=${derivedAggregations.size}, totalAggregations=${baseAggregations.size + 1 + derivedAggregations.size}, recordsProcessed=$recordCount")

          println("[MemoryUsage] post-aggregation")

          // Track cache write summary for timing breakdown
          var cacheWriteTime: Double = 0.0

          if (writeToCache) {
            val cacheTimer = log.startTimer("Cache Write")
            println(s"Writing aggregations to Delta Lake cache: tables=${baseAggregations.size}")
            val cacheWriteStart = System.currentTimeMillis()

            // Define cache write operations - OVERWRITE mode (replaces old cache files)
            val cacheWriteOperations = List(
              () =>
                deltaClient.writeToDeltaCache(
                  aggregatedInfraUnitDF,
                  cachePaths.unitStats
                ),
              () =>
                deltaClient.writeToDeltaCache(
                  aggregatedInfraLinkStateDF,
                  cachePaths.linkstateStats
                ),
              () =>
                deltaClient.writeToDeltaCache(
                  aggregatedInfraRadiosDF,
                  cachePaths.radioStats
                ),
              () =>
                deltaClient.writeToDeltaCache(
                  aggregatedInfraInterfacesDF,
                  cachePaths.interfacesStats
                ),
              () =>
                deltaClient.writeToDeltaCache(
                  aggregatedInfraSSIDDF,
                  cachePaths.ssidsStats
                ),
              () =>
                deltaClient.writeToDeltaCache(
                  aggregatedInfraClientDF,
                  cachePaths.clientStats
                ),
              () =>
                deltaClient.writeToDeltaCache(
                  aggregatedInfraNeighbourDF,
                  cachePaths.neighbourStats
                ),
              () =>
                deltaClient.writeToDeltaCache(
                  aggregatedInfraRadioSurveyDF,
                  cachePaths.radioSurveyStats
                )
            )

            // Execute cache writes using unified WriteUtils
            val cacheWriteSummaryResult = parallelExec.executeParallel(cacheWriteOperations)

            cacheWriteTime = (System.currentTimeMillis() - cacheWriteStart) / 1000.0
            cacheTimer.stop()

            if (cacheWriteSummaryResult.isFullSuccess) {
              println(s"Cache write successful: tables=${cacheWriteOperations.size}, durationSec=${f"${cacheWriteTime}%.2f"}")

              // Create cache metadata with systematic path structure
              val timePrefix =
                if (envConfig.TIME_PREFIX_5M.startsWith("/"))
                  envConfig.TIME_PREFIX_5M.substring(1)
                else envConfig.TIME_PREFIX_5M
              val cacheBasePath = s"s3a://${envConfig.CACHE_BUCKET}/$timePrefix"
              val cacheMetadata = CacheMetadata(
                cacheId = java.util.UUID.randomUUID().toString,
                basePath = cacheBasePath,
                tableNames = baseAggregations.keys.toSeq,
                timestampMs = System.currentTimeMillis(),
                expiryMs = System
                  .currentTimeMillis() + (2 * 60 * 60 * 1000), // 2 hour TTL
                dateToCheck = timeBoundaries.dateToCheck,
                hourToCheck = timeBoundaries.hourToCheck.toString
              )

              cacheMetadataResult = Some(cacheMetadata)
              println(s"Cache metadata created: cacheId=${cacheMetadata.cacheId}, basePath=$cacheBasePath, tablePrefix=cache_${deltaPrefix(envConfig.DEPLOYMENT_ENV)}")
            } else {
              println(s"Cache write had failures - will fallback to Bronze Delta Lake reads: failed=${cacheWriteSummaryResult.failedOperations}, total=${cacheWriteOperations.size}")
            }
          }

          // Define all batch write operations using unified WriteUtils
          val writeOperations = List(
            // Delta Lake Bronze writes (APPEND mode)
            () =>
              deltaClient.writeToDeltaBronze(
                aggregatedInfraUnitDF,
                bronzePaths.unitStats
              ),
            () =>
              deltaClient.writeToDeltaBronze(
                aggregatedInfraRadiosDF,
                bronzePaths.radioStats
              ),
            () =>
              deltaClient.writeToDeltaBronze(
                aggregatedInfraSSIDDF,
                bronzePaths.ssidsStats
              ),
            () =>
              deltaClient.writeToDeltaBronze(
                aggregatedInfraInterfacesDF,
                bronzePaths.interfacesStats
              ),
            () =>
              deltaClient.writeToDeltaBronze(
                aggregatedInfraLinkStateDF,
                bronzePaths.linkstateStats
              ),
            () =>
              deltaClient.writeToDeltaBronze(
                aggregatedInfraClientDF,
                bronzePaths.clientStats
              ),
            () =>
              deltaClient.writeToDeltaBronze(
                aggregatedInfraNeighbourDF,
                bronzePaths.neighbourStats
              ),
            () =>
              deltaClient.writeToDeltaBronze(
                aggregatedInfraRadioSurveyDF,
                bronzePaths.radioSurveyStats
              ),
            () =>
              deltaClient.writeToDeltaBronze(
                aggregatedVenueTrafficDF,
                bronzePaths.venueTrafficStats
              ),
            () =>
              deltaClient.writeToDeltaBronze(
                aggregatedOrgTrafficDF,
                bronzePaths.orgTrafficStats
              ),
            () =>
              deltaClient.writeToDeltaBronze(
                aggregatedVstackVenueTrafficDF,
                bronzePaths.vstackVenueTrafficStats
              ),

            // Database writes
            () =>
              dbClient.writeToDatabase(
                aggregatedInfraUnitDF,
                DatabaseTables5Min.unitStats
              ),
            // () =>
            //   dbClient.writeToDatabase(
            //     aggregatedInfraRadiosDF,
            //     DatabaseTables5Min.radioStats
            //   ),
            // () =>
            //   dbClient.writeToDatabase(
            //     aggregatedInfraSSIDDF,
            //     DatabaseTables5Min.ssidsStats
            //   ),
            // () =>
            //   dbClient.writeToDatabase(
            //     aggregatedInfraInterfacesDF,
            //     DatabaseTables5Min.interfacesStats
            //   ),
            // () =>
            //   dbClient.writeToDatabase(
            //     aggregatedInfraLinkStateDF,
            //     DatabaseTables5Min.linkstateStats
            //   ),
            // () =>
            //   dbClient.writeToDatabase(
            //     aggregatedInfraClientDF,
            //     DatabaseTables5Min.clientStats
            //   ),
            // () =>
            //   dbClient.writeToDatabase(
            //     aggregatedInfraRadioSurveyDF,
            //     DatabaseTables5Min.radioSurveyStats
            //   ),
            // () =>
            //   dbClient.writeToDatabase(
            //     aggregatedVenueTrafficDF,
            //     DatabaseTables5Min.venueTrafficStats
            //   ),
            // () =>
            //   dbClient.writeToDatabase(
            //     aggregatedOrgTrafficDF,
            //     DatabaseTables5Min.orgTrafficStats
            //   ),
            () =>
              dbClient.writeToDatabase(
                aggregatedVstackVenueTrafficDF,
                DatabaseTables5Min.vstackVenueTrafficStats
              )
          )

          // Execute all batch writes in parallel using unified WriteUtils
          LogSep.subsection("WRITE PHASE - Delta Lake + Database")
          val bronzeWriteTimer = log.startTimer("Bronze Write")

          val writeSummary = parallelExec.executeParallel(writeOperations)

          bronzeWriteTimer.stop()
          val bronzeWriteTime = bronzeWriteTimer.elapsed() / 1000.0

          println(s"Bronze writes completed: deltaLakeTables=10, DatabaseTables5Min=9, successful=${writeOperations.size - writeSummary.failedOperations}, total=${writeOperations.size}, durationSec=${f"${bronzeWriteTime}%.2f"}")

          writeSummary.printSummary(log)

          val dbWriteCompletedAt = System.currentTimeMillis()

          // Performance metrics tracking with CLEAR labels
          val totalTime = (dbWriteCompletedAt - getBatchAt) / 1000.0
          val aggTime = pureAggregationTime
          val cacheTimeTotal =
            if (writeToCache && cacheWriteTime > 0) cacheWriteTime else 0.0
          // val writeTime = bronzeWriteTime  // COMMENTED OUT - No writes happening

          LogSep.subsection(s"BATCH $batchId COMPLETE")
//          log.logInfo(
//            "Detailed aggregation metrics:\n  totalTimeSec={}\n  aggregationSec={}\n  aggregationPct={}\n  cacheWriteSec={}\n  bronzeWriteSec={}\n  bronzeWritePct={}\n  recordsProcessed={}\n  throughputRecSec={}",
//            f"${totalTime}%.2f",
//            f"${aggTime}%.2f",
//            f"${(aggTime / totalTime * 100)}%.1f",
//            (if (writeToCache && cacheTimeTotal > 0)
//               f"${cacheTimeTotal}%.2f"
//             else "0.0"),
//            f"${writeTime}%.2f",
//            f"${(writeTime / totalTime * 100)}%.1f",
//            recordCount.toString,
//            (if (totalTime > 0) (recordCount / totalTime).toInt else 0).toString
//          )

          batchTimer.stop()

          // Original metrics for compatibility (no write operations tracked)
          val batchMetrics = BatchMetrics(
            batchId = batchId,
            recordCount = recordCount,
            totalTimeMs = (dbWriteCompletedAt - getBatchAt),
            aggregationTimeMs = (aggTime * 1000).toLong,
            writeTimeMs = (1000).toLong,
            successfulWrites = 0,  // No writes happening
            failedWrites = 0       // No writes happening
          )
          batchMetrics.logMetrics()
          batchMetrics.logToMetricsSystem()

          println("Debug- Batch Metrics:")
          aggregatedVenueTrafficDF.printSchema()
          aggregatedVstackVenueTrafficDF.printSchema()

// aggregatedInfraNeighbourDF.show(1000, truncate = false)

          // Unpersist cached DataFrames to free memory
          println("Unpersisting cached DataFrames")
          aggregatedInfraUnitDF.unpersist()
          aggregatedInfraLinkStateDF.unpersist()
          aggregatedInfraRadiosDF.unpersist()
          aggregatedInfraSSIDDF.unpersist()
          aggregatedInfraInterfacesDF.unpersist()
          aggregatedInfraClientDF.unpersist()
          aggregatedInfraNeighbourDF.unpersist()
          aggregatedInfraRadioSurveyDF.unpersist()
          aggregatedVenueTrafficDF.unpersist()
          aggregatedOrgTrafficDF.unpersist()
          venueTraffic1mPersisted.unpersist()
          orgTraffic1mPersisted.unpersist()
          vstackVenueTraffic1mPersisted.unpersist()
          optimizedBatchDF.unpersist()
          batchDF.unpersist()
          batchDF.rdd.unpersist(blocking = true)

          val finishedAt = System.currentTimeMillis()
          println(s"State payload batch processed successfully: totalTimeSec=${(finishedAt - getBatchAt) / 1000}, aggregationTimeSec=${(aggregationCompletedAt - getBatchAt) / 1000}, dbWriteTimeSec=${(dbWriteCompletedAt - aggregationCompletedAt) / 1000}")
          println("[MemoryUsage] post-state-batch")
        }
      })
      .option(
        "checkpointLocation",
        kafkaCheckpointLocation + "/state_topic3"
      )
      .start()

    // Only process connection stream for non-CGW environments
    val connectionWriteStream: Option[org.apache.spark.sql.streaming.StreamingQuery] = if (envConfig.CGW_MODE != "true") {
      Some(kafkaStreamConnection.writeStream
        .trigger(Trigger.AvailableNow()) // One-time execution for scheduled job
        .foreachBatch((batchDF: DataFrame, batchId: Long) => {
        if (!batchDF.isEmpty) {
          val connBatchTimer = log.startTimer(s"Connection Batch $batchId")
          val getBatchAt = System.currentTimeMillis()
          val recordCount = batchDF.count()
          println(s"[KafkaBatch] topic=${envConfig.CONNECTION_TOPIC}, batchId=$batchId, recordCount=$recordCount")

          val optimalPartitions = Math.max(
            5,
            Math.min(recordCount / 1000, 100).toInt
          )

          val optimizedBatchDF = if (recordCount < 5000) {
            batchDF.coalesce(optimalPartitions).persist(MEMORY_AND_DISK_SER)
          } else {
            batchDF.repartition(optimalPartitions).persist(MEMORY_AND_DISK_SER)
          }

          totalConnectionPayloadProcessed =
            totalConnectionPayloadProcessed + recordCount

          println(s"Connection batch optimization applied: records=$recordCount, partitions=$optimalPartitions, recordsPerPartition=${recordCount / optimalPartitions}, strategy=${if (recordCount < 5000) "coalesce" else "repartition"}")

          val aggregatedInfraConnectionDF = kafkaBatchAgg
            .aggregateInfraStatus5Minutes(
              optimizedBatchDF
            )
            .persist(MEMORY_AND_DISK_SER)

          val aggregationCompletedAt = System.currentTimeMillis()

          if (writeToCache) {
            val connCacheTimer = log.startTimer("Connection Cache Write")
            println("Writing connection data to Delta Lake cache")

            val cacheWriteOperations = List(() =>
              deltaClient.writeToDeltaCache(
                aggregatedInfraConnectionDF,
                cachePaths.connectionStats
              )
            )

            val cacheWriteSummary =
              parallelExec.executeParallel(cacheWriteOperations)
            connCacheTimer.stop()
            val cacheWriteTime = connCacheTimer.elapsed() / 1000.0

            if (cacheWriteSummary.isFullSuccess) {
              println(s"Connection cache write successful: durationSec=${f"${cacheWriteTime}%.2f"}")
            } else {
              println("Connection cache write failed")
            }
          }

          // Define batch write operations using unified WriteUtils
          val writeOperations = List(
            () =>
              deltaClient.writeToDeltaBronze(
                aggregatedInfraConnectionDF,
                bronzePaths.connectionStats
              ),
            () =>
              dbClient.writeToDatabase(
                aggregatedInfraConnectionDF,
                DatabaseTables5Min.connectionStats
              )
          )

          // Execute all batch writes in parallel using unified WriteUtils
          val writeSummary = parallelExec.executeParallel(writeOperations)
          writeSummary.printSummary(log)

          val dbWriteCompletedAt = System.currentTimeMillis()

          // Performance metrics tracking (no writes happening)
          val connectionBatchMetrics = BatchMetrics(
            batchId = batchId,
            recordCount = recordCount,
            totalTimeMs = dbWriteCompletedAt - getBatchAt,
            aggregationTimeMs = aggregationCompletedAt - getBatchAt,
            writeTimeMs = dbWriteCompletedAt - aggregationCompletedAt,
            successfulWrites = 0,  // No writes happening
            failedWrites = 0       // No writes happening
          )
          connectionBatchMetrics.logMetrics()
          connectionBatchMetrics.logToMetricsSystem()

          println("Unpersisting connection DataFrames")
          aggregatedInfraConnectionDF.unpersist()
          optimizedBatchDF.unpersist()
          batchDF.unpersist()
          batchDF.rdd.unpersist(blocking = true)

          val finishedAt = System.currentTimeMillis()
          println(s"Connection payload batch processed successfully: totalTimeSec=${(finishedAt - getBatchAt) / 1000}, aggregationTimeSec=${(aggregationCompletedAt - getBatchAt) / 1000}, dbWriteTimeSec=${(dbWriteCompletedAt - aggregationCompletedAt) / 1000}")
          connBatchTimer.stop()
          println("[MemoryUsage] post-connection-batch")
        }
      })
        .option(
          "checkpointLocation",
          kafkaCheckpointLocation + "/connection_topic3"
        )
        .start()
      )
    } else {
      println("CGW MODE: Processing connection data from database snapshot")
      val batchIdStatic = 100001
      val connBatchTimer = log.startTimer(s"Connection Batch $batchIdStatic")
      val getBatchAt = System.currentTimeMillis()
      val batchDF = currentInfraStateDB.filter(col("device_status") === lit("connected"))
        .persist(MEMORY_AND_DISK_SER)
      val recordCount = batchDF.count()
      println(s"[KafkaBatch] topic=${envConfig.CONNECTION_TOPIC}, batchId=$batchIdStatic, recordCount=$recordCount")

      val optimalPartitions = Math.max(
        5,
        Math.min(recordCount / 1000, 100).toInt
      )

      val optimizedBatchDF = if (recordCount < 5000) {
        batchDF.coalesce(optimalPartitions).persist(MEMORY_AND_DISK_SER)
      } else {
        batchDF.repartition(optimalPartitions).persist(MEMORY_AND_DISK_SER)
      }

      totalConnectionPayloadProcessed = totalConnectionPayloadProcessed + recordCount

      println(s"Connection batch optimization applied: records=$recordCount, partitions=$optimalPartitions, recordsPerPartition=${recordCount / optimalPartitions}, strategy=${if (recordCount < 5000) "coalesce" else "repartition"}")
      val aggregatedInfraConnectionDF = batchDF
        .withColumn("ts", lit(timeBoundaries.lowerBoundString).cast(TimestampType))
        .withColumn("hr", hour(col("ts")).cast(ByteType))
        .withColumn("dt", to_date(col("ts")))
        .withColumnRenamed("device_serial", "mac_address")
        .persist(MEMORY_AND_DISK_SER)

      val aggregationCompletedAt = System.currentTimeMillis()

      if (writeToCache) {
        val connCacheTimer = log.startTimer("Connection Cache Write")
        println("Writing connection data to Delta Lake cache")

        val cacheWriteOperations = List(() =>
          deltaClient.writeToDeltaCache(
            aggregatedInfraConnectionDF,
            cachePaths.connectionStats
          )
        )

        val cacheWriteSummary =
          parallelExec.executeParallel(cacheWriteOperations)
        connCacheTimer.stop()
        val cacheWriteTime = connCacheTimer.elapsed() / 1000.0

        if (cacheWriteSummary.isFullSuccess) {
          println(s"Connection cache write successful: durationSec=${f"${cacheWriteTime}%.2f"}")
        } else {
          println("Connection cache write failed")
        }
      }

      // Define batch write operations using unified WriteUtils
      val writeOperations = List(
        () =>
          deltaClient.writeToDeltaBronze(
            aggregatedInfraConnectionDF,
            bronzePaths.connectionStats
          ),
        () =>
          dbClient.writeToDatabase(
            aggregatedInfraConnectionDF,
            DatabaseTables5Min.connectionStats
          )
      )
      // Execute all batch writes in parallel using unified WriteUtils
      val writeSummary = parallelExec.executeParallel(writeOperations)
      writeSummary.printSummary(log)

      val dbWriteCompletedAt = System.currentTimeMillis()

      // Performance metrics tracking (no writes happening)
      val connectionBatchMetrics = BatchMetrics(
        batchId = batchIdStatic,
        recordCount = recordCount,
        totalTimeMs = dbWriteCompletedAt - getBatchAt,
        aggregationTimeMs = aggregationCompletedAt - getBatchAt,
        writeTimeMs = dbWriteCompletedAt - aggregationCompletedAt,
        successfulWrites = 0,  // No writes happening
        failedWrites = 0       // No writes happening
      )
      connectionBatchMetrics.logMetrics()
      connectionBatchMetrics.logToMetricsSystem()

      println("Unpersisting connection DataFrames")
      aggregatedInfraConnectionDF.unpersist()
      optimizedBatchDF.unpersist()
      batchDF.unpersist()
      batchDF.rdd.unpersist(blocking = true)

      val finishedAt = System.currentTimeMillis()
      println(s"Connection payload batch processed successfully: totalTimeSec=${(finishedAt - getBatchAt) / 1000}, aggregationTimeSec=${(aggregationCompletedAt - getBatchAt) / 1000}, dbWriteTimeSec=${(dbWriteCompletedAt - aggregationCompletedAt) / 1000}")
      connBatchTimer.stop()
      println("[MemoryUsage] post-connection-batch")

      None
    }

    // Await stream termination - handle based on connection stream presence
    connectionWriteStream match {
      case Some(connStream) =>
        println("Both write streams started - awaiting termination")
        val stateStreamFuture = Future { stateWriteStream.awaitTermination() }
        val connectionStreamFuture = Future { connStream.awaitTermination() }

        scala.concurrent.Await.result(
          Future.sequence(Seq(stateStreamFuture, connectionStreamFuture)),
          scala.concurrent.duration.Duration.Inf
        )
      
      case None =>
        println("CGW MODE: Only state stream active - awaiting termination")
        stateWriteStream.awaitTermination()
    }

    val executionEndedAt = System.currentTimeMillis()
    jobTimer.stop()

    println(s"[JobComplete] Kafka 5-Minute Job | elapsed=${jobTimer.elapsed()}ms")
    println(s"Job execution summary: totalStatePayloads=$totalStatePayloadProcessed, totalConnectionPayloads=$totalConnectionPayloadProcessed, totalExecutionTimeSec=${(executionEndedAt - executionStartedAt) / 1000}")

    if (writeToCache) {
      println(s"Cache metadata: ${cacheMetadataResult.map(_.toLogString).getOrElse("None")}")
    }

    cacheMetadataResult
  }

  def executeWithCache(): Option[CacheMetadata] = {
    startExecution(writeToCache = true)
  }
}
