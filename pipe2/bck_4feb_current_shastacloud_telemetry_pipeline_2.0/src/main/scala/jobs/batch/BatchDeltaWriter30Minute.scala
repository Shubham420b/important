package shasta.telemetry.datapipeline;
package jobs.batch;

import java.time.format.DateTimeFormatter
import java.time.{LocalDateTime, ZoneOffset}
import java.util.Properties
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.sql.catalyst.util.DateTimeUtils.currentTimestamp
import org.apache.spark.sql.expressions.Window
import org.apache.spark.storage.StorageLevel.MEMORY_AND_DISK_SER
import org.slf4j.Logger
import shasta.telemetry.datapipeline.core.constant.AlertDefinitions.alert_code_map
import shasta.telemetry.datapipeline.core.services.ParallelExecutor
import shasta.telemetry.datapipeline.core.services.aggregations.{AggregationEngine, BatchAggregations, TransformationsBatch30Minute}
import shasta.telemetry.datapipeline.di.Container
import shasta.telemetry.datapipeline.infrastructure.config.EnvConfig
import shasta.telemetry.datapipeline.infrastructure.messaging.kafka.KafkaEventPublisher
import shasta.telemetry.datapipeline.infrastructure.repositories.database.{AlertRepository, ClientRepository, DatabaseClient, InfrastructureRepository, OrganizationRepository, VenueRepository}
import shasta.telemetry.datapipeline.infrastructure.repositories.delta.{DeltaClient, DeltaLocation, DeltaPathRegistry}
import shasta.telemetry.datapipeline.infrastructure.repositories.delta.DeltaTableCatalog.{DeltaLake5Min, DeltaLake5MinInternal, deltaPath, deltaPrefix}
import shasta.telemetry.datapipeline.utils.common.TimeBucket
import shasta.telemetry.datapipeline.utils.logging.LogSep
import shasta.telemetry.datapipeline.utils.logging.PipelineLoggerExtensions.{LoggerOps, RichLogger}
import shasta.telemetry.datapipeline.utils.logging.Slf4jLogger.LoggerHelper

import java.sql.{DriverManager, ResultSet}
import scala.collection.mutable.ListBuffer
import scala.concurrent.duration.DurationInt
import scala.concurrent.{Await, ExecutionContextExecutor, Future}

class BatchDeltaWriter30Minute(container: Container) {
  val log: Logger = container.log.forName("[DeltaWriter30Min]")
  val jobSubmittedAt: LocalDateTime = container.jobSubmittedAt
  val envConfig: EnvConfig = container.envConfig
  val spark: SparkSession = container.spark
  val dbClient: DatabaseClient = container.dbClient
  val deltaClient: DeltaClient = container.deltaClient
  val kafkaClient: KafkaEventPublisher = container.kafkaClient
  val deltaCheckpointPrefix: String = envConfig.DELTALAKE_CHECKPOINT_PREFIX
  val deltaBatchAgg = BatchAggregations(container)
  val aggEngine = AggregationEngine(container.config)
  val parallelExec = ParallelExecutor(container.config)

  private val sourceBucketName: String = envConfig.BRONZE_BUCKET
  private val sourceTimePrefix: String = envConfig.TIME_PREFIX_5M
  private val cacheBucketName: String = envConfig.CACHE_BUCKET
  private val cacheTimePrefix: String = envConfig.TIME_PREFIX_5M
  private val destinationBucketName: String = envConfig.SILVER_BUCKET
  private val destinationTimePrefix: String = envConfig.TIME_PREFIX_30M

  val timeBoundaries: TimeBucket = TimeBucket.timeBoundaries(jobSubmittedAt, "30-minute deltalake", 30)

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
  
  private val sourcePathRegistry = DeltaPathRegistry(
    sourceDeltaLocation,
    None
  )
  
  private val destinationPathRegistry = DeltaPathRegistry(
    destinationDeltaLocation,
    None
  )
  
  private val sourcePaths = sourcePathRegistry.bronzePaths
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
  val infraBssidMappingDB: DataFrame = infraRepo.fetchInfraBssidMapping

  val activeAlarmsDF: DataFrame = activeAlarmsDB
    .withColumn(
      "ts",
      lit(timeBoundaries.lowerBoundString).cast(TimestampType)
    )
    .select(
      "*"
    )
  val orgStateDF: DataFrame = currentOrgStateDB
    .select(
      col("org_id"),
      col("name"),
      col("org_type_id"),
      col("org_parent_id"),
      col("state"),
      col("children")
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

  val venueStateDF: DataFrame = currentVenueStateDB
    .select(
      col("org_id"),
      col("venue_id"),
      col("venue_name").alias("name"),
      col("venue_type_id"),
      col("venue_parent_id"),
      col("state"),
      col("children"),
      col("address")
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

  val infraStateDF: DataFrame = currentInfraStateDB
    .select(
      col("org_id"),
      col("venue_id"),
      col("infra_id"),
      col("mac_address"),
      col("name"),
      col("infra_category"),
      col("infra_type_id"),
      col("infra_type"),
      col("is_real"),
      col("rf_profile_id"),
      col("ap_profile_id"),
      col("is_connected"),
      col("last_state"),
      col("last_connected_ts"),
      col("last_disconnected_ts")
    )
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

  val clientNicknameDF: DataFrame = clientNicknameDB
  var infraBssidMappingDF: DataFrame = infraBssidMappingDB

  private def writeToDatabase(query: String): ResultSet = {
    val connection = DriverManager.getConnection(
      envConfig.DATABASE_URL,
      envConfig.DATABASE_USER,
      envConfig.DATABASE_PASSWORD
    )

    val preparedStatement = connection.prepareStatement(query)

    if (query.toLowerCase.contains("returning")) {
      val resultSet = preparedStatement.executeQuery()
      resultSet
    } else {
      preparedStatement.executeUpdate()
      null
    }
  }

  private def writeAlertsTransactionToDatabase(query: String) = {
    val connection = DriverManager.getConnection(
      envConfig.DATABASE_URL,
      envConfig.DATABASE_USER,
      envConfig.DATABASE_PASSWORD
    )

    connection.setAutoCommit(false)

    val deletedRows = ListBuffer[Map[String, Any]]()

    try {
      connection.setAutoCommit(false)

      val updateStmt = connection.prepareStatement(query)
      val updatedResultSet = updateStmt.executeQuery()

      val updatedIds = ListBuffer[Any]()
      val updateMeta = updatedResultSet.getMetaData
      val updateColumnCount = updateMeta.getColumnCount

      while (updatedResultSet.next()) {
        val row = (1 to updateColumnCount).map { i =>
          updateMeta.getColumnName(i) -> updatedResultSet.getObject(i)
        }.toMap

        updatedIds += row("id")
      }

      if (updatedIds.isEmpty) throw new Exception("No rows were updated")

      val deleteQuery =
        "DELETE FROM alerts WHERE id = ? RETURNING *, affected_entities->0->'venues'->0->>'venue_name' AS venue_name"
      val deleteStmt = connection.prepareStatement(deleteQuery)

      updatedIds.foreach { id =>
        deleteStmt.setObject(1, id)
        val deleteResultSet = deleteStmt.executeQuery()

        val deleteMeta = deleteResultSet.getMetaData
        val deleteColumnCount = deleteMeta.getColumnCount

        while (deleteResultSet.next()) {
          val delRow = (1 to deleteColumnCount).map { i =>
            deleteMeta.getColumnName(i) -> deleteResultSet.getObject(i)
          }.toMap
          deletedRows += delRow
        }
      }

      connection.commit()
      println("Transaction committed successfully")
      deletedRows.toList
    } catch {
      case e: Exception =>
        connection.rollback()
        println("Transaction failed", e)
        List.empty
    }
  }

  def raiseAlarms(df: DataFrame, tableName: String): Unit = {
    df.collect().foreach { row =>
      val venueId = row.getAs[Integer]("venue_id")
      val venueName = row.getAs[String]("venue_name").replace("'", "''")
      val alertCode = row.getAs[String]("alert_code")
      val orgId = row.getAs[Integer]("org_id")
      val metadataPayload = row.getAs[String]("metadata_payload")
      val category = row.getAs[Integer]("category")
      val displayNameKey = s"display_name_$category"
      val displayName = alert_code_map(alertCode)(displayNameKey)
      val alertImpact = alert_code_map(alertCode)("alert_impact")
      val alertImpactValue = if (alertImpact == "Minor") {
        0
      } else if (alertImpact == "Major") {
        1
      } else {
        2
      }

      val affectedEntitiesJson =
        s"""[
           {
             "org_id": $orgId,
             "venues": [
               {
                 "venue_id": $venueId,
                 "venue_name": "$venueName"
               }
             ]
           }
         ]"""

      val bssid = row.getAs[String]("bssid")
      val checkDbQuery =
        s"""(select * from $tableName where venue_id = $venueId and alert_code = '$alertCode' and is_active = true and metadata_payload->>'bssid' = '$bssid' and metadata_payload->>'category' = '$category') as temp"""

      val existsDF = dbClient.readFromDatabase(checkDbQuery, s"$tableName")

      if (existsDF.isEmpty) {
        println("Row not present in db")
        val insertQuery =
          s"""Insert into $tableName (org_id, venue_id, alert_type, created_at, updated_at, alert_status, affected_entities, alert_impact, alert_code, display_name, is_active, metadata_payload)
            | VALUES ($orgId, $venueId, 'alarm', now(), now(), 'open', '$affectedEntitiesJson'::jsonb, $alertImpactValue, '$alertCode', '$displayName', true, '$metadataPayload'::jsonb)
            | returning *
            | """.stripMargin

        println(insertQuery)

        val result = writeToDatabase(insertQuery)

        var alarmId: Any = None
        var timestamp: Any = None

        if (result != null) {
          while (result.next()) {
            alarmId = result.getInt("alert_id")
            timestamp = result.getTimestamp("created_at").getTime / 1000
          }
        }

        val payload =
          s"""
            |{
            |    "id": "",
            |    "message": {
            |        "category": "alert",
            |        "alert_code": "$alertCode",
            |        "data": {
            |            "system": {
            |
            |            },
            |            "payload": {
            |                "payload": {
            |                    "org": {
            |                        "id": $orgId
            |                    },
            |                    "venue": {
            |                        "id": $venueId,
            |                        "name": "$venueName"
            |                    },
            |                    "alarm_id": $alarmId,
            |                    "status": "active",
            |                    "metadata": $metadataPayload
            |                },
            |                "timestamp": $timestamp,
            |                "alert_type": "n3",
            |                "impact": "$alertImpact",
            |                "display_name": "$displayName"
            |            }
            |        }
            |    }
            |}
            |""".stripMargin

        println(payload)
        kafkaClient.send(payload, envConfig.CLOUD_EVENT_QUEUE_TOPIC, null)
      }
    }
  }

  def ackAlarms(df: DataFrame, tableName: String): Unit = {
    df.collect().foreach { row =>
      val venueId = row.getAs[Long]("venue_id")
      val alertCode = row.getAs[String]("alert_code")

      val rougeApBssid = row.getAs[String]("rouge_ap_bssid")
      val category = row.getAs[Integer]("category")
      val upsertQuery =
        s"""
          |with update_rows as (
          |  Update $tableName set is_active = false, alert_status = 'acknowledge', updated_at = now() where venue_id = $venueId and is_active = true and alert_code = '$alertCode' and metadata_payload->>'bssid' = '$rougeApBssid' and metadata_payload->>'category' = '$category'
          |  returning *
          |)
          |insert into closed_alerts
          |select * from update_rows
          |on conflict (id) do update
          |set is_active = excluded.is_active
          |returning *;
          |""".stripMargin

      println(upsertQuery)

      val deleted = writeAlertsTransactionToDatabase(upsertQuery)

      deleted.foreach { row =>
        val alarmId = row("alert_id").asInstanceOf[Int]
        val timestamp =
          row("updated_at").asInstanceOf[java.sql.Timestamp].getTime / 1000
        val orgId = row("org_id").asInstanceOf[Long]
        val metadataPayload = row("metadata_payload")
        val alertImpactValue = row("alert_impact").asInstanceOf[Int]
        val displayName = row("display_name").asInstanceOf[String]
        val venueName = row("venue_name").asInstanceOf[String]

        val alertImpact = if (alertImpactValue == 0) {
          "Minor"
        } else if (alertImpactValue == 1) {
          "Major"
        } else {
          "Critical"
        }

        val payload =
          s"""
            |{
            |    "id": "",
            |    "message": {
            |        "category": "alert_ack",
            |        "alert_code": "$alertCode",
            |        "data": {
            |            "system": {
            |
            |            },
            |            "payload": {
            |                "payload": {
            |                    "org": {
            |                        "id": $orgId
            |                    },
            |                    "venue": {
            |                        "id": $venueId,
            |                        "name": "$venueName"
            |                    },
            |                    "alarm_id": $alarmId,
            |                    "status": "inactive",
            |                    "metadata": $metadataPayload
            |                },
            |                "timestamp": $timestamp,
            |                "alert_type": "n3",
            |                "impact": "$alertImpact",
            |                "display_name": "$displayName"
            |            }
            |        }
            |    }
            |}
            |""".stripMargin

        println(payload)
        kafkaClient.send(payload, envConfig.CLOUD_EVENT_QUEUE_TOPIC, null)
      }
    }
  }

  def startExecution(): Unit = {
    import spark.implicits._
    val jobTimer = log.startTimer("DatabaseWriter 30-Minute Job")
    val window = s"${timeBoundaries.lowerBoundString} to ${timeBoundaries.upperBoundString}"
    log.logJobStart("DatabaseWriter 30-minute batch", window)
    val jobStartedAt = System.currentTimeMillis()
    val executionStartedAt = System.currentTimeMillis()

    val sourceDeltalakeCondition =
      s"""
         |dt = '${timeBoundaries.dateToCheck}' and
         |hr = '${timeBoundaries.hourToCheck}' and
         |ts >= '${timeBoundaries.lowerBoundString}' and
         |ts < '${timeBoundaries.upperBoundString}'
         |""".stripMargin

    LogSep.section("DELTA LAKE READS - Bronze Layer")
    log.logInfo("Starting PARALLEL Delta Lake reads from Bronze layer [*] >> Source: Bronze | Tables: 13")

    val deltaReadTimer = log.startTimer("Delta Lake Reads")
    val deltaReadStart = System.currentTimeMillis()
    log.logMemoryUsage("pre-delta-read")

    implicit val ec: ExecutionContextExecutor =
      scala.concurrent.ExecutionContext.fromExecutor(
        java.util.concurrent.Executors.newFixedThreadPool(16)
      )

    val futures = Map(
      "unitStats" -> Future {
        deltaClient.readFromDeltaLakeSafeWithRepartition(
          sourcePaths.unitStats,
          sourceDeltalakeCondition,
          "InfraUnit30m"
        )
          .map(_.persist(MEMORY_AND_DISK_SER))
          .getOrElse(spark.emptyDataFrame)
      },
      "linkstateStats" -> Future {
        deltaClient.readFromDeltaLakeSafeWithRepartition(
          sourcePaths.linkstateStats,
          sourceDeltalakeCondition,
          "InfraLinkState30m"
        )
          .map(_.persist(MEMORY_AND_DISK_SER))
          .getOrElse(spark.emptyDataFrame)
      },
      "radioStats" -> Future {
        deltaClient.readFromDeltaLakeSafeWithRepartition(
          sourcePaths.radioStats,
          sourceDeltalakeCondition,
          "InfraRadios30m"
        )
          .map(_.persist(MEMORY_AND_DISK_SER))
          .getOrElse(spark.emptyDataFrame)
      },
      "interfacesStats" -> Future {
        deltaClient.readFromDeltaLakeSafeWithRepartition(
          sourcePaths.interfacesStats,
          sourceDeltalakeCondition,
          "InfraInterfaces30m"
        )
          .map(_.persist(MEMORY_AND_DISK_SER))
          .getOrElse(spark.emptyDataFrame)
      },
      "ssidsStats" -> Future {
        deltaClient.readFromDeltaLakeSafeWithRepartition(
          sourcePaths.ssidsStats,
          sourceDeltalakeCondition,
          "InfraSSIDs30m"
        )
          .map(_.persist(MEMORY_AND_DISK_SER))
          .getOrElse(spark.emptyDataFrame)
      },
      "clientStats" -> Future {
        deltaClient.readFromDeltaLakeSafeWithRepartition(
          sourcePaths.clientStats,
          sourceDeltalakeCondition,
          "InfraUserdevice30m"
        )
          .map(_.persist(MEMORY_AND_DISK_SER))
          .getOrElse(spark.emptyDataFrame)
      },
      "radioSurveyStats" -> Future {
        deltaClient.readFromDeltaLakeSafeWithRepartition(
          sourcePaths.radioSurveyStats,
          sourceDeltalakeCondition,
          "InfraRadioSurvey30m"
        )
          .map(_.persist(MEMORY_AND_DISK_SER))
          .getOrElse(spark.emptyDataFrame)
      },
      "connectionStats" -> Future {
        deltaClient.readFromDeltaLakeSafeWithRepartition(
          sourcePaths.connectionStats,
          sourceDeltalakeCondition,
          "InfraConnection30m"
        )
          .map(_.persist(MEMORY_AND_DISK_SER))
          .getOrElse(spark.emptyDataFrame)
      },
      "neighbourStats" -> Future {
        deltaClient.readFromDeltaLakeSafeWithRepartition(
          sourcePaths.neighbourStats,
          sourceDeltalakeCondition,
          "InfraNeighbour30m"
          )
          .map(_.persist(MEMORY_AND_DISK_SER))
          .getOrElse(spark.emptyDataFrame)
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

    log.logInfo(
      """Fetching Delta tables in parallel
        |  >> totalTables: {}""".stripMargin,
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
    val infraNeighbourDeltaResult = Await.result(futures("neighbourStats"), 10.minutes)

    deltaReadTimer.stop()
    val deltaReadCompletedAt = System.currentTimeMillis()
    val deltaReadTimeSeconds = deltaReadTimer.elapsed() / 1000.0
    val throughput = if (deltaReadTimeSeconds > 0) (13.0 / deltaReadTimeSeconds) else 0.0

    log.logInfo(
      "Delta Lake read summary: source=bronze, tables=13, durationSec={}, throughputTablesPerSec={}",
      f"$deltaReadTimeSeconds%.2f",
      f"$throughput%.1f"
    )
    log.logMemoryUsage("post-delta-read")

    LogSep.section("PARALLEL AGGREGATIONS - BatchAggregations")
    log.logInfo(
      "Running parallel aggregations: implementation=BatchAggregations, threadSafe=true, stateless=true"
    )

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
      windowTime = envConfig.WINDOW_TIME_30M,
      timeBoundaries = timeBoundaries
    )(spark)

    // Execute base aggregations in parallel
    log.logInfo("Step 1: Executing base aggregations in parallel")
    val aggregationStart = System.currentTimeMillis()
    val baseAggregationStart = System.currentTimeMillis()
    val baseAggTimer = log.startTimer("Base Aggregations")

    val aggregations = Map(
      "infraUnit" -> (() => {
        val startTime = System.currentTimeMillis()
        val result = deltaBatchAgg.aggregateInfrastructureUnit(
          infraUnitDeltaResult,
          envConfig.WINDOW_TIME_30M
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
          envConfig.WINDOW_TIME_30M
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
          envConfig.WINDOW_TIME_30M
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
          envConfig.WINDOW_TIME_30M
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
          envConfig.WINDOW_TIME_30M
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
          envConfig.WINDOW_TIME_30M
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
          envConfig.WINDOW_TIME_30M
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

    // Execute base aggregations in parallel
    val baseAggregationResults =
      aggEngine.executeAggregationsInParallel(aggregations)

    // Extract base aggregation results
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

    // Step 2: Build final stats using helper methods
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
          envConfig.WINDOW_TIME_30M,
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

    // Execute final stats in parallel
    val finalStatsResults = aggEngine.executeAggregationsInParallel(finalStatsAggregations)

    // Extract final stats results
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
    
//    val aggregationObject = new batchAggregations(appConfig)
//    aggregationObject.setBatchWindowRange(appConfig.WINDOW_TIME_30M)
//    aggregationObject.setJobTimeBoundaries(timeBoundaries)
//    aggregationObject.setOrganizationStateData(orgStateDF)
//    aggregationObject.setVenueStateData(venueStateDF)
//    aggregationObject.setInfrastructureStateData(infraStateDF)
//    aggregationObject.setInfrastructureUnitDeltaData(infraUnitDeltaResult)
//    aggregationObject.setInfrastructureLinkStateDeltaData(
//      infraLinkStateDeltaResult
//    )
//    aggregationObject.setInfrastructureRadiosDeltaData(infraRadiosDeltaResult)
//    aggregationObject.setInfrastructureInterfacesDeltaData(
//      infraInterfaceDeltaResult
//    )
//    aggregationObject.setInfrastructureSSIDsDeltaData(infraSSIDsDeltaResult)
//    aggregationObject.setInfrastructureUserdeviceDeltaData(
//      infraUserdeviceDeltaResult
//    )
//    aggregationObject.setInfrastructureConnectionDeltaData(
//      infraConnectionDeltaResult
//    )
//    aggregationObject.setAlertsDatabaseSnapshot(alertsDF)
//    aggregationObject.setUserDeviceDetailsDatabaseSnapshot(userDeviceDetailsDF)
//    aggregationObject.setInfrastructureNeighbourDeltaData(
//      infraNeighbourDeltaResult
//    )
//
//    aggregationObject.aggregateBatch5MinInfrastructureUnitData()
//    aggregationObject.aggregateBatch5MinInfrastructureLinkStateData()
//    aggregationObject.aggregateBatch5MinInfrastructureRadiosData()
//    aggregationObject.aggregateBatch5MinInfrastructureInterfacesData()
//    aggregationObject.aggregateBatch5MinInfrastructureSSIDsData()
//    aggregationObject.aggregateBatch5MinInfrastructureUserdevicesData()
//    aggregationObject.aggregateBatch5MinInfrastructureConnectionData()
//    aggregationObject.aggregateBatch5MinInfrastructureNeighbourData()
//
//    val organizationStatsDF = aggregationObject.getOrganizationStats
//    val venueStatsDF = aggregationObject.getVenueStats
//    val infraStatsDF = aggregationObject.getInfrastructureStats
//    val infraStatsByRadioDF = aggregationObject.getInfrastructureRadioStats
//    val infraStatsByBSSIDsDF = aggregationObject.getInfrastructureBSSIDsStats
//    val networkStatsDF = aggregationObject.getNetworkStatsDF
//    val networkStatsByBandDF = aggregationObject.getNetworkStatsByBandDF
//    val networkStatsByInfraBandDF =
//      aggregationObject.getNetworkStatsByInfraBandDF
//    val networkStatsByVenuesDF = aggregationObject.getNetworkStatsByVenuesDF
//    val clientStateDF = aggregationObject.getUserDeviceState
//    val clientStatsDF = aggregationObject.getUserDeviceStats
//    val infraNeighbourStatsDF =
//      aggregationObject.getInfrastructureNeighbourStats

//    println("Writing result dataframes to deltalake")
//    writeBatchToDeltaLake(orgStateDF, Seq("dt", "hr"), orgStateDestinationTableName, deltalakeCheckpointPrefix)
//    writeBatchToDeltaLake(venueStateDF, Seq("dt", "hr"), venueStateDestinationTableName, deltalakeCheckpointPrefix)
//    writeBatchToDeltaLake(infraStateDF, Seq("dt", "hr"), infraStateDestinationTableName, deltalakeCheckpointPrefix)
//    writeBatchToDeltaLake(organizationStatsDF, Seq("dt", "hr"), orgStatsDestinationTableName, deltalakeCheckpointPrefix)
//    writeBatchToDeltaLake(venueStatsDF, Seq("dt", "hr"), venueStatsDestinationTableName, deltalakeCheckpointPrefix)
//    writeBatchToDeltaLake(infraStatsDF, Seq("dt", "hr"), infraStatsDestinationTableName, deltalakeCheckpointPrefix)
//    writeBatchToDeltaLake(infraStatsByRadioDF, Seq("dt", "hr"), infraRadioStatsDestinationTableName, deltalakeCheckpointPrefix)
//    writeBatchToDeltaLake(infraStatsByBSSIDsDF, Seq("dt", "hr"), infraBssidStatsDestinationTableName, deltalakeCheckpointPrefix)
//    writeBatchToDeltaLake(networkStatsDF, Seq("dt", "hr"), networkStatsDestinationTableName, deltalakeCheckpointPrefix)
//    writeBatchToDeltaLake(networkStatsByBandDF, Seq("dt", "hr"), networkStatsByBandDestinationTableName, deltalakeCheckpointPrefix)
//    writeBatchToDeltaLake(networkStatsByInfraBandDF, Seq("dt", "hr"), networkStatsByInfraBandDestinationTableName, deltalakeCheckpointPrefix)
//    writeBatchToDeltaLake(networkStatsByVenuesDF, Seq("dt", "hr"), networkStatsByVenueDestinationTableName, deltalakeCheckpointPrefix)
//    writeBatchToDeltaLake(clientStateDF, Seq("dt", "hr"), clientStateDestinationTableName, deltalakeCheckpointPrefix)
//    writeBatchToDeltaLake(clientStatsDF, Seq("dt", "hr"), clientStatsDestinationTableName, deltalakeCheckpointPrefix)
//    writeBatchToDeltaLake(infraNeighbourStatsDF, Seq("dt", "hr"), infraNeighbourStatsDestinationTableName, deltalakeCheckpointPrefix)


// println("infra neighbour delta")
// infraNeighbourDeltaResult.show(1000, truncate = false)

// println("infra neighbour agg")
// infraNeighbourStatsDF.show(1000, truncate = false)

    val deltaWriteCompletedAt = System.currentTimeMillis()

    val distributedDf = venueStateDF
      .where(col("venue_type_id") === 1)
      .select(
        col("venue_id").as("venue_id_dis"),
        explode(col("children")).as("children")
      )

    val filteredInfraStatsByBSSIDsDF = infraStatsByBSSIDsDF
      .join(
        infraStateDF
          .select(col("infra_id"), col("mac_address").alias("infra_state_mac")),
        Seq("infra_id"),
        "left"
      )
      .filter(col("infra_state_mac").isNotNull)
      .select(infraStatsByBSSIDsDF("*"))

    var infraBSSIDStatsDf = filteredInfraStatsByBSSIDsDF
      .filter(col("org_id").isNotNull && col("venue_id").isNotNull)
      .join(
        distributedDf,
        filteredInfraStatsByBSSIDsDF("venue_id") === distributedDf("children"),
        "left"
      )
      .withColumn(
        "parent_venue_id",
        when(col("venue_id_dis").isNull, col("venue_id"))
          .otherwise(col("venue_id_dis"))
      )
      .drop("venue_id_dis")

    infraBSSIDStatsDf = infraBSSIDStatsDf
      .groupBy(
        "org_id",
        "parent_venue_id",
        "ssid",
        "band",
        "network_id"
      )
      .agg(
        collect_list("bssid").alias("bssids"),
        collect_list("children").alias("children")
      )
      .withColumnRenamed(
        "org_id",
        "org_id_infra"
      )

    val joinedDf = infraNeighbourStatsDF
      .join(
        infraBSSIDStatsDf,
        infraNeighbourStatsDF("ssid") === infraBSSIDStatsDf("ssid") &&
          infraNeighbourStatsDF("band") === infraBSSIDStatsDf("band") &&
          (array_contains(
            infraBSSIDStatsDf("children"),
            infraNeighbourStatsDF("venue_id")
          ) || (infraNeighbourStatsDF("venue_id") === infraBSSIDStatsDf(
            "parent_venue_id"
          ))),
        "left"
      )
      .select(
        infraNeighbourStatsDF("*"),
        infraBSSIDStatsDf("org_id_infra"),
        infraBSSIDStatsDf("parent_venue_id"),
        infraBSSIDStatsDf("network_id"),
        infraBSSIDStatsDf("bssids")
      )

    val rougeAPsDf = joinedDf
      .filter(!array_contains($"bssids", $"bssid"))
      .select(
        col("parent_venue_id"),
        col("infra_id"),
        col("band"),
        col("bssid"),
        col("ssid"),
        col("rssi_avg"),
        col("last_channel"),
        col("org_id_infra"),
        col("network_id")
      )

    infraBssidMappingDF =
      infraBssidMappingDF
        .where(
          col("org_id").isNotNull && col("venue_id").isNotNull && col(
            "infra_id"
          ).isNotNull
        )
        .join(
          distributedDf,
          infraBssidMappingDF("venue_id") === distributedDf("children"),
          "left"
        )
        .withColumn(
          "parent_venue_id",
          when(col("venue_id_dis").isNull, col("venue_id"))
            .otherwise(col("venue_id_dis"))
        )
        .drop("venue_id_dis", "children")
        .withColumnRenamed(
          "infra_id",
          "offline_infra_id"
        )
        .select(
          "parent_venue_id",
          "offline_infra_id",
          "bssids_2g",
          "bssids_5g",
          "bssids_6g",
          "status"
        )

    val bssidWindow = Window.partitionBy("bssid").orderBy(col("rssi_avg").desc)

    val newJoinedDf = rougeAPsDf
      .join(
        infraBssidMappingDF,
        rougeAPsDf("parent_venue_id") === infraBssidMappingDF(
          "parent_venue_id"
        ) &&
          (
            (rougeAPsDf("band") === "2G" && array_contains(
              infraBssidMappingDF("bssids_2g"),
              rougeAPsDf("bssid")
            )) ||
              (rougeAPsDf("band") === "5G" && array_contains(
                infraBssidMappingDF("bssids_5g"),
                rougeAPsDf("bssid")
              )) ||
              (rougeAPsDf("band") === "6G" && array_contains(
                infraBssidMappingDF("bssids_6g"),
                rougeAPsDf("bssid")
              ))
          ),
        "left"
      )
      .withColumn(
        "category",
        when(col("status").isNull, 1)
          .when(col("status") === "disconnected", 2)
          .otherwise(3)
      )
      .withColumn("row_num", row_number().over(bssidWindow))
      .filter(col("row_num") <= 5)
      .drop("row_num")
      .withColumnRenamed(
        "last_channel",
        "channel"
      )
      .withColumn(
        "rouge_ap_reported_by",
        struct(
          $"ssid",
          $"band",
          $"channel",
          $"rssi_avg",
          $"infra_id",
          $"network_id",
          $"offline_infra_id"
        )
      )
      .select(
        rougeAPsDf("parent_venue_id"),
        col("infra_id"),
        col("band"),
        col("bssid"),
        col("ssid"),
        col("rssi_avg"),
        col("channel"),
        col("org_id_infra"),
        col("network_id"),
        col("offline_infra_id"),
        col("category"),
        col("rouge_ap_reported_by")
      )
      .where((col("category") === 2) || (col("category") === 1))
      .groupBy("org_id_infra", "parent_venue_id", "bssid", "category")
      .agg(
        collect_set("rouge_ap_reported_by").alias("reported_by")
      )
      .withColumn(
        "alert_code",
        lit("venue_alr_9")
      )
      .withColumn(
        "metadata_payload",
        to_json(
          struct(
            $"bssid",
            $"category",
            $"reported_by"
          )
        )
      )
      .drop("reported_by")
      .withColumnRenamed(
        "org_id_infra",
        "org_id"
      )
      .withColumnRenamed(
        "parent_venue_id",
        "venue_id"
      )

    val rogueDF = newJoinedDf
      .join(
        venueStateDF.select("name", "venue_id", "state"),
        newJoinedDf("venue_id") === venueStateDF("venue_id"),
        "left"
      )
      .withColumnRenamed("name", "venue_name")
      .select(newJoinedDf("*"), col("venue_name"), col("state"))
      .filter(
        col("org_id").isNotNull &&
          col("venue_id").isNotNull &&
          col("venue_name").isNotNull &&
          col("state") === 4
      )

    raiseAlarms(rogueDF, "alerts")

    val alertsQuery1 =
      """(
       |select *
       |from alerts where alert_code = 'venue_alr_9' and is_active = true
       |) AS alerts_table""".stripMargin

    val rougeDbAlerts = dbClient.readFromDatabase(alertsQuery1, "alerts")
      .withColumn(
        "rouge_ap_bssid",
        get_json_object(col("metadata_payload"), "$.bssid")
      )
      .withColumn(
        "category",
        get_json_object(col("metadata_payload"), "$.category").cast("Int")
      )

    val alertsToAcknowledge = rougeDbAlerts
      .select("venue_id", "alert_code", "rouge_ap_bssid", "category")
      .join(
        rogueDF,
        rougeDbAlerts("venue_id") === rogueDF("venue_id") &&
          rougeDbAlerts("alert_code") === rogueDF("alert_code") &&
          rougeDbAlerts("rouge_ap_bssid") === rogueDF("bssid") &&
          rougeDbAlerts("category") === rogueDF("category"),
        "left_anti"
      )
      .filter(col("rouge_ap_bssid").isNotNull)
    
    ackAlarms(alertsToAcknowledge, "alerts")

    val finishedAt = System.currentTimeMillis()

    jobTimer.stop()
    val executionCompletedAt = System.currentTimeMillis()
    val totalExecutionTime = jobTimer.elapsed() / 1000.0
    val deltaReadTime = deltaReadTimeSeconds
    val aggTime = pureAggregationTime
    val deltaWriteTime = (deltaWriteCompletedAt - aggregationCompletedAt) / 1000.0
    val rogueApTime = (finishedAt - deltaWriteCompletedAt) / 1000.0

    LogSep.section("JOB SUMMARY - DeltaWriter 30-Minute")
    log.logJobComplete("DeltaWriter 30-Minute Job", jobTimer.elapsed())
    log.logInfo(
      """Job execution breakdown
        |  >> totalDuration: {} sec
        |  >> deltaRead: {} sec
        |  >> aggregation: {} sec
        |  >> deltaWrite: {} sec
        |  >> rogueApDetection: {} sec""".stripMargin,
      f"$totalExecutionTime%.2f",
      f"$deltaReadTime%.2f",
      f"$aggTime%.2f",
      f"$deltaWriteTime%.2f",
      f"$rogueApTime%.2f"
    )
    log.logMemoryUsage("pipeline-end")
  }
}
