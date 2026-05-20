package shasta.telemetry.datapipeline
package jobs.batch

import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.{ByteType, StructType, TimestampType}

import scala.concurrent.ExecutionContext.Implicits.global
import org.apache.spark.storage.StorageLevel.MEMORY_AND_DISK_SER

import scala.collection.mutable.ListBuffer
import scala.concurrent.duration.DurationInt
import scala.concurrent.{Await, Future}
import java.sql.{DriverManager, ResultSet}
import java.time.{LocalDateTime, ZoneOffset}
import java.time.format.DateTimeFormatter
import utils.logging.{LogSep, PipelineLogger}

import org.slf4j.Logger
import core.services.ParallelExecutor
import core.services.aggregations.{
  AggregationEngine,
  BatchAggregations,
  KafkaAggregations
}
import di.Container
import infrastructure.config.EnvConfig
import infrastructure.repositories.database.{
  DatabaseClient,
  InfrastructureRepository,
  VenueRepository
}
import infrastructure.repositories.delta.DeltaTableCatalog.{
  deltaPath,
  deltaPrefix
}
import infrastructure.repositories.delta.{DeltaClient, DeltaLocation}
import utils.common.TimeBucket
import utils.logging.PipelineLoggerExtensions.RichLogger
import utils.logging.Slf4jLogger._
import core.constant.AlertDefinitions.alert_code_map
import infrastructure.messaging.kafka.KafkaEventPublisher
import core.udf.Webhooks
import core.schema.CommonSchema.JOB_EXECUTION_RECORD_SCHEMA

class BatchNotification(container: Container) {
  val log: Logger = container.log.forName("[Notifications]")
  val jobSubmittedAt: LocalDateTime = container.jobSubmittedAt
  val envConfig: EnvConfig = container.envConfig
  val spark: SparkSession = container.spark
  val dbClient: DatabaseClient = container.dbClient
  val deltaClient: DeltaClient = container.deltaClient
  val kafkaClient: KafkaEventPublisher = container.kafkaClient
  val webhooksClient = Webhooks(container)  // Lazy DB pool initialization now - safe to create
  val deltaCheckpointPrefix: String = envConfig.DELTALAKE_CHECKPOINT_PREFIX
  val kafkaBatchAgg = KafkaAggregations(container.config)
  val batchAgg = BatchAggregations(container)
  val aggEngine = AggregationEngine(container.config)
  val parallelExec = ParallelExecutor(container.config)

  private val destinationBucketName: String = envConfig.BRONZE_BUCKET
  private val destinationTimePrefix: String = envConfig.TIME_PREFIX_5M
  private val infraRebootsTable: String = "infra_reboot_stats"
  private val EMAIL_TOPIC: String = envConfig.EMAIL_TOPIC
  private val FAILED_CATEGORY: String = envConfig.FAILED_CATEGORY
  private val RATE_LIMIT_CATEGORY: String = envConfig.RATE_LIMIT_CATEGORY

  private val timeBoundaries: TimeBucket =
    TimeBucket.timeBoundaries(jobSubmittedAt, "batch notification", 5)

  // Delta Table Configuration for Bronze layer
  private val deltaLocation = DeltaLocation(
    bucketName = destinationBucketName,
    timePrefix = destinationTimePrefix,
    tablePrefix = deltaPrefix(envConfig.DEPLOYMENT_ENV)
  )

  private val rebootsDestPath: String = deltaPath(
    deltaLocation,
    infraRebootsTable
  )
  private val orgStateDesPath: String = deltaPath(
    deltaLocation,
    "org_state"
  )
  private val venueStateDesPath: String = deltaPath(
    deltaLocation,
    "venue_state"
  )
  private val infraStateDesPath: String = deltaPath(
    deltaLocation,
    "infra_state"
  )

  val infraRepo: InfrastructureRepository = container.repos.infraRepo
  val venueRepo: VenueRepository = container.repos.venueRepo
  val alertsRepo = container.repos.alertRepo

  private val timestampFormatter: DateTimeFormatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")
  private val currentTimestamp: String = LocalDateTime.now(ZoneOffset.UTC).format(timestampFormatter)

  log.logInfo("Starting parallel database reads >> Phase: 1")
  val dbReadStart = System.currentTimeMillis()

  val futures = Map(
    "venues" -> Future {
      venueRepo.fetchCurrentVenueState
    },
    "infrastructure" -> Future {
      infraRepo.fetchEnabledInfraState
    },
    "alerts" -> Future {
      alertsRepo.fetchActiveAlerts
    },
    "rebootEvents" -> Future {
      alertsRepo.fetchActiveRebootEvents(timeBoundaries)
    }
  )

  // Parallel await with timeout protection
  val activeAlertsDB = Await.result(futures("alerts"), 2.minutes).persist(MEMORY_AND_DISK_SER)
  val rebootEventsDB = Await.result(futures("rebootEvents"), 2.minutes).persist(MEMORY_AND_DISK_SER)

  val enabledInfraStateDB = Await.result(futures("infrastructure"), 2.minutes)
    .select(
      col("org_id"),
      col("venue_id"),
      col("infra_id"),
      col("mac_address").alias("device_serial"),
      col("infra_name"),
      col("infra_status").alias("status"),
      col("infra_category"),
      col("infra_type_id"),
      col("infra_type"),
      col("is_real")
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
    .persist(MEMORY_AND_DISK_SER)

  val currentVenueStateDB = Await.result(futures("venues"), 2.minutes).persist(MEMORY_AND_DISK_SER)
    .select(
      col("org_id"),
      col("venue_id"),
      col("venue_name"),
      col("venue_type_id"),
      col("venue_parent_id"),
      col("state"),
      col("children"),
      col("time_zone")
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

  val dbReadTime: Double = (System.currentTimeMillis() - dbReadStart) / 1000.0
  log.logInfo(
    "Database reads completed (parallel execution): durationSec={}, venues={}, infra={}, alerts={}",
    f"$dbReadTime%.3f",
    currentVenueStateDB.count().toString,
    enabledInfraStateDB.count().toString,
    activeAlertsDB.count().toString
  )

  private val webhookUpperLimit: LocalDateTime = roundDownToNearest5Min()
  private val webhookLowerLimit: LocalDateTime = webhookUpperLimit.minusMinutes(5)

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

  private def writeAlertsTransactionToDatabase(query: String, level: String) = {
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
        s"""DELETE FROM alerts WHERE id = ? RETURNING * ${
          if (
            level == "venue"
          ) s", affected_entities->0->'venues'->0->>'venue_name' AS venue_name"
          else s""
        }"""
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
      log.logInfo(
        "Transaction committed successfully",
        Map("deletedRows" -> deletedRows.size.toString)
      )
      deletedRows.toList
    } catch {
      case e: Exception =>
        connection.rollback()
        log.logError("Transaction failed: error={}", e.getMessage)
        List.empty
    }
  }

  def raiseAlarms(df: DataFrame, tableName: String): Unit = {
    val alarmCount = df.count()
    log.logInfo(
      "raiseAlarms: Processing potential alarms: count={}, table={}",
      alarmCount.toString,
      tableName
    )

    // Create UDFs for safe alert_code_map lookups
    val getDisplayNameUDF = udf((alertCode: String) => {
      alert_code_map
        .get(alertCode)
        .flatMap(_.get("display_name"))
        .getOrElse("Unknown Alert")
    })

    val getAlertImpactUDF = udf((alertCode: String) => {
      alert_code_map
        .get(alertCode)
        .flatMap(_.get("alert_impact"))
        .getOrElse("Minor")
    })

    // Add alert metadata columns using UDFs
    val enrichedDF = df
      .withColumn("display_name", getDisplayNameUDF(col("alert_code")))
      .withColumn("alert_impact_str", getAlertImpactUDF(col("alert_code")))
      .withColumn(
        "alert_impact",
        when(col("alert_impact_str") === "Minor", 0)
          .when(col("alert_impact_str") === "Major", 1)
          .otherwise(2)
      )
      .drop("alert_impact_str")

    // Check existing alarms in database
    val existingAlarmsQuery =
      s"""(SELECT venue_id, alert_code FROM $tableName WHERE is_active = true) as existing_alarms"""
    val existingAlarms =
      try {
        dbClient
          .readFromDatabase(
            existingAlarmsQuery,
            s"$tableName"
          )
          .select("venue_id", "alert_code")
          .distinct()
      } catch {
        case e: Exception =>
          log.logError(
            "raiseAlarms: Error reading existing alarms",
            Map("error" -> e.getMessage)
          )
          spark.emptyDataFrame
      }

    // Filter for new alarms (not in database)
    val newAlarms = enrichedDF.join(
      existingAlarms,
      Seq("venue_id", "alert_code"),
      "left_anti"
    )
    val newAlarmCount = newAlarms.count()
    log.logInfo(
      "raiseAlarms: Found new alarms to insert",
      Map("count" -> newAlarmCount.toString)
    )

    if (newAlarmCount > 0) {
      val dbUrl = envConfig.DATABASE_URL
      val dbUser = envConfig.DATABASE_USER
      val dbPassword = envConfig.DATABASE_PASSWORD
      val table = tableName

      // Use foreachPartition with prepared statements for JSONB compatibility
      newAlarms.foreachPartition {
        partition: Iterator[org.apache.spark.sql.Row] =>
          if (partition.nonEmpty) {
            var connection: java.sql.Connection = null
            try {
              connection =
                java.sql.DriverManager.getConnection(dbUrl, dbUser, dbPassword)
              connection.setAutoCommit(false)

              val insertStmt = connection.prepareStatement(
                s"""INSERT INTO $table (org_id, venue_id, alert_type, created_at, updated_at, alert_status,
                affected_entities, alert_impact, alert_code, display_name, is_active, metadata_payload)
                VALUES (?, ?, 'alarm', now(), now(), 'open', ?::jsonb, ?, ?, ?, true, ?::jsonb)"""
              )

              var batchCount = 0
              partition.foreach { row =>
                val orgId = row.getAs[Integer]("org_id")
                val venueId = row.getAs[Integer]("venue_id")
                val venueName =
                  row.getAs[String]("venue_name").replace("\"", "\\\"")
                val alertImpact = row.getAs[Integer]("alert_impact")
                val alertCode = row.getAs[String]("alert_code")
                val displayName = row.getAs[String]("display_name")
                val metadataPayload = row.getAs[String]("metadata_payload")

                val affectedEntitiesJson =
                  s"""[{"org_id":$orgId,"venues":[{"venue_id":$venueId,"venue_name":"$venueName"}]}]"""

                insertStmt.setInt(1, orgId)
                insertStmt.setInt(2, venueId)
                insertStmt.setString(3, affectedEntitiesJson)
                insertStmt.setInt(4, alertImpact)
                insertStmt.setString(5, alertCode)
                insertStmt.setString(6, displayName)
                insertStmt.setString(7, metadataPayload)
                insertStmt.addBatch()
                batchCount += 1

                if (batchCount % 500 == 0) {
                  insertStmt.executeBatch()
                  connection.commit()
                  batchCount = 0
                }
              }

              if (batchCount > 0) {
                insertStmt.executeBatch()
                connection.commit()
              }

              insertStmt.close()
              // Logging inside Spark executors - partition successfully processed

            } catch {
              case e: Exception =>
                if (connection != null) connection.rollback()
                // Logging inside Spark executors - error occurred
                e.printStackTrace()
            } finally {
              if (connection != null) connection.close()
            }
          }
      }

      log.logInfo(
        "raiseAlarms: Successfully inserted new alarms",
        Map("count" -> newAlarmCount.toString)
      )
      log.logDebug(
        "raiseAlarms: Kafka notifications skipped (bulk insert optimization)"
      )
    }

    // Handle metadata updates for specific alert codes
    val updateableCodes =
      Seq("venue_alr_1", "venue_alr_6", "venue_alr_7", "venue_alr_8")
    val alarmsToUpdate = enrichedDF
      .join(existingAlarms, Seq("venue_id", "alert_code"), "inner")
      .filter(col("alert_code").isin(updateableCodes: _*))

    val updateCount = alarmsToUpdate.count()
    if (updateCount > 0) {
      log.logInfo(
        "raiseAlarms: Updating metadata for existing alarms",
        Map("count" -> updateCount.toString)
      )

      // Extract config values to avoid serialization issues
      val dbUrl = envConfig.DATABASE_URL
      val dbUser = envConfig.DATABASE_USER
      val dbPassword = envConfig.DATABASE_PASSWORD
      val table = tableName

      // Perform bulk updates using foreachPartition
      alarmsToUpdate.foreachPartition {
        partition: Iterator[org.apache.spark.sql.Row] =>
          if (partition.nonEmpty) {
            var connection: java.sql.Connection = null
            try {
              connection =
                java.sql.DriverManager.getConnection(dbUrl, dbUser, dbPassword)
              connection.setAutoCommit(false)

              val updateStmt = connection.prepareStatement(
                s"UPDATE $table SET metadata_payload = ?::jsonb WHERE venue_id = ? AND alert_code = ? AND is_active = true"
              )

              var batchCount = 0
              partition.foreach { row =>
                updateStmt.setString(1, row.getAs[String]("metadata_payload"))
                updateStmt.setInt(2, row.getAs[Integer]("venue_id"))
                updateStmt.setString(3, row.getAs[String]("alert_code"))
                updateStmt.addBatch()
                batchCount += 1

                if (batchCount % 500 == 0) {
                  updateStmt.executeBatch()
                  connection.commit()
                  batchCount = 0
                }
              }

              if (batchCount > 0) {
                updateStmt.executeBatch()
                connection.commit()
              }

              updateStmt.close()
            } catch {
              case e: Exception =>
                if (connection != null) connection.rollback()
                // Logging inside Spark executors - error occurred
                e.printStackTrace()
            } finally {
              if (connection != null) connection.close()
            }
          }
      }
    }
  }

  def ackAlarms(df: DataFrame, tableName: String): Unit = {
    val alarmCount = df.count()
    log.logInfo(
      "ackAlarms: Processing alarms to acknowledge",
      Map("count" -> alarmCount.toString)
    )

    if (alarmCount == 0) {
      log.logInfo("ackAlarms: No alarms to acknowledge")
      return
    }

    val dbUrl = envConfig.DATABASE_URL
    val dbUser = envConfig.DATABASE_USER
    val dbPassword = envConfig.DATABASE_PASSWORD
    val cloudEventTopic = envConfig.CLOUD_EVENT_QUEUE_TOPIC
    val table = tableName

    df.foreachPartition { partition: Iterator[org.apache.spark.sql.Row] =>
      if (partition.nonEmpty) {
        var connection: java.sql.Connection = null
        try {
          connection =
            java.sql.DriverManager.getConnection(dbUrl, dbUser, dbPassword)
          connection.setAutoCommit(false)

          partition.foreach { row =>
            val venueId = row.getAs[Long]("venue_id")
            val alertCode = row.getAs[String]("alert_code")

            // Execute the update and insert into closed_alerts in a single transaction
            val upsertQuery =
              s"""
                 |with update_rows as (
                 |  Update $table set is_active = false, alert_status = 'acknowledge', updated_at = now() where venue_id = $venueId and is_active = true and alert_code = '$alertCode'
                 |  returning *
                 |)
                 |insert into closed_alerts
                 |select * from update_rows
                 |on conflict (id) do update
                 |set is_active = excluded.is_active
                 |returning *;
                 |""".stripMargin

            try {
              val stmt = connection.createStatement()
              val rs = stmt.executeQuery(upsertQuery)

              // Process returned rows to send Kafka notifications
              while (rs.next()) {
                val alarmId = rs.getInt("id")
                val timestamp = rs.getTimestamp("updated_at").getTime / 1000
                val orgId = rs.getLong("org_id")
                val metadataPayload = rs.getString("metadata_payload")
                val alertImpactValue = rs.getInt("alert_impact")
                val displayName = rs.getString("display_name")
                val venueName = rs.getString("venue_name")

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

                // Use singleton Kafka producer - no serialization issues!
                BatchKafkaProducer.send(payload, cloudEventTopic)
              }

              rs.close()
              stmt.close()
            } catch {
              case e: Exception =>
                // Logging inside Spark executors - error occurred
                e.printStackTrace()
            }
          }

          connection.commit()
          // Logging inside Spark executors - partition completed

        } catch {
          case e: Exception =>
            if (connection != null) connection.rollback()
            // Logging inside Spark executors - error occurred
            e.printStackTrace()
        } finally {
          if (connection != null) connection.close()
        }
      }
    }

    log.logInfo(
      "ackAlarms: Completed acknowledging alarms",
      Map("count" -> alarmCount.toString)
    )
  }


  private def updateExecutionRecordToDatabase(): Unit = {
    val lastTimestamp =
      LocalDateTime.now(ZoneOffset.UTC).format(timestampFormatter)
    val sparkJobId = "job_5_minute"
    val jobExecutionRecord = Seq(
      Row(currentTimestamp, lastTimestamp, sparkJobId)
    )
    var jobExecutionRecordDF = spark
      .createDataFrame(
        spark.sparkContext.parallelize(jobExecutionRecord),
        StructType(JOB_EXECUTION_RECORD_SCHEMA)
      )

    jobExecutionRecordDF = jobExecutionRecordDF
      .withColumn(
        "schedule_timestamp",
        lit(this.timeBoundaries.upperBoundString).cast(TimestampType)
      )
      .withColumn(
        "status",
        lit("success")
      )
      .withColumn(
        "execution_started_at",
        col("execution_started_at").cast(TimestampType)
      )
      .withColumn(
        "execution_completed_at",
        col("execution_completed_at").cast(TimestampType)
      )
    dbClient.writeToDatabase(jobExecutionRecordDF, "spark_execution_history")
  }

  private def roundDownToNearest5Min(): LocalDateTime = {
    val currentTimestamp: LocalDateTime = LocalDateTime.now(ZoneOffset.UTC)
    val roundedMinutes: Integer = (currentTimestamp.getMinute / 5) * 5
    val timestamp =
      currentTimestamp.withMinute(roundedMinutes).withSecond(0).withNano(0)
    timestamp
  }


  private def getFailedWebhook5Min: DataFrame = {
    val failedWebhookQuery: String =
      s"""
         |(with distinct_webhook_view as (
         |	select webhook_id, count(case when status_code >= 300 and status_code < 999 then status_code end) as failed_count,
         |	min(case when status_code >= 300 then status_code else null end) as status_code,
         |	min(case when status_code >= 300 then timestamp else null end) as timestamp,
         |	min(case when status_code >= 300 then "error" else null end) as "error",
         |	count(*) as total_count
         |	from webhook_events
         |	where timestamp >= '$webhookLowerLimit' and timestamp < '$webhookUpperLimit'
         |	group by webhook_id
         |)
         |select dwv.webhook_id, dwv.failed_count, dwv.total_count, webhooks.org_id, dwv.status_code, dwv.error, webhooks.url, dwv.timestamp, webhooks.mail_failed
         |from distinct_webhook_view dwv left join webhooks on (dwv.webhook_id = webhooks.webhook_id)
         |where failed_count >= 3
         |) as webhookQuery
         |""".stripMargin

    log.logDebug("Webhook query (failed): query={}", failedWebhookQuery)
    val failedWebhookSnapShot: DataFrame = dbClient.readFromDatabase(
      failedWebhookQuery,
      "webhook_events"
    )
    failedWebhookSnapShot
  }

  private def getRateLimitWebhook5Min: DataFrame = {
    val rateLimitWebhookQuery: String =
      s"""
         |(with distinct_webhook_view as (
         |	select webhook_id, count(case when status_code = 999 then status_code end) as rate_limit_count,
         |	min(case when status_code = 999 then timestamp else null end) as timestamp,
         |	count(*) as total_count
         |	from webhook_events
         |	where timestamp >= '$webhookLowerLimit' and timestamp < '$webhookUpperLimit'
         |	group by webhook_id
         |)
         |select dwv.webhook_id, dwv.rate_limit_count, dwv.total_count, webhooks.org_id, webhooks.url, dwv.timestamp, webhooks.mail_ratelimit
         |from distinct_webhook_view dwv left join webhooks on (dwv.webhook_id = webhooks.webhook_id)
         |where rate_limit_count >= 3
         |) as webhookQuery
         |""".stripMargin

    log.logDebug(
      "Webhook query (rate limit)",
      Map("query" -> rateLimitWebhookQuery)
    )
    val rateLimitWebhookSnapShot: DataFrame =
      dbClient.readFromDatabase(
        rateLimitWebhookQuery,
        "webhook_events"
      )
    rateLimitWebhookSnapShot
  }

 private def triggerWebhookMail(): Unit = {
   val failedDF = getFailedWebhook5Min
   failedDF.persist(MEMORY_AND_DISK_SER)
   val rateLimitDF = getRateLimitWebhook5Min
   rateLimitDF.persist(MEMORY_AND_DISK_SER)

   if (!failedDF.isEmpty) {
     val failedCount = failedDF.count()
     log.logInfo(
       "Webhooks: Failed count dataframe",
       Map("rows" -> failedCount.toString)
     )

     val failedDFToProcess = failedDF.where("mail_failed = false")

     if (!failedDFToProcess.isEmpty) {
       val failedToProcessCount = failedDFToProcess.count()
       log.logInfo(
         "Webhooks: Failed DF to process",
         Map("rows" -> failedToProcessCount.toString)
       )

       val failedJSON = failedDFToProcess.toJSON.collect().mkString(",")
       val failedKafkaPayload =
         s"""{"id":"system", "message":{"category":"$FAILED_CATEGORY", "data":{"type":"$FAILED_CATEGORY","payload":[$failedJSON]}}}"""
       log.logDebug(
         "Webhook Kafka payload (failed)",
         Map("payload" -> failedKafkaPayload)
       )

       // Send JSON to Kafka
       kafkaClient.send(failedKafkaPayload, EMAIL_TOPIC, null)
     }

     // Update the mail_failed status in database
     val failedWebhookIdsString = failedDF
       .select("webhook_id")
       .distinct()
       .collect()
       .map(_.getInt(0).toString)
       .mkString(",")
     log.logDebug(
       "Webhook IDs string (failed)",
       Map("ids" -> failedWebhookIdsString)
     )
     webhooksClient.updateWebhooks(
       failedWebhookIdsString,
       column = "mail_failed",
       flag = true
     )

   } else {
     log.logInfo("No MSPs found with Failed Count > 3")
     webhooksClient.updateWebhooks(null, column = "mail_failed", flag = false)
   }

   if (!rateLimitDF.isEmpty) {
     val rateLimitCount = rateLimitDF.count()
     log.logInfo(
       "Webhooks: Rate limit count dataframe",
       Map("rows" -> rateLimitCount.toString)
     )

     val rateLimitDFToProcess = rateLimitDF.where("mail_ratelimit = false")

     if (!rateLimitDFToProcess.isEmpty) {
       val rateLimitToProcessCount = rateLimitDFToProcess.count()
       log.logInfo(
         "Webhooks: Rate limit DF to process",
         Map("rows" -> rateLimitToProcessCount.toString)
       )

       // Generate JSON to send to Org Service
       log.logDebug("Generating rate limit count JSON")
       val rateLimitJSON = rateLimitDFToProcess.toJSON.collect().mkString(",")
       val rateLimitKafkaPayload =
         s"""{"id":"system", "message":{"category":"$RATE_LIMIT_CATEGORY", "data":{"type":"$RATE_LIMIT_CATEGORY","payload":[$rateLimitJSON]}}}"""
       log.logDebug(
         "Webhook Kafka payload (rate limit)",
         Map("payload" -> rateLimitKafkaPayload)
       )

       // Send JSON to Kafka
       kafkaClient.send(rateLimitKafkaPayload, EMAIL_TOPIC, null)
     }

     // Update the mail_ratelimit status in database
     val rateLimitWebhookIdsString = rateLimitDF
       .select("webhook_id")
       .distinct()
       .collect()
       .map(_.getInt(0).toString)
       .mkString(",")
     log.logDebug(
       "Webhook IDs string (rate limit)",
       Map("ids" -> rateLimitWebhookIdsString)
     )
     webhooksClient.updateWebhooks(
       rateLimitWebhookIdsString,
       column = "mail_ratelimit",
       flag = true
     )

   } else { // Mark every row's mail_ratelimit status to false
     log.logInfo("No MSPs found with Rate Limit Count > 3")
     webhooksClient.updateWebhooks(
       null,
       column = "mail_ratelimit",
       flag = false
     )
   }

   failedDF.unpersist(blocking = true)
   rateLimitDF.unpersist(blocking = true)
 }

  private def processVenueAlarms(): Unit = {
    val currentVenueStateDatabaseDF: DataFrame = currentVenueStateDB
    val enabledInfraStateDatabaseDF: DataFrame = enabledInfraStateDB
    var alertsDatabaseDF: DataFrame = activeAlertsDB
    val venueAlarmsExecutionStarted = System.currentTimeMillis()

    val venueAlertDatabaseDF = alertsDatabaseDF
      .where(
        col("alert_code").like("venue_%") && col("alert_code")
          .isin("venue_alr_1", "venue_alr_6", "venue_alr_7", "venue_alr_8")
      )

    alertsDatabaseDF = alertsDatabaseDF
      .where(
        col("alert_type") === "alarm" && col("alert_code")
          .isin("alr_1", "alr_6", "alr_7", "alr_8")
      )
      .join(
        enabledInfraStateDatabaseDF.select("infra_id", "venue_id"),
        Seq("infra_id", "venue_id"),
        "inner"
      )

    val df = alertsDatabaseDF
      .select(
        col("id"),
        col("venue_id").as("venue_id_db"),
        col("alert_code").as("alert_code_db"),
        col("infra_id").as("infra_id_db"),
        col("is_active").as("is_active_db")
      )

    log.logDebug(
      "VenueAlarms: Alert database snapshot",
      Map("rows" -> df.count().toString)
    )

    val countDf = df
      .groupBy("venue_id_db", "alert_code_db")
      .agg(
        countDistinct(col("infra_id_db")).as("alerts_infra_count")
      )

    log.logDebug(
      "VenueAlarms: Grouped by venue/alert",
      Map("rows" -> countDf.count().toString)
    )

    val disVenueId = alertsDatabaseDF
      .select("venue_id")
      .distinct()

    log.logDebug(
      "VenueAlarms: Distinct venues",
      Map("venues" -> disVenueId.count().toString)
    )

    val totalCountDf = disVenueId
      .join(
        enabledInfraStateDatabaseDF
          .select("infra_id", "venue_id")
          .where(col("is_real") === true and col("status") =!= "pending"),
        "venue_id",
        "inner"
      )
      .groupBy("venue_id")
      .agg(
        countDistinct("infra_id").as("total_infra_count")
      )

    log.logDebug(
      "VenueAlarms: Total infrastructure counts",
      Map("venues" -> totalCountDf.count().toString)
    )

    val finalDf = countDf
      .select(
        col("venue_id_db").as("venue_id"),
        col("alert_code_db").as("alert_code"),
        col("alerts_infra_count")
      )
      .join(totalCountDf, "venue_id", "inner")

    log.logDebug(
      "VenueAlarms: Final joined DataFrame",
      Map("rows" -> finalDf.count().toString)
    )

    val distributedDf = currentVenueStateDatabaseDF
      .where(col("venue_type_id") === 1)
      .select(
        col("venue_id").as("venue_id_dis"),
        explode(col("children")).as("children")
      )

    log.logDebug(
      "VenueAlarms: Distributed venues",
      Map("rows" -> distributedDf.count().toString)
    )

    var newDf = finalDf
      .join(
        distributedDf,
        finalDf("venue_id") === distributedDf("children"),
        "left"
      )

    newDf = newDf
      .withColumn(
        "parent_venue_id",
        when(col("venue_id_dis").isNull, col("venue_id"))
          .otherwise(col("venue_id_dis"))
      )

    newDf = newDf
      .drop("children")
      .groupBy("parent_venue_id", "alert_code")
      .agg(
        sum("alerts_infra_count").as("alerts_infra_count"),
        sum("total_infra_count").as("total_infra_count")
      )
      .withColumn(
        "percentage",
        round((col("alerts_infra_count") / col("total_infra_count")) * 100, 2)
      )

    log.logDebug(
      "VenueAlarms: Aggregated with percentages",
      Map("rows" -> newDf.count().toString)
    )

    //  to find the org_id
    newDf = newDf
      .join(
        currentVenueStateDatabaseDF.select("org_id", "venue_id", "venue_name"),
        newDf("parent_venue_id") === currentVenueStateDatabaseDF("venue_id"),
        "left"
      )

    newDf = newDf
      .withColumn("alert_code", concat(lit("venue_"), col("alert_code")))

    val raiseAlarmsDf = newDf
      .where(col("percentage") >= 30)
      .withColumn(
        "metadata_payload",
        to_json(
          struct(
            col("alerts_infra_count"),
            col("total_infra_count")
          )
        )
      )
      .filter(
        col("org_id").isNotNull &&
          col("venue_id").isNotNull &&
          col("venue_name").isNotNull
      )

    val raiseAlarmsCount = raiseAlarmsDf.count()
    log.logInfo(
      "VenueAlarms: Alarms to raise (percentage >= 30%)",
      Map("alarms" -> raiseAlarmsCount.toString)
    )
    raiseAlarms(raiseAlarmsDf, "alerts")

    val venueAlarmsRaisedPreviously = venueAlertDatabaseDF
      .join(
        raiseAlarmsDf,
        Seq("venue_id", "alert_code"),
        "left_anti"
      )
      .select("venue_id", "alert_code")

    val previousAlarmsCount = venueAlarmsRaisedPreviously.count()
    log.logInfo(
      "VenueAlarms: Venue alarms raised previously",
      Map("alarms" -> previousAlarmsCount.toString)
    )

    val ackAlarmsDf = newDf
      .where(col("percentage") < 30)
      .select("venue_id", "alert_code")

    val ackAlarmsCount = ackAlarmsDf.count()
    log.logInfo(
      "VenueAlarms: Alarms below threshold (percentage < 30%)",
      Map("alarms" -> ackAlarmsCount.toString)
    )

    val alarmsToAckDf = venueAlarmsRaisedPreviously.union(ackAlarmsDf)

    val totalAcksCount = alarmsToAckDf.count()
    log.logInfo(
      "VenueAlarms: Total alarms to acknowledge",
      Map("alarms" -> totalAcksCount.toString)
    )

    ackAlarms(alarmsToAckDf, "alerts")

    val venueAlarmsExecutionEnded = System.currentTimeMillis()

    log.logInfo(
      "VenueAlarms execution completed",
      Map(
        "timeSec" -> ((venueAlarmsExecutionEnded - venueAlarmsExecutionStarted) / 1000).toString
      )
    )

  }

  private def processRebootEvents(timeBoundaries: TimeBucket): Unit = {
    val upperBoundTimestamp = timeBoundaries.upperBoundString
    val lowerBoundTimestamp = timeBoundaries.lowerBoundString

    val venueTimezoneDF = currentVenueStateDB
      .select(
        col("venue_id"),
        col("venue_name").alias("name"),
        col("time_zone"),
        col("state")
      )

    val rebootEventsDF = rebootEventsDB
      .where(col("reason") =!= "socket" && col("reason") =!= "recovery")
      .join(
        venueTimezoneDF,
        rebootEventsDB("site_id") === venueTimezoneDF("venue_id"),
        "left"
      )
      .select(
        rebootEventsDB("org_id"),
        rebootEventsDB("venue_id"),
        rebootEventsDB("site_id"),
        rebootEventsDB("device_serial"),
        rebootEventsDB("infra_id"),
        rebootEventsDB("infra_name"),
        rebootEventsDB("reason"),
        rebootEventsDB("timestamp"),
        rebootEventsDB("infra_category"),
        venueTimezoneDF("time_zone"),
        venueTimezoneDF("name").alias("site_venue_name")
      )

    var rebootsDF = batchAgg.aggregateReboot5Minutes(
      rebootEventsDF,
      envConfig.WINDOW_TIME_5M
    )

    // Writing reboots count in utc timezone
    deltaClient.writeToDeltaBronze(
      rebootsDF,
      rebootsDestPath,
      Seq("dt", "hr")
    )
    dbClient.writeToDatabase(
      rebootsDF,
      "reboots_5_m"
    )

    // Handle infra level reboot alarms
    var infraRebootCountsDF =
      getRebootCounts(lowerBoundTimestamp, upperBoundTimestamp, "infra")
        .groupBy("org_id", "venue_id", "infra_id", "device_serial")
        .agg(
          sum(
            col("total_reboots") - col("factory_reboots") - col(
              "admin_reboots"
            ) - col("upgrade_reboots") - col("transfer_reboots") - col(
              "certupdate_reboots"
            ) - col("fixedconfig_reboots")
          ).alias("total_reboots"),
          last(col("upper_bound_local")).alias("upper_bound_local"),
          last(col("lower_bound_local")).alias("lower_bound_local"),
          last(col("infra_name")).alias("infra_name"),
          last(col("infra_category")).alias("infra_category")
        )
        .withColumn("ack_time", expr("lower_bound_local + interval 1 day"))
        .withColumn("duration", lit("7 days"))
        .withColumn(
          "metadata_payload",
          to_json(
            struct(
              col("infra_id"),
              col("infra_name"),
              col("infra_category"),
              col("ack_time"),
              col("duration")
            )
          )
        )
        .withColumn(
          "alert_code",
          lit("alr_14")
        )

    infraRebootCountsDF = infraRebootCountsDF
      .join(
        venueTimezoneDF,
        infraRebootCountsDF("venue_id") === venueTimezoneDF("venue_id"),
        "left"
      )
      .select(
        infraRebootCountsDF("*"),
        venueTimezoneDF("name").alias("venue_name"),
        venueTimezoneDF("state")
      )

    val infraRebootsAboveThreshold = infraRebootCountsDF
      .where(col("total_reboots") > 3 && col("state") === 4)
      .drop("state")

    raiseRebootAlarm(infraRebootsAboveThreshold, "alerts", "infra")

    val infraRebootsUnderThreshold = infraRebootCountsDF
      .where(col("total_reboots") <= 1 && date_format(col("upper_bound_local"),"HH:mm:ss") === "00:00:00")
      .drop("state")

    ackRebootAlarm(infraRebootsUnderThreshold, "alerts", "infra")

    // Handle venue level reboot alarms
    var venueRebootCountsDF = getRebootCounts(lowerBoundTimestamp, upperBoundTimestamp, "venue")
        .groupBy("org_id", "site_id")
        .agg(
          sum(
            col("total_reboots") - col("factory_reboots") - col(
              "admin_reboots"
            ) - col("upgrade_reboots") - col("transfer_reboots") - col(
              "certupdate_reboots"
            ) - col("fixedconfig_reboots")
          ).alias("total_reboots"),
          last(col("upper_bound_local")).alias("upper_bound_local"),
          last(col("lower_bound_local")).alias("lower_bound_local"),
          last(col("site_venue_name")).alias("venue_name")
        )
        .withColumnRenamed(
          "site_id",
          "venue_id"
        )
        .withColumn("ack_time", expr("lower_bound_local + interval 2 hours"))
        .withColumn("duration", lit("24 hours"))
        .withColumn(
          "metadata_payload",
          to_json(
            struct(
              col("venue_id"),
              col("venue_name"),
              col("ack_time"),
              col("duration")
            )
          )
        )
        .withColumn(
          "alert_code",
          lit("venue_alr_14")
        )


    venueRebootCountsDF =  venueRebootCountsDF
      .join(
        venueTimezoneDF,
        venueRebootCountsDF("venue_id") === venueTimezoneDF("venue_id"),
        "left"
      )
      .select(venueRebootCountsDF("*"), venueTimezoneDF("state"))

    val venueRebootsAboveThreshold = venueRebootCountsDF
      .where(col("total_reboots") > 10 && col("state") === 4)
      .drop("state")

    raiseRebootAlarm(venueRebootsAboveThreshold, "alerts", "venue")

    val venueRebootsUnderThreshold = venueRebootCountsDF
      .where(
        col("total_reboots") <= 1 &&
          (hour(col("upper_bound_local")) % 2 === 0) &&
          (minute(col("upper_bound_local")) === 0) &&
          (second(col("upper_bound_local")) === 0)
      )
      .drop("state")

    ackRebootAlarm(venueRebootsUnderThreshold, "alerts", "venue")
  }

  // get all the reboot counters required for alarm generation
  private def getRebootCounts(lowerBoundTimestamp: String, upperBoundTimestamp: String, level: String): DataFrame = {
    val lowerBoundLocal = if (level == "infra") {
      s"date_trunc('day', ('$lowerBoundTimestamp'::timestamp without time zone at time zone 'UTC') at time zone time_zone)"
    } else {
      s"""
         |date_trunc('hour', (('$lowerBoundTimestamp'::timestamp without time zone at time zone 'UTC') at time zone time_zone)) - (EXTRACT(hour FROM (('$lowerBoundTimestamp'::timestamp without time zone at time zone 'UTC') at time zone time_zone))::int % 2) * interval '1 hour'""".stripMargin.trim
    }

    val query =
      s"""
         |(SELECT *
         |FROM (
         |  SELECT
         |    (ts AT TIME ZONE 'UTC') AT TIME ZONE time_zone AS local_time,
         |    ('$upperBoundTimestamp'::timestamp without time zone at time zone 'UTC') at time zone time_zone AS upper_bound_local,
         |    $lowerBoundLocal AS lower_bound_local,
         |    *
         |  FROM
         |    reboots_5_m
         |  ORDER BY ts DESC
         |) AS temp
         |WHERE local_time >= lower_bound_local
         |  AND local_time < upper_bound_local) as rebootCounts
         |""".stripMargin

    val rebootCounts = dbClient.readFromDatabase(
      query,
      "reboots_5_m"
    )

    rebootCounts
  }


  private def raiseRebootAlarm(df: DataFrame, tableName: String, level: String): Unit = {
    val alarmCount = df.count()
    log.logInfo(
      s"raiseRebootAlarm: Processing $level reboot alarms",
      Map("count" -> alarmCount.toString)
    )

    if (alarmCount == 0) {
      log.logInfo(s"raiseRebootAlarm: No $level reboot alarms to process")
      return
    }

    // Extract config values to avoid serialization issues
    val dbUrl = envConfig.DATABASE_URL
    val dbUser = envConfig.DATABASE_USER
    val dbPassword = envConfig.DATABASE_PASSWORD
    val cloudEventTopic = envConfig.CLOUD_EVENT_QUEUE_TOPIC
    val table = tableName

    // Use foreachPartition for distributed processing with batched database operations
    df.foreachPartition { partition: Iterator[org.apache.spark.sql.Row] =>
      if (partition.nonEmpty) {
        var connection: java.sql.Connection = null
        try {
          connection =
            java.sql.DriverManager.getConnection(dbUrl, dbUser, dbPassword)
          connection.setAutoCommit(false)

          val checkStmt = connection.prepareStatement(
            s"SELECT * FROM $table WHERE ${
              if (level == "infra") "infra_id"
              else "venue_id"
            } = ? AND alert_code = ? AND is_active = true"
          )
          val insertStmt = connection.prepareStatement(
            if (level == "infra") {
              s"""INSERT INTO $table (org_id, venue_id, alert_type, created_at, updated_at, alert_status, affected_entities, alert_impact, alert_code, infra_id, display_name, is_active, metadata_payload)
                VALUES (?, ?, 'alarm', now(), now(), 'open', ?::jsonb, ?, ?, ?, ?, true, ?::jsonb) RETURNING *"""
            } else {
              s"""INSERT INTO $table (org_id, venue_id, alert_type, created_at, updated_at, alert_status, affected_entities, alert_impact, alert_code, display_name, is_active, metadata_payload)
                VALUES (?, ?, 'alarm', now(), now(), 'open', ?::jsonb, ?, ?, ?, true, ?::jsonb) RETURNING *"""
            },
            java.sql.Statement.RETURN_GENERATED_KEYS
          )
          val updateStmt = connection.prepareStatement(
            if (level == "infra") {
              s"""UPDATE $table SET metadata_payload = ?::jsonb, alert_impact = ? WHERE infra_id = ? AND is_active = true AND alert_code = ?
                AND ((metadata_payload->>'ack_time')::timestamp + interval '1 day') <= ?"""
            } else {
              s"""UPDATE $table SET metadata_payload = ?::jsonb, alert_impact = ? WHERE venue_id = ? AND is_active = true AND alert_code = ?
                AND ((metadata_payload->>'ack_time')::timestamp + interval '2 hours') <= ?"""
            }
          )

          var batchCount = 0

          partition.foreach { row =>
            val venueId: Long =
              if (level == "infra") row.getAs[Long]("venue_id")
              else row.getAs[Integer]("venue_id").toLong
            val infraId: Int =
              if (level == "infra") row.getAs[Integer]("infra_id") else 0
            val venueName = row.getAs[String]("venue_name").replace("'", "''")
            val infraName =
              if (level == "infra")
                row.getAs[String]("infra_name").replace("'", "''")
              else ""
            val infraCategory =
              if (level == "infra") row.getAs[String]("infra_category") else ""
            val mac =
              if (level == "infra") row.getAs[String]("device_serial") else ""
            val alertCode = row.getAs[String]("alert_code")
            val orgId = row.getAs[Long]("org_id")
            val metadataPayload = row.getAs[String]("metadata_payload")
            val displayName = alert_code_map(alertCode)("display_name")
            val alertImpact = alert_code_map(alertCode)("alert_impact")
            val alertImpactValue =
              if (alertImpact == "Minor") 0
              else if (alertImpact == "Major") 1
              else 2
            val upperBoundLocal =
              row.getAs[java.sql.Timestamp]("upper_bound_local")
            val upperBoundLocalDT = upperBoundLocal.toLocalDateTime
            val formatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")
            val upperBoundLocalStr = upperBoundLocalDT.format(formatter)

            val shouldExecute = level match {
              case "infra" =>
                upperBoundLocalDT.toLocalTime.equals(
                  java.time.LocalTime.MIDNIGHT
                )
              case "venue" =>
                upperBoundLocalDT.getMinute == 0 && upperBoundLocalDT.getSecond == 0 && upperBoundLocalDT.getHour % 2 == 0
              case _ => false
            }

            val entityId: Int = if (level == "infra") infraId else venueId.toInt

            // Check if alarm already exists
            checkStmt.setInt(1, entityId)
            checkStmt.setString(2, alertCode)
            val existsRS = checkStmt.executeQuery()
            val alarmExists = existsRS.next()
            existsRS.close()

            if (!alarmExists) {
              // Insert new alarm
              val affectedEntitiesJson = if (level == "infra") {
                s"""[{"infra_id": $infraId, "infra_name": "$infraName", "infra_category": "$infraCategory"}]"""
              } else {
                s"""[{"org_id": $orgId, "venues": [{"venue_id": $venueId, "venue_name": "$venueName"}]}]"""
              }

              var paramIndex = 1
              insertStmt.setLong(paramIndex, orgId);
              paramIndex += 1
              insertStmt.setLong(paramIndex, venueId);
              paramIndex += 1
              insertStmt.setString(paramIndex, affectedEntitiesJson);
              paramIndex += 1
              insertStmt.setInt(paramIndex, alertImpactValue);
              paramIndex += 1
              insertStmt.setString(paramIndex, alertCode);
              paramIndex += 1
              if (level == "infra") {
                insertStmt.setInt(paramIndex, infraId);
                paramIndex += 1
              }
              insertStmt.setString(paramIndex, displayName);
              paramIndex += 1
              insertStmt.setString(paramIndex, metadataPayload)

              val insertRS = insertStmt.executeQuery()
              if (insertRS.next()) {
                val alarmId = insertRS.getInt("alert_id")
                val timestamp =
                  insertRS.getTimestamp("created_at").getTime / 1000

                // Send Kafka notification
                val infraObject = if (level == "infra")
                  s""""infra": {"id": $infraId, "name": "$infraName", "mac": "$mac", "type": "$infraCategory"},"""
                else ""
                val serial =
                  if (level == "infra") s""""serial": "$mac",""" else ""

                val payload =
                  s"""{"id": "", "message": {"category": "alert", "alert_code": "$alertCode", "data": {"system": {}, "payload": {"payload": {"org": {"id": $orgId}, "venue": {"id": $venueId, "name": "$venueName"}, $infraObject "alarm_id": $alarmId, "status": "active", "metadata": $metadataPayload}, "timestamp": $timestamp, "alert_type": "n3", "impact": "$alertImpact", $serial "display_name": "$displayName"}}}}"""

                try {
                  // Use singleton BatchKafkaProducer to avoid serialization issues
                  BatchKafkaProducer.send(payload, cloudEventTopic)
                } catch {
                  case e: Exception =>
                    // Logging inside Spark executors - error occurred
                    e.printStackTrace()
                }
              }
              insertRS.close()

            } else if (shouldExecute) {
              // Update existing alarm
              updateStmt.setString(1, metadataPayload)
              updateStmt.setInt(2, alertImpactValue)
              updateStmt.setInt(3, entityId)
              updateStmt.setString(4, alertCode)
              updateStmt.setString(5, upperBoundLocalStr)
              updateStmt.addBatch()
              batchCount += 1

              if (batchCount % 500 == 0) {
                updateStmt.executeBatch()
                connection.commit()
                batchCount = 0
              }
            }
          }

          if (batchCount > 0) {
            updateStmt.executeBatch()
            connection.commit()
          }

          checkStmt.close()
          insertStmt.close()
          updateStmt.close()

        } catch {
          case e: Exception =>
            if (connection != null) connection.rollback()
            // Logging inside Spark executors - error occurred
            e.printStackTrace()
        } finally {
          if (connection != null) connection.close()
        }
      }
    }

    log.logInfo(
      s"raiseRebootAlarm: Completed processing $level reboot alarms",
      Map("count" -> alarmCount.toString)
    )
  }

  private def ackRebootAlarm(df: DataFrame, tableName: String, level: String): Unit = {

    val alarmCount = df.count()
    log.logInfo(
      s"ackRebootAlarm: Processing $level reboot alarm acknowledgments",
      Map("count" -> alarmCount.toString)
    )

    if (alarmCount == 0) {
      log.logInfo(s"ackRebootAlarm: No $level reboot alarms to acknowledge")
      return
    }

    val dbUrl = envConfig.DATABASE_URL
    val dbUser = envConfig.DATABASE_USER
    val dbPassword = envConfig.DATABASE_PASSWORD
    val cloudEventTopic = envConfig.CLOUD_EVENT_QUEUE_TOPIC
    val table = tableName

    df.foreachPartition { partition: Iterator[org.apache.spark.sql.Row] =>
      if (partition.nonEmpty) {
        var connection: java.sql.Connection = null
        try {
          connection =
            java.sql.DriverManager.getConnection(dbUrl, dbUser, dbPassword)
          connection.setAutoCommit(false)

          val entityConditionField =
            if (level == "infra") "infra_id" else "venue_id"

          val severityUpdateStmt = connection.prepareStatement(
            s"""UPDATE $table SET alert_impact = 0 WHERE $entityConditionField = ? AND is_active = true AND alert_code = ?
              AND ((metadata_payload->>'ack_time')::timestamp < ?)"""
          )

          var batchCount = 0

          partition.foreach { row =>
            val venueId: Long =
              if (level == "infra") row.getAs[Long]("venue_id")
              else row.getAs[Integer]("venue_id").toLong
            val venueName = row.getAs[String]("venue_name").replace("'", "''")
            val infraId: Int =
              if (level == "infra") row.getAs[Integer]("infra_id") else 0
            val infraName =
              if (level == "infra")
                row.getAs[String]("infra_name").replace("'", "''")
              else ""
            val infraCategory =
              if (level == "infra") row.getAs[String]("infra_category") else ""
            val mac =
              if (level == "infra") row.getAs[String]("device_serial") else ""
            val alertCode = row.getAs[String]("alert_code")
            val upperBoundLocal =
              row.getAs[java.sql.Timestamp]("upper_bound_local")
            val formatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")
            val upperBoundLocalStr =
              upperBoundLocal.toLocalDateTime.format(formatter)
            val entityId: Int = if (level == "infra") infraId else venueId.toInt

            // Update severity (batch operation)
            severityUpdateStmt.setInt(1, entityId)
            severityUpdateStmt.setString(2, alertCode)
            severityUpdateStmt.setString(3, upperBoundLocalStr)
            severityUpdateStmt.addBatch()
            batchCount += 1

            if (batchCount % 500 == 0) {
              severityUpdateStmt.executeBatch()
              connection.commit()
              batchCount = 0
            }

            val upsertQuery =
              s"""
                 |with update_rows as (
                 |  Update $table set is_active = false, alert_status = 'acknowledge', updated_at = now()
                 |  where $entityConditionField = $entityId and is_active = true and alert_code = '$alertCode'
                 |  and ((metadata_payload->>'ack_time')::timestamp + (metadata_payload->>'duration')::interval) <= '$upperBoundLocalStr'
                 |  returning *
                 |)
                 |insert into closed_alerts
                 |select * from update_rows
                 |on conflict (id) do update
                 |set is_active = excluded.is_active
                 |returning *;
                 |""".stripMargin

            try {
              val stmt = connection.createStatement()
              val rs = stmt.executeQuery(upsertQuery)

              while (rs.next()) {
                val alarmId = rs.getInt("id")
                val timestamp = rs.getTimestamp("updated_at").getTime / 1000
                val orgId = rs.getLong("org_id")
                val metadataPayload = rs.getString("metadata_payload")
                val alertImpactValue = rs.getInt("alert_impact")
                val displayName = rs.getString("display_name")

                val alertImpact =
                  if (alertImpactValue == 0) "Minor"
                  else if (alertImpactValue == 1) "Major"
                  else "Critical"

                val infraObject = if (level == "infra")
                  s""""infra": {"id": $infraId, "name": "$infraName", "mac": "$mac", "type": "$infraCategory"},"""
                else ""
                val serial =
                  if (level == "infra") s""""serial": "$mac",""" else ""

                val payload =
                  s"""{"id": "", "message": {"category": "alert_ack", "alert_code": "$alertCode", "data": {"system": {}, "payload": {"payload": {"org": {"id": $orgId}, "venue": {"id": $venueId, "name": "$venueName"}, $infraObject "alarm_id": $alarmId, "status": "inactive", "metadata": $metadataPayload}, "timestamp": $timestamp, "alert_type": "n3", "impact": "$alertImpact", $serial "display_name": "$displayName"}}}}"""

                try {
                  // Use singleton BatchKafkaProducer to avoid serialization issues
                  BatchKafkaProducer.send(payload, cloudEventTopic)
                } catch {
                  case e: Exception =>
                    // Logging inside Spark executors - error occurred
                    e.printStackTrace()
                }
              }

              rs.close()
              stmt.close()
            } catch {
              case e: Exception =>
                e.printStackTrace()
            }
          }

          if (batchCount > 0) {
            severityUpdateStmt.executeBatch()
            connection.commit()
          }

          severityUpdateStmt.close()

        } catch {
          case e: Exception =>
            if (connection != null) connection.rollback()
            e.printStackTrace()
        } finally {
          if (connection != null) connection.close()
        }
      }
    }

    log.logInfo(
      s"ackRebootAlarm: Completed acknowledging $level reboot alarms",
      Map("count" -> alarmCount.toString)
    )
  }

  def startExecution(): Unit = {
    val executionStart = System.currentTimeMillis()

    LogSep.section()
    log.logInfo(
      "BatchNotification execution started: startTime={}, timeWindow={}, date={}, hour={}",
      currentTimestamp,
      s"${timeBoundaries.lowerBoundString} to ${timeBoundaries.upperBoundString}",
      timeBoundaries.dateToCheck,
      timeBoundaries.hourToCheck
    )
    LogSep.section()


    log.logInfo("Processing venue alarms: phase={}", "2")
    val alarmStart = System.currentTimeMillis()

    processVenueAlarms()

    val alarmTime = (System.currentTimeMillis() - alarmStart) / 1000.0
    log.logInfo(
      "Venue alarm processing completed: durationSec={}",
      f"$alarmTime%.3f"
    )

    log.logInfo("Processing reboot events: phase={}", "3")
    val rebootStart = System.currentTimeMillis()

    processRebootEvents(timeBoundaries)

    val rebootTime = (System.currentTimeMillis() - rebootStart) / 1000.0
    log.logInfo(
      "Reboot event processing completed: durationSec={}",
      f"$rebootTime%.3f"
    )

    log.logInfo("Triggering webhook email notifications: phase={}", "4")
    val webhookStart = System.currentTimeMillis()

   triggerWebhookMail()

    val webhookTime = (System.currentTimeMillis() - webhookStart) / 1000.0
    log.logInfo(
      "Webhook notification processing completed: durationSec={}",
      f"$webhookTime%.3f"
    )

    log.logInfo("Updating execution record: phase={}", "5")
    val updateStart = System.currentTimeMillis()

    updateExecutionRecordToDatabase()

    val updateTime = (System.currentTimeMillis() - updateStart) / 1000.0
    log.logInfo("Execution record updated: durationSec={}", f"$updateTime%.3f")

    log.logDebug("Unpersisting cached DataFrames: action={}", "cleanup")
    currentVenueStateDB.unpersist()
    enabledInfraStateDB.unpersist()
    activeAlertsDB.unpersist()
    log.logDebug("Memory cleanup completed: action={}", "cleanup")

    val totalTime = (System.currentTimeMillis() - executionStart) / 1000.0

    LogSep.section()
    log.logInfo(
      "BatchNotification job completed successfully:\n  totalTimeSec={}\n  dbReadSec={}\n  dbReadPct={}\n  alarmSec={}\n  alarmPct={}\n  rebootSec={}\n  rebootPct={}\n  webhookSec={}\n  webhookPct={}\n  updateSec={}\n  updatePct={}",
      f"$totalTime%.2f",
      f"$dbReadTime%.2f",
      f"${(dbReadTime / totalTime * 100)}%.1f",
      f"$alarmTime%.2f",
      f"${(alarmTime / totalTime * 100)}%.1f",
      f"$rebootTime%.2f",
      f"${(rebootTime / totalTime * 100)}%.1f",
      f"$webhookTime%.2f",
      f"${(webhookTime / totalTime * 100)}%.1f",
      f"$updateTime%.2f",
      f"${(updateTime / totalTime * 100)}%.1f"
    )
    LogSep.section()
      }


}

object BatchKafkaProducer {
  @transient private lazy val producer: org.apache.kafka.clients.producer.KafkaProducer[String, String] = {
    val kafkaType = sys.env.getOrElse("KAFKA_TYPE", "kafka")
    val kafkaUrl = sys.env.getOrElse("KAFKA_URL", "localhost:9092")
    val mskClusterArn = sys.env.getOrElse("MSK_CLUSTER_ARN", "")
    val region = sys.env.getOrElse("REGION", "ap-south-1")
    
    val brokers = infrastructure.messaging.kafka.KafkaEventPublisher.resolveBrokers(
      kafkaType,
      kafkaUrl,
      mskClusterArn,
      region
    )
    
    val props = new java.util.Properties()
    props.put(
      org.apache.kafka.clients.producer.ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,
      brokers
    )
    props.put(
      org.apache.kafka.clients.CommonClientConfigs.SECURITY_PROTOCOL_CONFIG,
      "SSL"
    )
    props.put(
      org.apache.kafka.clients.producer.ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
      "org.apache.kafka.common.serialization.StringSerializer"
    )
    props.put(
      org.apache.kafka.clients.producer.ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
      "org.apache.kafka.common.serialization.StringSerializer"
    )
    
    new org.apache.kafka.clients.producer.KafkaProducer[String, String](props)
  }
  
  def send(record: String, topic: String): Unit = {
    val message = new org.apache.kafka.clients.producer.ProducerRecord[String, String](topic, null, record)
    producer.send(message)
  }
  
  def flush(): Unit = {
    producer.flush()
  }
}
