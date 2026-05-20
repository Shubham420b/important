package shasta.telemetry.datapipeline
package sparkJobs.batch

import java.time.{LocalDateTime, ZoneOffset}
import java.time.format.DateTimeFormatter
import java.util.Properties
import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.functions.{col, concat, countDistinct, date_format, explode, expr, from_json, from_unixtime, from_utc_timestamp, hour, last, lit, lower, minute, regexp_replace, round, second, struct, sum, to_date, to_json, when}
import org.apache.spark.sql.streaming.Trigger
import org.apache.spark.sql.types.{ByteType, StructType, TimestampType}
import org.apache.spark.storage.StorageLevel.MEMORY_AND_DISK_SER
import configManager.Schemas._
import configManager.{AppConfig, CheckExecution, DatabaseConfig, TimeBoundaries}
import utilsManager.SparkManager
import utilsManager.CustomUtils.{alert_code_map, generateTableName, getDBConnectionProperties, getMSKBrokers, getTablePrefix, writeBatchToDeltaLake}
import sparkJobs.batch.batchTransformations.transformationsBatch5Minute._

import shasta.telemetry.datapipeline.Service.{DatabaseService, KafkaService}
import sparkJobs.scalaUDF.Webhooks.updateWebhooks

import software.amazon.awssdk.regions.Region

import java.sql.{DriverManager, ResultSet}
import scala.collection.mutable.ListBuffer

class Batch5Minute(val appConfig: AppConfig) {
  private val deltalakeCheckpointPrefix: String = appConfig.DELTALAKE_CHECKPOINT_PREFIX
  private val tablePrefix: String = getTablePrefix(appConfig.DEPLOYMENT_ENV)
  private val destinationBucketName: String = appConfig.BRONZE_BUCKET
  private val destinationTimePrefix: String = appConfig.TIME_PREFIX_5M
  private val EMAIL_TOPIC: String = appConfig.EMAIL_TOPIC
  private val FAILED_CATEGORY: String = appConfig.FAILED_CATEGORY
  private val RATE_LIMIT_CATEGORY: String = appConfig.RATE_LIMIT_CATEGORY
  var totalStatePayloadProcessed: BigInt = 0
  var totalConnectionPayloadProcessed: BigInt = 0

  private val infraConnectionTable: String = "infra_connection_stats"
  private val infraUnitTable: String = "infra_unit_stats"
  private val infraRadiosTable: String = "infra_radio_stats"
  private val infraInterfacesTable: String = "infra_interfaces_stats"
  private val infraSSIDsTable: String = "infra_ssids_stats"
  private val infraLinkStateTable: String = "infra_link_state_stats"
  private val infraUserdeviceTable: String = "infra_userdevice_stats"
  private val infraNeighbourTable: String = "infra_neighbour_stats"
  private val infraRadioSurveyTable: String = "infra_radio_survey_stats"
  private val venueTrafficTable: String = "new_venue_traffic_stats"
  private val orgTrafficTable: String = "new_org_traffic_stats"
  private val infraRebootsTable: String = "infra_reboot_stats"
  private var kafkaStreamState: DataFrame = null
  private val kafkaStreamConnection: DataFrame = null

  private val infraStatusDestinationTableName: String = generateTableName(destinationBucketName, destinationTimePrefix, tablePrefix, infraConnectionTable)
  private val unitStatsDestinationTableName: String = generateTableName(destinationBucketName, destinationTimePrefix, tablePrefix, infraUnitTable)
  private val radioStatsDestinationTableName: String = generateTableName(destinationBucketName, destinationTimePrefix, tablePrefix, infraRadiosTable)
  private val interfacesStatsDestinationTableName: String = generateTableName(destinationBucketName, destinationTimePrefix, tablePrefix, infraInterfacesTable)
  private val ssidsStatsDestinationTableName: String = generateTableName(destinationBucketName, destinationTimePrefix, tablePrefix, infraSSIDsTable)
  private val linkstateStatsDestinationTableName: String = generateTableName(destinationBucketName, destinationTimePrefix, tablePrefix, infraLinkStateTable)
  private val userdeviceStatsDestinationTableName: String = generateTableName(destinationBucketName, destinationTimePrefix, tablePrefix, infraUserdeviceTable)
  private val neighbourDestinationTableName: String = generateTableName(destinationBucketName, destinationTimePrefix, tablePrefix, infraNeighbourTable)
  private val radioSurveyStatsDestinationTableName: String = generateTableName(destinationBucketName, destinationTimePrefix, tablePrefix, infraRadioSurveyTable)
  private val venueTrafficStatsDestinationTableName: String = generateTableName(destinationBucketName, destinationTimePrefix, tablePrefix, venueTrafficTable)
  private val orgTrafficStatsDestinationTableName: String = generateTableName(destinationBucketName, destinationTimePrefix, tablePrefix, orgTrafficTable)
  private val rebootsDestinationTableName: String = generateTableName(destinationBucketName, destinationTimePrefix, tablePrefix, infraRebootsTable)
  private val orgStateDestinationTableName: String = generateTableName(destinationBucketName, destinationTimePrefix, tablePrefix, "org_state")
  private val venueStateDestinationTableName: String = generateTableName(destinationBucketName, destinationTimePrefix, tablePrefix, "venue_state")
  private val infraStateDestinationTableName: String = generateTableName(destinationBucketName, destinationTimePrefix, tablePrefix, "infra_state")

  private val kafkaCheckpointLocation: String = "s3a://" + appConfig.CODEBASE_BUCKET + "/kafka_checkpoints3/" + appConfig.TIME_PREFIX_5M + "_checkpoint_11"

  private val sparkManagerObject = new SparkManager(appConfig)
  private val sparkClient: SparkSession = sparkManagerObject.getOrCreateSparkSession()
  private val timeBoundaries: TimeBoundaries = getTimeBoundaries
  private val connectionProperties: Properties = getDBConnectionProperties(DatabaseConfig(appConfig.DATABASE_URL, appConfig.DATABASE_USER, appConfig.DATABASE_PASSWORD))
  private val timestampFormatter: DateTimeFormatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")
  private val currentTimestamp: String = LocalDateTime.now(ZoneOffset.UTC).format(timestampFormatter)

  def getExecutionSequence: CheckExecution = {
    var is15MinuteAggRequired: Boolean = false
    var is30MinuteAggRequired: Boolean = false
    val currentTimestamp: LocalDateTime = LocalDateTime.now(ZoneOffset.UTC)
    val minutesInCurrentTimestamp: Integer = currentTimestamp.getMinute
    if (
      minutesInCurrentTimestamp >= 15 && minutesInCurrentTimestamp < 20 ||
        minutesInCurrentTimestamp >= 30 && minutesInCurrentTimestamp < 35 ||
        minutesInCurrentTimestamp >= 45 && minutesInCurrentTimestamp < 50 ||
        minutesInCurrentTimestamp >= 0 && minutesInCurrentTimestamp < 5
    ) is15MinuteAggRequired = true

    if (
      minutesInCurrentTimestamp >= 30 && minutesInCurrentTimestamp < 35 ||
        minutesInCurrentTimestamp >= 0 && minutesInCurrentTimestamp < 5
    ) is30MinuteAggRequired = true

    CheckExecution(is15MinuteAggRequired = is15MinuteAggRequired, is30MinuteAggRequired = is30MinuteAggRequired)
  }

  def getTimeBoundaries: TimeBoundaries = {
    var is15MinuteAggRequired: Boolean = false
    var is30MinuteAggRequired: Boolean = false
    val currentTimestamp: LocalDateTime = LocalDateTime.now(ZoneOffset.UTC)
    val dateFormatter: DateTimeFormatter = DateTimeFormatter.ofPattern("yyyy-MM-dd")
    val timestampFormatter: DateTimeFormatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")
    val minutesInCurrentTimestamp: Integer = currentTimestamp.getMinute
    if (
      minutesInCurrentTimestamp >= 15 && minutesInCurrentTimestamp < 20 ||
        minutesInCurrentTimestamp >= 30 && minutesInCurrentTimestamp < 35 ||
        minutesInCurrentTimestamp >= 45 && minutesInCurrentTimestamp < 50 ||
        minutesInCurrentTimestamp >= 0 && minutesInCurrentTimestamp < 5
    ) is15MinuteAggRequired = true

    if (
      minutesInCurrentTimestamp >= 30 && minutesInCurrentTimestamp < 45 ||
        minutesInCurrentTimestamp >= 0 && minutesInCurrentTimestamp < 15
    ) is30MinuteAggRequired = true

    val upperBound: LocalDateTime = {
      val minute = (minutesInCurrentTimestamp / 5) * 5
      currentTimestamp.withMinute(minute).withSecond(0).withNano(0)
    }

    val lowerBound: LocalDateTime = upperBound.minusMinutes(5)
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

    TimeBoundaries(currentTimestamp = currentTimestamp,lowerBoundString = lowerBoundString, upperBoundString = upperBoundString, dateToCheck = dateToCheck, hourToCheck = hourToCheck, is30MinuteAggRequired = is30MinuteAggRequired)
  }

//  private def readDataFromDatabase(databaseQuery: String): DataFrame = {
//    sparkClient
//      .read
//      .jdbc(
//        appConfig.DATABASE_URL, databaseQuery, connectionProperties
//      )
//  }

//  private def writeBatchToDatabase(dfToWrite: DataFrame, tableName: String): Unit = {
//    println("Writing in database for table: ", tableName)
//    dfToWrite
//      .write
//      .mode("append")
//      .jdbc(appConfig.DATABASE_URL, tableName, connectionProperties)
//  }

//  private def getOrganizationSnapshot: DataFrame = {
//    val orgStateQuery =
//      """(
//        |select org_id, display_name as org_name, org_type_id, parent_org_id as org_parent_id, state, children
//        |from public."Organization" where is_active = true
//        |) AS org_table""".stripMargin
//
//    val orgSateDBSnapshot: DataFrame = readDataFromDatabase(orgStateQuery)
//    val orgStateDF: DataFrame = orgSateDBSnapshot
//      .withColumn(
//        "ts",
//        lit(currentTimestamp).cast(TimestampType)
//      )
//      .select(
//        to_date(col("ts")).alias("dt"),
//        hour(col("ts")).cast(ByteType).alias("hr"),
//        col("*")
//      )
//    orgStateDF
//  }

  private def getVenueSnapshot: DataFrame = {
    val venueStateQuery =
      """(
        |select org_id, venue_id, name as venue_name, venue_type as venue_type_id, parent_venue_id as venue_parent_id, state, children
        |from public."Venue" where is_active = true
        |) AS venue_table""".stripMargin

    val venueStateDBSnapshot: DataFrame = DatabaseService.readDataFromDatabase(sparkClient, venueStateQuery)
    val venueStateDF: DataFrame = venueStateDBSnapshot
      .withColumn(
        "ts",
        lit(currentTimestamp).cast(TimestampType)
      )
      .select(
        to_date(col("ts")).alias("dt"),
        hour(col("ts")).cast(ByteType).alias("hr"),
        col("*")
      )
    venueStateDF
  }

  private def getInfrastructureSnapshot: DataFrame = {
    val infraStateQuery =
      """(
        |select i.org_id, venue_id, infra_item_id as infra_id, mac_address as device_serial, infra_display_name as infra_name, status, infra_category, infra_type_id, type as infra_type, real_infra as is_real
        |from public."Infrastructure" i join public."Organization" o on i.org_id = o.org_id where i.is_active = true and i.enabled = true and o.org_type_id != 4 and o.is_active = true
        |) AS infra_table""".stripMargin

    val infraStateDBSnapshot: DataFrame = DatabaseService.readDataFromDatabase(sparkClient, infraStateQuery)
    val infraStateDF: DataFrame = infraStateDBSnapshot
      .withColumn(
        "ts",
        lit(currentTimestamp).cast(TimestampType)
      )
      .select(
        to_date(col("ts")).alias("dt"),
        hour(col("ts")).cast(ByteType).alias("hr"),
        col("*")
      )
    infraStateDF
  }

  private def getAlertsSnapshot: DataFrame = {
    val alertStateQuery =
      """(
      select * from alerts where updated_at is not null and is_active = true and alert_status not in ('silent', 'silent_acknowledge') and
      case when alert_code ilike 'venue_%' then infra_id is null else infra_id is not null end
    ) as alerts_table"""

    val alertStateDBSnapshot: DataFrame = DatabaseService.readDataFromDatabase(sparkClient, alertStateQuery)
    val alertStateDF: DataFrame = alertStateDBSnapshot

    alertStateDF
  }

  private def getEventsSnapshot(lowerBoundTimestamp: String, upperBoundTimestamp: String): DataFrame = {
    val eventsQuery =
      s"""
         |(select timestamp, org_id, venue_id, device_serial, (payload->>'infra_id')::int as infra_id, (payload->>'site_id')::int as site_id, payload->>'reason' as reason, payload->>'infra_name' as infra_name, payload->>'infra_category_name' as infra_category from events
         |where event_type = 'pipeline.unit.boot-up' and timestamp >= '$lowerBoundTimestamp' and timestamp < '$upperBoundTimestamp' order by timestamp desc) as temp
         |""".stripMargin

    val eventsDBSnapshot: DataFrame = DatabaseService.readDataFromDatabase(sparkClient, eventsQuery)
    eventsDBSnapshot
  }

  // get all the reboot counters required for alarm generation
  private def getRebootCounts(lowerBoundTimestamp: String, upperBoundTimestamp: String, level: String): DataFrame = {
    val lowerBoundLocal = if (level == "infra") {
      s"date_trunc('day', ('$lowerBoundTimestamp'::timestamp without time zone at time zone 'UTC') at time zone time_zone)"
    } else {
      s"""
         |date_trunc('hour', (('$lowerBoundTimestamp'::timestamp without time zone at time zone 'UTC') at time zone time_zone)) - (EXTRACT(hour FROM (('$lowerBoundTimestamp'::timestamp without time zone at time zone 'UTC') at time zone time_zone))::int % 2) * interval '1 hour'
    """.stripMargin.trim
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

    println(query)

    val rebootCounts = DatabaseService.readDataFromDatabase(sparkClient, query)

    rebootCounts
  }

  private def writeToDatabase(query: String): ResultSet = {
    val connection = DriverManager.getConnection(
      appConfig.DATABASE_URL,
      appConfig.DATABASE_USER,
      appConfig.DATABASE_PASSWORD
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
      appConfig.DATABASE_URL,
      appConfig.DATABASE_USER,
      appConfig.DATABASE_PASSWORD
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

      val deleteQuery = s"""DELETE FROM alerts WHERE id = ? RETURNING * ${if (level == "venue") s", affected_entities->0->'venues'->0->>'venue_name' AS venue_name" else s""}"""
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
      val displayName = alert_code_map(alertCode)("display_name")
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

      var checkDbQuery = s"""(select * from $tableName where venue_id = $venueId and alert_code = '$alertCode' and is_active = true) as temp"""

      val existsDF = DatabaseService.readDataFromDatabase(sparkClient, checkDbQuery)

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

        KafkaService.sendToKafka(payload, appConfig.CLOUD_EVENT_QUEUE_TOPIC)

      }
      else {
        if (alertCode == "venue_alr_1" || alertCode == "venue_alr_6" || alertCode == "venue_alr_7" || alertCode == "venue_alr_8") {
          val updateQuery = s"""Update $tableName set metadata_payload = '$metadataPayload'::jsonb where venue_id = $venueId and is_active = true and alert_code = '$alertCode'"""
          writeToDatabase(updateQuery)
        }
      }
    }
  }

  def ackAlarms(df: DataFrame, tableName: String): Unit = {
    df.collect().foreach { row =>
      val venueId = row.getAs[Long]("venue_id")
      val alertCode = row.getAs[String]("alert_code")

      var upsertQuery =
        s"""
           |with update_rows as (
           |  Update $tableName set is_active = false, alert_status = 'acknowledge', updated_at = now() where venue_id = $venueId and is_active = true and alert_code = '$alertCode'
           |  returning *
           |)
           |insert into closed_alerts
           |select * from update_rows
           |on conflict (id) do update
           |set is_active = excluded.is_active
           |returning *;
           |""".stripMargin

      println(upsertQuery)

      val deleted = writeAlertsTransactionToDatabase(upsertQuery, "venue")

      deleted.foreach { row =>
        val alarmId = row("alert_id").asInstanceOf[Int]
        val timestamp = row("updated_at").asInstanceOf[java.sql.Timestamp].getTime / 1000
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

        KafkaService.sendToKafka(payload, appConfig.CLOUD_EVENT_QUEUE_TOPIC)
      }
    }
  }

  private def raiseRebootAlarm(df: DataFrame, tableName: String, level: String): Unit = {
    df.collect().foreach { row =>
      val venueId = if (level == "infra") row.getAs[Long]("venue_id") else row.getAs[Integer]("venue_id")
      val infraId = if (level == "infra") row.getAs[Integer]("infra_id") else 0

      val venueName = row.getAs[String]("venue_name").replace("'", "''")
      val infraName = if (level == "infra") row.getAs[String]("infra_name").replace("'", "''") else ""
      val infraCategory = if (level == "infra") row.getAs[String]("infra_category") else ""
      val mac = if (level == "infra") row.getAs[String]("device_serial") else ""
      val alertCode = row.getAs[String]("alert_code")
      val orgId = row.getAs[Long]("org_id")
      val metadataPayload = row.getAs[String]("metadata_payload")
      val displayName = alert_code_map(alertCode)("display_name")
      val alertImpact = alert_code_map(alertCode)("alert_impact")
      val alertImpactValue = if (alertImpact == "Minor") {
        0
      } else if (alertImpact == "Major") {
        1
      } else {
        2
      }
      val upperBoundLocal = row.getAs[java.sql.Timestamp]("upper_bound_local")
      val upperBoundLocalDT = upperBoundLocal.toLocalDateTime
      val formatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")
      val upperBoundLocalStr = upperBoundLocalDT.format(formatter)

      val shouldExecute = level match {
        case "infra" =>
          upperBoundLocalDT.toLocalTime.equals(java.time.LocalTime.MIDNIGHT)
        case "venue" =>
          upperBoundLocalDT.getMinute == 0 && upperBoundLocalDT.getSecond == 0 &&
            upperBoundLocalDT.getHour % 2 == 0
        case _ => false
      }

      val intervalStr = if (level == "infra") "1 day" else "2 hours"
      val entityCondition = if (level == "infra") s"infra_id = $infraId" else s"venue_id = $venueId"


      val affectedEntitiesJson = if (level == "infra") {
        s"""
           |[{
           |  "infra_id": $infraId,
           |  "infra_name": "$infraName",
           |  "infra_category": "$infraCategory"
           |}]
        """.stripMargin
        } else {
          s"""
             |[{
             |  "org_id": $orgId,
             |  "venues": [{
             |    "venue_id": $venueId,
             |    "venue_name": "$venueName"
             |  }]
             |}]
              """.stripMargin
      }

      val checkDbQuery = s"""(select * from $tableName where $entityCondition and alert_code = '$alertCode' and is_active = true) as temp"""

      val existsDF = DatabaseService.readDataFromDatabase(sparkClient, checkDbQuery)

      if (existsDF.isEmpty) {
        println("Row not present in db")
        val insertQuery =
          s"""Insert into $tableName (org_id, venue_id, alert_type, created_at, updated_at, alert_status, affected_entities, alert_impact, alert_code, ${if (level == "infra") s"infra_id," else s""} display_name, is_active, metadata_payload)
             | VALUES ($orgId, $venueId, 'alarm', now(), now(), 'open', '$affectedEntitiesJson'::jsonb, $alertImpactValue, '$alertCode', ${if (level == "infra") s"$infraId," else s""} '$displayName', true, '$metadataPayload'::jsonb)
             | returning *
             | """.stripMargin

        println("insert query: ", insertQuery)

//        val result = writeToDatabase(insertQuery)

//        var alarmId: Any = None
//        var timestamp: Any = None
//
//        if (result != null) {
//          while (result.next()) {
//            alarmId = result.getInt("alert_id")
//            timestamp = result.getTimestamp("created_at").getTime / 1000
//          }
//        }
//
//        val infraObject = if (level == "infra") {
//          s"""
//              "infra": {
//                "id": $infraId,
//                "name": "$infraName",
//                "mac": "$mac",
//                "type": "$infraCategory"
//              },
//        """
//        } else ""
//
//        val serial = if (level == "infra") {
//          s"""
//             "serial": "$mac",
//          """.stripMargin
//        } else ""
//
//        val payload =
//          s"""
//             |{
//             |    "id": "",
//             |    "message": {
//             |        "category": "alert",
//             |        "alert_code": "$alertCode",
//             |        "data": {
//             |            "system": {
//             |
//             |            },
//             |            "payload": {
//             |                "payload": {
//             |                    "org": {
//             |                        "id": $orgId
//             |                    },
//             |                    "venue": {
//             |                        "id": $venueId,
//             |                        "name": "$venueName"
//             |                    },
//             |                    $infraObject
//             |                    "alarm_id": $alarmId,
//             |                    "status": "active",
//             |                    "metadata": $metadataPayload
//             |                },
//             |                "timestamp": $timestamp,
//             |                "alert_type": "n3",
//             |                "impact": "$alertImpact",
//             |                $serial
//             |                "display_name": "$displayName"
//             |            }
//             |        }
//             |    }
//             |}
//             |""".stripMargin
//
//        println(payload)

//        KafkaService.sendToKafka(payload, appConfig.CLOUD_EVENT_QUEUE_TOPIC)

      }
      else {
        if (shouldExecute) {
          val updateQuery =
            s"""Update $tableName set metadata_payload = '$metadataPayload'::jsonb, alert_impact = $alertImpactValue where $entityCondition and is_active = true and alert_code = '$alertCode' and
               |((metadata_payload->>'ack_time')::timestamp + interval '$intervalStr') <= '$upperBoundLocalStr'""".stripMargin

          println("updateQuery: ", updateQuery)
//          writeToDatabase(updateQuery)
        }
      }
    }
  }

  private def ackRebootAlarm(df: DataFrame, tableName: String, level: String): Unit = {
    df.collect().foreach { row =>
      val venueId = if (level == "infra") row.getAs[Long]("venue_id") else row.getAs[Integer]("venue_id")
      val venueName = row.getAs[String]("venue_name").replace("'", "''")
      val infraId = if (level == "infra") row.getAs[Integer]("infra_id") else 0
      val infraName = if (level == "infra") row.getAs[String]("infra_name").replace("'", "''") else ""
      val infraCategory = if (level == "infra") row.getAs[String]("infra_category") else ""
      val mac = if (level == "infra") row.getAs[String]("device_serial") else ""
      val alertCode = row.getAs[String]("alert_code")
      val upperBoundLocal = row.getAs[java.sql.Timestamp]("upper_bound_local")
      val formatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")
      val upperBoundLocalStr = upperBoundLocal.toLocalDateTime.format(formatter)
      val entityCondition = if (level == "infra") s"infra_id = $infraId" else s"venue_id = $venueId"


      var updateSeverity = s"""Update $tableName set alert_impact = 0 where $entityCondition and is_active = true and alert_code = '$alertCode' and ((metadata_payload->>'ack_time')::timestamp < '$upperBoundLocalStr')"""
      writeToDatabase(updateSeverity)

      var upsertQuery =
        s"""
           |with update_rows as (
           |  Update $tableName set is_active = false, alert_status = 'acknowledge', updated_at = now() where $entityCondition and is_active = true and alert_code = '$alertCode' and ((metadata_payload->>'ack_time')::timestamp + (metadata_payload->>'duration')::interval) <= '$upperBoundLocalStr'
           |  returning *
           |)
           |insert into closed_alerts
           |select * from update_rows
           |on conflict (id) do update
           |set is_active = excluded.is_active
           |returning *;
           |""".stripMargin

      println(upsertQuery)

      val deleted = writeAlertsTransactionToDatabase(upsertQuery, level)

      deleted.foreach { row =>
        val alarmId = row("alert_id").asInstanceOf[Int]
        val timestamp = row("updated_at").asInstanceOf[java.sql.Timestamp].getTime / 1000
        val orgId = row("org_id").asInstanceOf[Long]
        val metadataPayload = row("metadata_payload")
        val alertImpactValue = row("alert_impact").asInstanceOf[Int]
        val displayName = row("display_name").asInstanceOf[String]

        val alertImpact = if (alertImpactValue == 0) {
          "Minor"
        } else if (alertImpactValue == 1) {
          "Major"
        } else {
          "Critical"
        }

        val infraObject = if (level == "infra") {
          s"""
              "infra": {
                "id": $infraId,
                "name": "$infraName",
                "mac": "$mac",
                "type": "$infraCategory"
              },
        """
        } else ""

        val serial = if (level == "infra") {
          s"""
             "serial": "$mac",
          """.stripMargin
        } else ""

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
             |                    $infraObject
             |                    "alarm_id": $alarmId,
             |                    "status": "inactive",
             |                    "metadata": $metadataPayload
             |                },
             |                "timestamp": $timestamp,
             |                "alert_type": "n3",
             |                "impact": "$alertImpact",
             |                $serial
             |                "display_name": "$displayName"
             |            }
             |        }
             |    }
             |}
             |""".stripMargin

        println(payload)

        KafkaService.sendToKafka(payload, appConfig.CLOUD_EVENT_QUEUE_TOPIC)
      }
    }
  }

  private def updateExecutionRecordToDatabase(): Unit = {
    val lastTimestamp = LocalDateTime.now(ZoneOffset.UTC).format(timestampFormatter)
    val sparkJobId = "job_5_minute"
    val jobExecutionRecord = Seq(Row(currentTimestamp, lastTimestamp, sparkJobId))
    var jobExecutionRecordDF = sparkClient
      .createDataFrame(
        sparkClient.sparkContext.parallelize(jobExecutionRecord),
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
    DatabaseService.writeBatchToDatabase(jobExecutionRecordDF, "spark_execution_history")
  }

  private def roundDownToNearest5Min(): LocalDateTime = {
    val currentTimestamp: LocalDateTime = LocalDateTime.now(ZoneOffset.UTC)
    val roundedMinutes: Integer = (currentTimestamp.getMinute / 5) * 5
    val timestamp = currentTimestamp.withMinute(roundedMinutes).withSecond(0).withNano(0)
    timestamp
  }

  private val webhookUpperLimit: LocalDateTime = roundDownToNearest5Min()
  private val webhookLowerLimit: LocalDateTime = webhookUpperLimit.minusMinutes(5)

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

    println(failedWebhookQuery)
    val failedWebhookSnapShot: DataFrame = DatabaseService.readDataFromDatabase(sparkClient, failedWebhookQuery)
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

    println(rateLimitWebhookQuery)
    val rateLimitWebhookSnapShot: DataFrame = DatabaseService.readDataFromDatabase(sparkClient, rateLimitWebhookQuery)
    rateLimitWebhookSnapShot
  }

  private def triggerWebhookMail(): Unit = {
    val failedDF = getFailedWebhook5Min
    failedDF.persist(MEMORY_AND_DISK_SER)
    val rateLimitDF = getRateLimitWebhook5Min
    rateLimitDF.persist(MEMORY_AND_DISK_SER)

    if (!failedDF.isEmpty) {
      println("Failed Count Dataframe")
      failedDF.show()

      val failedDFToProcess = failedDF.where("mail_failed = false")

      if (!failedDFToProcess.isEmpty) {
        // Generate JSON to send to Kafka
        println("Current Failed DF")
        failedDFToProcess.show()

        val failedJSON = failedDFToProcess.toJSON.collect().mkString(",")
        val failedKafkaPayload = s"""{"id":"system", "message":{"category":"$FAILED_CATEGORY", "data":{"type":"$FAILED_CATEGORY","payload":[$failedJSON]}}}"""
        println(failedKafkaPayload)

        // Send JSON to Kafka
        KafkaService.sendToKafka(failedKafkaPayload, EMAIL_TOPIC)
      }

      // Update the mail_failed status in database
      val failedWebhookIdsString = failedDF.select("webhook_id").distinct().collect().map(_.getInt(0).toString).mkString(",")
      println("failedWebhookIdsString", failedWebhookIdsString)
      updateWebhooks(failedWebhookIdsString, column = "mail_failed", flag = true)

    } else { // Mark every row's mail_failed status to false
      println("No MSPs found with Failed Count > 3")
      updateWebhooks(null, column = "mail_failed", flag = false)
    }

    if (!rateLimitDF.isEmpty) {
      println("Rate Limit Count Dataframe")
      rateLimitDF.show()

      val rateLimitDFToProcess = rateLimitDF.where("mail_ratelimit = false")

      if (!rateLimitDFToProcess.isEmpty) {
        println("Current Rate Limit DF")
        rateLimitDFToProcess.show()

        // Generate JSON to send to Org Service
        println("Rate Limit Count JSON")
        val rateLimitJSON = rateLimitDFToProcess.toJSON.collect().mkString(",")
        val rateLimitKafkaPayload = s"""{"id":"system", "message":{"category":"$RATE_LIMIT_CATEGORY", "data":{"type":"$RATE_LIMIT_CATEGORY","payload":[$rateLimitJSON]}}}"""
        println(rateLimitKafkaPayload)

        // Send JSON to Kafka
        KafkaService.sendToKafka(rateLimitKafkaPayload, EMAIL_TOPIC)
      }

      // Update the mail_ratelimit status in database
      val rateLimitWebhookIdsString = rateLimitDF.select("webhook_id").distinct().collect().map(_.getInt(0).toString).mkString(",")
      println("rateLimitWebhookIdsString", rateLimitWebhookIdsString)
      updateWebhooks(rateLimitWebhookIdsString, column = "mail_ratelimit", flag = true)

    } else { // Mark every row's mail_ratelimit status to false
      println("No MSPs found with Rate Limit Count > 3")
      updateWebhooks(null, column = "mail_ratelimit", flag = false)
    }

    failedDF.unpersist(blocking = true)
    rateLimitDF.unpersist(blocking = true)
  }

  private def processVenueAlarms(): Unit = {
    val venueDatabaseSnapshot: DataFrame = getVenueSnapshot
    val infrastructureDatabaseSnapshot: DataFrame = getInfrastructureSnapshot
    var alertDatabaseSnapshot: DataFrame = getAlertsSnapshot

    val venueAlarmsExecutionStarted = System.currentTimeMillis()

    val venueAlertDatabaseSnapshot = alertDatabaseSnapshot
      .where(col("alert_code").like("venue_%") && col("alert_code").isin("venue_alr_1", "venue_alr_6", "venue_alr_7", "venue_alr_8"))

    alertDatabaseSnapshot = alertDatabaseSnapshot
      .where(col("alert_type") === "alarm" && col("alert_code").isin("alr_1", "alr_6", "alr_7", "alr_8"))
      .join(infrastructureDatabaseSnapshot.select("infra_id", "venue_id"), Seq("infra_id", "venue_id"), "inner")

    val df = alertDatabaseSnapshot
      .select(col("id"), col("venue_id").as("venue_id_db"), col("alert_code").as("alert_code_db"), col("infra_id").as("infra_id_db"), col("is_active").as("is_active_db"))

    df.show(Int.MaxValue)

    val countDf = df
      .groupBy("venue_id_db", "alert_code_db")
      .agg(
        countDistinct(col("infra_id_db")).as("alerts_infra_count")
      )

    countDf.show(Int.MaxValue)

    val disVenueId = alertDatabaseSnapshot
      .select("venue_id")
      .distinct()

    disVenueId.show(Int.MaxValue)

    val totalCountDf = disVenueId
      .join(infrastructureDatabaseSnapshot.select("infra_id", "venue_id").where(col("is_real") === true and col("status") =!= "pending"), "venue_id", "inner")
      .groupBy("venue_id")
      .agg(
        countDistinct("infra_id").as("total_infra_count")
      )

    totalCountDf.show(Int.MaxValue)

    val finalDf = countDf
      .select(col("venue_id_db").as("venue_id"), col("alert_code_db").as("alert_code"), col("alerts_infra_count"))
      .join(totalCountDf, "venue_id", "inner")

    finalDf.show(Int.MaxValue)

    val distributedDf = venueDatabaseSnapshot
      .where(col("venue_type_id") === 1)
      .select(col("venue_id").as("venue_id_dis"), explode(col("children")).as("children"))

    distributedDf.show(Int.MaxValue)

    var newDf = finalDf
      .join(distributedDf, finalDf("venue_id") === distributedDf("children"), "left")

    newDf.show()

    newDf = newDf
      .withColumn("parent_venue_id",
        when(col("venue_id_dis").isNull, col("venue_id")).otherwise(col("venue_id_dis"))
      )

    newDf.show()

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

    newDf.show(Int.MaxValue)

    //  to find the org_id
    newDf = newDf
      .join(venueDatabaseSnapshot.select("org_id", "venue_id", "venue_name"), newDf("parent_venue_id") === venueDatabaseSnapshot("venue_id"), "left")

    newDf.show(Int.MaxValue)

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

    raiseAlarms(raiseAlarmsDf, "alerts")

    val venueAlarmsRaisedPreviously = venueAlertDatabaseSnapshot
      .join(
        raiseAlarmsDf,
        Seq("venue_id", "alert_code"),
        "left_anti"
      )
      .select("venue_id", "alert_code")

    println("Venue alarms raised previously")
    venueAlarmsRaisedPreviously.show(Int.MaxValue)

    val ackAlarmsDf = newDf
      .where(col("percentage") < 30)
      .select("venue_id", "alert_code")

    ackAlarmsDf.show(Int.MaxValue)

    val alarmsToAckDf = venueAlarmsRaisedPreviously.union(ackAlarmsDf)

    alarmsToAckDf.show(Int.MaxValue)

    ackAlarms(alarmsToAckDf, "alerts")

    val venueAlarmsExecutionEnded = System.currentTimeMillis()

    println(f"Time taken by venue alarms 2 to 5: ${(venueAlarmsExecutionEnded - venueAlarmsExecutionStarted) / 1000} sec")

  }

  private def processRebootEvents(timeBoundaries: TimeBoundaries): Unit = {
    val upperBoundTimestamp = timeBoundaries.upperBoundString
    val lowerBoundTimestamp = timeBoundaries.lowerBoundString

//    var eventsDBSnapshot =  getEventsSnapshot(lowerBoundTimestamp, upperBoundTimestamp)
    val venueSnapshot =
      s"""
         |(
         |select venue_id, name, time_zone, state from "Venue" where is_active = true
         |) as venue_table""".stripMargin

    val venueDBSnapshot = DatabaseService.readDataFromDatabase(sparkClient, venueSnapshot)

//    eventsDBSnapshot = eventsDBSnapshot
//      .where(col("reason") =!= "socket" && col("reason") =!= "recovery")
//      .join(
//        venueDBSnapshot,
//        eventsDBSnapshot("site_id") === venueDBSnapshot("venue_id"),
//        "left"
//      )
//      .select(
//        eventsDBSnapshot("org_id"), eventsDBSnapshot("venue_id"), eventsDBSnapshot("site_id"), eventsDBSnapshot("device_serial"), eventsDBSnapshot("infra_id"), eventsDBSnapshot("infra_name"), eventsDBSnapshot("reason"), eventsDBSnapshot("timestamp"), eventsDBSnapshot("infra_category"), venueDBSnapshot("time_zone"), venueDBSnapshot("name").alias("site_venue_name")
//      )

//    var rebootsDF = aggregateReboot5Minutes(eventsDBSnapshot, appConfig.WINDOW_TIME_5M)

    // Writing reboots count in utc timezone
//    writeBatchToDeltaLake(rebootsDF, Seq("dt", "hr"), rebootsDestinationTableName, deltalakeCheckpointPrefix)
//    DatabaseService.writeBatchToDatabase(rebootsDF, "reboots_5_m")

    // Handle infra level reboot alarms
    var infraRebootCountsDF = getRebootCounts(lowerBoundTimestamp, upperBoundTimestamp, "infra")
      .groupBy("org_id", "venue_id", "infra_id", "device_serial")
      .agg(
        sum(col("total_reboots") - col("factory_reboots") - col("admin_reboots") - col("upgrade_reboots") - col("transfer_reboots") - col("certupdate_reboots") - col("fixedconfig_reboots")).alias("total_reboots"),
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
        venueDBSnapshot,
        infraRebootCountsDF("venue_id") === venueDBSnapshot("venue_id"),
        "left"
      )
      .select(infraRebootCountsDF("*"), venueDBSnapshot("name").alias("venue_name"), venueDBSnapshot("state"))

    val infraRebootsAboveThreshold = infraRebootCountsDF
      .where(col("total_reboots") > 3 && col("state") === 4)
      .drop("state")

    infraRebootsAboveThreshold.show(20, false)

    raiseRebootAlarm(infraRebootsAboveThreshold, "alerts", "infra")

    val infraRebootsUnderThreshold = infraRebootCountsDF
      .where(col("total_reboots") <= 1 && date_format(col("upper_bound_local"), "HH:mm:ss") === "00:00:00")
      .drop("state")

    infraRebootsUnderThreshold.show(20, false)

    ackRebootAlarm(infraRebootsUnderThreshold, "alerts", "infra")

    // Handle venue level reboot alarms
//    var venueRebootCountsDF = getRebootCounts(lowerBoundTimestamp, upperBoundTimestamp, "venue")
//      .groupBy("org_id", "site_id")
//      .agg(
//        sum(col("total_reboots") - col("factory_reboots") - col("admin_reboots") - col("upgrade_reboots") - col("transfer_reboots") - col("certupdate_reboots") - col("fixedconfig_reboots")).alias("total_reboots"),
//        last(col("upper_bound_local")).alias("upper_bound_local"),
//        last(col("lower_bound_local")).alias("lower_bound_local"),
//        last(col("site_venue_name")).alias("venue_name")
//      )
//      .withColumnRenamed(
//        "site_id", "venue_id"
//      )
//      .withColumn("ack_time", expr("lower_bound_local + interval 2 hours"))
//      .withColumn("duration", lit("24 hours"))
//      .withColumn(
//        "metadata_payload",
//        to_json(
//          struct(
//            col("venue_id"),
//            col("venue_name"),
//            col("ack_time"),
//            col("duration")
//          )
//        )
//      )
//      .withColumn(
//        "alert_code",
//        lit("venue_alr_14")
//      )
//
//    venueRebootCountsDF =  venueRebootCountsDF
//      .join(
//        venueDBSnapshot,
//        venueRebootCountsDF("venue_id") === venueDBSnapshot("venue_id"),
//        "left"
//      )
//      .select(venueRebootCountsDF("*"), venueDBSnapshot("state"))
//
//    val venueRebootsAboveThreshold = venueRebootCountsDF
//      .where(col("total_reboots") > 10 && col("state") === 4)
//      .drop("state")
//
//    raiseRebootAlarm(venueRebootsAboveThreshold, "alerts", "venue")
//
//    val venueRebootsUnderThreshold = venueRebootCountsDF
//      .where(
//        col("total_reboots") <= 1 &&
//          (hour(col("upper_bound_local")) % 2 === 0) &&
//          (minute(col("upper_bound_local")) === 0) &&
//          (second(col("upper_bound_local")) === 0)
//      )
//      .drop("state")
//
//    ackRebootAlarm(venueRebootsUnderThreshold, "alerts", "venue")
  }

  def startJob(): Unit = {
    val jobStartedAt = System.currentTimeMillis()
    val timeBoundaries: TimeBoundaries = getTimeBoundaries
    val kafkaBrokerList: String = if (appConfig.KAFKA_TYPE == "msk") {
      getMSKBrokers(appConfig.MSK_CLUSTER_ARN, Region.of( appConfig.REGION))
    } else if (appConfig.KAFKA_TYPE == "kafka") {
      appConfig.KAFKA_URL
    } else {
      println("Error in configure kafka type")
      sys.exit(1)
    }

    val securityProtocol: String = if (appConfig.KAFKA_TYPE == "msk") {
      "SSL"
    } else {
      "PLAINTEXT"
    }


    println(" kafka type is ", appConfig.KAFKA_TYPE)
    println(" kafka url is ", kafkaBrokerList)

    if (appConfig.CGW_MODE!= "true")
    {
      println("----------------------------------- non cgw")
      kafkaStreamState = sparkClient
        .readStream
        .format(
          "kafka"
        )
        .option(
          "kafka.bootstrap.servers", kafkaBrokerList
        )
        .option(
          "kafka.security.protocol", securityProtocol
        )
        .option(
          "subscribe", appConfig.STATE_TOPIC
        )
        .option(
          "includeHeaders", "true"
        )
        .option(
          "startingOffsets", "latest"
        )
        .option(
          "failOnDataLoss", "false"
        )
        .option(
          "groupIdPrefix", "schedule_spark5m_state_"
        )
        .option(
          "maxOffsetsPerTrigger", 100000
        )
        .load()
        .select(
          from_json(col("value").cast("string"), STATE_SCHEMA).alias("state_data")
        )
        .select(
          col("state_data.payload.cloud-header.shasta-org").alias("org_id"),
          col("state_data.payload.cloud-header.shasta-venue").alias("venue_id"),
          col("state_data.payload.cloud-header.shasta-infra").alias("infra_id"),
          col("state_data.payload.cloud-header.shasta-infra-category").alias("infra_category"),
          col("state_data.payload.state").alias("state"),
          lower(col("state_data.payload.serial")).alias("device_serial")
        )
        .withColumn(
          "timestamp",
          from_unixtime(col("state.unit.localtime"))
        )
        .withColumn("dt", to_date(col("timestamp")))
    }
    else {
      kafkaStreamState = sparkClient
        .readStream
        .format(
          "kafka"
        )
        .option(
          "kafka.bootstrap.servers", kafkaBrokerList
        )
        .option(
          "kafka.security.protocol", securityProtocol
        )
        .option(
          "subscribe", appConfig.STATE_TOPIC
        )
        .option(
          "includeHeaders", "true"
        )
        .option(
          "startingOffsets", "latest"
        )
        .option(
          "failOnDataLoss", "false"
        )
        .option(
          "groupIdPrefix", "schedule_spark5m_state_"
        )
        .option(
          "maxOffsetsPerTrigger", 100000
        )
        .load()

        .select(
          from_json(col("value").cast("string"), STATE_SCHEMA_CGW).alias("state_data")
        )
        .select(
          from_json(col("state_data.cloud-header"), CLOUD_HEADER_SCHEMA_CGW).alias("cloud_header"),
          from_json(col("state_data.payload").cast("string"), STATE_PAYLOAD_SCHEMA_CGW).alias("state_payload_data")
          )
        .select(
          col("cloud_header"),
          from_json(col("state_payload_data.params").cast("string"), STATE_PAYLOAD_PARAMS_SCHEMA_CGW).alias("state_payload_params_data")
        )
        .select(
          col("cloud_header.shasta-org").alias("org_id"),
          col("cloud_header.shasta-venue").alias("venue_id"),
          col("cloud_header.shasta-infra").alias("infra_id"),
          col("cloud_header.shasta-infra-category").alias("infra_category"),
          col("state_payload_params_data.state").alias("state"),
          lower(regexp_replace(col("state_payload_params_data.serial"), ":","")).alias("device_serial")
        )
        .withColumn(
          "timestamp",
          from_unixtime(col("state.unit.localtime"))
        )
        .withColumn("dt", to_date(col("timestamp")))
    }

    val kafkaStreamConnection = sparkClient
      .readStream
      .format(
        "kafka"
      )
      .option(
        "kafka.bootstrap.servers", kafkaBrokerList
      )
      .option(
        "kafka.security.protocol", securityProtocol
      )
      .option(
        "subscribe", appConfig.CONNECTION_TOPIC
      )
      .option(
        "includeHeaders", "true"
      )
      .option(
        "startingOffsets", "latest"
      )
      .option(
        "failOnDataLoss", "false"
      )
      .option(
        "groupIdPrefix", "schedule_spark5m_connection_"
      )
      .option(
        "maxOffsetsPerTrigger", 100000
      )
      .load()
      .select(
        from_json(col("value").cast("string"), KAFKA_RAW_SCHEMA).alias("data")
      )
      .select(
        col("data.payload")
      )

    val stateWriteStream = kafkaStreamState
      .writeStream
      .trigger(Trigger.AvailableNow())
      .foreachBatch((batchDF: DataFrame, batchId: Long) => {
        if (!batchDF.isEmpty) {
          val getBatchAt = System.currentTimeMillis()
          println(f"Found state payload batch at: ${getBatchAt}")
          batchDF.persist(MEMORY_AND_DISK_SER)
          totalStatePayloadProcessed = totalStatePayloadProcessed + batchDF.count()

          val aggregatedInfraUnitDF = aggregateInfraStatistics5Minutes(batchDF, appConfig.WINDOW_TIME_5M).coalesce(1)
          val aggregatedInfraLinkStateDF = aggregateInfraTraffic5Minutes(batchDF, appConfig.WINDOW_TIME_5M).coalesce(1)
          val aggregatedInfraRadiosDF = aggregateInfraRadios5Minutes(batchDF, appConfig.WINDOW_TIME_5M).coalesce(1)
          val aggregatedInfraSSIDDF = aggregateInfraNetworks5Minutes(batchDF, appConfig.WINDOW_TIME_5M).coalesce(1)
          val aggregatedInfraInterfacesDF = aggregateInfraInterfaces5Minutes(batchDF, appConfig.WINDOW_TIME_5M).coalesce(1)
          val aggregatedInfraUserDevicesDF = aggregateInfraUserdevices5Minutes(batchDF, appConfig.WINDOW_TIME_5M).coalesce(1)
          val aggregatedInfraNeighbourDF = aggregateInfraNeighbour5Minutes(batchDF, appConfig.WINDOW_TIME_5M).coalesce(1)
          val aggregatedInfraRadioSurveyDF = aggregateInfraRadioSurvey5Minutes(batchDF, appConfig.WINDOW_TIME_5M).coalesce(1)
          val (aggregatedVenueTraffic1mDF, aggregatedOrgTraffic1mDF) = newAggregateTraffic1Minute(batchDF, appConfig.WINDOW_TIME_1M)
          val aggregatedVenueTrafficDF = aggregateVenueTraffic5Minutes(aggregatedVenueTraffic1mDF, appConfig.WINDOW_TIME_5M).coalesce(1)
          val aggregatedOrgTrafficDF = aggregateOrgTraffic5Minutes(aggregatedOrgTraffic1mDF, appConfig.WINDOW_TIME_5M).coalesce(1)

          aggregatedInfraInterfacesDF.show(100, truncate = false)

          aggregatedInfraUnitDF.persist(MEMORY_AND_DISK_SER)
          aggregatedInfraLinkStateDF.persist(MEMORY_AND_DISK_SER)
          aggregatedInfraRadiosDF.persist(MEMORY_AND_DISK_SER)
          aggregatedInfraSSIDDF.persist(MEMORY_AND_DISK_SER)
          aggregatedInfraInterfacesDF.persist(MEMORY_AND_DISK_SER)
          aggregatedInfraUserDevicesDF.persist(MEMORY_AND_DISK_SER)
          aggregatedInfraNeighbourDF.persist(MEMORY_AND_DISK_SER)
          aggregatedInfraRadioSurveyDF.persist(MEMORY_AND_DISK_SER)
          aggregatedVenueTrafficDF.persist(MEMORY_AND_DISK_SER)
          aggregatedOrgTrafficDF.persist(MEMORY_AND_DISK_SER)
          val aggregationCompletedAt = System.currentTimeMillis()

          println("Schema | infra unit dataframe")
          aggregatedInfraUnitDF.printSchema()
          println("Schema | infra radios dataframe")
          aggregatedInfraRadiosDF.printSchema()
          println("Schema | infra ssids dataframe")
          aggregatedInfraSSIDDF.printSchema()
          println("Schema | infra interfaces dataframe")
          aggregatedInfraInterfacesDF.printSchema()
          println("Schema | infra link state dataframe")
          aggregatedInfraLinkStateDF.printSchema()
          println("Schema | infra userdevice dataframe")
          aggregatedInfraUserDevicesDF.printSchema()
          println("Schema | infra neighbour dataframe")
          aggregatedInfraNeighbourDF.printSchema()
          println("Schema | infra radio survey dataframe")
          aggregatedInfraRadioSurveyDF.printSchema()
          println("Schema | venue traffic dataframe")
          aggregatedVenueTrafficDF.printSchema()
          println("Schema | org traffic dataframe")
          aggregatedOrgTrafficDF.printSchema()

//          uncomment the lines to check the source data
//          aggregatedInfraUnitDF.show(100, truncate = false)
//          aggregatedInfraRadiosDF.show(100, truncate = false)
//          aggregatedInfraSSIDDF.show(100, truncate = false)
//          aggregatedInfraInterfacesDF.show(100, truncate = false)
//          aggregatedInfraLinkStateDF.show(100, truncate = false)
//          aggregatedInfraUserDevicesDF.show(100, truncate = false)
//          aggregatedInfraNeighbourDF.show(100, truncate = false)

          println("Writing result dataframes to deltalake")
//          writeBatchToDeltaLake(aggregatedInfraUnitDF, Seq("dt", "hr"), unitStatsDestinationTableName, deltalakeCheckpointPrefix)
//          writeBatchToDeltaLake(aggregatedInfraRadiosDF, Seq("dt", "hr"), radioStatsDestinationTableName, deltalakeCheckpointPrefix)
//          writeBatchToDeltaLake(aggregatedInfraSSIDDF, Seq("dt", "hr"), ssidsStatsDestinationTableName, deltalakeCheckpointPrefix)
//          writeBatchToDeltaLake(aggregatedInfraInterfacesDF, Seq("dt", "hr"), interfacesStatsDestinationTableName, deltalakeCheckpointPrefix)
//          writeBatchToDeltaLake(aggregatedInfraLinkStateDF, Seq("dt", "hr"), linkstateStatsDestinationTableName, deltalakeCheckpointPrefix)
//          writeBatchToDeltaLake(aggregatedInfraUserDevicesDF, Seq("dt", "hr"), userdeviceStatsDestinationTableName, deltalakeCheckpointPrefix)
//          writeBatchToDeltaLake(aggregatedInfraNeighbourDF, Seq("dt", "hr"), neighbourDestinationTableName, deltalakeCheckpointPrefix)
//          writeBatchToDeltaLake(aggregatedInfraRadioSurveyDF, Seq("dt", "hr"), radioSurveyStatsDestinationTableName, deltalakeCheckpointPrefix)
//          writeBatchToDeltaLake(aggregatedVenueTrafficDF, Seq("dt", "hr"), venueTrafficStatsDestinationTableName, deltalakeCheckpointPrefix)
//          writeBatchToDeltaLake(aggregatedOrgTrafficDF, Seq("dt", "hr"), orgTrafficStatsDestinationTableName, deltalakeCheckpointPrefix)
          val deltaWriteCompletedAt = System.currentTimeMillis()

          println("Writing result dataframes to database")
//          DatabaseService.writeBatchToDatabase(aggregatedInfraUnitDF, "unit_5_m")
//          DatabaseService.writeBatchToDatabase(aggregatedInfraRadiosDF, "radios_5_m")
//          DatabaseService.writeBatchToDatabase(aggregatedInfraSSIDDF, "ssid_5_m")
//          DatabaseService.writeBatchToDatabase(aggregatedInfraInterfacesDF, "interface_5_m")
//          DatabaseService.writeBatchToDatabase(aggregatedInfraLinkStateDF, "link_state_5_m")
//          DatabaseService.writeBatchToDatabase(aggregatedInfraUserDevicesDF, "ue_5_m")
//          DatabaseService.writeBatchToDatabase(aggregatedInfraRadioSurveyDF, "radio_survey_5_m")
//          DatabaseService.writeBatchToDatabase(aggregatedVenueTrafficDF, "venue_traffic_5_m")
//          DatabaseService.writeBatchToDatabase(aggregatedOrgTrafficDF, "org_traffic_5_m")
          val dbWriteCompletedAt = System.currentTimeMillis()

          aggregatedInfraUnitDF.unpersist()
          aggregatedInfraLinkStateDF.unpersist()
          aggregatedInfraRadiosDF.unpersist()
          aggregatedInfraSSIDDF.unpersist()
          aggregatedInfraInterfacesDF.unpersist()
          aggregatedInfraUserDevicesDF.unpersist()
          aggregatedInfraNeighbourDF.unpersist()
          aggregatedInfraRadioSurveyDF.unpersist()
          aggregatedVenueTrafficDF.unpersist()
          aggregatedOrgTrafficDF.unpersist()
          batchDF.unpersist()
          batchDF.rdd.unpersist(blocking = true)
          val finishedAt = System.currentTimeMillis()
          println("State payload batch processed successfully ")
          println(
            f"Total time taken: ${(finishedAt - getBatchAt) / 1000} sec | " +
              f"Time taken in aggregation: ${(aggregationCompletedAt - getBatchAt) / 1000} sec | " +
              f"Time taken in delta write: ${(deltaWriteCompletedAt - aggregationCompletedAt) / 1000} sec | " +
              f"Time taken in database write: ${(dbWriteCompletedAt - deltaWriteCompletedAt) / 1000} sec"
          )
        }
      })
      .option(
        "checkpointLocation",
        kafkaCheckpointLocation + "/state_topic3"
      )
      .start()

    val connectionWriteStream = kafkaStreamConnection.writeStream
      .trigger(Trigger.AvailableNow())
      .foreachBatch((batchDF: DataFrame, batchId: Long) => {
        if (!batchDF.isEmpty) {
          val getBatchAt = System.currentTimeMillis()
          println(f"Found connection payload batch at: ${getBatchAt}")
          batchDF.persist(MEMORY_AND_DISK_SER)
          totalConnectionPayloadProcessed = totalConnectionPayloadProcessed + batchDF.count()
          val aggregatedInfraConnectionDF = aggregateInfraStatus5Minutes(batchDF).coalesce(1)
          aggregatedInfraConnectionDF.persist(MEMORY_AND_DISK_SER)
          val aggregationCompletedAt = System.currentTimeMillis()
          println("Schema | infra connection dataframe")
          aggregatedInfraConnectionDF.printSchema()

//          uncomment the lines to check the source data
//          aggregatedInfraConnectionDF.show(100, truncate = false)

          println("Writing result dataframes to deltalake")
          writeBatchToDeltaLake(aggregatedInfraConnectionDF, Seq("dt", "hr"), infraStatusDestinationTableName, deltalakeCheckpointPrefix)
          val deltaWriteCompletedAt = System.currentTimeMillis()

          println("Writing result dataframes to database")
          DatabaseService.writeBatchToDatabase(aggregatedInfraConnectionDF, "infra_status_5_m")
          val dbWriteCompletedAt = System.currentTimeMillis()

          aggregatedInfraConnectionDF.unpersist()
          batchDF.unpersist()
          batchDF.rdd.unpersist(blocking = true)
          val finishedAt = System.currentTimeMillis()
          println("Connection payload batch processed successfully")
          println(
            f"Total time taken: ${(finishedAt - getBatchAt) / 1000} sec | " +
              f"Time taken in aggregation: ${(aggregationCompletedAt - getBatchAt) / 1000} sec | " +
              f"Time taken in delta write: ${(deltaWriteCompletedAt - aggregationCompletedAt) / 1000} sec | " +
              f"Time taken in database write: ${(dbWriteCompletedAt - deltaWriteCompletedAt) / 1000} sec"
          )
        }
      })
      .option(
        "checkpointLocation",
        kafkaCheckpointLocation + "/connection_topic3"
      )
      .start()

    stateWriteStream.awaitTermination()
//    connectionWriteStream.awaitTermination()

//    val venueAlarmsExecutionStarted = System.currentTimeMillis()
//
//    var venueAlertDatabaseSnapshot = alertDatabaseSnapshot
//      .where(col("alert_code").like("venue_%") && col("alert_code").isin("venue_alr_1", "venue_alr_6", "venue_alr_7", "venue_alr_8"))
//
//    alertDatabaseSnapshot = alertDatabaseSnapshot
//      .where(col("alert_type") === "alarm" && col("alert_code").isin("alr_1", "alr_6", "alr_7", "alr_8"))
//      .join(infrastructureDatabaseSnapshot.select("infra_id", "venue_id"), Seq("infra_id", "venue_id"), "inner")
//
//    var df = alertDatabaseSnapshot
//      .select(col("id"), col("venue_id").as("venue_id_db"), col("alert_code").as("alert_code_db"), col("infra_id").as("infra_id_db"), col("is_active").as("is_active_db"))
//
//    df.show(Int.MaxValue)
//
//    var countDf = df
//      .groupBy("venue_id_db", "alert_code_db")
//      .agg(
//        countDistinct(col("infra_id_db")).as("alerts_infra_count")
//      )
//
//    countDf.show(Int.MaxValue)
//
//    var disVenueId = alertDatabaseSnapshot
//      .select("venue_id")
//      .distinct()
//
//    disVenueId.show(Int.MaxValue)
//
//    var totalCountDf = disVenueId
//      .join(infrastructureDatabaseSnapshot.select("infra_id", "venue_id").where(col("is_real") === true and col("status") =!= "pending"), "venue_id", "inner")
//      .groupBy("venue_id")
//      .agg(
//        countDistinct("infra_id").as("total_infra_count")
//      )
//
//    totalCountDf.show(Int.MaxValue)
//
//    var finalDf = countDf
//      .select(col("venue_id_db").as("venue_id"), col("alert_code_db").as("alert_code"), col("alerts_infra_count"))
//      .join(totalCountDf, "venue_id", "inner")
//
//    finalDf.show(Int.MaxValue)
//
//    var distributedDf = venueDatabaseSnapshot
//      .where(col("venue_type_id") === 1)
//      .select(col("venue_id").as("venue_id_dis"), explode(col("children")).as("children"))
//
//    distributedDf.show(Int.MaxValue)
//
//    var newDf = finalDf
//      .join(distributedDf, finalDf("venue_id") === distributedDf("children"), "left")
//
//    newDf.show()
//
//    newDf = newDf
//      .withColumn("parent_venue_id",
//        when(col("venue_id_dis").isNull, col("venue_id")).otherwise(col("venue_id_dis"))
//      )
//
//    newDf.show()
//
//    newDf = newDf
//      .drop("children")
//      .groupBy("parent_venue_id", "alert_code")
//      .agg(
//        sum("alerts_infra_count").as("alerts_infra_count"),
//        sum("total_infra_count").as("total_infra_count")
//      )
//      .withColumn(
//        "percentage",
//        round((col("alerts_infra_count") / col("total_infra_count")) * 100, 2)
//      )
//
//    newDf.show(Int.MaxValue)
//
////  to find the org_id
//    newDf = newDf
//      .join(venueDatabaseSnapshot.select("org_id", "venue_id"), newDf("parent_venue_id") === venueDatabaseSnapshot("venue_id"), "left")
//
//    newDf.show(Int.MaxValue)
//
//    newDf = newDf
//      .withColumn("alert_code", concat(lit("venue_"), col("alert_code")))
//
//    val raiseAlarmsDf = newDf
//      .where(col("percentage") >= 30)
//      .withColumn(
//        "metadata_payload",
//        to_json(
//          struct(
//            col("alerts_infra_count"),
//            col("total_infra_count")
//          )
//        )
//      )
//
//    raiseAlarms(raiseAlarmsDf, "alerts")
//
//    var venueAlarmsRaisedPreviously = venueAlertDatabaseSnapshot
//      .join(
//        raiseAlarmsDf,
//        Seq("venue_id", "alert_code"),
//        "left_anti"
//      )
//      .select("venue_id", "alert_code")
//
//    println("Venue alarms raised previously")
//    venueAlarmsRaisedPreviously.show(Int.MaxValue)
//
//    var ackAlarmsDf = newDf
//      .where(col("percentage") < 30)
//      .select("venue_id", "alert_code")
//
//    ackAlarmsDf.show(Int.MaxValue)
//
//    ackAlarmsDf = venueAlarmsRaisedPreviously.union(ackAlarmsDf)
//
//    ackAlarmsDf.show(Int.MaxValue)
//
//    ackAlarms(ackAlarmsDf, "alerts")
//
//    val venueAlarmsExecutionEnded = System.currentTimeMillis()
//
//    println(f"Time taken by venue alarms 2 to 5: ${(venueAlarmsExecutionEnded - venueAlarmsExecutionEnded) / 1000} sec")

//    println("Writing result dataframes to deltalake")
//    writeBatchToDeltaLake(organizationDatabaseSnapshot, Seq("dt", "hr"), orgStateDestinationTableName, deltalakeCheckpointPrefix)
//    writeBatchToDeltaLake(venueDatabaseSnapshot, Seq("dt", "hr"), venueStateDestinationTableName, deltalakeCheckpointPrefix)
//    writeBatchToDeltaLake(infrastructureDatabaseSnapshot, Seq("dt", "hr"), infraStateDestinationTableName, deltalakeCheckpointPrefix)
//    processVenueAlarms()
//    updateExecutionRecordToDatabase()
//    triggerWebhookMail()
//    processRebootEvents(timeBoundaries)
  }
}
