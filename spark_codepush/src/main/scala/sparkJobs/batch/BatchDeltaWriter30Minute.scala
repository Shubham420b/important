package shasta.telemetry.datapipeline;
package sparkJobs.batch;

import java.time.format.DateTimeFormatter
import java.time.{LocalDateTime, ZoneOffset}
import java.util.Properties
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions.{array, array_contains, array_distinct, coalesce, col, collect_list, collect_set, count, countDistinct, current_timestamp, explode, flatten, get_json_object, hour, last, lit, max, row_number, size, struct, sum, to_date, to_json, to_timestamp, when}
import org.apache.spark.sql.types._
import configManager.{AppConfig, DatabaseConfig, TimeBoundaries}
import utilsManager.SparkManager
import utilsManager.CustomUtils.{alert_code_map, generateTableName, getDBConnectionProperties, getTablePrefix, writeBatchToDeltaLake}
import sparkJobs.batch.batchTransformations.batchTransformations.{aggregateInfraInterfaces, aggregateInfraNetworks, aggregateInfraRadios, aggregateInfraStatistics, aggregateInfraStatus, aggregateInfraTraffic, aggregateInfraUserdevices, getBandNetwork, getBandUserdevice, getInfraInterfaces, getInfraNetworks, getInfraRadios, getInfraStatus, getInfraTraffic, getInfraUserdevice, getNetworkUserdevice, getOrgAlarms, getOrgInfrastructure, getOrgUserdevice, getVenueAlarms, getVenueInfrastructure, getVenueUserdevice}

import org.apache.spark.sql.catalyst.util.DateTimeUtils.currentTimestamp
import org.apache.spark.sql.expressions.Window
import shasta.telemetry.datapipeline.sparkJobs.batch.batchTransformations.batchAggregations
import shasta.telemetry.datapipeline.Service.KafkaService

import java.sql.{DriverManager, ResultSet}
import scala.collection.mutable.ListBuffer

class BatchDeltaWriter30Minute(val appConfig: AppConfig) {
  var jobStartTime: LocalDateTime = _

  private def getOrganizationState: DataFrame = {
    val orgStateQuery =
      """(
        |select org_id, display_name as name, org_type_id, parent_org_id as org_parent_id, state, children
        |from public."Organization" where is_active = true
        |) AS org_table""".stripMargin

    val orgSateDBSnapshot: DataFrame = readDataFromDatabase(orgStateQuery)
    val orgStateDF: DataFrame = orgSateDBSnapshot
      .withColumn(
        "ts",
        lit(currentTimestamp).cast(TimestampType)
      )
      .select(
        to_date(col("ts")).alias("dt"),
        hour(col("ts")).cast(ByteType).alias("hr"),
        col("*")
      )
    orgStateDF
  }

  private def getVenueState: DataFrame = {
    val venueStateQuery =
      """(
        |select org_id, venue_id, name as name, venue_type as venue_type_id, parent_venue_id as venue_parent_id, state, children, venue_address as address
        |from public."Venue" where is_active = true
        |) AS venue_table""".stripMargin

    val venueStateDBSnapshot: DataFrame = readDataFromDatabase(venueStateQuery)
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

  private def getInfrastructureState: DataFrame = {
    val infraStateQuery =
      """(
        |select org_id, venue_id, infra_item_id as infra_id, mac_address, infra_display_name as name, infra_category, infra_type_id, type as infra_type, real_infra as is_real, rf_profile_id, case when infra_category = 1 then ap_profile_id when infra_category = 2 then switch_profile_id end as ap_profile_id, case when status = 'connected' then true else false end as is_connected, status as last_state, last_connected_at as last_connected_ts, last_disconnected_at as last_disconnected_ts
        |from public."Infrastructure" where is_active = true
        |) AS infra_table""".stripMargin

    val infraStateDBSnapshot: DataFrame = readDataFromDatabase(infraStateQuery)
    val infraStateDF: DataFrame = infraStateDBSnapshot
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
    infraStateDF
  }

  private def getUserDeviceDetails: DataFrame = {
    val userDeviceQuery =
      """(
        | select org_id, mac, client_name as nickname
        | from userdevice_lookup
        |) AS ue_table""".stripMargin

    val userDeviceDBSnapshot: DataFrame = readDataFromDatabase(userDeviceQuery)
    userDeviceDBSnapshot
  }

  private def getBssidMapping: DataFrame = {
    val infraBssidMappingQuery =
      """(
        |select ib.*, i.status from infra_bssid_mapping as ib join "Infrastructure" as i on ib.mac_address = i.mac_address where i.is_active = true
        |) AS infra_bssid_mapping""".stripMargin

    val infraBssidMappingDBSnapshot: DataFrame = readDataFromDatabase(infraBssidMappingQuery)
    infraBssidMappingDBSnapshot
  }

  def setJobStartTime(jobStartTime: LocalDateTime): Unit = {
    this.jobStartTime = jobStartTime
  }

  private def getTimeBoundaries: TimeBoundaries = {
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
    TimeBoundaries(currentTimestamp = currentTimestamp, lowerBoundString = lowerBoundString, upperBoundString = upperBoundString, dateToCheck = dateToCheck, hourToCheck = hourToCheck)
  }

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
  private def writeAlertsTransactionToDatabase(query: String) = {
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

      val deleteQuery = "DELETE FROM alerts WHERE id = ? RETURNING *, affected_entities->0->'venues'->0->>'venue_name' AS venue_name"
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
      val checkDbQuery = s"""(select * from $tableName where venue_id = $venueId and alert_code = '$alertCode' and is_active = true and metadata_payload->>'bssid' = '$bssid' and metadata_payload->>'category' = '$category') as temp"""

      val existsDF = readDataFromDatabase(checkDbQuery)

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

  private val deltalakeCheckpointPrefix: String = appConfig.DELTALAKE_CHECKPOINT_PREFIX
  private val sourceBucketName: String = appConfig.BRONZE_BUCKET
  private val destinationBucketName: String = appConfig.SILVER_BUCKET
  private val sourceTimePrefix: String = appConfig.TIME_PREFIX_5M
  private val destinationTimePrefix: String = appConfig.TIME_PREFIX_30M + "new/"
  private val infraConnectionTable: String = "infra_connection_stats"
  private val infraUnitTable: String = "infra_unit_stats"
  private val infraRadiosTable: String = "infra_radio_stats"
  private val infraInterfacesTable: String = "infra_interfaces_stats"
  private val infraSSIDsTable: String = "infra_ssids_stats"
  private val infraLinkStateTable: String = "infra_link_state_stats"
  private val infraUserdeviceTable: String = "infra_userdevice_stats"
  private val infraNeighbourTable: String = "infra_neighbour_stats"

  private val orgStateTable: String = "org_state"
  private val venueStateTable: String = "venue_state"
  private val infraStateTable: String = "infra_state"
  private val orgStatsTable: String = "org_stats"
  private val venueStatsTable: String = "venue_stats"
  private val infraStatsTable: String = "infra_stats"
  private val infraRadioStatsTable: String = "infra_radio_stats"
  private val infraBssidStatsTable: String = "infra_bssid_stats"
  private val networkStatsTable: String = "network_stats"
  private val networkStatsByBandTable: String = "network_stats_by_band"
  private val networkStatsByInfraBandTable: String = "network_stats_by_infra_band"
  private val networkStatsByVenueTable: String = "network_stats_by_venue"
  private val clientStateTable: String = "client_state"
  private val clientStatsTable: String = "client_stats"
  private val infraNeighbourStatsTable: String = "infra_neighbor_stats"

  private val tablePrefix: String = getTablePrefix(appConfig.DEPLOYMENT_ENV)
  private val connectionProperties: Properties = getDBConnectionProperties(DatabaseConfig(appConfig.DATABASE_URL, appConfig.DATABASE_USER, appConfig.DATABASE_PASSWORD))

  private val sparkManagerObject = new SparkManager(appConfig)
  private val sparkClient: SparkSession = sparkManagerObject.getOrCreateSparkSession()

  private val infraStatusSourceTableName: String = generateTableName(sourceBucketName, sourceTimePrefix, tablePrefix, infraConnectionTable)
  private val unitStatsSourceTableName: String = generateTableName(sourceBucketName, sourceTimePrefix, tablePrefix, infraUnitTable)
  private val radioStatsSourceTableName: String = generateTableName(sourceBucketName, sourceTimePrefix, tablePrefix, infraRadiosTable)
  private val interfacesStatsSourceTableName: String = generateTableName(sourceBucketName, sourceTimePrefix, tablePrefix, infraInterfacesTable)
  private val ssidsStatsSourceTableName: String = generateTableName(sourceBucketName, sourceTimePrefix, tablePrefix, infraSSIDsTable)
  private val linkstateStatsSourceTableName: String = generateTableName(sourceBucketName, sourceTimePrefix, tablePrefix, infraLinkStateTable)
  private val userdeviceStatsSourceTableName: String = generateTableName(sourceBucketName, sourceTimePrefix, tablePrefix, infraUserdeviceTable)
  private val neighbourStatsSourceTableName: String = generateTableName(sourceBucketName, sourceTimePrefix, tablePrefix, infraNeighbourTable)

  private val orgStateDestinationTableName: String = generateTableName(destinationBucketName, destinationTimePrefix, tablePrefix, orgStateTable)
  private val venueStateDestinationTableName: String = generateTableName(destinationBucketName, destinationTimePrefix, tablePrefix, venueStateTable)
  private val infraStateDestinationTableName: String = generateTableName(destinationBucketName, destinationTimePrefix, tablePrefix, infraStateTable)
  private val orgStatsDestinationTableName: String = generateTableName(destinationBucketName, destinationTimePrefix, tablePrefix, orgStatsTable)
  private val venueStatsDestinationTableName: String = generateTableName(destinationBucketName, destinationTimePrefix, tablePrefix, venueStatsTable)
  private val infraStatsDestinationTableName: String = generateTableName(destinationBucketName, destinationTimePrefix, tablePrefix, infraStatsTable)
  private val infraRadioStatsDestinationTableName: String = generateTableName(destinationBucketName, destinationTimePrefix, tablePrefix, infraRadioStatsTable)
  private val infraBssidStatsDestinationTableName: String = generateTableName(destinationBucketName, destinationTimePrefix, tablePrefix, infraBssidStatsTable)
  private val networkStatsDestinationTableName: String = generateTableName(destinationBucketName, destinationTimePrefix, tablePrefix, networkStatsTable)
  private val networkStatsByBandDestinationTableName: String = generateTableName(destinationBucketName, destinationTimePrefix, tablePrefix, networkStatsByBandTable)
  private val networkStatsByInfraBandDestinationTableName: String = generateTableName(destinationBucketName, destinationTimePrefix, tablePrefix, networkStatsByInfraBandTable)
  private val networkStatsByVenueDestinationTableName: String = generateTableName(destinationBucketName, destinationTimePrefix, tablePrefix, networkStatsByVenueTable)
  private val clientStateDestinationTableName: String = generateTableName(destinationBucketName, destinationTimePrefix, tablePrefix, clientStateTable)
  private val clientStatsDestinationTableName: String = generateTableName(destinationBucketName, destinationTimePrefix, tablePrefix, clientStatsTable)
  private val infraNeighbourStatsDestinationTableName: String = generateTableName(destinationBucketName, destinationTimePrefix, tablePrefix, infraNeighbourStatsTable)


  def startJob(): Unit = {
    val jobStartedAt = System.currentTimeMillis()
    val timeBoundaries: TimeBoundaries = getTimeBoundaries
    import sparkClient.implicits._

    val sourceDeltalakeCondition =
      s"""
         |dt = '${timeBoundaries.dateToCheck}' and
         |hr = '${timeBoundaries.hourToCheck}' and
         |ts >= '${timeBoundaries.lowerBoundString}' and
         |ts < '${timeBoundaries.upperBoundString}'
         |"""
        .stripMargin

    println("Fetching data from deltalake")
    val infraUnitDeltaResult: DataFrame = getDataFromDeltaLake(unitStatsSourceTableName, Some(sourceDeltalakeCondition))
    val infraLinkStateDeltaResult: DataFrame = getDataFromDeltaLake(linkstateStatsSourceTableName, Some(sourceDeltalakeCondition))
    val infraRadiosDeltaResult: DataFrame = getDataFromDeltaLake(radioStatsSourceTableName, Some(sourceDeltalakeCondition))
    val infraInterfaceDeltaResult: DataFrame = getDataFromDeltaLake(interfacesStatsSourceTableName, Some(sourceDeltalakeCondition))
    val infraSSIDsDeltaResult: DataFrame = getDataFromDeltaLake(ssidsStatsSourceTableName, Some(sourceDeltalakeCondition))
    val infraUserdeviceDeltaResult: DataFrame = getDataFromDeltaLake(userdeviceStatsSourceTableName, Some(sourceDeltalakeCondition))
    val infraConnectionDeltaResult: DataFrame = getDataFromDeltaLake(infraStatusSourceTableName, Some(sourceDeltalakeCondition))
    val infraNeighbourDeltaResult: DataFrame = getDataFromDeltaLake(neighbourStatsSourceTableName, Some(sourceDeltalakeCondition))
    val deltaReadCompletedAt = System.currentTimeMillis()

    val alertsQuery =
      """(
        |select org_id, venue_id, alert_id
        |from alerts where alert_status = 'open' and alert_type = 'alarm'
        |) AS alerts_table""".stripMargin
    val alertsDatabaseSnapshot = readDataFromDatabase(alertsQuery)
    val alertsDF = alertsDatabaseSnapshot
      .withColumn("ts", lit(timeBoundaries.lowerBoundString).cast(TimestampType))
      .select(
        "*"
      )
    val orgStateDF: DataFrame = getOrganizationState
    val venueStateDF: DataFrame = getVenueState
    val infraStateDF: DataFrame = getInfrastructureState
    val userDeviceDetailsDF: DataFrame = getUserDeviceDetails
    var infraBssidMappingDF: DataFrame = getBssidMapping

    val aggregationObject = new batchAggregations(appConfig)
    aggregationObject.setBatchWindowRange(appConfig.WINDOW_TIME_30M)
    aggregationObject.setJobTimeBoundaries(timeBoundaries)
    aggregationObject.setOrganizationStateData(orgStateDF)
    aggregationObject.setVenueStateData(venueStateDF)
    aggregationObject.setInfrastructureStateData(infraStateDF)
    aggregationObject.setInfrastructureUnitDeltaData(infraUnitDeltaResult)
    aggregationObject.setInfrastructureLinkStateDeltaData(infraLinkStateDeltaResult)
    aggregationObject.setInfrastructureRadiosDeltaData(infraRadiosDeltaResult)
    aggregationObject.setInfrastructureInterfacesDeltaData(infraInterfaceDeltaResult)
    aggregationObject.setInfrastructureSSIDsDeltaData(infraSSIDsDeltaResult)
    aggregationObject.setInfrastructureUserdeviceDeltaData(infraUserdeviceDeltaResult)
    aggregationObject.setInfrastructureConnectionDeltaData(infraConnectionDeltaResult)
    aggregationObject.setAlertsDatabaseSnapshot(alertsDF)
    aggregationObject.setUserDeviceDetailsDatabaseSnapshot(userDeviceDetailsDF)
    aggregationObject.setInfrastructureNeighbourDeltaData(infraNeighbourDeltaResult)

    aggregationObject.aggregateBatch5MinInfrastructureUnitData()
    aggregationObject.aggregateBatch5MinInfrastructureLinkStateData()
    aggregationObject.aggregateBatch5MinInfrastructureRadiosData()
    aggregationObject.aggregateBatch5MinInfrastructureInterfacesData()
    aggregationObject.aggregateBatch5MinInfrastructureSSIDsData()
    aggregationObject.aggregateBatch5MinInfrastructureUserdevicesData()
    aggregationObject.aggregateBatch5MinInfrastructureConnectionData()
    aggregationObject.aggregateBatch5MinInfrastructureNeighbourData()

    val organizationStatsDF = aggregationObject.getOrganizationStats
    val venueStatsDF = aggregationObject.getVenueStats
    val infraStatsDF = aggregationObject.getInfrastructureStats
    val infraStatsByRadioDF = aggregationObject.getInfrastructureRadioStats
    val infraStatsByBSSIDsDF = aggregationObject.getInfrastructureBSSIDsStats
    val networkStatsDF = aggregationObject.getNetworkStatsDF
    val networkStatsByBandDF = aggregationObject.getNetworkStatsByBandDF
    val networkStatsByInfraBandDF = aggregationObject.getNetworkStatsByInfraBandDF
    val networkStatsByVenuesDF = aggregationObject.getNetworkStatsByVenuesDF
    val clientStateDF = aggregationObject.getUserDeviceState
    val clientStatsDF = aggregationObject.getUserDeviceStats
    val infraNeighbourStatsDF = aggregationObject.getInfrastructureNeighbourStats

//    uncomment these lines to check the aggregated data
//    orgStateDF.show(1000, truncate = false)
//    venueStateDF.show(1000, truncate = false)
//    infraStateDF.show(1000, truncate = false)
//    organizationStatsDF.show(1000, truncate = false)
//    venueStatsDF.show(1000, truncate = false)
//    infraStatsDF.show(1000, truncate = false)
//    infraStatsByRadioDF.show(1000, truncate = false)
//    infraStatsByBSSIDsDF.show(1000, truncate = false)
//    networkStatsDF.show(1000, truncate = false)
//    networkStatsByBandDF.show(1000, truncate = false)
//    networkStatsByInfraBandDF.show(1000, truncate = false)
//    networkStatsByVenuesDF.show(1000, truncate = false)
//    clientStateDF.show(1000, truncate = false)
//    clientStatsDF.show(1000, truncate = false)
//    infraNeighbourStatsDF.show(1000, truncate = false)

    val aggregationCompletedAt = System.currentTimeMillis()

    println("Schema | org state dataframe")
    orgStateDF.printSchema()
    println("Schema | venue state dataframe")
    venueStateDF.printSchema()
    println("Schema | infra state dataframe")
    infraStateDF.printSchema()
    println("Schema | org stats dataframe")
    organizationStatsDF.printSchema()
    println("Schema | venue stats dataframe")
    venueStatsDF.printSchema()
    println("Schema | infra stats dataframe")
    infraStatsDF.printSchema()
    println("Schema | infra stats by radio dataframe")
    infraStatsByRadioDF.printSchema()
    println("Schema | infra stats by BSSID dataframe")
    infraStatsByBSSIDsDF.printSchema()
    println("Schema | network stats dataframe")
    networkStatsDF.printSchema()
    println("Schema | network stats by band dataframe")
    networkStatsByBandDF.printSchema()
    println("Schema | network stats by infra band dataframe")
    networkStatsByInfraBandDF.printSchema()
    println("Schema | network stats by venues dataframe")
    networkStatsByVenuesDF.printSchema()
    println("Schema | client state dataframe")
    clientStateDF.printSchema()
    println("Schema | client stats dataframe")
    clientStatsDF.printSchema()
    println("Schema | infra neighbour stats dataframe")
    infraNeighbourStatsDF.printSchema()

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

    val deltaWriteCompletedAt = System.currentTimeMillis()

    val distributedDf = venueStateDF
      .where(col("venue_type_id") === 1)
      .select(col("venue_id").as("venue_id_dis"), explode(col("children")).as("children"))

    val filteredInfraStatsByBSSIDsDF = infraStatsByBSSIDsDF
      .join(
        infraStateDF.select(col("infra_id"), col("mac_address").alias("infra_state_mac")),
        Seq("infra_id"),
        "left"
      )
      .filter(col("infra_state_mac").isNotNull)
      .select(infraStatsByBSSIDsDF("*"))

    var infraBSSIDStatsDf = filteredInfraStatsByBSSIDsDF
      .filter(col("org_id").isNotNull && col("venue_id").isNotNull)
      .join(distributedDf, filteredInfraStatsByBSSIDsDF("venue_id") === distributedDf("children"), "left")
      .withColumn(
        "parent_venue_id",
        when(col("venue_id_dis").isNull, col("venue_id")).otherwise(col("venue_id_dis"))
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

//    val joinedDf = infraNeighbourStatsDF.join(infraBSSIDStatsDf, Seq("ssid", "band"), "left")

    val joinedDf = infraNeighbourStatsDF
      .join(
        infraBSSIDStatsDf,
        infraNeighbourStatsDF("ssid") === infraBSSIDStatsDf("ssid") &&
          infraNeighbourStatsDF("band") === infraBSSIDStatsDf("band") &&
          (array_contains(infraBSSIDStatsDf("children"), infraNeighbourStatsDF("venue_id")) || (infraNeighbourStatsDF("venue_id") === infraBSSIDStatsDf("parent_venue_id"))),
        "left"
      )
      .select(infraNeighbourStatsDF("*"), infraBSSIDStatsDf("org_id_infra"), infraBSSIDStatsDf("parent_venue_id"), infraBSSIDStatsDf("network_id"), infraBSSIDStatsDf("bssids"))

    val rougeAPsDf = joinedDf.filter(!array_contains($"bssids", $"bssid"))
      .select(col("parent_venue_id"), col("infra_id"), col("band"), col("bssid"), col("ssid"), col("rssi_avg"), col("last_channel"), col("org_id_infra"), col("network_id"))

    infraBssidMappingDF = infraBssidMappingDF     // table where we fetch the current bssids of each infra
      .where(col("org_id").isNotNull && col("venue_id").isNotNull && col("infra_id").isNotNull)
      .join(distributedDf, infraBssidMappingDF("venue_id") === distributedDf("children"), "left")
      .withColumn(
        "parent_venue_id",
        when(col("venue_id_dis").isNull, col("venue_id")).otherwise(col("venue_id_dis"))
      )
      .drop("venue_id_dis", "children")
      .withColumnRenamed(
        "infra_id",
        "offline_infra_id"
      )
      .select("parent_venue_id", "offline_infra_id", "bssids_2g", "bssids_5g", "bssids_6g", "status")

    val bssidWindow = Window.partitionBy("bssid").orderBy(col("rssi_avg").desc)

    val newJoinedDf = rougeAPsDf
      .join(
        infraBssidMappingDF,
        rougeAPsDf("parent_venue_id") === infraBssidMappingDF("parent_venue_id") &&
          (
            (rougeAPsDf("band") === "2G" && array_contains(infraBssidMappingDF("bssids_2g"), rougeAPsDf("bssid"))) ||
              (rougeAPsDf("band") === "5G" && array_contains(infraBssidMappingDF("bssids_5g"), rougeAPsDf("bssid"))) ||
              (rougeAPsDf("band") === "6G" && array_contains(infraBssidMappingDF("bssids_6g"), rougeAPsDf("bssid")))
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
      .select(rougeAPsDf("parent_venue_id"), col("infra_id"), col("band"), col("bssid"), col("ssid"), col("rssi_avg"), col("channel"), col("org_id_infra"), col("network_id"), col("offline_infra_id"), col("category"), col("rouge_ap_reported_by"))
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
      .join(venueStateDF.select("name", "venue_id", "state"), newJoinedDf("venue_id") === venueStateDF("venue_id"), "left")
      .withColumnRenamed("name", "venue_name")
      .select(newJoinedDf("*"), col("venue_name"), col("state"))
      .filter(
          col("org_id").isNotNull &&
          col("venue_id").isNotNull &&
          col("venue_name").isNotNull &&
          col("state") === 4
      )

//    println("final combined df.........")
//    combinedDF.show(false)
//    combinedDF.printSchema()

    raiseAlarms(rogueDF, "alerts")

    val alertsQuery1 =
      """(
        |select *
        |from alerts where alert_code = 'venue_alr_9' and is_active = true
        |) AS alerts_table""".stripMargin

    val rougeDbAlerts = readDataFromDatabase(alertsQuery1)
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

//    println("these are the alerts to ack.........")
//    alertsToAcknowledge.show(false)
//    alertsToAcknowledge.printSchema()

    ackAlarms(alertsToAcknowledge, "alerts")

    val finishedAt = System.currentTimeMillis()

    println(
      f"Total time taken: ${(finishedAt - jobStartedAt) / 1000} sec | " +
        f"Time taken in delta read: ${(deltaReadCompletedAt - jobStartedAt) / 1000} sec | " +
        f"Time taken in aggregation: ${(aggregationCompletedAt - deltaReadCompletedAt) / 1000} sec | " +
        f"Time taken in delta write: ${(deltaWriteCompletedAt - aggregationCompletedAt) / 1000} sec | " +
        f"Time taken by rouge ap: ${(finishedAt - deltaWriteCompletedAt) / 1000} sec"
    )


//    println("Aggregating deltalake data")
//    val aggregatedInfraUnitDF: DataFrame = aggregateInfraStatistics(infraUnitDeltaResult, appConfig.WINDOW_TIME_30M)
//    val aggregatedInfraLinkStateDF: DataFrame = aggregateInfraTraffic(infraLinkStateDeltaResult, appConfig.WINDOW_TIME_30M)
//    val aggregatedInfraRadiosDF: DataFrame = aggregateInfraRadios(infraRadiosDeltaResult, appConfig.WINDOW_TIME_30M)
//    val aggregatedInfraInterfacesDF: DataFrame = aggregateInfraInterfaces(infraInterfaceDeltaResult, appConfig.WINDOW_TIME_30M)
//    val aggregatedInfraSSIDsDF: DataFrame = aggregateInfraNetworks(infraSSIDsDeltaResult, appConfig.WINDOW_TIME_30M)
//    val aggregatedInfraUserDevicesDF: DataFrame = aggregateInfraUserdevices(infraUserdeviceDeltaResult, appConfig.WINDOW_TIME_30M)
//    val aggregatedInfraConnectionDF: DataFrame = aggregateInfraStatus(infraConnectionDeltaResult)
//    val aggregationCompletedAt = System.currentTimeMillis()
//
//    println("Getting shasta metadata from database")
//    val orgStateDF: DataFrame = getOrganizationState
//    val venueStateDF: DataFrame = getVenueState
//    val infraStateDF: DataFrame = getInfrastructureState
//
//    val alertsQuery =
//      """(
//        |select org_id, venue_id, alert_id
//        |from alerts where alert_status = 'open' and alert_type = 'alarm'
//        |) AS alerts_table""".stripMargin
//    val alertsDatabaseSnapshot = readDataFromDatabase(alertsQuery)
//    val alertsDF = alertsDatabaseSnapshot
//      .withColumn("ts", lit(timeBoundaries.lowerBoundString))
//      .select(
//        "*"
//      )
//
//    val orgInfrastructureDF = getOrgInfrastructure(aggregatedInfraConnectionDF, "30 minute")
//    val orgAlarmsDF = getOrgAlarms(alertsDF)
//    val orgUserdeviceDF = getOrgUserdevice(aggregatedInfraUserDevicesDF)
//
//    val venueInfrastructureDF = getVenueInfrastructure(aggregatedInfraConnectionDF)
//    val venueUserdeviceDF = getVenueUserdevice(aggregatedInfraUserDevicesDF)
//
//    val venueAlarmsDF = getVenueAlarms(alertsDF)
//
//    val infraStatusDF = getInfraStatus(aggregatedInfraConnectionDF)
//    val infraNetworksDF = getInfraNetworks(aggregatedInfraSSIDsDF)
//    val infraRadiosDF = getInfraRadios(aggregatedInfraRadiosDF)
//    val infraInterfacesDF = getInfraInterfaces(aggregatedInfraInterfacesDF)
//    val infraUserdeviceDF = getInfraUserdevice(aggregatedInfraUserDevicesDF)
//    val bandNetworkDF = getBandNetwork(aggregatedInfraSSIDsDF)
//    val bandUserdeviceDF = getBandUserdevice(aggregatedInfraUserDevicesDF)
//    val networkUserdeviceDF = getNetworkUserdevice(aggregatedInfraUserDevicesDF)
//
//    val networkByVenueDF = networkUserdeviceDF
//      .groupBy("network_id")
//      .agg(
//        countDistinct(col("venue_id")).alias("num_venues"),
//        countDistinct(col("band")).alias("num_bands")
//      )
//
//    networkUserdeviceDF.show(1000, truncate = false)
//
//
//    val networkStatsDF = aggregatedInfraSSIDsDF.as("aggregatedInfraSSIDsDF")
//      .join(
//        networkByVenueDF.as("networkByVenueDF"),
//        networkByVenueDF("network_id") === aggregatedInfraSSIDsDF("network_id"),
//        "left_outer"
//      )
//    networkStatsDF.printSchema()
//    networkStatsDF.show(100, truncate = false)
//
//    val networkStatsByBandDF = aggregatedInfraSSIDsDF.as("aggregatedInfraSSIDsDF")
//      .join(
//        networkUserdeviceDF.as("networkUserdeviceDf"),
//        networkUserdeviceDF("network_id") === aggregatedInfraSSIDsDF("network_id") &&
//          networkUserdeviceDF("band") === aggregatedInfraSSIDsDF("band"),
//        "left_outer"
//      )
//      .na.fill(
//        0,
//        Seq("num_connected_clients")
//      )
//      .drop(
//        col("aggregatedInfraSSIDsDF.venue_id"),
//        col("aggregatedInfraSSIDsDF.device_serial"),
//        col("aggregatedInfraSSIDsDF.infra_id"),
//        col("infra_category"),
//        col("mode"),
//        col("ssid"),
//        col("networkUserdeviceDF.venue_id"),
//        col("networkUserdeviceDF.infra_id"),
//        col("networkUserdeviceDF.device_serial"),
//        col("networkUserdeviceDF.network_id"),
//        col("networkUserdeviceDF.band")
//      )
//      .withColumn(
//        "hr",
//        hour(col("ts")).cast(ByteType)
//      )
//
//    val networkStatsByInfraBandDF = aggregatedInfraSSIDsDF.as("aggregatedInfraSSIDsDF")
//      .join(
//        networkUserdeviceDF.as("networkUserdeviceDf"),
//        networkUserdeviceDF("network_id") === aggregatedInfraSSIDsDF("network_id") &&
//          networkUserdeviceDF("band") === aggregatedInfraSSIDsDF("band"),
//        "left_outer"
//      )
//      .na.fill(
//        0,
//        Seq("num_connected_clients")
//      )
//      .drop(
//        col("infra_category"),
//        col("mode"),
//        col("ssid"),
//        col("networkUserdeviceDF.venue_id"),
//        col("networkUserdeviceDF.infra_id"),
//        col("networkUserdeviceDF.device_serial"),
//        col("networkUserdeviceDF.network_id"),
//        col("networkUserdeviceDF.band")
//      )
//      .withColumn(
//        "hr",
//        hour(col("ts")).cast(ByteType)
//      )
//
//    val orgCategoryDF = orgStateDF
//      .select(
//        col("org_id"),
//        explode(col("children")).alias("child_org_id")
//      )
//      .dropDuplicates("org_id", "child_org_id")
//      .join(
//        orgStateDF.dropDuplicates("org_id").select("org_id", "org_type_id").alias("child_category"),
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
//    val venueCategoryDF = venueStateDF
//      .select(
//        col("org_id"),
//        col("venue_id"),
//        col("venue_type_id"))
//      .join(
//        venueStateDF.select(col("venue_id"), explode(col("children")).as("child_venue_id")),
//        Seq("venue_id"),
//        "left_outer"
//      )
//      .dropDuplicates("venue_id", "child_venue_id")
//      .groupBy("org_id")
//      .agg(
//        countDistinct(col("venue_id")).alias("num_venues"),
//        countDistinct(when(col("venue_type_id") === 1, col("venue_id")).otherwise(lit(0))).alias("num_site_venues")
//      )
//    val orgListDF = orgStateDF
//      .select(
//        col("org_id")
//      ).dropDuplicates()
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
//        ).as("orgAlarmsDF1"),
//        orgAlarmsDF("org_id") === orgListDF("org_id"),
//        "left_outer"
//      )
//      .drop(
//        col("orgAlarmsDF1.org_id")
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
//      .withColumn(
//        "dt",
//        to_date(col("ts"))
//      )
//      .withColumn(
//        "hr",
//        hour(col("ts")).cast(ByteType)
//      )
//
//    val venueListDF = venueStateDF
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
//      .withColumn(
//        "dt",
//        to_date(col("ts"))
//      )
//      .withColumn(
//        "hr",
//        hour(col("ts")).cast(ByteType)
//      )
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
//      .withColumn(
//        "dt",
//        to_date(col("ts"))
//      )
//      .withColumn(
//        "hr",
//        hour(col("ts")).cast(ByteType)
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
//      .withColumn(
//        "dt",
//        to_date(col("ts"))
//      )
//      .withColumn(
//        "hr",
//        hour(col("ts")).cast(ByteType)
//      )
//    val infraNetworkStatsDF = aggregatedInfraSSIDsDF.as("aggregatedInfraSSIDsDF")
//      .join(
//        networkUserdeviceDF.as("networkUserdeviceDf"),
//        networkUserdeviceDF("device_serial") === aggregatedInfraSSIDsDF("device_serial") &&
//          networkUserdeviceDF("infra_id") === aggregatedInfraSSIDsDF("infra_id") && networkUserdeviceDF("network_id") === aggregatedInfraSSIDsDF("network_id") && networkUserdeviceDF("band") === aggregatedInfraSSIDsDF("band"),
//        "left_outer"
//      )
//      .na.fill(
//        0,
//        Seq("num_connected_clients")
//      )
//      .drop(
//        col("networkUserdeviceDF.venue_id"),
//        col("networkUserdeviceDf.device_serial"),
//        col("networkUserdeviceDf.infra_id"),
//        col("networkUserdeviceDf.network_id"),
//        col("networkUserdeviceDf.band")
//      )
//      .withColumn(
//        "dt",
//        to_date(col("ts"))
//      )
//      .withColumn(
//        "hr",
//        hour(col("ts")).cast(ByteType)
//      )
//
//
//    println("Writing result dataframes to deltalake")
//    writeBatchToDeltaLake(orgStateDF, Seq("dt", "hr"), orgStateDestinationTableName, deltalakeCheckpointPrefix)
//    writeBatchToDeltaLake(venueStateDF, Seq("dt", "hr"), venueStateDestinationTableName, deltalakeCheckpointPrefix)
//    writeBatchToDeltaLake(infraStateDF, Seq("dt", "hr"), infraStateDestinationTableName, deltalakeCheckpointPrefix)
//    writeBatchToDeltaLake(orgStatsDF, Seq("dt", "hr"), orgStatsDestinationTableName, deltalakeCheckpointPrefix)
//    writeBatchToDeltaLake(venueStatsDF, Seq("dt", "hr"), venueStatsDestinationTableName, deltalakeCheckpointPrefix)
//    writeBatchToDeltaLake(infraStatsDF, Seq("dt", "hr"), infraStatsDestinationTableName, deltalakeCheckpointPrefix)
//    writeBatchToDeltaLake(infraRadiosStatsDF, Seq("dt", "hr"), infraRadioStatsDestinationTableName, deltalakeCheckpointPrefix)
//    writeBatchToDeltaLake(infraNetworkStatsDF, Seq("dt", "hr"), infraBssidStatsDestinationTableName, deltalakeCheckpointPrefix)
//    writeBatchToDeltaLake(networkStatsByBandDF, Seq("dt", "hr"), networkStatsByBandDestinationTableName, deltalakeCheckpointPrefix)
//    writeBatchToDeltaLake(networkStatsByInfraBandDF, Seq("dt", "hr"), networkStatsByInfraBandDestinationTableName, deltalakeCheckpointPrefix)
//    val deltaWriteCompletedAt = System.currentTimeMillis()
//    val finishedAt = System.currentTimeMillis()
//
//    println(
//      f"Total time taken: ${(finishedAt - jobStartedAt) / 1000} sec | " +
//        f"Time taken in delta read: ${(deltaReadCompletedAt - jobStartedAt) / 1000} sec | " +
//        f"Time taken in aggregation: ${(aggregationCompletedAt - deltaReadCompletedAt) / 1000} sec | " +
//        f"Time taken in delta write: ${(deltaWriteCompletedAt - aggregationCompletedAt) / 1000} sec "
//    )
//    println("Successfully completed 30 minute batch spark job execution")
  }
}
