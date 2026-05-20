package shasta.telemetry.datapipeline
package sparkJobs.batch

import shasta.telemetry.datapipeline.Service.mqttService
import shasta.telemetry.datapipeline.clientStatsProtoSchema.ClientStatsRow
import shasta.telemetry.datapipeline.infraStatsProtoSchema.{InfraStatsRow, radioStats, portStats}
import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.functions.{array, array_contains, avg, col, collect_list, explode, hour, lit, struct, sum, to_date, udf, unix_timestamp, when}
import org.apache.spark.sql.types.{ByteType, StringType, TimestampType}
import org.apache.spark.storage.StorageLevel.MEMORY_AND_DISK_SER
import shasta.telemetry.datapipeline.configManager.{AppConfig, DatabaseConfig, TimeBoundaries}
import shasta.telemetry.datapipeline.utilsManager.CustomUtils.{generateTableName, getDBConnectionProperties, getTablePrefix}
import shasta.telemetry.datapipeline.utilsManager.SparkManager

import java.time.LocalDateTime
import java.time.format.DateTimeFormatter
import java.util.Properties
import org.eclipse.paho.client.mqttv3.{MqttClient, MqttConnectOptions, MqttException, MqttMessage}

case class MqttErrorPayload(timestamp: LocalDateTime, mqtt_id: Int, org_id: Int, code: Int, error: String)

case class MQTTSuccessPayload(timestamp: LocalDateTime, mqtt_id: Int, org_id: Int, success: Long, failure: Long)

class BatchMQTT(val appConfig: AppConfig) {
  var jobStartTime: LocalDateTime = _

  private def getInfraRadioStatistisc(timeBoundaries: TimeBoundaries): DataFrame = {
    val infraRadioStats =
      s"""(
         | select org_id, venue_id, infra_id, mac_address, ssid, band, delta_tx, delta_rx, tx_dropped, tx_error, tx_packets, tx_failed, tx_retries, rx_dropped, rx_error, rx_packets
         | from infra_ssid_stats_history where timestamp >= '${timeBoundaries.lowerBoundString}' and timestamp < '${timeBoundaries.upperBoundString}'
         |) AS infra_radios_table""".stripMargin

    val infraRadioStatsDBSnapshot: DataFrame = readDataFromDatabase(infraRadioStats)
    infraRadioStatsDBSnapshot
  }

  private def getSwitchPortStatistics(timeBoundaries: TimeBoundaries): DataFrame = {
    val infraSwitchStats =
      s"""(
         | select org_id, venue_id, infra_id, mac_address, port, delta_tx, delta_rx, tx_dropped, tx_error, delta_tx_packets, rx_dropped, rx_error, delta_rx_packets, poe
         | from switch_port_stats_history where timestamp >= '${timeBoundaries.lowerBoundString}' and timestamp < '${timeBoundaries.upperBoundString}'
         |) AS switch_port_statistics""".stripMargin

    val switchPortStatsDBSnapshot: DataFrame = readDataFromDatabase(infraSwitchStats)
    switchPortStatsDBSnapshot
  }

  private def getInfrastructureState: DataFrame = {
    val infraStateQuery =
      """(
        | select org_id, venue_id, infra_item_id as infra_id, infra_category, mac_address, last_connected_at as last_connected_ts, last_disconnected_at as last_disconnected_ts, status as last_state
        | from public."Infrastructure" where is_active = true and (status = 'connected' or status = 'disconnected')
        |) AS infra_table""".stripMargin

    val infraStateDBSnapshot: DataFrame = readDataFromDatabase(infraStateQuery)
    infraStateDBSnapshot
  }

  private def getMqttDetails: DataFrame = {
    val mqttQuery =
      """(
        | select mqtt_id, org_id, broker_host, broker_tls_port, topic_prefix, user_name, password
        | from mqtt where enabled = true
        |) AS mqtt_table""".stripMargin

    var orgWithMqttDBSnapshot: DataFrame = readDataFromDatabase(mqttQuery)
    orgWithMqttDBSnapshot = orgWithMqttDBSnapshot.withColumn("decrypted_password", decryptMQTTUDF(col("password")))
    val organizationQuery =
      """(
        | select org_id, array_append(children, org_id) as children from public."Organization" where is_active = true
        |) AS org_table""".stripMargin
    val orgDBSnapshot: DataFrame = readDataFromDatabase(organizationQuery)
    val mqttDF = orgWithMqttDBSnapshot.as("orgWithMqttDBSnapshot")
      .join(
        orgDBSnapshot.as("orgDBSnapshot"),
        orgWithMqttDBSnapshot("org_id") === orgDBSnapshot("org_id"),
        "inner"
      )
      .drop(
        col("orgDBSnapshot.org_id")
      )

    //    mqttIntermediateDF.show(100, truncate = false)

    //    val mqttDF = mqttIntermediateDF.select(
    //      col("mqtt_id"),
    //      col("broker_host"),
    //      col("broker_tls_port"),
    //      col("topic_prefix"),
    //      col("user_name"),
    //      col("password"),
    //      col("decrypted_password"),
    //      explode(col("children")).alias("org_id")
    //    )
    mqttDF.show(100, truncate = false)
    mqttDF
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
      if (minutesInCurrentTimestamp >= 0 && minutesInCurrentTimestamp < 5) 0
      else if (minutesInCurrentTimestamp >= 5 && minutesInCurrentTimestamp < 10) 5
      else if (minutesInCurrentTimestamp >= 10 && minutesInCurrentTimestamp < 15) 10
      else if (minutesInCurrentTimestamp >= 15 && minutesInCurrentTimestamp < 20) 15
      else if (minutesInCurrentTimestamp >= 20 && minutesInCurrentTimestamp < 25) 20
      else if (minutesInCurrentTimestamp >= 25 && minutesInCurrentTimestamp < 30) 25
      else if (minutesInCurrentTimestamp >= 30 && minutesInCurrentTimestamp < 35) 30
      else if (minutesInCurrentTimestamp >= 35 && minutesInCurrentTimestamp < 40) 35
      else if (minutesInCurrentTimestamp >= 40 && minutesInCurrentTimestamp < 45) 40
      else if (minutesInCurrentTimestamp >= 45 && minutesInCurrentTimestamp < 50) 45
      else if (minutesInCurrentTimestamp >= 50 && minutesInCurrentTimestamp < 55) 50
      else 55
    )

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
    TimeBoundaries(currentTimestamp = currentTimestamp, lowerBoundString = lowerBoundString, upperBoundString = upperBoundString, dateToCheck = dateToCheck, hourToCheck = hourToCheck)
  }

  private def writeBatchToDatabase(dfToWrite: DataFrame, tableName: String): Unit = {
    println("Writing in database for table: ", tableName)
    dfToWrite
      .write
      .mode("append")
      .jdbc(appConfig.DATABASE_URL, tableName, connectionProperties)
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

  private val sourceBucketName: String = appConfig.SILVER_BUCKET
  private val sourceTimePrefix: String = appConfig.TIME_PREFIX_5M + "new/"
  private val infraStatsTable: String = "infra_stats"
  private val clientStatsTable: String = "client_stats"

  private val tablePrefix: String = getTablePrefix(appConfig.DEPLOYMENT_ENV)
  private val connectionProperties: Properties = getDBConnectionProperties(DatabaseConfig(appConfig.DATABASE_URL, appConfig.DATABASE_USER, appConfig.DATABASE_PASSWORD))


  private val sparkManagerObject = new SparkManager(appConfig)
  private val sparkClient: SparkSession = sparkManagerObject.getOrCreateSparkSession()

  private val infraStatsSourceTableName: String = generateTableName(sourceBucketName, sourceTimePrefix, tablePrefix, infraStatsTable)
  private val clientStatsSourceTableName: String = generateTableName(sourceBucketName, sourceTimePrefix, tablePrefix, clientStatsTable)

  private val decryptMQTTUDF = udf(mqttService.decryptMQTTPassword _)
  sparkClient.udf.register("decryptMQTTPassword", decryptMQTTUDF)

  def startJob(): Unit = {
    val jobStartedAt = System.currentTimeMillis()
    println("Starting mqtt publish spark job execution at: ", jobStartedAt)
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
    val infraStatsDeltaResult: DataFrame = getDataFromDeltaLake(infraStatsSourceTableName, Some(sourceDeltalakeCondition))
    val clientStatsDeltaResult: DataFrame = getDataFromDeltaLake(clientStatsSourceTableName, Some(sourceDeltalakeCondition))
    //    infraStatsDeltaResult.printSchema()
    infraStatsDeltaResult.persist(MEMORY_AND_DISK_SER)
    clientStatsDeltaResult.persist(MEMORY_AND_DISK_SER)

    println("Fetcing data from database")
    var infraStateDF: DataFrame = getInfrastructureState
    val infraRadiosDF: DataFrame = getInfraRadioStatistisc(timeBoundaries)
    val switchPortDF: DataFrame = getSwitchPortStatistics(timeBoundaries)

    val aggregatedInfraRadiosDF = infraRadiosDF
      .groupBy(
        col("org_id"),
        col("venue_id"),
        col("infra_id"),
        col("mac_address"),
        col("band")
      )
      .agg(
        sum("delta_tx").alias("tx_bytes"),
        sum("delta_rx").alias("rx_bytes"),
        sum("tx_dropped").alias("tx_dropped"),
        sum("tx_error").alias("tx_error"),
        sum("tx_packets").alias("tx_packets"),
        sum("tx_failed").alias("tx_failed"),
        sum("tx_retries").alias("tx_retries"),
        sum("rx_dropped").alias("rx_dropped"),
        sum("rx_error").alias("rx_error"),
        sum("rx_packets").alias("rx_packets")
      )
      .groupBy(
        col("org_id"),
        col("venue_id"),
        col("infra_id"),
        col("mac_address")
      )
      .agg(
        collect_list(
          struct(
            "band",
            "tx_bytes",
            "rx_bytes",
            "tx_dropped",
            "tx_error",
            "tx_packets",
            "tx_failed",
            "tx_retries",
            "rx_dropped",
            "rx_error",
            "rx_packets"
          )
        ).alias("per_radio_stats"),
      )

    val aggregatedSwitchPortDF = switchPortDF
      .groupBy(
        col("org_id"),
        col("venue_id"),
        col("infra_id"),
        col("mac_address"),
        col("port")
      )
      .agg(
        sum("delta_tx").alias("tx_bytes"),
        sum("delta_rx").alias("rx_bytes"),
        sum("tx_dropped").alias("tx_dropped"),
        sum("tx_error").alias("tx_error"),
        sum("delta_tx_packets").alias("tx_packets"),
        sum("rx_dropped").alias("rx_dropped"),
        sum("rx_error").alias("rx_error"),
        sum("delta_rx_packets").alias("rx_packets"),
        avg("poe").alias("poe")
      )
      .groupBy(
        col("org_id"),
        col("venue_id"),
        col("infra_id"),
        col("mac_address")
      )
      .agg(
        collect_list(
          struct(
            "port",
            "tx_bytes",
            "rx_bytes",
            "tx_dropped",
            "tx_error",
            "tx_packets",
            "rx_dropped",
            "rx_error",
            "rx_packets",
            "poe",
          )
        ).alias("per_switch_port_stats")

      )

    infraStateDF = infraStateDF.as("infraStateDF")
      .join(
        aggregatedInfraRadiosDF.as("aggregatedInfraRadiosDF"),
        infraStateDF("org_id") === aggregatedInfraRadiosDF("org_id") &&
          infraStateDF("mac_address") === aggregatedInfraRadiosDF("mac_address"),
        "left_outer"
      )
      .join(
        aggregatedSwitchPortDF.as("aggregatedSwitchPortDF"),
        infraStateDF("org_id") === aggregatedSwitchPortDF("org_id") &&
          infraStateDF("mac_address") === aggregatedSwitchPortDF("mac_address"),
        "left_outer"
      )
      .drop(
        col("aggregatedInfraRadiosDF.org_id"),
        col("aggregatedInfraRadiosDF.venue_id"),
        col("aggregatedInfraRadiosDF.infra_id"),
        col("aggregatedInfraRadiosDF.mac_address"),
        col("aggregatedSwitchPortDF.org_id"),
        col("aggregatedSwitchPortDF.venue_id"),
        col("aggregatedSwitchPortDF.infra_id"),
        col("aggregatedSwitchPortDF.mac_address")
      )
      .withColumn(
        "infra_category",
        col("infra_category").cast(ByteType)
      )

    val infraStatsDF = infraStateDF.as("infraStateDF")
      .join(
        infraStatsDeltaResult.as("infraStatsDeltaResult"),
        infraStateDF("org_id") === infraStatsDeltaResult("org_id") &&
          infraStateDF("mac_address") === infraStatsDeltaResult("mac_address"),
        "left_outer"
      )
      .drop(
        col("infraStatsDeltaResult.org_id"),
        col("infraStatsDeltaResult.venue_id"),
        col("infraStatsDeltaResult.infra_id"),
        col("infraStatsDeltaResult.mac_address"),
        col("infraStatsDeltaResult.last_connected_ts"),
        col("infraStatsDeltaResult.last_disconnected_ts"),
        col("infraStatsDeltaResult.last_state"),
        col("infraStatsDeltaResult.infra_category")
      )
      .withColumn(
        "ts",
        when(
          col("ts").isNull, timeBoundaries.lowerBoundString)
          .otherwise(
            col("ts")
          )
      )
      .withColumn(
        "dt",
        when(
          col("dt").isNull, timeBoundaries.dateToCheck)
          .otherwise(
            col("dt")
          )
      )

    val mqttDetailsDF = getMqttDetails
    mqttDetailsDF.persist(MEMORY_AND_DISK_SER)
    mqttDetailsDF.collect().foreach(row => {
      val parentOrgId = row.getAs[Int]("org_id")
      val mqttId = row.getAs[Int]("mqtt_id")
      val childOrgArray = row.getAs[Seq[Int]]("children")
      val brokerUrlParts = row.getAs[String]("broker_host").split("://", 2)
      val brokerUrl = "ssl://" + (if (brokerUrlParts.length > 1) brokerUrlParts(1) else brokerUrlParts(0))

      val brokerPort = row.getAs[Int]("broker_tls_port")
      val username = row.getAs[String]("user_name")
      val password = row.getAs[String]("decrypted_password")
      val topicPrefix = row.getAs[String]("topic_prefix")

      println("credentials->>> org_id ", parentOrgId, " broker url ", brokerUrl, "  port ", brokerPort, "  username ", username, "  password ", password, "  topic prefix ", topicPrefix)
      val clientId = MqttClient.generateClientId()
      val mqttClient = new MqttClient(brokerUrl, clientId)
      val options = new MqttConnectOptions()
      options.setUserName(username)
      options.setPassword(password.toCharArray)
      options.setKeepAliveInterval(60) // Keep connection alive every 60 seconds
      try {
        val rc: Unit = mqttClient.connect(options)
        println("connected with broker---", brokerUrl, "   rc is ", rc)
      }
      catch {
        case e: MqttException =>
          println("Error connecting to MQTT broker:", e)
          val mqttErrorPayload = Seq(MqttErrorPayload(jobStartTime, mqttId, parentOrgId, e.getReasonCode, e.toString))
          val mqttErrorDF = sparkClient.createDataFrame(mqttErrorPayload)
          mqttErrorDF.show(truncate = false)
          writeBatchToDatabase(mqttErrorDF, "mqtt_events")
      }
      childOrgArray.foreach(eachOrg => {
        var infraStatsPublishSuccessCount = 0
        var clientStatsPublishSuccessCount = 0
        var totalErrorCount = 0
        var infraStatsDFToSend = infraStatsDF.filter(col("org_id") === eachOrg)
        var clientStatsDFToSend = clientStatsDeltaResult.filter(col("org_id") === eachOrg)

        infraStatsDFToSend = infraStatsDFToSend
          .withColumn(
            "boot_time",
            unix_timestamp(col("boot_time"))
          )
          .withColumn(
            "last_connected_ts",
            unix_timestamp(col("last_connected_ts"))
          )
          .withColumn(
            "last_disconnected_ts",
            unix_timestamp(col("last_disconnected_ts"))
          )
          .withColumn(
            "ts",
            unix_timestamp(col("ts"))
          )

        clientStatsDFToSend = clientStatsDFToSend
          .withColumn(
            "ts",
            unix_timestamp(col("ts"))
          )
          .withColumn(
            "last_connected_ts",
            unix_timestamp(col("last_connected_ts"))
          )
        //        infraStatsDFToSend.show(1000, truncate = false)
        val infraStatsStartedAt = System.currentTimeMillis()
        if (!infraStatsDFToSend.isEmpty) {
          infraStatsDFToSend.collect().foreach { row =>
            val venueId = row.getAs[Int]("venue_id")
            val infraCategory = row.getAs[Byte]("infra_category")
            println("infra mac is ", row.getAs[String]("mac_address"))
            val radioStatsSeq = if (infraCategory == 1) {
              Option(row.getAs[Seq[Row]]("per_radio_stats")).getOrElse(Seq.empty).map { perRadioStatsRow =>
                radioStats(
                  band = Option(perRadioStatsRow.getAs[String]("band")).getOrElse(""),
                  txBytes = Option(perRadioStatsRow.getAs[Long]("tx_bytes")).getOrElse(0L),
                  rxBytes = Option(perRadioStatsRow.getAs[Long]("rx_bytes")).getOrElse(0L),
                  txDropped = Option(perRadioStatsRow.getAs[Long]("tx_dropped")).getOrElse(0L),
                  txError = Option(perRadioStatsRow.getAs[Long]("tx_error")).getOrElse(0L),
                  txPackets = Option(perRadioStatsRow.getAs[Long]("tx_packets")).getOrElse(0L),
                  txFailed = Option(perRadioStatsRow.getAs[Long]("tx_failed")).getOrElse(0L),
                  txRetries = Option(perRadioStatsRow.getAs[Long]("tx_retries")).getOrElse(0L),
                  rxDropped = Option(perRadioStatsRow.getAs[Long]("rx_dropped")).getOrElse(0L),
                  rxError = Option(perRadioStatsRow.getAs[Long]("rx_error")).getOrElse(0L),
                  rxPackets = Option(perRadioStatsRow.getAs[Long]("rx_packets")).getOrElse(0L)
                )
              }
            } else {
              Seq.empty
            }

            val portStatsSeq = if (infraCategory == 2) {
              Option(row.getAs[Seq[Row]]("per_switch_port_stats")).getOrElse(Seq.empty).map { perPortStatsRow =>
                portStats(
                  port = Option(perPortStatsRow.getAs[String]("port")).getOrElse(""),
                  poe = Option(perPortStatsRow.getAs[Double]("poe")).getOrElse(0.0),
                  txBytes = Option(perPortStatsRow.getAs[Long]("tx_bytes")).getOrElse(0L),
                  rxBytes = Option(perPortStatsRow.getAs[Long]("rx_bytes")).getOrElse(0L),
                  txDropped = Option(perPortStatsRow.getAs[Long]("tx_dropped")).getOrElse(0L),
                  txError = Option(perPortStatsRow.getAs[Long]("tx_error")).getOrElse(0L),
                  txPackets = Option(perPortStatsRow.getAs[Long]("tx_packets")).getOrElse(0L),
                  rxDropped = Option(perPortStatsRow.getAs[Long]("rx_dropped")).getOrElse(0L),
                  rxError = Option(perPortStatsRow.getAs[Long]("rx_error")).getOrElse(0L),
                  rxPackets = Option(perPortStatsRow.getAs[Long]("rx_packets")).getOrElse(0L)
                )
              }
            } else {
              Seq.empty
            }

            val eachRow = infraCategory match {
              case 1 =>
                InfraStatsRow(
                  ts = Option(row.getAs[Long]("ts")).getOrElse(0L),
                  orgId = Option(row.getAs[Int]("org_id")).getOrElse(0),
                  venueId = Option(row.getAs[Int]("venue_id")).getOrElse(0),
                  infraId = Option(row.getAs[Int]("infra_id")).getOrElse(0),
                  macAddress = Option(row.getAs[String]("mac_address")).getOrElse(""),
                  bootTime = Option(row.getAs[Long]("boot_time")).getOrElse(0L),
                  uptime = Option(row.getAs[Int]("uptime")).getOrElse(0),
                  cpuLoad = Option(row.getAs[Double]("cpu_load")).getOrElse(0.0),
                  load1M = Option(row.getAs[Double]("load_1m")).getOrElse(0.0),
                  load5M = Option(row.getAs[Double]("load_5m")).getOrElse(0.0),
                  load15M = Option(row.getAs[Double]("load_15m")).getOrElse(0.0),
                  memTotal = Option(row.getAs[Long]("mem_total")).getOrElse(0L),
                  memBuffered = Option(row.getAs[Long]("mem_buffered")).getOrElse(0L),
                  memCached = Option(row.getAs[Long]("mem_cached")).getOrElse(0L),
                  memFree = Option(row.getAs[Long]("mem_free")).getOrElse(0L),
                  temperature = Option(row.getAs[Double]("temperature")).getOrElse(0.0),
                  lastState = Option(row.getAs[String]("last_state")).getOrElse(""),
                  numConnects = Option(row.getAs[Int]("num_connects")).getOrElse(0),
                  isConnected = Option(row.getAs[Boolean]("is_connected")).getOrElse(false),
                  numRadios = Option(row.getAs[Int]("num_radios")).getOrElse(0),
                  numInterfaces = Option(row.getAs[Int]("num_interfaces")).getOrElse(0),
                  numSsids = Option(row.getAs[Int]("num_ssids")).getOrElse(0),
                  numWirelessConnectedClients = Option(row.getAs[Int]("num_wireless_connected_clients")).getOrElse(0),
                  numWiredConnectedClients = Option(row.getAs[Int]("num_wired_connected_clients")).getOrElse(0),
                  lastConnectedTs = Option(row.getAs[Long]("last_connected_ts")).getOrElse(0L),
                  lastDisconnectedTs = Option(row.getAs[Long]("last_disconnected_ts")).getOrElse(0L),
                  radioStats = radioStatsSeq
                )
              case 2 =>
                InfraStatsRow(
                  ts = Option(row.getAs[Long]("ts")).getOrElse(0L),
                  orgId = Option(row.getAs[Int]("org_id")).getOrElse(0),
                  venueId = Option(row.getAs[Int]("venue_id")).getOrElse(0),
                  infraId = Option(row.getAs[Int]("infra_id")).getOrElse(0),
                  macAddress = Option(row.getAs[String]("mac_address")).getOrElse(""),
                  bootTime = Option(row.getAs[Long]("boot_time")).getOrElse(0L),
                  uptime = Option(row.getAs[Int]("uptime")).getOrElse(0),
                  cpuLoad = Option(row.getAs[Double]("cpu_load")).getOrElse(0.0),
                  load1M = Option(row.getAs[Double]("load_1m")).getOrElse(0.0),
                  load5M = Option(row.getAs[Double]("load_5m")).getOrElse(0.0),
                  load15M = Option(row.getAs[Double]("load_15m")).getOrElse(0.0),
                  memTotal = Option(row.getAs[Long]("mem_total")).getOrElse(0L),
                  memBuffered = Option(row.getAs[Long]("mem_buffered")).getOrElse(0L),
                  memCached = Option(row.getAs[Long]("mem_cached")).getOrElse(0L),
                  memFree = Option(row.getAs[Long]("mem_free")).getOrElse(0L),
                  temperature = Option(row.getAs[Double]("temperature")).getOrElse(0.0),
                  lastState = Option(row.getAs[String]("last_state")).getOrElse(""),
                  numConnects = Option(row.getAs[Int]("num_connects")).getOrElse(0),
                  isConnected = Option(row.getAs[Boolean]("is_connected")).getOrElse(false),
                  numRadios = Option(row.getAs[Int]("num_radios")).getOrElse(0),
                  numInterfaces = Option(row.getAs[Int]("num_interfaces")).getOrElse(0),
                  numSsids = Option(row.getAs[Int]("num_ssids")).getOrElse(0),
                  numWirelessConnectedClients = Option(row.getAs[Int]("num_wireless_connected_clients")).getOrElse(0),
                  numWiredConnectedClients = Option(row.getAs[Int]("num_wired_connected_clients")).getOrElse(0),
                  lastConnectedTs = Option(row.getAs[Long]("last_connected_ts")).getOrElse(0L),
                  lastDisconnectedTs = Option(row.getAs[Long]("last_disconnected_ts")).getOrElse(0L),
                  portStats = portStatsSeq
                )
              case _ => InfraStatsRow() // Default empty row for unexpected categories
            }
            val rowToPush = eachRow.toByteArray

            val message = new MqttMessage(rowToPush)
            message.setQos(0)
            val topicMQTT = topicPrefix + "/venue/" + venueId + "/infrastructure"
            println("sending on mqtt topic ---------- ", topicMQTT)
            try {
              mqttClient.publish(topicMQTT, message)
              infraStatsPublishSuccessCount = infraStatsPublishSuccessCount + 1
            }
            catch {
              case e: MqttException =>
                println("===", e)
                println("Error publishing infra data to mqtt: ", e.getMessage)
                totalErrorCount = totalErrorCount + 1
            }
          }
          println("Total infra publish is ", infraStatsPublishSuccessCount)
        }
        val infraStatsEndedAt = System.currentTimeMillis()

        println(f"Time taken in infra stats: ${(infraStatsEndedAt - infraStatsStartedAt) / 1000} sec | ")
        val clientStatsStartedAt = System.currentTimeMillis()
        if (!clientStatsDFToSend.isEmpty) {
          println("sending client stats to mqtt.........")
          clientStatsDFToSend.collect().foreach(row => {
            val venueId = row.getAs[Int]("last_venue_id")
            val eachRow = ClientStatsRow(
              ts = Option(row.getAs[Long]("ts")).getOrElse(0L),
              orgId = Option(row.getAs[Int]("org_id")).getOrElse(0),
              mac = Option(row.getAs[String]("mac")).getOrElse(""),
              lastState = Option(row.getAs[String]("last_state")).getOrElse(""),
              lastConnectedTs = Option(row.getAs[Long]("last_connected_ts")).getOrElse(0L),
              lastVenueId = Option(row.getAs[Int]("last_venue_id")).getOrElse(0),
              lastInfraId = Option(row.getAs[Int]("last_infra_id")).getOrElse(0),
              lastNetworkId = Option(row.getAs[Int]("last_network_id")).getOrElse(0),
              band = Option(row.getAs[String]("band")).getOrElse(""),
              rssiMin = Option(row.getAs[Int]("rssi_min")).getOrElse(0),
              rssiMax = Option(row.getAs[Int]("rssi_max")).getOrElse(0),
              rssiAvg = Option(row.getAs[Double]("rssi_avg")).getOrElse(0.0),
              ackRssiMin = Option(row.getAs[Int]("ack_rssi_min")).getOrElse(0),
              ackRssiMax = Option(row.getAs[Int]("ack_rssi_max")).getOrElse(0),
              ackRssiAvg = Option(row.getAs[Double]("ack_rssi_avg")).getOrElse(0.0),
              rxPhyrateMin = Option(row.getAs[Int]("rx_phyrate_min")).getOrElse(0),
              rxPhyrateMax = Option(row.getAs[Int]("rx_phyrate_max")).getOrElse(0),
              rxPhyrateAvg = Option(row.getAs[Double]("rx_phyrate_avg")).getOrElse(0.0),
              rxChwidthMin = Option(row.getAs[Int]("rx_chwidth_min")).getOrElse(0),
              rxChwidthMax = Option(row.getAs[Int]("rx_chwidth_max")).getOrElse(0),
              rxChwidthAvg = Option(row.getAs[Int]("rx_chwidth_avg")).getOrElse(0),
              txPhyrateMin = Option(row.getAs[Int]("tx_phyrate_min")).getOrElse(0),
              txPhyrateMax = Option(row.getAs[Int]("tx_phyrate_max")).getOrElse(0),
              txPhyrateAvg = Option(row.getAs[Double]("tx_phyrate_avg")).getOrElse(0.0),
              txChwidthMin = Option(row.getAs[Int]("tx_chwidth_min")).getOrElse(0),
              txChwidthMax = Option(row.getAs[Int]("tx_chwidth_max")).getOrElse(0),
              txChwidthAvg = Option(row.getAs[Int]("tx_chwidth_avg")).getOrElse(0),
              numRxPackets = Option(row.getAs[Long]("num_rx_packets")).getOrElse(0L),
              numRxBytes = Option(row.getAs[Long]("num_rx_bytes")).getOrElse(0L),
              numTxPackets = Option(row.getAs[Long]("num_tx_packets")).getOrElse(0L),
              numTxBytes = Option(row.getAs[Long]("num_tx_bytes")).getOrElse(0L),
              numTxFailed = Option(row.getAs[Long]("num_tx_failed")).getOrElse(0L),
              numTxRetries = Option(row.getAs[Long]("num_tx_retries")).getOrElse(0L),
              txDuration = Option(row.getAs[Int]("tx_duration")).getOrElse(0),
              rxDuration = Option(row.getAs[Int]("rx_duration")).getOrElse(0),
            ).toByteArray
            val message = new MqttMessage(eachRow)
            message.setQos(0)
            val topicMQTT = topicPrefix + "/venue/" + venueId + "/clients"
            println("sending on mqtt topic ---------- ", topicMQTT)
            try {
              mqttClient.publish(topicMQTT, message)
              clientStatsPublishSuccessCount = clientStatsPublishSuccessCount + 1
            } catch {
              case e: MqttException =>
                println("===", e)
                println("Error publishing client data to mqtt: ", e.getMessage)
                totalErrorCount = totalErrorCount + 1
            }
          })
          print("Total client publish is ", clientStatsPublishSuccessCount)
        }
        val clientStatsEndedAt = System.currentTimeMillis()

        println(f"Time taken in client stats: ${(clientStatsEndedAt - clientStatsStartedAt) / 1000} sec | ")

        println(" total infra success count ", infraStatsPublishSuccessCount, "  total client success count ", clientStatsPublishSuccessCount, "  total error count ", totalErrorCount)
        val totalSuccessCount = infraStatsPublishSuccessCount + clientStatsPublishSuccessCount
        val mqttSuccessPayload = Seq(MQTTSuccessPayload(jobStartTime, mqttId, eachOrg, totalSuccessCount, totalErrorCount))
        val mqttSuccessDF = sparkClient.createDataFrame(mqttSuccessPayload)
        mqttSuccessDF.show(truncate = false)
        writeBatchToDatabase(mqttSuccessDF, "mqtt_count_5_m_org")
      })
      if (mqttClient.isConnected) {
        println("Closing MQTT connection.")
        mqttClient.disconnect()
      }
    })
    println("MQTT script ended.......")

    val finishedAt = System.currentTimeMillis()
    println(
      f"Total time taken: ${(finishedAt - jobStartedAt) / 1000} sec | "
    )
  }
}