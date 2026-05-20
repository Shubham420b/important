package shasta.telemetry.datapipeline
package jobs.streaming


import org.slf4j.Logger

import java.util.Properties
import scala.collection.mutable
import java.time.{LocalDateTime, ZoneOffset}
import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.Trigger
import org.apache.spark.storage.StorageLevel.MEMORY_AND_DISK_SER
import software.amazon.awssdk.regions.Region
import di.Container
import utils.logging.Slf4jLogger._
import utils.logging.PipelineLoggerExtensions.RichLogger
import infrastructure.config.EnvConfig
import infrastructure.messaging.kafka.{KafkaEventPublisher, MskBootstrapResolver}
import infrastructure.repositories.database.DatabaseClient
import infrastructure.storage.s3.OuiDataReader
import core.schema.CommonSchema.{CLOUD_HEADER_SCHEMA_CGW, MAC_VENDOR_SCHEMA}
import core.schema.StateSchema.{MAC_FORWARDING_TABLE_SCHEMA, STATE_PAYLOAD_SCHEMA_CGW, STATE_SCHEMA_CGW, STATE_SCHEMA_FOR_SWITCH, STATE_SCHEMA_FOR_SWITCH_CGW, UNIT_SCHEMA}

import shasta.telemetry.datapipeline.core.udf.{Transformation, TransformationSwitch}

object UserdeviceSwitch {
  def startExecution(container: Container): Unit = {
    val log: Logger = container.log.forName("[ClientSwitch]")
    val envConfig: EnvConfig = container.envConfig
    val spark: SparkSession = container.spark
    val kafkaClient: KafkaEventPublisher = container.kafkaClient
    val dfTrans: TransformationSwitch = TransformationSwitch(container)
    val mappingVendorMacValue: mutable.Map[String, String] = OuiDataReader.readOuiData(spark, envConfig.OUI_PATH)

    var kafkaStream: DataFrame = null

    // Convert the Map to a sequence of tuples
    val mappingVendorMacSeq = mappingVendorMacValue.toSeq.map {
      case (key, value) => Row(key, value)
    }

    // Create the DataFrame from the Map
    val mappingVendorMacDF = spark.sparkContext
      .broadcast(
        spark.createDataFrame(
          spark.sparkContext.parallelize(mappingVendorMacSeq),
          MAC_VENDOR_SCHEMA
        )
      )

    def processSwitchUEs(
        data: DataFrame,
        infraSnapShotName: DataFrame
    ): String = {
      if (data.isEmpty) {
        return ""
      }

      val _activeSwitchesWithData = data
        .orderBy(asc("timestamp"))
        .groupBy(col("device_serial"))
        .agg(
          last(col("org_id")).alias("org_id"),
          last(col("venue_id")).alias("venue_id"),
          last(col("infra_id")).alias("infra_id"),
          last(col("timestamp")).alias("timestamp"),
          last(coalesce(col("mac-forwarding-table"), col("mac-address-list")))
            .alias("mac-forwarding-table")
        )
      val activeSwitchesWithMacs =
        _activeSwitchesWithData.select(col("device_serial"), col("timestamp"))
      activeSwitchesWithMacs.persist(MEMORY_AND_DISK_SER)

      val activeSwitchesWithData = _activeSwitchesWithData
        .select(
          col("device_serial"),
          col("org_id"),
          col("venue_id"),
          col("infra_id"),
          col("timestamp"),
          explode(
            map_filter(
              col("mac-forwarding-table"),
              (k, v) => !k.equalTo("overflow")
            ).as("mac-forwarding-table")
          )
            .as(List("port", "value"))
        )
        .select(
          col("device_serial"),
          col("port"),
          col("org_id"),
          col("venue_id"),
          col("infra_id"),
          col("timestamp"),
          explode(
            from_json(col("value"), MAC_FORWARDING_TABLE_SCHEMA).alias("value")
          ).as(List("vlan", "macs"))
        )
        .select(
          col("device_serial"),
          col("org_id"),
          col("venue_id"),
          col("infra_id"),
          col("timestamp"),
          col("port"),
          col("vlan"),
          explode(col("macs")).alias("mac")
        )
        .withColumn("mac", lower(col("mac")))
        .groupBy(
          "device_serial",
          "mac",
          "port",
          "org_id",
          "venue_id",
          "infra_id",
          "timestamp"
        )
        .agg(
          array_agg(col("vlan")).alias("vlan")
        )
        .groupBy("device_serial", "mac")
        .agg(
          last(col("port")).alias("port"),
          last(col("org_id")).alias("org_id"),
          last(col("venue_id")).alias("venue_id"),
          last(col("infra_id")).alias("infra_id"),
          last(col("timestamp")).alias("timestamp"),
          last(array_distinct(col("vlan"))).alias("vlan")
        )
        //                      .withColumn("vendor", lit(null))
        .withColumn("mac_without_colon", regexp_replace(col("mac"), ":", ""))
        .join(
          mappingVendorMacDF.value,
          substring(col("mac_without_colon"), 1, 6) === mappingVendorMacDF
            .value("mac_prefix"),
          "left"
        )
        .drop("mac_prefix")
        .join(
          infraSnapShotName,
          col("mac_without_colon") === infraSnapShotName("mac_address"),
          "left"
        )
        .select(
          col("device_serial"),
          col("mac"),
          col("port"),
          col("org_id"),
          col("venue_id"),
          col("infra_id"),
          col("timestamp"),
          col("vlan"),
          col("vendor"),
          col("infra_display_name")
        )
        .withColumn(
          "vendor",
          coalesce(col("infra_display_name"), col("vendor"))
        )
        .drop("infra_display_name")
      activeSwitchesWithData.persist(MEMORY_AND_DISK_SER)
      activeSwitchesWithData.show(false)

      val disconnectedList =
        dfTrans.createSwitchUEEvent(activeSwitchesWithData, activeSwitchesWithMacs)

      if (!disconnectedList.isEmpty) {
        val result =
          s"""{"type":"client.leave.pipeline","isSwitchPayload":true,"payload":[$disconnectedList]}"""
        // println(result)
        kafkaClient.send(result, "cloud_ue_event_queue", null)
      }

      if (!activeSwitchesWithData.isEmpty) {
        dfTrans.upsertSwitchUEConnected(activeSwitchesWithData)
        dfTrans.upsertSwitchUEConnectedtoRealTimeTable(activeSwitchesWithMacs)
        val connectedList = dfTrans.getActiveSwitchUE(
          activeSwitchesWithData.select(col("mac")).distinct(),
          activeSwitchesWithData
        )
        if (!connectedList.isEmpty) {
          val result =
            s"""{"type":"client.join.pipeline","isSwitchPayload":true,"payload":[$connectedList]}"""
          // println(result)
          kafkaClient.send(result, "cloud_ue_event_queue", null)
        }
      }
      activeSwitchesWithMacs.unpersist(blocking = true)
      activeSwitchesWithData.unpersist(blocking = true)
      ""
    }
    // Spark stream initiated for kafka connection topic

    val kafkaBrokerList: String = envConfig.KAFKA_TYPE match {
      case "msk" =>
        MskBootstrapResolver.resolve(
          envConfig.MSK_CLUSTER_ARN,
          Region.of(envConfig.REGION)
        )
      case "kafka" => envConfig.KAFKA_URL
      case other =>
        log.logError("Unsupported KAFKA_TYPE: type={}", other)
        throw new IllegalArgumentException(
          s"Unsupported KAFKA_TYPE='$other'. Expected 'msk' or 'kafka'."
        )
    }

    val securityProtocol: String =
      if (envConfig.KAFKA_TYPE == "msk") "SSL" else "PLAINTEXT"
    val startingOffset: String = "latest"

    println(" kafka type is ", envConfig.KAFKA_TYPE)
    println(" kafka url is ", kafkaBrokerList)
    println("protocol is ", securityProtocol)

    if (envConfig.CGW_MODE != "true") {
      println("----------------------------------- non cgw")
      kafkaStream = spark.readStream
        .format(
          "kafka"
        )
        .option(
          "kafka.bootstrap.servers",
          kafkaBrokerList
        )
        .option(
          "kafka.security.protocol",
          securityProtocol
        )
        .option(
          "subscribe",
          envConfig.STATE_TOPIC
        )
        .option(
          "includeHeaders",
          "true"
        )
        .option(
          "startingOffsets",
          "latest"
        )
        .option(
          "failOnDataLoss",
          "false"
        )
        .option(
          "groupIdPrefix",
          "userdevice_switch"
        )
        .option(
          "maxOffsetsPerTrigger",
          100000
        )
        .load()
        .select(
          from_json(col("value").cast("string"), STATE_SCHEMA_FOR_SWITCH)
            .alias("state_data")
        )
        .select(
          col("state_data.payload.cloud-header.shasta-org").alias("org_id"),
          col("state_data.payload.cloud-header.shasta-venue").alias("venue_id"),
          col("state_data.payload.cloud-header.shasta-infra").alias("infra_id"),
          col("state_data.payload.cloud-header.shasta-infra-category")
            .alias("infra_category"),
          col("state_data.payload.state").alias("state"),
          lower(col("state_data.payload.serial")).alias("device_serial")
        )
    } else {
      println("----------------------------------- cgw")
      kafkaStream = spark.readStream
        .format(
          "kafka"
        )
        .option(
          "kafka.bootstrap.servers",
          kafkaBrokerList
        )
        .option(
          "kafka.security.protocol",
          securityProtocol
        )
        .option(
          "subscribe",
          envConfig.STATE_TOPIC
        )
        .option(
          "includeHeaders",
          "true"
        )
        .option(
          "startingOffsets",
          "latest"
        )
        .option(
          "failOnDataLoss",
          "false"
        )
        .option(
          "groupIdPrefix",
          "userdevice_switch"
        )
        .option(
          "maxOffsetsPerTrigger",
          100000
        )
        .load()
        .select(
          from_json(col("value").cast("string"), STATE_SCHEMA_CGW)
            .alias("state_data")
        )
        .select(
          from_json(col("state_data.cloud-header"), CLOUD_HEADER_SCHEMA_CGW)
            .alias("cloud_header"),
          from_json(
            col("state_data.payload").cast("string"),
            STATE_PAYLOAD_SCHEMA_CGW
          ).alias("state_payload_data")
        )
        .select(
          col("cloud_header"),
          from_json(
            col("state_payload_data.params").cast("string"),
            STATE_SCHEMA_FOR_SWITCH_CGW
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
    }

    val stateDFSwitch = kafkaStream

//    val kafkaStream = sparkClient
//      .readStream
//      .format(
//        "kafka"
//      )
//      .option(
//        "kafka.bootstrap.servers", kafkaBrokerList
//      )
//      .option(
//        "kafka.security.protocol", securityProtocol
//      )
//      .option(
//        "subscribe", "state"
//      )
//      .option(
//        "includeHeaders", "true"
//      )
//      .option(
//        "startingOffsets", "latest"
//      )
//      .option(
//        "failOnDataLoss", "false"
//      )
//      .option(
//        "group.id", "userdevice_switch"
//      )
//      .option(
//        "enable.auto.commit", value = true
//      )
//      .load()
//      .selectExpr(
//        "CAST(value AS STRING)"
//      )
//
//
//    val stateDFSwitch = kafkaStream
//      .select(
//        from_json(col("value"), STATE_SCHEMA_FOR_SWITCH).alias("state_data")
//      )
//      .select(
//        col("state_data.payload.cloud-header.shasta-org").alias("org_id"),
//        col("state_data.payload.cloud-header.shasta-venue").alias("venue_id"),
//        col("state_data.payload.cloud-header.shasta-infra").alias("infra_id"),
//        col("state_data.payload.cloud-header.shasta-infra-category").alias("infra_category"),
//        col("state_data.payload.state").alias("state"),
//        col("state_data.payload.serial").alias("device_serial")
//      )

    val switchDFWriteStream = stateDFSwitch.writeStream
      .trigger(Trigger.ProcessingTime("1 minute"))
      .foreachBatch((batchDF: DataFrame, batchId: Long) => {
        try {
          if (batchDF.isEmpty) {
            println(s"Skipped Empty Batch Switch, Batch No.: $batchId")
          } else {
            println(s"Found batch data for Switch, Batch No.: $batchId")
            val currentTimestamp = LocalDateTime.now(ZoneOffset.UTC)
            println("Switch UTC Time", currentTimestamp)
            val before = System.currentTimeMillis

            val jdbcUsername = envConfig.DATABASE_USER
            val jdbcPassword = envConfig.DATABASE_PASSWORD
            val jdbcUrl = envConfig.DATABASE_URL

            val connectionProperties = new Properties()
            connectionProperties.put("user", jdbcUsername)
            connectionProperties.put("password", jdbcPassword)
            connectionProperties.setProperty("driver", "org.postgresql.Driver")
            connectionProperties.setProperty("serverTimezone", "UTC")

            val infraTable = """public."Infrastructure""""
            val orgTable = """public."Organization""""
            val infraDF: DataFrame =
              spark.read.jdbc(jdbcUrl, infraTable, connectionProperties)
            val orgDF: DataFrame =
              spark.read.jdbc(jdbcUrl, orgTable, connectionProperties)
            infraDF.createOrReplaceTempView("infra_table")
            orgDF.createOrReplaceTempView("org_table")
            val infraSnapShot = spark.sql(
              "SELECT mac_address, infra_display_name FROM infra_table infra left join org_table org on (infra.org_id = org.org_id) WHERE infra.is_active = true and infra.status = 'connected' and infra.real_infra = true and infra.enabled = true and infra.infra_category = 2 and org.org_type_id != 4"
            )
            val infraSnapShotName = spark.sql(
              "SELECT mac_address, infra_display_name FROM infra_table WHERE is_active = true"
            )

            var payloadToProcess = batchDF
              .as("batchDF")
              .join(
                infraSnapShot.as("infraSnapShot"),
                batchDF("device_serial") === infraSnapShot("mac_address"),
                "inner"
              )
              .drop(col("infraSnapShot.device_serial"))
              .select(
                col("batchDF.state"),
                col("batchDF.device_serial"),
                col("batchDF.org_id"),
                col("batchDF.venue_id"),
                col("batchDF.infra_id"),
                col("batchDF.infra_category")
              )

            payloadToProcess = payloadToProcess
              .withColumn(
                "flatten_unit",
                from_json(col("state.unit"), UNIT_SCHEMA).as("unit")
              )
              .withColumn(
                "timestamp",
                from_unixtime(col("flatten_unit.localtime"))
              )

            // Process Switch Clients Data
            val result = processSwitchUEs(
              payloadToProcess
                .filter(col("infra_category") === 2)
                .select(
                  col("device_serial"),
                  col("timestamp"),
                  col("org_id"),
                  col("venue_id"),
                  col("infra_id"),
                  col("state.mac-forwarding-table"),
                  col("state.mac-address-list")
                ),
              infraSnapShotName
            )

            val totalTime = System.currentTimeMillis - before
            println(s"Time taken by batch Switch $batchId: " + totalTime)
          }
        } catch {
          case e: Exception =>
            println(s"Error processing batch Switch $batchId: ${e.getMessage}")
            println(s"Stack Trace batch Switch $batchId:")
            e.printStackTrace()
        }
      })
      .start()

    switchDFWriteStream.awaitTermination()

  }
}
