package shasta.telemetry.datapipeline
package sparkJobs.streaming

import configManager.AppConfig
import configManager.Schemas.{CLOUD_HEADER_SCHEMA_CGW, MAC_FORWARDING_TABLE_SCHEMA, MAC_VENDOR_SCHEMA, STATE_PAYLOAD_SCHEMA_CGW, STATE_SCHEMA_CGW, STATE_SCHEMA_FOR_AP, STATE_SCHEMA_FOR_AP_CGW, STATE_SCHEMA_FOR_SWITCH, STATE_SCHEMA_FOR_SWITCH_CGW, UNIT_SCHEMA}
import utilsManager.SparkManager

import org.apache.spark.sql.functions.{array_agg, array_distinct, asc, coalesce, col, explode, from_json, from_unixtime, last, lower, map_filter, regexp_replace, substring, to_date}
import org.apache.spark.sql.streaming.Trigger
import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.storage.StorageLevel.MEMORY_AND_DISK_SER
import shasta.telemetry.datapipeline.sparkJobs.scalaUDF.Transformation.sendToKafka
import shasta.telemetry.datapipeline.sparkJobs.scalaUDF.TransformationSwitch.{createSwitchUEEvent, getActiveSwitchUE, upsertSwitchUEConnected, upsertSwitchUEConnectedtoRealTimeTable}
import shasta.telemetry.datapipeline.utilsManager.CustomUtils.getMSKBrokers
import software.amazon.awssdk.regions.Region

import java.time.{LocalDateTime, ZoneOffset}
import java.util.Properties
import scala.collection.mutable

object UserdeviceSwitch {
  def main(args: Array[String]): Unit = {
    val appConfigObject = new AppConfig()
    val sparkManagerObject = new SparkManager(appConfigObject)
    val sparkClient = sparkManagerObject.getOrCreateSparkSession()
    var kafkaStream: DataFrame = null
    val mappingVendorMacValue: mutable.Map[String, String] = sparkManagerObject.readOUIFile(sparkClient)
    println("Build Version: 3.5-1")

    // Convert the Map to a sequence of tuples
    val mappingVendorMacSeq = mappingVendorMacValue.toSeq.map { case (key, value) => Row(key, value) }

    // Create the DataFrame from the Map
    val mappingVendorMacDF = sparkClient
      .sparkContext
      .broadcast(
        sparkClient.createDataFrame(
          sparkClient.sparkContext.parallelize(mappingVendorMacSeq),
          MAC_VENDOR_SCHEMA
        )
      )

    def processSwitchUEs(data: DataFrame, infraSnapShotName: DataFrame): String = {
      if (data.isEmpty) {
        return ""
      }

      val _activeSwitchesWithData = data.orderBy(asc("timestamp")).groupBy(col("device_serial")).agg(
        last(col("org_id")).alias("org_id"),
        last(col("venue_id")).alias("venue_id"),
        last(col("infra_id")).alias("infra_id"),
        last(col("timestamp")).alias("timestamp"),
        last(coalesce(col("mac-forwarding-table"),col("mac-address-list"))).alias("mac-forwarding-table")
      )
      val activeSwitchesWithMacs = _activeSwitchesWithData.select(col("device_serial"), col("timestamp"))
      activeSwitchesWithMacs.persist(MEMORY_AND_DISK_SER)

      val activeSwitchesWithData = _activeSwitchesWithData.select(
          col("device_serial"),
          col("org_id"),
          col("venue_id"),
          col("infra_id"),
          col("timestamp"),
          explode(map_filter(col("mac-forwarding-table"), (k, v) => !k.equalTo("overflow")).as("mac-forwarding-table"))
            .as(List("port", "value"))
        )
        .select(
          col("device_serial"),
          col("port"),
          col("org_id"),
          col("venue_id"),
          col("infra_id"),
          col("timestamp"),
          explode(from_json(col("value"),MAC_FORWARDING_TABLE_SCHEMA).alias("value")).as(List("vlan", "macs"))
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
        ).withColumn("mac",lower(col("mac")))
        .groupBy("device_serial","mac", "port", "org_id", "venue_id", "infra_id", "timestamp").agg(
          array_agg(col("vlan")).alias("vlan")
        ).groupBy("device_serial","mac")
        .agg(last(col("port")).alias("port"),
          last(col("org_id")).alias("org_id"),
          last(col("venue_id")).alias("venue_id"),
          last(col("infra_id")).alias("infra_id"),
          last(col("timestamp")).alias("timestamp"),
          last(array_distinct(col("vlan"))).alias("vlan"),
        )
        //                      .withColumn("vendor", lit(null))
        .withColumn("mac_without_colon", regexp_replace(col("mac"), ":", ""))
        .join(
          mappingVendorMacDF.value,
          substring(col("mac_without_colon"), 1, 6) === mappingVendorMacDF.value("mac_prefix"),
          "left"
        ).drop("mac_prefix")
        .join(infraSnapShotName,
          col("mac_without_colon") === infraSnapShotName("mac_address"),
          "left"
        ).select(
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
        ) .withColumn("vendor", coalesce(col("infra_display_name"), col("vendor")))
        .drop("infra_display_name")
      activeSwitchesWithData.persist(MEMORY_AND_DISK_SER)
      activeSwitchesWithData.show(false)

      val disconnectedList = createSwitchUEEvent(activeSwitchesWithData,activeSwitchesWithMacs)

      if(!disconnectedList.isEmpty){
        val result = s"""{"type":"client.leave.pipeline","isSwitchPayload":true,"payload":[$disconnectedList]}"""
        //println(result)
        sendToKafka(result, "cloud_ue_event_queue")
      }


      if(!activeSwitchesWithData.isEmpty){
        upsertSwitchUEConnected(activeSwitchesWithData)
        upsertSwitchUEConnectedtoRealTimeTable(activeSwitchesWithMacs)
        val connectedList = getActiveSwitchUE(activeSwitchesWithData.select(col("mac")).distinct(),activeSwitchesWithData)
        if(!connectedList.isEmpty) {
          val result = s"""{"type":"client.join.pipeline","isSwitchPayload":true,"payload":[$connectedList]}"""
          //println(result)
          sendToKafka(result, "cloud_ue_event_queue")
        }
      }
      activeSwitchesWithMacs.unpersist(blocking = true)
      activeSwitchesWithData.unpersist(blocking = true)
      ""
    }
    // Spark stream initiated for kafka connection topic

    val kafkaBrokerList: String = if (appConfigObject.KAFKA_TYPE == "msk") {
      getMSKBrokers(appConfigObject.MSK_CLUSTER_ARN, Region.of( appConfigObject.REGION))
    } else if (appConfigObject.KAFKA_TYPE == "kafka") {
      appConfigObject.KAFKA_URL
    } else {
      println("Error in configure kafka type")
      sys.exit(1)
    }

    val securityProtocol: String = if (appConfigObject.KAFKA_TYPE == "msk") {
      "SSL"
    } else {
      "PLAINTEXT"
    }
    println(" kafka type is ", appConfigObject.KAFKA_TYPE)
    println(" kafka url is ", kafkaBrokerList)
    println("protocol is ", securityProtocol)


    if (appConfigObject.CGW_MODE!= "true")
    {
      println("----------------------------------- non cgw")
      kafkaStream = sparkClient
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
          "subscribe", appConfigObject.STATE_TOPIC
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
          "groupIdPrefix", "userdevice_switch"
        )
        .option(
          "maxOffsetsPerTrigger", 100000
        )
        .load()
        .select(
          from_json(col("value").cast("string"), STATE_SCHEMA_FOR_SWITCH).alias("state_data")
        )
        .select(
          col("state_data.payload.cloud-header.shasta-org").alias("org_id"),
          col("state_data.payload.cloud-header.shasta-venue").alias("venue_id"),
          col("state_data.payload.cloud-header.shasta-infra").alias("infra_id"),
          col("state_data.payload.cloud-header.shasta-infra-category").alias("infra_category"),
          col("state_data.payload.state").alias("state"),
          lower(col("state_data.payload.serial")).alias("device_serial")
        )
    }
    else {
      println("----------------------------------- cgw")
      kafkaStream = sparkClient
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
          "subscribe", appConfigObject.STATE_TOPIC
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
          "groupIdPrefix", "userdevice_switch"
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
          from_json(col("state_payload_data.params").cast("string"), STATE_SCHEMA_FOR_SWITCH_CGW).alias("state_payload_params_data")
        )
        .select(
          col("cloud_header.shasta-org").alias("org_id"),
          col("cloud_header.shasta-venue").alias("venue_id"),
          col("cloud_header.shasta-infra").alias("infra_id"),
          col("cloud_header.shasta-infra-category").alias("infra_category"),
          col("state_payload_params_data.state").alias("state"),
          lower(regexp_replace(col("state_payload_params_data.serial"), ":","")).alias("device_serial")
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

    val switchDFWriteStream  = stateDFSwitch.writeStream
      .trigger(Trigger.ProcessingTime("1 minute"))
      .foreachBatch((batchDF: DataFrame, batchId: Long) => {
        try {
          if(batchDF.isEmpty) {
            println(s"Skipped Empty Batch Switch, Batch No.: $batchId")
          }
          else {
            println(s"Found batch data for Switch, Batch No.: $batchId")
            val currentTimestamp = LocalDateTime.now(ZoneOffset.UTC)
            println("Switch UTC Time", currentTimestamp)
            val before = System.currentTimeMillis

            val jdbcUsername = appConfigObject.DATABASE_USER
            val jdbcPassword = appConfigObject.DATABASE_PASSWORD
            val jdbcUrl = appConfigObject.DATABASE_URL

            val connectionProperties = new Properties()
            connectionProperties.put("user", jdbcUsername)
            connectionProperties.put("password", jdbcPassword)
            connectionProperties.setProperty("driver", "org.postgresql.Driver")
            connectionProperties.setProperty("serverTimezone", "UTC")

            val infraTable = """public."Infrastructure""""
            val orgTable = """public."Organization""""
            val infraDF: DataFrame = sparkClient.read.jdbc(jdbcUrl, infraTable, connectionProperties)
            val orgDF: DataFrame = sparkClient.read.jdbc(jdbcUrl, orgTable, connectionProperties)
            infraDF.createOrReplaceTempView("infra_table")
            orgDF.createOrReplaceTempView("org_table")
            val infraSnapShot = sparkClient.sql("SELECT mac_address, infra_display_name FROM infra_table infra left join org_table org on (infra.org_id = org.org_id) WHERE infra.is_active = true and infra.status = 'connected' and infra.real_infra = true and infra.enabled = true and infra.infra_category = 2 and org.org_type_id != 4")
            val infraSnapShotName = sparkClient.sql("SELECT mac_address, infra_display_name FROM infra_table WHERE is_active = true")

            var payloadToProcess = batchDF.as("batchDF")
              .join(infraSnapShot.as("infraSnapShot"), batchDF("device_serial") === infraSnapShot("mac_address"), "inner")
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
              payloadToProcess.filter(col("infra_category") === 2)
                .select(col("device_serial"),col("timestamp"),
                  col("org_id"),
                  col("venue_id"),
                  col("infra_id"),
                  col("state.mac-forwarding-table"),
                  col("state.mac-address-list")
                ),
              infraSnapShotName
            )

            val totalTime=System.currentTimeMillis-before
            println(s"Time taken by batch Switch $batchId: "+totalTime)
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
