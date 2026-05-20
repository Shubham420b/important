package shasta.telemetry.datapipeline
package sparkJobs.streaming

import configManager.AppConfig
import configManager.Schemas._
import sparkJobs.scalaUDF.TransformationSwitch.{createSwitchUEEvent, getActiveSwitchUE, upsertSwitchUEConnected, upsertSwitchUEConnectedtoRealTimeTable}
import utilsManager.CustomUtils.getMSKBrokers
import utilsManager.SparkManager

import com.amazonaws.util.NumberUtils.tryParseInt
import org.apache.kafka.clients.CommonClientConfigs
import org.apache.kafka.clients.producer.{KafkaProducer, ProducerConfig, ProducerRecord}
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.Trigger
import org.apache.spark.sql.types._
import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.storage.StorageLevel.MEMORY_AND_DISK_SER
import org.json4s.DefaultFormats
import org.json4s.jackson.{JsonMethods, Serialization}
import software.amazon.awssdk.regions.Region
import org.apache.hadoop.fs.{FileSystem, Path}

import java.net.{InetAddress, URI}
import java.nio.ByteBuffer
import java.sql.{Connection, DriverManager, Statement}
import java.time.format.DateTimeFormatter
import java.time.{Instant, LocalDateTime, ZoneOffset}
import java.util.Properties
import scala.collection.mutable
import scala.io.Source

object Topology {
  def main(args: Array[String]): Unit = {

    val appConfigObject = new AppConfig()
    val sparkManagerObject = new SparkManager(appConfigObject)
    val sparkClient = sparkManagerObject.getOrCreateSparkSession()
    println("Build Version: 3.5-2")

    val mappingVendorMacValue: mutable.Map[String, String] = sparkManagerObject.readOUIFile(sparkClient)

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

    // Mutable maps to store attribute mappings
    val attributes = mutable.Map[String, (String, String)]()
    val valueMappings = mutable.Map[String, mutable.Map[Int, String]]()
    val vendors = mutable.Map[String, mutable.Map[String, (String, String)]]()
    val vendorIds = mutable.Map[Int, String]()

    // Function to parse an attribute
    def parseAttribute(attrId: Int, hexValue: String): (String, String, Option[String]) = {
      try {
        hexToBytes(hexValue) match {
          case Some(rawValue) =>
            try {
              var vendorName: Option[String] = None
              var attrName = s"Unknown ($attrId)"
              var dataType = ""

              if (attrId == 26 && rawValue.length >= 6) {
                val vendorId = ByteBuffer.wrap(rawValue.take(4)).getInt
                vendorName = vendorIds.get(vendorId)
                val subAttrId = rawValue(4).toInt
                val subAttrValue = rawValue.drop(6)

                vendorName.flatMap(vendors.get).flatMap(_.get(subAttrId.toString)) match {
                  case Some((name, dtype)) =>
                    attrName = name
                    dataType = dtype
                    return (attrName, parseValue(dataType, subAttrValue, attrName), vendorName)
                  case None =>
                    return (s"Unknown-Vendor-Attr-$subAttrId", subAttrValue.map("%02x".format(_)).mkString, vendorName)
                }
              }

              attributes.get(attrId.toString) match {
                case Some((name, dtype)) =>
                  attrName = name
                  dataType = dtype
                case None =>
              }

              (attrName, parseValue(dataType, rawValue, attrName), vendorName)
            } catch {
              case e: Exception =>
                println(s"Error in parseAttribute with attrId=$attrId: ${e.getMessage}")
                ("ParseError", s"Could not decode attribute: $hexValue", None)
            }

          case None =>
            ("InvalidHex", s"Invalid hex value: $hexValue", None)
        }
      }
      catch {
        case e: Exception =>
          println(s"Function parseAttribute")
          e.printStackTrace()
          ("ParseError", "Error parsing value", None)
      }
    }

    // Helper function to convert hex string to byte array
    def hexToBytes(hex: String): Option[Array[Byte]] = {
      try {
        val cleanHex = hex.replaceAll("[^0-9a-fA-F]", "")
        if (cleanHex.length % 2 != 0) {
          println(s"Invalid hex string length: $hex")
          None
        } else {
          try {
            Some(cleanHex.grouped(2).map(Integer.parseInt(_, 16).toByte).toArray)
          } catch {
            case e: NumberFormatException =>
              println(s"Invalid hex characters in string: $hex")
              None
          }
        }
      } catch {
        case e: Exception =>
          println("Function hexToBytes failed")
          e.printStackTrace()
          None
      }
    }

    // Function to parse values based on attribute data type
    def parseValue(dataType: String, rawValue: Array[Byte], attrName: String): String = {
      try {
        dataType match {
          case "integer" =>
            val intValue = ByteBuffer.wrap(rawValue).getInt
            valueMappings.get(attrName).flatMap(_.get(intValue)).getOrElse(intValue.toString)

          case "ipaddr" if rawValue.length == 4 =>
            InetAddress.getByAddress(rawValue).getHostAddress

          case "date" if rawValue.length == 4 =>
            val timestamp = ByteBuffer.wrap(rawValue).getInt
            DateTimeFormatter.ISO_INSTANT.format(Instant.ofEpochSecond(timestamp))

          case "string" =>
            val decoded = new String(rawValue, "ISO-8859-1") // Preserve all bytes
            if (decoded.exists(_.isControl)) {
              rawValue.map("%02x".format(_)).mkString // If control chars exist, return hex
            } else {
              decoded
            }

          case "octets" =>
            rawValue.map("%02x".format(_)).mkString

          case _ =>
            rawValue.map("%02x".format(_)).mkString
        }
      } catch {
        case _: Exception => rawValue.map("%02x".format(_)).mkString
      }
    }

    // UDF to get human-readable string from an array of attribute objects
    val getAttributeNameUDF = udf((attributes: Seq[Row]) => {
      implicit val formats: DefaultFormats.type = DefaultFormats
      val jsonArray = attributes.map { attr =>
        val attrId = attr.getAs[Int]("attr")
        val hexValue = attr.getAs[String]("val")
        val (attrName, humanValue, vendor) = parseAttribute(attrId, hexValue)
        val str = s"$attrName: $humanValue (Vendor: ${vendor.getOrElse("None")})"
        Map(
          "attr" -> attrId,
          "attr_name" -> attrName,
          "attr_decoded_value" -> humanValue,
          "vendor" -> vendor,
          "value" -> hexValue
        )
      }
      Serialization.write(jsonArray) // Convert list of maps to JSON string
    })

    // Register the UDF in Spark SQL
    sparkClient.udf.register("getAttributeName", getAttributeNameUDF)

    val extractTunnelGroupIdUDF = udf((jsonStr: String) => {
      if (jsonStr == null) {
        null
      } else {
        try {
          implicit val formats: DefaultFormats.type = DefaultFormats
          val attributes = JsonMethods.parse(jsonStr).extract[List[Map[String, Any]]]
          attributes.collectFirst {
            case attr if attr.get("attr_name").exists(_.toString.equalsIgnoreCase("Tunnel-Private-Group-Id")) =>
              attr.get("attr_decoded_value").map(_.toString).orNull
          }.orNull
        } catch {
          case _: Exception => null
        }
      }
    })

    def loadDictionariesFromS3(folderPath: String): Unit = {
      try {
        val hadoopConf = sparkClient.sparkContext.hadoopConfiguration

        hadoopConf.set("fs.s3a.endpoint", appConfigObject.S3_ENDPOINT)

        val fs = FileSystem.get(new URI(folderPath), hadoopConf)

        // List all files in the S3 prefix
        val fileStatuses = fs.listStatus(new Path(folderPath))
        val filePaths = fileStatuses.filter(_.isFile).map(_.getPath.toString)

        filePaths.foreach(loadDictionaryFromS3)
      } catch {
        case e: Exception =>
          println(s"Error in loadDictionariesFromS3")
          e.printStackTrace()
      }
    }

    def loadDictionaryFromS3(filePath: String): Unit = {
      try {
        val hadoopConf = sparkClient.sparkContext.hadoopConfiguration
        hadoopConf.set("fs.s3a.endpoint", appConfigObject.S3_ENDPOINT)

        val fs = FileSystem.get(new URI(filePath), hadoopConf)

        val stream = fs.open(new Path(filePath))
        val source = Source.fromInputStream(stream)

        var currentVendor: Option[String] = None

        for (line <- source.getLines()) {
          val parts = line.trim.split("\\s+")
          if (parts.nonEmpty && !parts(0).startsWith("#")) {
            parts(0) match {
              case "BEGIN-VENDOR" if parts.length > 1 =>
                currentVendor = Some(parts(1))
                vendors.getOrElseUpdate(parts(1), mutable.Map())

              case "END-VENDOR" if parts.length > 1 && currentVendor.contains(parts(1)) =>
                currentVendor = None

              case "VENDOR" if parts.length >= 3 =>
                val vendorId = tryParseInt(parts(2))
                if (vendorId != -1) vendorIds(vendorId) = parts(1)

              case "ATTRIBUTE" if parts.length >= 4 =>
                val (attrName, attrId, dataType) = (parts(1), parts(2), parts(3))
                currentVendor match {
                  case Some(vendor) => vendors(vendor)(attrId) = (attrName, dataType)
                  case None         => attributes(attrId) = (attrName, dataType)
                }

              case "VALUE" if parts.length >= 4 =>
                val (attrName, humanReadable, value) = (parts(1), parts(2), tryParseInt(parts(3)))
                if (value != -1) valueMappings.getOrElseUpdate(attrName, mutable.Map())(value) = humanReadable

              case _ => // Ignore unknown lines
            }
          }
        }
        source.close()
      } catch {
        case e: Exception =>
          println(s"Error in loadDictionaryFromS3")
          e.printStackTrace()
      }
    }

    // Usage
    val s3PrefixPath = appConfigObject.RADIUS_FILES_PATH
    loadDictionariesFromS3(s3PrefixPath)

    println("attributes", attributes)
    println("valueMappings", valueMappings)
    println("vendors", vendors)
    println("vendorIds", vendorIds)

    import sparkClient.implicits._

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


    def sendToKafka(record: String, topic: String): Unit = {
      try{
        val props = new Properties()
        if (appConfigObject.KAFKA_TYPE == "msk") props.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, "SSL")
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaBrokerList)
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringSerializer")
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringSerializer")
        val producer = new KafkaProducer[String, String](props)
        val message = new ProducerRecord[String, String](topic, null, record)
        producer.send(message)
        producer.close()
      }catch {
        case e: Exception =>
          println("Function: sendToKafka")
          e.printStackTrace()
      }
    }

    def processSwitchUEs(data: DataFrame): String = {
      if (data.isEmpty) {
        return ""
      }


      val activeSwitchesWithMacs = data.select(col("device_serial"), col("timestamp"))
      activeSwitchesWithMacs.persist(MEMORY_AND_DISK_SER)

      val activeSwitchesWithData = data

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

    val parentNodeSchema = new StructType()
      .add("node_mac", StringType)
      .add("type", StringType)
      .add("port", StringType)
      .add("band", StringType)
      .add("rssi", IntegerType)
      .add("channel", IntegerType)
      .add("channel_width", IntegerType)
      .add("ssid", StringType)
      .add("rx_rate", new StructType()
        .add("bitrate", IntegerType)
      )
      .add("tx_rate", new StructType()
        .add("bitrate", IntegerType)
      )
      .add("vlan_id", IntegerType)
      .add("ipv4_addresses", ArrayType(StringType))
      .add("ipv6_addresses", ArrayType(StringType))
      .add("cloud-header", new StructType()
        .add("shasta-infra", IntegerType)
        .add("shasta-infra-category", IntegerType)
        .add("shasta-venue", IntegerType)
        .add("shasta-network-id", IntegerType)
      )

    val nodeSchema = new StructType()
      .add("type", StringType)
      .add("connected", LongType)
      .add("parent_nodes", ArrayType(parentNodeSchema))
      .add("child_nodes", ArrayType(parentNodeSchema))
      .add("aaa-stats", new StructType()
        .add("aaa_no_response", IntegerType)
        .add("aaa_port", IntegerType)
        .add("aaa_rejected", IntegerType)
        .add("aaa_rtt_avg", IntegerType)
        .add("aaa_rtt_count", IntegerType)
        .add("aaa_rtt_total", IntegerType)
        .add("aaa_server", StringType)
        .add("aaa_username", StringType)
        .add("aaa_replymsg", StringType)
        .add("aaa_radius_attributes", ArrayType(
          StructType(Seq(
            StructField("attr", IntegerType),
            StructField("desc", StringType),
            StructField("val", StringType)
          ))
        ))
      )

    val topoMapRootSchema = new StructType()
      .add("type", StringType)
      .add("infra_group_id", IntegerType)
      .add("sequence_number", LongType)
      .add("reporter_shard_id", IntegerType)
      .add("timestamp", LongType)
      .add("nodes", MapType(StringType, nodeSchema))
      .add("cloud-header", new StructType()
        .add("shasta-org", IntegerType)
        .add("shasta-site-venue", IntegerType)
      )

    val rootSchema = new StructType()
      .add("infrastructure_group_topomap_graph", topoMapRootSchema)
      .add("cloud-header", StringType)
      .add("type", StringType)

    val client1MinReadStreamAP = sparkClient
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
        "groupIdPrefix", "userdevice_ap"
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
        from_json(col("state_payload_data.params").cast("string"), STATE_SCHEMA_FOR_AP_CGW).alias("state_payload_params_data")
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
      .filter(col("infra_category") === 1)


    val accessPointDFWriteStream  = client1MinReadStreamAP.writeStream
      .trigger(Trigger.ProcessingTime("1 minute"))
      .foreachBatch((batchDF: DataFrame, batchId: Long) => {
        try {
          if(batchDF.isEmpty) {
            println(s"CGW | 1Min | Skipped Empty Batch AP, Batch No.: $batchId")
          }
          else {
            println(s"1Min | Found batch data for AP, Batch No.: $batchId")
            val currentTimestamp = LocalDateTime.now(ZoneOffset.UTC)
            println("1Min | AP UTC Time", currentTimestamp)
            val before = System.currentTimeMillis

            val jdbcUsername = appConfigObject.DATABASE_USER
            val jdbcPassword = appConfigObject.DATABASE_PASSWORD
            val jdbcUrl = appConfigObject.DATABASE_URL

            val connectionProperties = new Properties()
            connectionProperties.put("user", jdbcUsername)
            connectionProperties.put("password", jdbcPassword)
            connectionProperties.setProperty("driver", "org.postgresql.Driver")
            connectionProperties.setProperty("serverTimezone", "UTC")

            val infraWindowSpec = Window.partitionBy("device_serial").orderBy(col("timestamp").desc)

            var payloadToProcess = batchDF.as("payload")
              .select(
                col("payload.state"),
                col("payload.device_serial"),
                col("payload.org_id"),
                col("payload.venue_id"),
                col("payload.infra_id"),
                col("payload.infra_category"),
              )
              .withColumn("timestamp", from_unixtime(col("payload.state.unit.localtime").cast(LongType)).cast(TimestampType)) // Extract timestamp from state.unit
              .withWatermark("timestamp", "3 minutes")
              .dropDuplicates(Seq("timestamp", "device_serial", "org_id"))
              .filter(col("org_id").isNotNull)
              .withColumn("row_num", row_number().over(infraWindowSpec)) // Assign row numbers based on timestamp
              .filter(col("row_num") === 1) // Keep only the latest record per device_serial
              .drop("row_num") // Remove row_num column

            payloadToProcess.persist(MEMORY_AND_DISK_SER)

            var radiosDF = payloadToProcess
              .select(
                col("device_serial"),
                explode(col("state.radios")).alias("radio_details")
              )
              .select(
                col("device_serial"),
                col("radio_details.band").getItem(0).alias("band"),
                col("radio_details.channel"),
                col("radio_details.channel_width")
              )

            val interfacesDF = payloadToProcess
              .select(
                col("device_serial"),
                col("org_id"),
                col("venue_id"),
                col("infra_id"),
                col("timestamp"),
                col("state")
              )
              .withColumn("interfaces", explode(col("state.interfaces")))

            val clientsDF = interfacesDF
              .select(
                col("device_serial"),
                col("org_id"),
                col("venue_id"),
                col("infra_id"),
                col("timestamp"),
                col("interfaces")
              )
              .withColumn("interface_name", col("interfaces.name"))
              .withColumn("static_vlan", col("interfaces.vlan_id"))
              .withColumn("clients", explode(col("interfaces.clients")))
              .withColumn("ports", col("clients.ports")) // Ports is an array of strings
              .withColumn("port", expr("clients.ports[0]")) // First element of `ports`
              .withColumn("client_mac", col("clients.mac")) // MAC from clients section
              .withColumn("client_dynamic_vlan", col("clients.vlan_id")) // MAC from clients section
              .withColumn("client_ipv4", expr("element_at(filter(clients.ipv4_addresses, x -> NOT x RLIKE '^169\\.254\\..*'), 1)")) // First IPv4 from clients
              .withColumn("ipv6_addresses", element_at(col("clients.ipv6_addresses"), lit(1)))
              .filter(!array_contains(col("ports"), "WAN"))

            clientsDF.persist(MEMORY_AND_DISK_SER)
            interfacesDF.persist(MEMORY_AND_DISK_SER)

            val associationsDF = interfacesDF
              .select(
                col("device_serial"),
                col("org_id"),
                col("venue_id"),
                col("infra_id"),
                col("timestamp"),
                col("interfaces")
              )
              .withColumn("interface_name", col("interfaces.name"))
              .withColumn("ssids", explode_outer(col("interfaces.ssids"))) // Keep rows even if ssids are missing
              .withColumn("associations", explode_outer(col("ssids.associations"))) // Keep rows even if associations are missing
              .withColumn("association_mac", col("associations.station")) // MAC from associations
              .withColumn("network_id", col("ssids.cloud-id"))
              .withColumn("ssid", col("ssids.ssid"))
              .withColumn("band", col("ssids.band")) // Band from associations
              .withColumn("connected_time", col("associations.connected"))
              .withColumn("rssi", col("associations.rssi"))
              .withColumn("assoc_ipv4", when(length(col("associations.ipaddr_v4")) > 0, col("associations.ipaddr_v4")).otherwise(lit(null))) // IPv4 from associations
              .withColumn("rx_phy_rate", col("associations.rx_rate.bitrate"))
              .withColumn("tx_phy_rate", col("associations.tx_rate.bitrate"))
              .withColumn("assoc_dynamic_vlan", col("associations.dynamic_vlan"))
              .withColumn("delta_tx_bytes", col("associations.delta_counters.tx_bytes"))
              .withColumn("delta_rx_bytes", col("associations.delta_counters.rx_bytes"))
              .select(
                col("timestamp"),
                col("interface_name"),
                col("association_mac"),
                col("device_serial"),
                col("org_id"),
                col("venue_id"),
                col("infra_id"),
                col("network_id"),
                col("band"),
                col("rssi"),
                col("rx_phy_rate"),
                col("tx_phy_rate"),
                col("assoc_ipv4"),
                col("assoc_dynamic_vlan"),
              )
              .withColumn("event_type", lit("client.join.pipeline"))
              .withColumn("client_type", lit("wireless"))
              .filter(col("association_mac").isNotNull)


            val joinedDF = clientsDF.as("clientsDF")
              .join(
                associationsDF.as("associationsDF"),
                clientsDF("client_mac") === associationsDF("association_mac") && clientsDF("device_serial") === associationsDF("device_serial") && clientsDF("interface_name") === associationsDF("interface_name"),
                "fullouter"
              )
              .select(
                coalesce(col("clientsDF.timestamp"),  col("associationsDF.timestamp")).alias("timestamp"),
                coalesce(col("clientsDF.org_id"),  col("associationsDF.org_id")).alias("org_id"),
                coalesce(col("clientsDF.venue_id"),  col("associationsDF.venue_id")).alias("venue_id"),
                coalesce(col("clientsDF.infra_id"),  col("associationsDF.infra_id")).alias("infra_id"),
                coalesce(col("clientsDF.device_serial"),  col("associationsDF.device_serial")).alias("device_serial"),
                coalesce(col("associationsDF.assoc_dynamic_vlan"), col("clientsDF.client_dynamic_vlan")).alias("dynamic_vlan"),
                col("band"),
                col("port"),
                col("static_vlan"),
                col("rx_phy_rate"),
                col("tx_phy_rate"),
                col("rssi"),
                col("associationsDF.association_mac"),
                col("clientsDF.client_mac"),
                coalesce(col("associationsDF.assoc_ipv4"), col("clientsDF.client_ipv4")).alias("ipv4_addresses"),
                col("ipv6_addresses")
              )
              .withColumn("vlan_id", coalesce(col("dynamic_vlan"),  col("static_vlan")))
              .filter((col("clientsDF.client_mac").isNull && col("associationsDF.association_mac").isNotNull)
                || (col("port").contains("unknown") && col("associationsDF.association_mac").isNotNull)
                || (col("port").contains("LAN") && col("associationsDF.association_mac").isNull)
                || (col("port").contains("wlan") && col("associationsDF.association_mac").isNotNull)
                || (col("port").contains("LAN") && col("associationsDF.association_mac").isNotNull && col("clientsDF.client_mac").isNotNull))
              .withColumn("client_type",
                when(col("associationsDF.association_mac").isNotNull, lit("wireless"))
                  .otherwise(when(col("port").contains("LAN"), lit("wired"))))
              .withColumn("mac", coalesce(col("clientsDF.client_mac"), col("associationsDF.association_mac")))
              .withColumn("userdevice_status", lit("connected"))
              .withColumn("event_type",lit("client.join.pipeline"))
              .drop(col("interface_name"))
              .drop(col("client_mac"))
              .drop(col("association_mac"))

            val windowSpec = Window.partitionBy("mac").orderBy(col("timestamp").desc)

            val onlineDF = joinedDF
              .join(
                broadcast(radiosDF),
                joinedDF("device_serial") === radiosDF("device_serial") && joinedDF("band") === radiosDF("band"),
                "left_outer"
              )
              .select(
                joinedDF("*"),
                col("channel"),
                col("channel_width")
              )
              .withColumn("row_num", row_number().over(windowSpec))
              .filter(col("row_num") === 1)
              .drop("row_num")

//            var onlineDF = finalJoinedDF.coalesce(1)
            onlineDF.persist(MEMORY_AND_DISK_SER)

            onlineDF.show()

            var table = "device_realtime_clients_new"
            var helperTable = "drcn_helper"

            val historicalStateBeforeTS = System.currentTimeMillis
            onlineDF
              .write
              .mode("append")
              .jdbc(jdbcUrl, "client_stats_history", connectionProperties)
            val historicalStateAfterTS = System.currentTimeMillis
            println("1Min | Client Historical State Append Time: ", historicalStateAfterTS-historicalStateBeforeTS)

            val helperTableBeforeTS = System.currentTimeMillis
            onlineDF
              .write.mode("overwrite")
              .jdbc(jdbcUrl, helperTable, connectionProperties)
            val helperTableAfterTS = System.currentTimeMillis
            println("1Min | Helper Table Overwrite Time: ", helperTableAfterTS-helperTableBeforeTS)

            val connection: Connection = DriverManager.getConnection(jdbcUrl, jdbcUsername, jdbcPassword)
            val statement: Statement = connection.createStatement()

            var onlineQuery =
              s"""
                 |with connected_ue as (
                 | select * from $helperTable
                 |)
                 |update $table
                 |set
                 |timestamp = case when c.timestamp > $table.last_status_at then c.timestamp else $table.timestamp end,
                 |ip_address_ts = case when ($table.ipv4_addresses is null or $table.ipv4_addresses = '{}' or c.ipv4_addresses is distinct from $table.ipv4_addresses[1]) and c.timestamp > $table.last_status_at and c.ipv4_addresses IS NOT NULL then c.timestamp else $table.ip_address_ts end,
                 |org_id = case when c.timestamp > $table.last_status_at then c.org_id else $table.org_id end,
                 |event_type = case when c.timestamp > $table.last_status_at then c.event_type else $table.event_type end,
                 |band = case when c.timestamp > $table.last_status_at then case when c.client_type = 'wired' then null else c.band end else $table.band end,
                 |channel = case when c.timestamp > $table.last_status_at then case when c.client_type = 'wired' then null else c.channel end else $table.channel end,
                 |rssi = case when c.timestamp > $table.last_status_at then case when c.client_type = 'wired' then null else c.rssi end else $table.rssi end,
                 |rx_phy_rate = case when c.timestamp > $table.last_status_at then case when c.client_type = 'wired' then null else c.rx_phy_rate end else $table.rx_phy_rate end,
                 |tx_phy_rate = case when c.timestamp > $table.last_status_at then case when c.client_type = 'wired' then null else c.tx_phy_rate end else $table.tx_phy_rate end,
                 |ipv4_addresses = case when ($table.ipv4_addresses is null or $table.ipv4_addresses = '{}' or c.ipv4_addresses is distinct from $table.ipv4_addresses[1]) and c.timestamp > $table.last_status_at and c.ipv4_addresses IS NOT NULL then array[c.ipv4_addresses] else $table.ipv4_addresses end,
                 |ipv6_addresses = case when ($table.ipv6_addresses is null or $table.ipv6_addresses = '{}' or c.ipv6_addresses is distinct from $table.ipv6_addresses[1]) and c.timestamp > $table.last_status_at and c.ipv6_addresses IS NOT NULL then array[c.ipv6_addresses] else $table.ipv6_addresses end,
                 |vlan_id = case when c.timestamp > $table.last_status_at then c.vlan_id else $table.vlan_id end
                 |FROM connected_ue c
                 |WHERE $table.mac = c.mac
                 |  AND $table.org_id = c.org_id;
                 |""".stripMargin

            val onlineQueryBeforeTS = System.currentTimeMillis
            statement.executeUpdate(onlineQuery)
            val onlineQueryAfterTS = System.currentTimeMillis
            println("1Min | Online Query Update Execution Time: ", onlineQueryAfterTS-onlineQueryBeforeTS)

            println("1Min | In-heap memory usage after caching:", sparkClient.sparkContext.getExecutorMemoryStatus)

            payloadToProcess.unpersist(blocking = true)
            clientsDF.unpersist(blocking = true)
            interfacesDF.unpersist(blocking = true)
            onlineDF.unpersist(blocking = true)

            println("1Min | In-heap memory usage after uncaching:", sparkClient.sparkContext.getExecutorMemoryStatus)

            val totalTime=System.currentTimeMillis-before
            println(s"1Min | Time taken by batch AP $batchId: "+totalTime)
          }
        } catch {
          case e: Exception =>
            println(s"1Min | Error processing batch AP $batchId: ${e.getMessage}")
            println(s"1Min | Stack Trace batch AP $batchId:")
            e.printStackTrace()
        }
      })
      .start()



    // ---------------------------
    // Read Topology Kafka messages
    // ---------------------------
    val topologyReadStream = sparkClient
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
        "subscribe", appConfigObject.CNC_RES_TOPIC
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
        "groupIdPrefix", "userdevice_ap"
      )
      .option(
        "maxOffsetsPerTrigger", 100000
      )
      .load()


    val rawDf = topologyReadStream
      .selectExpr("CAST(value AS STRING) as json_str")
      .select(from_json($"json_str", rootSchema).as("data"))

    val nodesDf = rawDf
      .filter($"data.type" === "infrastructure_group_topomap_generate_response")
      .withColumn("cloud_header_parsed", from_json($"data.cloud-header", new StructType()
        .add("shasta-org", IntegerType)
        .add("shasta-site-venue", IntegerType)
      ))
      .selectExpr(
        "inline(map_entries(data.`infrastructure_group_topomap_graph`.nodes)) as (mac, node)",
        "data.`infrastructure_group_topomap_graph`.`timestamp`",
        "cloud_header_parsed.`shasta-org` as org_id",
        "cloud_header_parsed.`shasta-site-venue` as venue_id"
      )
    
//      .filter($"data.type" === "infrastructure_group_topomap_generate_response")

    val topologyStream = nodesDf.writeStream
      .outputMode("append")
      .foreachBatch { (batchDF: DataFrame, batchId: Long) =>
        try {
          if (!batchDF.isEmpty) {
            println(s"Topomap | Found on demand topomap generated payload | Batch Id: $batchId")

            val before = System.currentTimeMillis
            batchDF.persist(MEMORY_AND_DISK_SER)

            val jdbcUsername = appConfigObject.DATABASE_USER
            val jdbcPassword = appConfigObject.DATABASE_PASSWORD
            val jdbcUrl = appConfigObject.DATABASE_URL

            val connectionProperties = new Properties()
            connectionProperties.put("user", jdbcUsername)
            connectionProperties.put("password", jdbcPassword)
            connectionProperties.setProperty("driver", "org.postgresql.Driver")
            connectionProperties.setProperty("serverTimezone", "UTC")

            val infraSnapShotQuery =
              s"""
                 |(SELECT mac_address, infra_display_name
                 |FROM "Infrastructure" infra left join "Organization" org on (infra.org_id = org.org_id)
                 |WHERE infra.is_active = true and infra.status = 'connected'
                 |and infra.real_infra = true and infra.enabled = true
                 |and org.org_type_id != 4) AS my_alias""".stripMargin

            var infraSnapShot = sparkClient.read
              .format("jdbc")
              .option("url", jdbcUrl)
              .option("dbtable", infraSnapShotQuery)
              .option("user", jdbcUsername)
              .option("password", jdbcPassword)
              .option("driver", "org.postgresql.Driver")
              .load()


            // Within foreachBatch, this is now a batch DataFrame
            val flattened = batchDF
              .withColumn("parent", explode_outer($"node.parent_nodes"))
              .select(
                ($"timestamp" / 1000000).cast("timestamp").as("timestamp"),
                $"org_id",
                $"parent.cloud-header.shasta-venue".as("venue_id"),
                $"parent.cloud-header.shasta-infra".as("infra_id"),
                $"parent.cloud-header.shasta-network-id".as("network_id"),
                lower(regexp_replace($"mac", "-", ":")).as("mac"),
                $"node.type".as("type"),
                $"parent.type".as("medium"),
                $"parent.band",
                $"parent.channel",
                $"parent.channel_width",
                $"parent.ssid",
                $"parent.rssi",
                expr("element_at(parent.ipv4_addresses, 1)").as("ipv4_addresses"),
                expr("element_at(parent.ipv6_addresses, 1)").as("ipv6_addresses"),
                lower(regexp_replace($"parent.node_mac", "-", "")).as("device_serial"),
                $"parent.rx_rate.bitrate".as("rx_phy_rate"),
                $"parent.tx_rate.bitrate".as("tx_phy_rate"),
                $"parent.port",
                $"parent.vlan_id",
                $"node.connected".as("connected_time"),
                $"node.aaa-stats.aaa_server",
                $"node.aaa-stats.aaa_username",
                $"node.aaa-stats.aaa_replymsg",
                $"node.aaa-stats.aaa_port",
                $"node.aaa-stats.aaa_rtt_total".as("aaa_rtt"),
                $"node.aaa-stats.aaa_radius_attributes",
              )


            val onlineDeviceSerialsString = flattened
              .filter(col("type") === "AP" || col("type") === "Switch")
              .select(
                lower(regexp_replace($"mac", ":", "")).as("mac"),
              )
              .distinct()
              .filter(col("mac").isNotNull) // <-- filter out nulls
              .as[String]
              .map(_.replace("'", "''"))
              .map("'" + _ + "'")
              .collect()
              .mkString(",")

            println("Topomap | onlineDeviceSerialsString", onlineDeviceSerialsString)

              val joinedDF = flattened
              .join(
                infraSnapShot,
                $"device_serial" === infraSnapShot("mac_address"),
                "inner"
              )
              .withColumnRenamed("infra_display_name", "infra_name")
//              .withColumn("infra_name", lit(null).cast(StringType))
              .join(
                batchDF.select(
                  lower(regexp_replace($"mac", ":", "")).as("parent_mac"),
                  $"node.type".as("parent_type")
                ),
                $"device_serial" === $"parent_mac",
                "left"
              )
              .drop("parent_mac")
              .withColumn("mac_without_colon", regexp_replace(col("mac"), ":", ""))
              .join(    // vendor
                mappingVendorMacDF.value,
                substring(col("mac_without_colon"), 1, 6) === mappingVendorMacDF.value("mac_prefix"),
                "left"
              )
              .withColumn(
                "aaa_attributes",
                when(col("aaa_radius_attributes").isNotNull, getAttributeNameUDF(col("aaa_radius_attributes")))
                  .otherwise(lit(null))
              ).withColumn(
                "aaa_vlan_id",
                when(col("aaa_attributes").isNotNull, extractTunnelGroupIdUDF(col("aaa_attributes")))
                  .otherwise(lit(null))
              )


            // Show the result
            flattened.persist(MEMORY_AND_DISK_SER)
            joinedDF.persist(MEMORY_AND_DISK_SER)
            flattened.show(Int.MaxValue, truncate = false)
            joinedDF.show(Int.MaxValue, truncate = false)

            // Filter for clients connected to APs
            val onlineDF = joinedDF
              .drop("mac_without_colon")
              .drop("mac_prefix")
              .drop("aaa_radius_attributes")
              .filter($"type" === "client" && $"parent_type" === "AP")
              .withColumnsRenamed(Map("medium" -> "client_type"))
              .withColumn("event_type",lit("client.join.pipeline"))
              .withColumn("userdevice_status", lit("connected"))


            println("Topomap | --- Clients Connected to APs ---")
            onlineDF.persist(MEMORY_AND_DISK_SER)
            onlineDF.show(Int.MaxValue, truncate = false)


            // Comment from Here

            // Get current Snap Shot from DB
            val drcSnapShotQuery =
              s"""
                 |(SELECT drcn.mac, device_serial,  ul.client_name, drcn.org_id, venue_id, infra_id, ssid, band, channel, rssi, client_type, vlan_id as vlan, case when client_type = 'wired' then port else null end as port
                 |FROM device_realtime_clients_new drcn left join userdevice_lookup ul on (drcn.org_id = ul.org_id and drcn.mac = ul.mac)
                 |WHERE userdevice_status = 'connected'
                 |and (infra_id != -1 or infra_id is null)
                 |and NOW() - last_status_at > interval '1 minute'
                 |and device_serial in ($onlineDeviceSerialsString)) AS my_alias""".stripMargin

            val drcSnapShot = sparkClient.read
              .format("jdbc")
              .option("url", jdbcUrl)
              .option("dbtable", drcSnapShotQuery)
              .option("user", jdbcUsername)
              .option("password", jdbcPassword)
              .option("driver", "org.postgresql.Driver")
              .load()

            drcSnapShot.persist(MEMORY_AND_DISK_SER)

            // Recently connected clients to be pushed in Kafka
            val currentOnlineClientsDF = onlineDF.as("onlineDF")
              .join(drcSnapShot.as("drcSnapShot"), onlineDF("mac") === drcSnapShot("mac") && onlineDF("device_serial") === drcSnapShot("device_serial"), "left")
              .filter(drcSnapShot("mac").isNull)
              .select(
                col("onlineDF.mac"),
                col("onlineDF.timestamp"),
                col("onlineDF.org_id"),
                col("onlineDF.venue_id"),
                col("onlineDF.infra_id"),
                col("onlineDF.infra_name"),
                col("onlineDF.device_serial"),
                col("onlineDF.network_id"),
                col("onlineDF.band"),
                col("onlineDF.rx_phy_rate"),
                col("onlineDF.tx_phy_rate"),
                col("onlineDF.channel"),
                col("onlineDF.channel_width"),
                col("onlineDF.connected_time"),
                col("onlineDF.rssi"),
                col("onlineDF.vendor"),
                col("onlineDF.ssid"),
                col("onlineDF.ipv4_addresses"),
                col("onlineDF.ipv6_addresses"),
                col("onlineDF.client_type"),
                col("onlineDF.port"),
                col("onlineDF.vlan_id"),
                col("onlineDF.aaa_server"),
                col("onlineDF.aaa_port"),
                col("onlineDF.aaa_username"),
                col("onlineDF.aaa_replymsg"),
                col("onlineDF.aaa_rtt"),
                col("onlineDF.event_type"),
                col("drcSnapShot.client_name")
              ).selectExpr(
                "CAST(org_id AS STRING) as key",
                "to_json(struct(*)) as value"
              )

            currentOnlineClientsDF.write
              .format("kafka")
              .option("kafka.bootstrap.servers", kafkaBrokerList)
              .option("topic", "cloud_ue_event_queue")
              .option("kafka.security.protocol", securityProtocol)
              .save()


            // Recently disconnected clients to be pushed in Kafka
            val offlineDF = drcSnapShot.as("drcSnapShot")
              .join(onlineDF.as("onlineDF"), drcSnapShot("mac") === onlineDF("mac") && drcSnapShot("org_id") === onlineDF("org_id"),"left")
              .where(col("onlineDF.mac").isNull)
              .select(
                "drcSnapshot.mac",
                "drcSnapshot.device_serial",
                "drcSnapshot.org_id",
                "drcSnapshot.venue_id",
                "drcSnapshot.infra_id",
                "drcSnapshot.client_type",
                "drcSnapshot.port",
                "drcSnapshot.vlan",
                "drcSnapshot.ssid",
                "drcSnapshot.band",
                "drcSnapshot.channel",
                "drcSnapshot.rssi",
              )
              .withColumn("timestamp",current_timestamp())
              .withColumn("event_type", lit("client.leave.pipeline"))
              .selectExpr(
                "CAST(org_id AS STRING) as key",
                "to_json(struct(*)) as value"
              )

            offlineDF.write
              .format("kafka")
              .option("kafka.bootstrap.servers", kafkaBrokerList)
              .option("kafka.security.protocol", securityProtocol)
              .option("topic", "cloud_ue_event_queue")
              .save()


              // Upsert online clients query
              var table = "device_realtime_clients_new"
              var helperTable = "drcn_helper_topology"
              var events_table = "userdevice_events"

              val helperDF = onlineDF.coalesce(1)

              val helperTableBeforeTS = System.currentTimeMillis
              helperDF
                .write.mode("overwrite")
                .jdbc(jdbcUrl, helperTable, connectionProperties)
              val helperTableAfterTS = System.currentTimeMillis
              println("Topomap | Helper Table Overwrite Time: ", helperTableAfterTS-helperTableBeforeTS)

              val connection: Connection = DriverManager.getConnection(jdbcUrl, jdbcUsername, jdbcPassword)
              val statement: Statement = connection.createStatement()

              var onlineQuery =
              s"""
                 |with connected_ue as (
                 | select * from $helperTable
                 |),
                 |current_connected_ue as (
                 |	select cue.timestamp::timestamp without time zone, drcn.last_status_at as prev_last_status_at, cue.mac, drcn.mac as prev_mac, cue.device_serial, drcn.device_serial as prev_device_serial, cue.org_id, cue.venue_id, cue.infra_id, drcn.infra_id as prev_infra_id, cue.event_type,
                 |	cue.client_type, drcn.client_type as prev_client_type, 'Minor' as impact, cue.userdevice_status, drcn.userdevice_status as prev_userdevice_status, cue.ssid, drcn.ssid as prev_ssid, case when cue.client_type = 'wireless' then null else cue.port end as port, drcn.port as prev_port, cue.vlan_id, drcn.vlan_id as prev_vlan_id, cue.channel, drcn.channel as prev_channel, cue.band, drcn.band as prev_band, cue.rssi, drcn.rssi as prev_rssi, cue.network_id, drcn.network_id as prev_network_id,
                 |  cue.aaa_server, drcn.aaa_server as prev_aaa_server, cue.aaa_port, drcn.aaa_port as prev_aaa_port, cue.aaa_username, drcn.aaa_username as prev_aaa_username, cue.aaa_replymsg, drcn.aaa_replymsg as prev_aaa_replymsg, cue.aaa_rtt, drcn.aaa_rtt as prev_aaa_rtt,
                 |  cue.aaa_attributes, cue.aaa_vlan_id
                 |	from connected_ue cue left join $table drcn on (cue.mac = drcn.mac and cue.org_id = drcn.org_id)
                 |),
                 |wired_disconnect_port as (
                 |	select timestamp, mac, org_id, venue_id, infra_id, device_serial, 'disconnected' as userdevice_status, 'client.leave.pipeline' as event_type, client_type, 'Minor' as impact, prev_port as port
                 |	from current_connected_ue
                 |	where prev_mac is not null and timestamp > prev_last_status_at and prev_userdevice_status = 'connected' and (device_serial != prev_device_serial or port != prev_port) and client_type = 'wired' and prev_client_type = 'wired'
                 |),
                 |insert_wired_port as (
                 |	insert into $events_table
                 |	(timestamp, org_id, venue_id, infra_id, device_serial, mac, userdevice_status, event_type, impact, port)
                 |	select timestamp::timestamp without time zone, org_id::bigint, venue_id::bigint, infra_id::text, device_serial::text, mac::text, userdevice_status::text, event_type::text, impact::text, port::text
                 |	from wired_disconnect_port
                 |	returning *
                 |),
                 |connect_event as (
                 |	select timestamp, mac, device_serial, org_id, venue_id, infra_id, event_type, impact, userdevice_status,
                 |    ssid, port, vlan_id, channel, band, rssi, aaa_server, aaa_port, aaa_username, aaa_replymsg, aaa_rtt, aaa_attributes, aaa_vlan_id
                 |	from current_connected_ue where
                 |  prev_mac is null
                 |	or ((prev_userdevice_status = 'disconnected'
                 |	or (client_type = 'wired' and (prev_device_serial != device_serial or port != prev_port)))
                 | and timestamp > prev_last_status_at)
                 |),
                 |roam_event as (
                 |	select timestamp, mac, device_serial, org_id, venue_id, infra_id, userdevice_status, 'client.roaming.pipeline' as event_type, impact, ssid, channel, band, rssi, vlan_id,
                 |		json_build_object(
                 |      'source', 'batch',
                 |		'old_infra_id', prev_infra_id,
                 |		'new_infra_id', infra_id,
                 |		'old_band', prev_band,
                 |		'new_band', band,
                 |		'old_channel', prev_channel,
                 |		'new_channel', channel,
                 |		'old_signal', prev_rssi,
                 |		'new_signal', rssi,
                 |    'old_ssid', prev_ssid,
                 |    'new_ssid', ssid,
                 |    'old_vlan_id', prev_vlan_id,
                 |    'new_vlan_id', vlan_id,
                 |    'old_aaa_server', prev_aaa_server,
                 |    'new_aaa_server', aaa_server,
                 |    'old_aaa_port', prev_aaa_port,
                 |    'new_aaa_port', aaa_port,
                 |    'old_aaa_username', prev_aaa_username,
                 |    'new_aaa_username', aaa_username,
                 |    'old_aaa_replymsg', prev_aaa_replymsg,
                 |    'new_aaa_replymsg', aaa_replymsg,
                 |    'old_aaa_rtt', prev_aaa_rtt,
                 |    'new_aaa_rtt', aaa_rtt
                 |	)::text as payload
                 |	from current_connected_ue
                 |  where prev_mac is not null and timestamp > prev_last_status_at and prev_userdevice_status = 'connected' and (device_serial != prev_device_serial or band != prev_band or ssid != prev_ssid) and client_type = 'wireless' and prev_client_type = 'wireless'
                 |),
                 |insert_connect_event as (
                 |	insert into $events_table
                 |	(timestamp, org_id, venue_id, infra_id, device_serial, mac, userdevice_status, event_type, impact, ssid, port, vlan, channel, band, rssi, aaa_server, aaa_port, aaa_username, aaa_replymsg, aaa_rtt, aaa_attributes, aaa_vlan_id)
                 |	select timestamp::timestamp without time zone, org_id::bigint, venue_id::bigint, infra_id::text, device_serial::text, mac::text, userdevice_status::text, event_type::text, impact::text, ssid::text, port::text,
                 |	case when vlan_id is null then null else ARRAY[vlan_id]::text[] end as vlan, channel::text, band::text, rssi::int, aaa_server::text, aaa_port::int, aaa_username::text, aaa_replymsg::text, aaa_rtt::int, aaa_attributes::jsonb, aaa_vlan_id::int
                 |	from connect_event
                 |	returning *
                 |),
                 |insert_roam_event as(
                 | 	insert into $events_table
                 |	(timestamp, org_id, venue_id, infra_id, device_serial, mac, userdevice_status, event_type, impact, ssid, vlan, channel, band, rssi, payload)
                 | select timestamp::timestamp without time zone, org_id::bigint, venue_id::bigint, infra_id::text, device_serial::text, mac::text, userdevice_status::text, event_type::text, impact::text, ssid::text,
                 | case when vlan_id is null then null else ARRAY[vlan_id]::text[] end as vlan, channel::text, band::text, rssi::int, payload::text
                 | from roam_event
                 | )
                 |insert into $table
                 |(timestamp, last_status_at, ip_address_ts, org_id, venue_id, infra_id, device_serial, userdevice_status, vendor, band, channel, connected_time, rssi, ssid, mac, ipv4_addresses, ipv6_addresses, client_type, event_type, rx_phy_rate, tx_phy_rate, port, network_id, channel_width, vlan_id, aaa_server, aaa_port, aaa_username, aaa_replymsg, aaa_rtt, aaa_attributes, aaa_vlan_id, first_connected_at)
                 |select timestamp::timestamp without time zone, timestamp::timestamp without time zone, timestamp::timestamp without time zone, org_id, venue_id, infra_id, device_serial, userdevice_status, vendor::text, band, channel, connected_time::bigint, rssi, ssid, mac, array[ipv4_addresses], array[ipv6_addresses], client_type, event_type, rx_phy_rate, tx_phy_rate, port, network_id::integer, channel_width, vlan_id, aaa_server, aaa_port, aaa_username, aaa_replymsg, aaa_rtt, aaa_attributes::jsonb, aaa_vlan_id::integer, timestamp::timestamp without time zone
                 |from connected_ue
                 |on conflict(mac, org_id)
                 |do update set
                 |timestamp = case when EXCLUDED.timestamp > $table.last_status_at then EXCLUDED.timestamp else $table.timestamp end,
                 |last_status_at = case when EXCLUDED.timestamp > $table.last_status_at and ($table.userdevice_status != 'connected' or EXCLUDED.device_serial != $table.device_serial or EXCLUDED.band != $table.band or EXCLUDED.network_id != $table.network_id) then EXCLUDED.timestamp else $table.last_status_at end,
                 |org_id = case when EXCLUDED.timestamp > $table.last_status_at then EXCLUDED.org_id else $table.org_id end,
                 |venue_id = case when EXCLUDED.timestamp > $table.last_status_at then EXCLUDED.venue_id else $table.venue_id end,
                 |infra_id = case when EXCLUDED.timestamp > $table.last_status_at then EXCLUDED.infra_id else $table.infra_id end,
                 |device_serial = case when EXCLUDED.timestamp > $table.last_status_at then EXCLUDED.device_serial else $table.device_serial end,
                 |userdevice_status = case when EXCLUDED.timestamp > $table.last_status_at then EXCLUDED.userdevice_status else $table.userdevice_status end,
                 |band = case when EXCLUDED.timestamp > $table.last_status_at then case when EXCLUDED.client_type = 'wired' then null else EXCLUDED.band end else $table.band end,
                 |channel = case when EXCLUDED.timestamp > $table.last_status_at then case when EXCLUDED.client_type = 'wired' then null else EXCLUDED.channel end else $table.channel end,
                 |connected_time = case when EXCLUDED.timestamp > $table.last_status_at then EXCLUDED.connected_time else $table.connected_time end,
                 |rssi = case when EXCLUDED.timestamp > $table.last_status_at then case when EXCLUDED.client_type = 'wired' then null else EXCLUDED.rssi end else $table.rssi end,
                 |vendor = EXCLUDED.vendor,
                 |ssid = case when EXCLUDED.timestamp > $table.last_status_at then case when EXCLUDED.client_type = 'wired' then null else EXCLUDED.ssid end else $table.ssid end,
                 |ipv4_addresses = case when ($table.ipv4_addresses is null or $table.ipv4_addresses = '{}' or EXCLUDED.ipv4_addresses[1] is distinct from $table.ipv4_addresses[1]) and EXCLUDED.timestamp > $table.last_status_at and array_length(EXCLUDED.ipv4_addresses,1) > 0 then EXCLUDED.ipv4_addresses else $table.ipv4_addresses end,
                 |ipv6_addresses = case when ($table.ipv6_addresses is null or $table.ipv6_addresses = '{}' or EXCLUDED.ipv6_addresses[1] is distinct from $table.ipv6_addresses[1]) and EXCLUDED.timestamp > $table.last_status_at and array_length(EXCLUDED.ipv6_addresses,1) > 0 then EXCLUDED.ipv6_addresses else $table.ipv6_addresses end,
                 |ip_address_ts = case when ($table.ipv4_addresses is null or $table.ipv4_addresses = '{}' or EXCLUDED.ipv4_addresses[1] is distinct from $table.ipv4_addresses[1]) and EXCLUDED.timestamp > $table.last_status_at and array_length(EXCLUDED.ipv4_addresses,1) > 0 then EXCLUDED.timestamp else $table.ip_address_ts end,
                 |client_type = case when EXCLUDED.timestamp > $table.last_status_at then EXCLUDED.client_type else $table.client_type end,
                 |event_type = case when EXCLUDED.timestamp > $table.last_status_at then EXCLUDED.event_type else $table.event_type end,
                 |rx_phy_rate = case when EXCLUDED.timestamp > $table.last_status_at then case when EXCLUDED.client_type = 'wired' then null else EXCLUDED.rx_phy_rate end else $table.rx_phy_rate end,
                 |tx_phy_rate = case when EXCLUDED.timestamp > $table.last_status_at then case when EXCLUDED.client_type = 'wired' then null else EXCLUDED.tx_phy_rate end else $table.tx_phy_rate end,
                 |port = case when EXCLUDED.timestamp > $table.last_status_at then EXCLUDED.port else $table.port end,
                 |network_id = case when EXCLUDED.timestamp > $table.last_status_at then case when EXCLUDED.client_type = 'wired' then null else EXCLUDED.network_id end else $table.network_id end,
                 |switches = case when EXCLUDED.timestamp > $table.last_status_at and $table.userdevice_status = 'disconnected' then null else $table.switches end,
                 |channel_width = case when EXCLUDED.timestamp > $table.last_status_at then case when EXCLUDED.client_type = 'wired' then null else EXCLUDED.channel_width end else $table.channel_width end,
                 |vlan_id = case when EXCLUDED.timestamp > $table.last_status_at then EXCLUDED.vlan_id else $table.vlan_id end,
                 |aaa_server = case when EXCLUDED.timestamp > $table.last_status_at then EXCLUDED.aaa_server else $table.aaa_server end,
                 |aaa_port = case when EXCLUDED.timestamp > $table.last_status_at then EXCLUDED.aaa_port else $table.aaa_port end,
                 |aaa_username = case when EXCLUDED.timestamp > $table.last_status_at AND EXCLUDED.aaa_username IS NOT NULL then EXCLUDED.aaa_username else $table.aaa_username end,
                 |aaa_replymsg = case when EXCLUDED.timestamp > $table.last_status_at then EXCLUDED.aaa_replymsg else $table.aaa_replymsg end,
                 |aaa_rtt = case when EXCLUDED.timestamp > $table.last_status_at then EXCLUDED.aaa_rtt else $table.aaa_rtt end,
                 |aaa_attributes = case when EXCLUDED.timestamp > $table.last_status_at then EXCLUDED.aaa_attributes else $table.aaa_attributes end,
                 |aaa_vlan_id = case when EXCLUDED.timestamp > $table.last_status_at then EXCLUDED.aaa_vlan_id else $table.aaa_vlan_id end,
                 |first_connected_at = COALESCE($table.first_connected_at, EXCLUDED.first_connected_at)
                 |""".stripMargin
              val onlineQueryBeforeTS = System.currentTimeMillis
              statement.executeUpdate(onlineQuery)
              val onlineQueryAfterTS = System.currentTimeMillis
              println("Topomap | Online Query Upsert Execution Time: ", onlineQueryAfterTS-onlineQueryBeforeTS)

              // Update offline clients query
              var offlineQuery =
                s"""
                   |with disconnected_ue as(
                   |	select now()::timestamp(0) without time zone timestamp,prev_cue.mac, prev_cue.device_serial, prev_cue.org_id, prev_cue.venue_id, prev_cue.infra_id, 'disconnected' as userdevice_status, 'client.leave.pipeline' as event_type, prev_cue.client_type, case when prev_cue.client_type = 'wired' then prev_cue.port else null end as port, prev_cue.ssid, prev_cue.band, prev_cue.channel, prev_cue.rssi
                   |	from $table prev_cue left join $helperTable cue on (prev_cue.org_id = cue.org_id and prev_cue.mac = cue.mac)
                   |	where prev_cue.device_serial in ($onlineDeviceSerialsString) and prev_cue.userdevice_status = 'connected' and cue.mac is null and (prev_cue.infra_id != -1 or prev_cue.infra_id is null) and NOW() - prev_cue.last_status_at > interval '1 minute'
                   |)
                   |,
                   |insert_into_events as (
                   |	insert into $events_table
                   |	(timestamp, mac, org_id, venue_id, infra_id, device_serial, userdevice_status, event_type, impact, port, ssid, band, channel)
                   |	select  timestamp::timestamp without time zone, mac, org_id, venue_id, infra_id, device_serial, userdevice_status, event_type, 'Minor' as impact, port,  ssid, band, channel
                   |	from disconnected_ue
                   |	returning *
                   |)
                   |insert into $table
                   |(timestamp, last_status_at, mac, org_id, venue_id, infra_id, device_serial, userdevice_status, event_type, client_type)
                   |select timestamp::timestamp without time zone,timestamp::timestamp without time zone, mac, org_id, venue_id, infra_id, device_serial, userdevice_status, event_type, client_type
                   |from disconnected_ue
                   |on conflict(mac, org_id)
                   |do update set
                   |timestamp = EXCLUDED.timestamp,
                   |last_status_at = EXCLUDED.last_status_at,
                   |userdevice_status = EXCLUDED.userdevice_status,
                   |event_type = EXCLUDED.event_type
                   |""".stripMargin
              val offlineQueryBeforeTS = System.currentTimeMillis
              statement.executeUpdate(offlineQuery)
              val offlineQueryAfterTS = System.currentTimeMillis
              println("Topomap | Offline Query Upsert Execution Time: ", offlineQueryAfterTS-offlineQueryBeforeTS)

              batchDF.unpersist(blocking = true)
              flattened.unpersist(blocking = true)
              onlineDF.unpersist(blocking = true)
              drcSnapShot.unpersist(blocking = true)
            // Comment till Here


            // ///////////////////////////////////////////////////////////////////////////////////



            // For Switch Processing, Comment from Here

            // Filter for Clients, APs, Switches connected to Switches
            val devicesConnectedToSwitches = joinedDF
              .filter($"parent_type" === "Switch")
              .filter($"type".isin("client", "AP", "Switch"))
              .as("flattened")
              .join(infraSnapShot.as("infraSnapShot"),
                col("flattened.mac") === col("infraSnapShot.mac_address"),
                "left"
              )
              .select(
                col("flattened.device_serial"),
                col("flattened.mac"),
                col("flattened.port"),
                col("flattened.org_id"),
                col("flattened.venue_id"),
                col("flattened.infra_id"),
                col("flattened.timestamp"),
                col("flattened.vlan_id").as("vlan"),
                coalesce(col("infraSnapShot.infra_display_name"), col("flattened.vendor")).as("vendor")
              )
//              .withColumn("vendor", lit(null))


            println("Topomap | --- Devices Connected to Switches ---")
            devicesConnectedToSwitches.show(Int.MaxValue, truncate = false)

            processSwitchUEs(devicesConnectedToSwitches)
            // For Switch Processing, Comment till Here

            val totalTime=System.currentTimeMillis-before
            println(s"Topomap | Time taken by Topology Batch $batchId: "+totalTime)
          } else {
            if(batchId == 0) println ("Topomap | Initialised Topology Job")
          }
        } catch {
          case e: Exception =>
            println(s"Topomap | Error processing batch $batchId: ${e.getMessage}")
            e.printStackTrace()
        }
      }
      .start()

    accessPointDFWriteStream.awaitTermination()
    topologyStream.awaitTermination()



  }
}