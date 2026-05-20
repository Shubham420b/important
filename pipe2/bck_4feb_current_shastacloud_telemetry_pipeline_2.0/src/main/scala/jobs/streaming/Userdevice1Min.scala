//package shasta.telemetry.datapipeline
//package sparkJobs
//
//import configManager.AppConfig
//import configManager.Schemas._
//import sparkJobs.scalaUDF.Transformation.{
//  sendToKafka,
//  updateOfflineClient,
//  updateOnlineClient
//}
//import sparkJobs.scalaUDF.TransformationSwitch.{
//  createSwitchUEEvent,
//  getActiveSwitchUE,
//  upsertSwitchUEConnected,
//  upsertSwitchUEConnectedtoRealTimeTable
//}
//import utilsManager.CustomUtils.getMSKBrokers
//import utilsManager.SparkManager
//
//import com.amazonaws.util.NumberUtils.tryParseInt
//import org.apache.hadoop.fs.{FileSystem, Path}
//import org.apache.spark.sql.expressions.Window
//import org.apache.spark.sql.functions._
//import org.apache.spark.sql.streaming.Trigger
//import org.apache.spark.sql.types.TimestampType
//import org.apache.spark.sql.{DataFrame, Row}
//import org.apache.spark.storage.StorageLevel.MEMORY_AND_DISK_SER
//import org.apache.spark.util.SizeEstimator
//import org.json4s.DefaultFormats
//import org.json4s.jackson.JsonMethods._
//import org.json4s.jackson.Serialization
//import software.amazon.awssdk.regions.Region
//
//import java.io.File
//import java.net.{InetAddress, URI}
//import java.nio.ByteBuffer
//import java.nio.file.Paths
//import java.time.format.DateTimeFormatter
//import java.time.{Instant, LocalDateTime, ZoneOffset}
//import java.util.Properties
//import Slf4jLogger.collection.mutable
//import Slf4jLogger.io.Source
//
//object Userdevice1Min {
//  def main(args: Array[String]): Unit = {
//    val appConfigObject = new AppConfig()
//    val sparkManagerObject = new SparkManager(appConfigObject)
//    val sparkClient = sparkManagerObject.getOrCreateSparkSession()
//
//    val mappingVendorMacValue: mutable.Map[String, String] =
//      sparkManagerObject.readOUIFile(sparkClient)
//
//    // Convert the Map to a sequence of tuples
//    val mappingVendorMacSeq = mappingVendorMacValue.toSeq.map {
//      case (key, value) => Row(key, value)
//    }
//
//    // Create the DataFrame from the Map
//    val mappingVendorMacDF = sparkClient.sparkContext
//      .broadcast(
//        sparkClient.createDataFrame(
//          sparkClient.sparkContext.parallelize(mappingVendorMacSeq),
//          MAC_VENDOR_SCHEMA
//        )
//      )
//
//    // Mutable maps to store attribute mappings
//    val attributes = mutable.Map[String, (String, String)]()
//    val valueMappings = mutable.Map[String, mutable.Map[Int, String]]()
//    val vendors = mutable.Map[String, mutable.Map[String, (String, String)]]()
//    val vendorIds = mutable.Map[Int, String]()
//
//    // Function to parse an attribute
//    def parseAttribute(
//        attrId: Int,
//        hexValue: String
//    ): (String, String, Option[String]) = {
//      try {
//        val rawValue = hexToBytes(hexValue)
//        var vendorName: Option[String] = None
//        var attrName = s"Unknown ($attrId)"
//        var dataType = ""
//
//        if (attrId == 26 && rawValue.length >= 6) {
//          val vendorId = ByteBuffer.wrap(rawValue.take(4)).getInt
//          vendorName = vendorIds.get(vendorId)
//          val subAttrId = rawValue(4).toInt
//          val subAttrValue = rawValue.drop(6) // Ensure correct slicing
//
//          vendorName
//            .flatMap(vendors.get)
//            .flatMap(_.get(subAttrId.toString)) match {
//            case Some((name, dtype)) =>
//              attrName = name
//              dataType = dtype
//              return (
//                attrName,
//                parseValue(dataType, subAttrValue, attrName),
//                vendorName
//              )
//            case None =>
//              return (
//                s"Unknown-Vendor-Attr-$subAttrId",
//                subAttrValue.map("%02x".format(_)).mkString,
//                vendorName
//              )
//          }
//        }
//
//        attributes.get(attrId.toString) match {
//          case Some((name, dtype)) =>
//            attrName = name
//            dataType = dtype
//          case None =>
//        }
//
//        (attrName, parseValue(dataType, rawValue, attrName), vendorName)
//      } catch {
//        case e: Exception =>
//          println(s"Function parseAttribute")
//          e.printStackTrace()
//          null
//      }
//    }
//
//    // Helper function to convert hex string to byte array
//    def hexToBytes(hex: String): Array[Byte] = {
//      try {
//        val cleanHex =
//          hex.replaceAll("[^0-9a-fA-F]", "") // Remove non-hex characters
//        if (cleanHex.length % 2 != 0) {
//          throw new IllegalArgumentException(
//            s"Invalid hex string length: ${hex.length}"
//          )
//        }
//        try {
//          cleanHex.grouped(2).map(Integer.parseInt(_, 16).toByte).toArray
//        } catch {
//          case e: NumberFormatException =>
//            throw new IllegalArgumentException(s"Invalid hex string: $hex", e)
//        }
//      } catch {
//        case e: Exception =>
//          println(s"Function hexToBytes")
//          e.printStackTrace()
//          null
//      }
//
//    }
//
//    // Function to parse values based on attribute data type
//    def parseValue(
//        dataType: String,
//        rawValue: Array[Byte],
//        attrName: String
//    ): String = {
//      try {
//        dataType match {
//          case "integer" =>
//            val intValue = ByteBuffer.wrap(rawValue).getInt
//            valueMappings
//              .get(attrName)
//              .flatMap(_.get(intValue))
//              .getOrElse(intValue.toString)
//
//          case "ipaddr" if rawValue.length == 4 =>
//            InetAddress.getByAddress(rawValue).getHostAddress
//
//          case "date" if rawValue.length == 4 =>
//            val timestamp = ByteBuffer.wrap(rawValue).getInt
//            DateTimeFormatter.ISO_INSTANT.format(
//              Instant.ofEpochSecond(timestamp)
//            )
//
//          case "string" =>
//            val decoded =
//              new String(rawValue, "ISO-8859-1") // Preserve all bytes
//            if (decoded.exists(_.isControl)) {
//              rawValue
//                .map("%02x".format(_))
//                .mkString // If control chars exist, return hex
//            } else {
//              decoded
//            }
//
//          case "octets" =>
//            rawValue.map("%02x".format(_)).mkString
//
//          case _ =>
//            rawValue.map("%02x".format(_)).mkString
//        }
//      } catch {
//        case _: Exception => rawValue.map("%02x".format(_)).mkString
//      }
//    }
//
//    // UDF to get human-readable string from an array of attribute objects
//    val getAttributeNameUDF = udf((attributes: Seq[Row]) => {
//      implicit val formats: DefaultFormats.type = DefaultFormats
//      val jsonArray = attributes.map { attr =>
//        val attrId = attr.getAs[Int]("attr")
//        val hexValue = attr.getAs[String]("val")
//        val (attrName, humanValue, vendor) = parseAttribute(attrId, hexValue)
//        val str =
//          s"$attrName: $humanValue (Vendor: ${vendor.getOrElse("None")})"
//        Map(
//          "attr" -> attrId,
//          "attr_name" -> attrName,
//          "attr_decoded_value" -> humanValue,
//          "vendor" -> vendor,
//          "value" -> hexValue
//        )
//      }
//      Serialization.write(jsonArray) // Convert list of maps to JSON string
//    })
//
//    // Register the UDF in Spark SQL
//    sparkClient.udf.register("getAttributeName", getAttributeNameUDF)
//
//    val extractTunnelGroupIdUDF = udf((jsonStr: String) => {
//      if (jsonStr == null) {
//        null
//      } else {
//        try {
//          implicit val formats: DefaultFormats.type = DefaultFormats
//          val attributes = parse(jsonStr).extract[List[Map[String, Any]]]
//          attributes.collectFirst {
//            case attr
//                if attr
//                  .get("attr_name")
//                  .exists(
//                    _.toString.equalsIgnoreCase("Tunnel-Private-Group-Id")
//                  ) =>
//              attr.get("attr_decoded_value").map(_.toString).orNull
//          }.orNull
//        } catch {
//          case _: Exception => null
//        }
//      }
//    })
//
//    def loadDictionariesFromS3(folderPath: String): Unit = {
//      try {
//        val hadoopConf = sparkClient.sparkContext.hadoopConfiguration
//        hadoopConf.set("fs.s3a.endpoint", appConfigObject.S3_ENDPOINT)
//
//        val fs = FileSystem.get(new URI(folderPath), hadoopConf)
//
//        // List all files in the S3 prefix
//        val fileStatuses = fs.listStatus(new Path(folderPath))
//        val filePaths = fileStatuses.filter(_.isFile).map(_.getPath.toString)
//
//        filePaths.foreach(loadDictionaryFromS3)
//      } catch {
//        case e: Exception =>
//          println(s"Error in loadDictionariesFromS3")
//          e.printStackTrace()
//      }
//    }
//
//    def loadDictionaryFromS3(filePath: String): Unit = {
//      try {
//        val hadoopConf = sparkClient.sparkContext.hadoopConfiguration
//        hadoopConf.set("fs.s3a.endpoint", appConfigObject.S3_ENDPOINT)
//
//        val fs = FileSystem.get(new URI(filePath), hadoopConf)
//
//        val stream = fs.open(new Path(filePath))
//        val source = Source.fromInputStream(stream)
//
//        var currentVendor: Option[String] = None
//
//        for (line <- source.getLines()) {
//          val parts = line.trim.split("\\s+")
//          if (parts.nonEmpty && !parts(0).startsWith("#")) {
//            parts(0) match {
//              case "BEGIN-VENDOR" if parts.length > 1 =>
//                currentVendor = Some(parts(1))
//                vendors.getOrElseUpdate(parts(1), mutable.Map())
//
//              case "END-VENDOR"
//                  if parts.length > 1 && currentVendor.contains(parts(1)) =>
//                currentVendor = None
//
//              case "VENDOR" if parts.length >= 3 =>
//                val vendorId = tryParseInt(parts(2))
//                if (vendorId != -1) vendorIds(vendorId) = parts(1)
//
//              case "ATTRIBUTE" if parts.length >= 4 =>
//                val (attrName, attrId, dataType) =
//                  (parts(1), parts(2), parts(3))
//                currentVendor match {
//                  case Some(vendor) =>
//                    vendors(vendor)(attrId) = (attrName, dataType)
//                  case None => attributes(attrId) = (attrName, dataType)
//                }
//
//              case "VALUE" if parts.length >= 4 =>
//                val (attrName, humanReadable, value) =
//                  (parts(1), parts(2), tryParseInt(parts(3)))
//                if (value != -1)
//                  valueMappings.getOrElseUpdate(attrName, mutable.Map())(
//                    value
//                  ) = humanReadable
//
//              case _ => // Ignore unknown lines
//            }
//          }
//        }
//        source.close()
//      } catch {
//        case e: Exception =>
//          println(s"Error in loadDictionaryFromS3")
//          e.printStackTrace()
//      }
//    }
//
//    // Usage
//    val s3PrefixPath = appConfigObject.RADIUS_FILES_PATH
//    loadDictionariesFromS3(s3PrefixPath)
//
//    println("attributes", attributes)
//    println("valueMappings", valueMappings)
//    println("vendors", vendors)
//    println("vendorIds", vendorIds)
//
//    def processSwitchUEs(
//        data: DataFrame,
//        infraSnapShotName: DataFrame
//    ): String = {
//      if (data.isEmpty) {
//        return ""
//      }
//
//      val _activeSwitchesWithData = data
//        .orderBy(asc("timestamp"))
//        .groupBy(col("device_serial"))
//        .agg(
//          last(col("org_id")).alias("org_id"),
//          last(col("venue_id")).alias("venue_id"),
//          last(col("infra_id")).alias("infra_id"),
//          last(col("timestamp")).alias("timestamp"),
//          last(coalesce(col("mac-forwarding-table"), col("mac-address-list")))
//            .alias("mac-forwarding-table")
//        )
//      val activeSwitchesWithMacs =
//        _activeSwitchesWithData.select(col("device_serial"), col("timestamp"))
//      activeSwitchesWithMacs.persist(MEMORY_AND_DISK_SER)
//
//      val activeSwitchesWithData = _activeSwitchesWithData
//        .select(
//          col("device_serial"),
//          col("org_id"),
//          col("venue_id"),
//          col("infra_id"),
//          col("timestamp"),
//          explode(
//            map_filter(
//              col("mac-forwarding-table"),
//              (k, v) => !k.equalTo("overflow")
//            ).as("mac-forwarding-table")
//          )
//            .as(List("port", "value"))
//        )
//        .select(
//          col("device_serial"),
//          col("port"),
//          col("org_id"),
//          col("venue_id"),
//          col("infra_id"),
//          col("timestamp"),
//          explode(
//            from_json(col("value"), MAC_FORWARDING_TABLE_SCHEMA).alias("value")
//          ).as(List("vlan", "macs"))
//        )
//        .select(
//          col("device_serial"),
//          col("org_id"),
//          col("venue_id"),
//          col("infra_id"),
//          col("timestamp"),
//          col("port"),
//          col("vlan"),
//          explode(col("macs")).alias("mac")
//        )
//        .withColumn("mac", lower(col("mac")))
//        .groupBy(
//          "device_serial",
//          "mac",
//          "port",
//          "org_id",
//          "venue_id",
//          "infra_id",
//          "timestamp"
//        )
//        .agg(
//          array_agg(col("vlan")).alias("vlan")
//        )
//        .groupBy("device_serial", "mac")
//        .agg(
//          last(col("port")).alias("port"),
//          last(col("org_id")).alias("org_id"),
//          last(col("venue_id")).alias("venue_id"),
//          last(col("infra_id")).alias("infra_id"),
//          last(col("timestamp")).alias("timestamp"),
//          last(array_distinct(col("vlan"))).alias("vlan")
//        )
//        //                      .withColumn("vendor", lit(null))
//        .withColumn("mac_without_colon", regexp_replace(col("mac"), ":", ""))
//        .join(
//          mappingVendorMacDF.value,
//          substring(col("mac_without_colon"), 1, 6) === mappingVendorMacDF
//            .value("mac_prefix"),
//          "left"
//        )
//        .drop("mac_prefix")
//        .join(
//          infraSnapShotName,
//          col("mac_without_colon") === infraSnapShotName("mac_address"),
//          "left"
//        )
//        .select(
//          col("device_serial"),
//          col("mac"),
//          col("port"),
//          col("org_id"),
//          col("venue_id"),
//          col("infra_id"),
//          col("timestamp"),
//          col("vlan"),
//          col("vendor"),
//          col("infra_display_name")
//        )
//        .withColumn(
//          "vendor",
//          coalesce(col("infra_display_name"), col("vendor"))
//        )
//        .drop("infra_display_name")
//      activeSwitchesWithData.persist(MEMORY_AND_DISK_SER)
//      activeSwitchesWithData.show(false)
//
//      val disconnectedList =
//        createSwitchUEEvent(activeSwitchesWithData, activeSwitchesWithMacs)
//
//      if (!disconnectedList.isEmpty) {
//        val result =
//          s"""{"type":"client.leave.pipeline","isSwitchPayload":true,"payload":[$disconnectedList]}"""
//        // println(result)
//        sendToKafka(result, "cloud_ue_event_queue")
//      }
//
//      if (!activeSwitchesWithData.isEmpty) {
//        upsertSwitchUEConnected(activeSwitchesWithData)
//        upsertSwitchUEConnectedtoRealTimeTable(activeSwitchesWithMacs)
//        val connectedList = getActiveSwitchUE(
//          activeSwitchesWithData.select(col("mac")).distinct(),
//          activeSwitchesWithData
//        )
//        if (!connectedList.isEmpty) {
//          val result =
//            s"""{"type":"client.join.pipeline","isSwitchPayload":true,"payload":[$connectedList]}"""
//          // println(result)
//          sendToKafka(result, "cloud_ue_event_queue")
//        }
//      }
//      activeSwitchesWithMacs.unpersist(blocking = true)
//      activeSwitchesWithData.unpersist(blocking = true)
//      ""
//    }
//    // Spark stream initiated for kafka connection topic
//
//    val kafkaBrokerList: String = if (appConfigObject.KAFKA_TYPE == "msk") {
//      getMSKBrokers(
//        appConfigObject.MSK_CLUSTER_ARN,
//        Region.of(appConfigObject.REGION)
//      )
//    } else if (appConfigObject.KAFKA_TYPE == "kafka") {
//      appConfigObject.KAFKA_URL
//    } else {
//      println("Error in configure kafka type")
//      sys.exit(1)
//    }
//
//    val securityProtocol: String = if (appConfigObject.KAFKA_TYPE == "msk") {
//      "SSL"
//    } else {
//      "PLAINTEXT"
//    }
//    println(" kafka type is ", appConfigObject.KAFKA_TYPE)
//    println(" kafka url is ", kafkaBrokerList)
//    println("protocol is ", securityProtocol)
//
//    val kafkaStreamAP = sparkClient.readStream
//      .format(
//        "kafka"
//      )
//      .option(
//        "kafka.bootstrap.servers",
//        kafkaBrokerList
//      )
//      .option(
//        "kafka.security.protocol",
//        securityProtocol
//      )
//      .option(
//        "subscribe",
//        "state"
//      )
//      .option(
//        "includeHeaders",
//        "true"
//      )
//      .option(
//        "startingOffsets",
//        "latest"
//      )
//      .option(
//        "failOnDataLoss",
//        "false"
//      )
//      .option(
//        "group.id",
//        "scala_ap"
//      )
//      .option(
//        "enable.auto.commit",
//        value = true
//      )
//      .load()
//      .selectExpr(
//        "CAST(value AS STRING)"
//      )
//
//    val stateDFAP = kafkaStreamAP
//      .select(
//        from_json(col("value"), STATE_SCHEMA_FOR_AP).alias("state_data")
//      )
//      .select(
//        col("state_data.payload.cloud-header.shasta-org").alias("org_id"),
//        col("state_data.payload.cloud-header.shasta-venue").alias("venue_id"),
//        col("state_data.payload.cloud-header.shasta-infra").alias("infra_id"),
//        col("state_data.payload.cloud-header.shasta-infra-category")
//          .alias("infra_category"),
//        col("state_data.payload.state").alias("state"),
//        col("state_data.payload.serial").alias("device_serial")
//      )
//      .filter(col("infra_category") === 1)
//
//    val stateDFSwitch = kafkaStreamAP
//      .select(
//        from_json(col("value"), STATE_SCHEMA_FOR_SWITCH).alias("state_data")
//      )
//      .select(
//        col("state_data.payload.cloud-header.shasta-org").alias("org_id"),
//        col("state_data.payload.cloud-header.shasta-venue").alias("venue_id"),
//        col("state_data.payload.cloud-header.shasta-infra").alias("infra_id"),
//        col("state_data.payload.cloud-header.shasta-infra-category")
//          .alias("infra_category"),
//        col("state_data.payload.state").alias("state"),
//        col("state_data.payload.serial").alias("device_serial")
//      )
//
//    val switchDFWriteStream = stateDFSwitch.writeStream
//      .trigger(Trigger.ProcessingTime("1 minute"))
//      .foreachBatch((batchDF: DataFrame, batchId: Long) => {
//        try {
//          if (batchDF.isEmpty) {
//            println(s"Skipped Empty Batch Switch, Batch No.: $batchId")
//          } else {
//            println(s"Found batch data for Switch, Batch No.: $batchId")
//            val currentTimestamp = LocalDateTime.now(ZoneOffset.UTC)
//            println("Switch UTC Time", currentTimestamp)
//            val before = System.currentTimeMillis
//
//            val jdbcUsername = appConfigObject.DATABASE_USER
//            val jdbcPassword = appConfigObject.DATABASE_PASSWORD
//            val jdbcUrl = appConfigObject.DATABASE_URL
//
//            val connectionProperties = new Properties()
//            connectionProperties.put("user", jdbcUsername)
//            connectionProperties.put("password", jdbcPassword)
//            connectionProperties.setProperty("driver", "org.postgresql.Driver")
//            connectionProperties.setProperty("serverTimezone", "UTC")
//
//            val infraTable = """public."Infrastructure""""
//            val orgTable = """public."Organization""""
//            val infraDF: DataFrame =
//              sparkClient.read.jdbc(jdbcUrl, infraTable, connectionProperties)
//            val orgDF: DataFrame =
//              sparkClient.read.jdbc(jdbcUrl, orgTable, connectionProperties)
//            infraDF.createOrReplaceTempView("infra_table")
//            orgDF.createOrReplaceTempView("org_table")
//            val infraSnapShot = sparkClient.sql(
//              "SELECT mac_address, infra_display_name FROM infra_table infra left join org_table org on (infra.org_id = org.org_id) WHERE infra.is_active = true and infra.status = 'connected' and infra.real_infra = true and infra.enabled = true and infra.infra_category = 2 and org.org_type_id != 4"
//            )
//            val infraSnapShotName = sparkClient.sql(
//              "SELECT mac_address, infra_display_name FROM infra_table WHERE is_active = true"
//            )
//
//            var payloadToProcess = batchDF
//              .as("batchDF")
//              .join(
//                infraSnapShot.as("infraSnapShot"),
//                batchDF("device_serial") === infraSnapShot("mac_address"),
//                "inner"
//              )
//              .drop(col("infraSnapShot.device_serial"))
//              .select(
//                col("batchDF.state"),
//                col("batchDF.device_serial"),
//                col("batchDF.org_id"),
//                col("batchDF.venue_id"),
//                col("batchDF.infra_id"),
//                col("batchDF.infra_category")
//              )
//
//            payloadToProcess = payloadToProcess
//              .withColumn(
//                "flatten_unit",
//                from_json(col("state.unit"), UNIT_SCHEMA).as("unit")
//              )
//              .withColumn(
//                "timestamp",
//                from_unixtime(col("flatten_unit.localtime"))
//              )
//
//            // Process Switch Clients Data
//            val result = processSwitchUEs(
//              payloadToProcess
//                .filter(col("infra_category") === 2)
//                .select(
//                  col("device_serial"),
//                  col("timestamp"),
//                  col("org_id"),
//                  col("venue_id"),
//                  col("infra_id"),
//                  col("state.mac-forwarding-table"),
//                  col("state.mac-address-list")
//                ),
//              infraSnapShotName
//            )
//
//            val totalTime = System.currentTimeMillis - before
//            println(s"Time taken by batch Switch $batchId: " + totalTime)
//          }
//        } catch {
//          case e: Exception =>
//            println(s"Error processing batch Switch $batchId: ${e.getMessage}")
//            println(s"Stack Trace batch Switch $batchId:")
//            e.printStackTrace()
//        }
//      })
//      .start()
//
//    // Apply operations on each record and write to console and Delta Lake
//    val accessPointDFWriteStream = stateDFAP.writeStream
//      .trigger(Trigger.ProcessingTime("1 minute"))
//      .foreachBatch((batchDF: DataFrame, batchId: Long) => {
//        try {
//          if (batchDF.isEmpty) {
//            println(s"Skipped Empty Batch AP, Batch No.: $batchId")
//          } else {
//            println(s"Found batch data for AP, Batch No.: $batchId")
//            val currentTimestamp = LocalDateTime.now(ZoneOffset.UTC)
//            println("AP UTC Time", currentTimestamp)
//            val before = System.currentTimeMillis
//
//            val jdbcUsername = appConfigObject.DATABASE_USER
//            val jdbcPassword = appConfigObject.DATABASE_PASSWORD
//            val jdbcUrl = appConfigObject.DATABASE_URL
//
//            val connectionProperties = new Properties()
//            connectionProperties.put("user", jdbcUsername)
//            connectionProperties.put("password", jdbcPassword)
//            connectionProperties.setProperty("driver", "org.postgresql.Driver")
//            connectionProperties.setProperty("serverTimezone", "UTC")
//
//            val infraTable = """public."Infrastructure""""
//            val orgTable = """public."Organization""""
//            val infraDF: DataFrame =
//              sparkClient.read.jdbc(jdbcUrl, infraTable, connectionProperties)
//            val orgDF: DataFrame =
//              sparkClient.read.jdbc(jdbcUrl, orgTable, connectionProperties)
//            infraDF.createOrReplaceTempView("infra_table")
//            orgDF.createOrReplaceTempView("org_table")
//            val infraSnapShot = sparkClient.sql(
//              "SELECT mac_address, infra_display_name FROM infra_table infra left join org_table org on (infra.org_id = org.org_id) WHERE infra.is_active = true and infra.status = 'connected' and infra.real_infra = true and infra.enabled = true and org.org_type_id != 4"
//            )
//
//            val onlineDeviceSerials = batchDF
//              .select("device_serial")
//              .distinct()
//              .collect()
//              .map(_.getString(0))
//            val onlineDeviceSerialsString =
//              onlineDeviceSerials.map("'" + _ + "'").mkString(",")
//            println("onlineDeviceSerialsString", onlineDeviceSerialsString)
//
//            var payloadToProcess = batchDF
//              .as("batchDF")
//              .join(
//                infraSnapShot.as("infraSnapShot"),
//                batchDF("device_serial") === infraSnapShot("mac_address"),
//                "inner"
//              )
//              .drop(col("infraSnapShot.mac_address"))
//              .select(
//                col("batchDF.state"),
//                col("batchDF.device_serial"),
//                col("batchDF.org_id"),
//                col("batchDF.venue_id"),
//                col("batchDF.infra_id"),
//                col("batchDF.infra_category"),
//                col("infraSnapShot.infra_display_name").alias("infra_name")
//              )
//              .filter(col("org_id").isNotNull)
////            .withColumn("infra_name", lit(null))
//
//            payloadToProcess = payloadToProcess
//              .withColumn(
//                "flatten_unit",
//                from_json(col("state.unit"), UNIT_SCHEMA).as("unit")
//              )
//              .withColumn(
//                "timestamp",
//                from_unixtime(col("flatten_unit.localtime")).cast(TimestampType)
//              )
//
//            payloadToProcess.persist(MEMORY_AND_DISK_SER)
//
//            var radiosDF = payloadToProcess
//              .select(
//                col("device_serial"),
//                explode(col("state.radios")).alias("radio_details")
//              )
//              .select(
//                col("device_serial"),
//                col("radio_details.*")
//              )
//
//            val interfacesDF = payloadToProcess
//              .select(
//                col("timestamp"),
//                col("org_id"),
//                col("venue_id"),
//                col("infra_id"),
//                col("infra_name"),
//                col("device_serial").as("device_serial"),
//                explode(col("state.interfaces")).alias("interfaces")
//              )
//              .withColumn("static_vlan", col("interfaces.vlan_id"))
//              .withColumn("interface_name", col("interfaces.name"))
//              .select("*")
//
//            interfacesDF.persist(MEMORY_AND_DISK_SER)
//
//            var staticVlanDF = interfacesDF
//              .select(
//                col("device_serial").alias("serial"),
//                col("static_vlan"),
//                col("interface_name")
//              )
//
//            var clientsDF = interfacesDF
//              .select(
//                col("device_serial"),
//                col("org_id"),
//                col("venue_id"),
//                col("infra_id"),
//                col("infra_name"),
//                explode(col("interfaces.clients")).alias("clients"),
//                col("timestamp"),
//                col("static_vlan"),
//                col("interface_name")
//              )
//              .select(
//                col("device_serial"),
//                col("org_id"),
//                col("venue_id"),
//                col("infra_id"),
//                col("infra_name"),
//                col("interface_name"),
//                col("clients"),
//                col("timestamp"),
//                col("static_vlan")
//              )
//              .withColumn(
//                "ipv4_Array",
//                col("clients.ipv4_addresses")
//              )
//              .withColumn(
//                "ipv6_Array",
//                col("clients.ipv6_addresses")
//              )
//              .withColumn(
//                "port",
//                when(
//                  col("clients.ports").isNotNull,
//                  concat_ws(",", col("clients.ports"))
//                ).otherwise(lit(null))
//              )
//              .withColumn(
//                "wired_dvlan_id",
//                col("clients.vlan_id")
//              )
//              .withColumn(
//                "ipv4_filtered",
//                expr("filter(ipv4_Array, x -> not(x rlike '^169\\.254\\..*'))")
//              )
//              .withColumn(
//                "ipv4_addresses_clients",
//                element_at(col("ipv4_filtered"), lit(1))
//              )
//              .withColumn(
//                "ipv6_addresses",
//                element_at(col("ipv6_Array"), lit(1))
//              )
//              .select(
//                col("device_serial"),
//                col("org_id"),
//                col("venue_id"),
//                col("infra_id"),
//                col("infra_name"),
//                col("interface_name"),
//                col("ipv4_addresses_clients"),
//                col("ipv4_Array"),
//                col("ipv4_filtered"),
//                col("ipv6_addresses"),
//                col("clients.mac"),
//                col("port"),
//                col("static_vlan"),
//                col("wired_dvlan_id"),
//                col("timestamp")
//              )
//              .select("*")
//
//            val ssidsDF = interfacesDF
//              .select(
//                col("timestamp"),
//                col("org_id"),
//                col("venue_id"),
//                col("infra_id"),
//                col("infra_name"),
//                col("device_serial"),
//                col("interface_name"),
//                explode(col("interfaces.ssids")).alias("ssids")
//              )
//              .alias("ssid_columns")
//              .join(
//                radiosDF.as("radiosDF"),
//                col("ssid_columns.ssids.phy") === radiosDF("phy") && col(
//                  "ssid_columns.device_serial"
//                ) === radiosDF("device_serial"),
//                "left_outer"
//              )
//              .withColumn("channel", col("radiosDF.channel"))
//              .withColumn("channel_width", col("radiosDF.channel_width"))
//              .select("ssid_columns.*", "channel", "channel_width")
//
//            val associationsDF = ssidsDF
//              .select(
//                col("timestamp"),
//                col("org_id"),
//                col("venue_id"),
//                col("infra_id"),
//                col("infra_name"),
//                col("device_serial"),
//                col("ssids.cloud-id").as("network_id"),
//                col("ssids.band").as("band"),
//                col("ssids.phy").as("phy"),
//                col("channel").as("channel"),
//                col("channel_width").as("channel_width"),
//                col("ssids.ssid").as("ssid"),
//                col("interface_name"),
//                explode(col("ssids.associations")).alias("associations")
//              )
//              .withColumn(
//                "mac_without_colon",
//                regexp_replace(col("associations.station"), ":", "")
//              )
//              .join(
//                mappingVendorMacDF.value,
//                substring(col("mac_without_colon"), 1, 6) === mappingVendorMacDF
//                  .value("mac_prefix"),
//                "left"
//              )
//              //              .withColumn(
//              //                "vendor", lit(null)
//              //              )
//              .withColumn(
//                "mac",
//                col("associations.station")
//              )
//              .withColumn("dynamic_vlan", col("associations.dynamic_vlan"))
//              .withColumn("rx_phy_rate", col("associations.rx_rate.bitrate"))
//              .withColumn("tx_phy_rate", col("associations.tx_rate.bitrate"))
//              .withColumn("aaa_server", col("associations.authserver"))
//              .withColumn("aaa_port", col("associations.authport"))
//              .withColumn("aaa_username", col("associations.aaa_username"))
//              .withColumn("aaa_replymsg", col("associations.aaa_replymsg"))
//              .withColumn("aaa_rtt", col("associations.roundtrip"))
//              .withColumn(
//                "aaa_radius_attributes",
//                col("associations.aaa_radius_attributes")
//              )
//              .select(
//                col("timestamp"),
//                col("org_id"),
//                col("venue_id"),
//                col("infra_id"),
//                col("infra_name"),
//                col("device_serial"),
//                col("interface_name"),
//                col("network_id"),
//                col("band"),
//                col("phy"),
//                col("rx_phy_rate"),
//                col("tx_phy_rate"),
//                col("channel"),
//                col("channel_width"),
//                col("associations.connected"),
//                col("associations.ipaddr_v4"),
//                col("associations.rssi"),
//                col("vendor"),
//                col("ssid"),
//                col("mac"),
//                col("dynamic_vlan"),
//                col("aaa_server"),
//                col("aaa_port"),
//                col("aaa_username"),
//                col("aaa_replymsg"),
//                col("aaa_rtt"),
//                col("aaa_radius_attributes")
//              )
//
//            // Clients full outer join with associations
//            val joinedDF = clientsDF
//              .as("clientsDF")
//              .join(
//                associationsDF.as("associationsDF"),
//                clientsDF("mac") === associationsDF("mac") && clientsDF(
//                  "device_serial"
//                ) === associationsDF("device_serial") && clientsDF(
//                  "interface_name"
//                ) === associationsDF("interface_name"),
//                "fullouter"
//              )
//              .select(
//                coalesce(
//                  col("clientsDF.interface_name"),
//                  col("associationsDF.interface_name")
//                ).alias("interface_name"),
//                coalesce(
//                  col("clientsDF.timestamp"),
//                  col("associationsDF.timestamp")
//                ).alias("timestamp"),
//                coalesce(col("clientsDF.org_id"), col("associationsDF.org_id"))
//                  .alias("org_id"),
//                coalesce(
//                  col("clientsDF.venue_id"),
//                  col("associationsDF.venue_id")
//                ).alias("venue_id"),
//                coalesce(
//                  col("clientsDF.infra_id"),
//                  col("associationsDF.infra_id")
//                ).alias("infra_id"),
//                coalesce(
//                  col("clientsDF.device_serial"),
//                  col("associationsDF.device_serial")
//                ).alias("device_serial"),
//                coalesce(
//                  col("associationsDF.dynamic_vlan"),
//                  col("clientsDF.wired_dvlan_id")
//                ).alias("dynamic_vlan"),
//                coalesce(
//                  col("associationsDF.infra_name"),
//                  col("clientsDF.infra_name")
//                ).alias("infra_name"),
//                col("network_id"),
//                col("band"),
//                col("phy"),
//                col("rx_phy_rate"),
//                col("tx_phy_rate"),
//                col("channel"),
//                col("channel_width"),
//                col("connected"),
//                col("rssi"),
//                col("associationsDF.vendor"),
//                col("ssid"),
//                col("associationsDF.mac"),
//                col("clientsDF.mac"),
//                coalesce(
//                  col("associationsDF.ipaddr_v4"),
//                  col("clientsDF.ipv4_addresses_clients")
//                ).alias("ipv4_addresses"),
//                col("ipv6_addresses"),
//                col("port"),
//                col("aaa_server"),
//                col("aaa_port"),
//                col("aaa_username"),
//                col("aaa_replymsg"),
//                col("aaa_rtt"),
//                col("aaa_radius_attributes")
//              )
//              .filter(
//                (col("clientsDF.mac").isNull && col(
//                  "associationsDF.mac"
//                ).isNotNull) || (col("port").contains("unknown") && col(
//                  "associationsDF.mac"
//                ).isNotNull) || (col("port").contains("LAN") && col(
//                  "associationsDF.mac"
//                ).isNull) || (col("port").contains("wlan") && col(
//                  "associationsDF.mac"
//                ).isNotNull) || (col("port").contains("LAN") && col(
//                  "associationsDF.mac"
//                ).isNotNull && col("clientsDF.mac").isNotNull)
//              )
//              .withColumn(
//                "client_type",
//                when(col("associationsDF.mac").isNotNull, lit("wireless"))
//                  .otherwise(when(col("port").contains("LAN"), lit("wired")))
//              )
//              .withColumn(
//                "client_mac",
//                coalesce(col("clientsDF.mac"), col("associationsDF.mac"))
//              )
//              .drop(col("associationsDF.mac"))
//              .drop(col("clientsDF.mac"))
//              .withColumn("userdevice_status", lit("connected"))
//              .withColumn("event_type", lit("client.join.pipeline"))
//              .withColumnRenamed("client_mac", "mac")
//
//            var joinedVlanDF = joinedDF
//              .as("joinedDF")
//              .join(
//                staticVlanDF.as("staticVlanDF"),
//                joinedDF("device_serial") === staticVlanDF(
//                  "serial"
//                ) && joinedDF("interface_name") === staticVlanDF(
//                  "interface_name"
//                ),
//                "left"
//              )
//              .withColumn(
//                "vlan_id",
//                coalesce(
//                  col("joinedDF.dynamic_vlan"),
//                  col("staticVlanDF.static_vlan")
//                ).alias("vlan_id")
//              )
//              .drop("serial")
//
//            val windowSpec =
//              Window.partitionBy("mac").orderBy(col("connected").asc)
//            val ghostRemovalDf = joinedVlanDF
//              .withColumn("row_number", row_number.over(windowSpec))
//              .where("row_number == 1")
//
//            var onlineDF = ghostRemovalDf
//              .groupBy(col("mac"))
//              .agg(
//                last(col("timestamp")).alias("timestamp"),
//                last(col("org_id")).alias("org_id"),
//                last(col("venue_id")).alias("venue_id"),
//                last(col("infra_id")).alias("infra_id"),
//                last(col("infra_name")).alias("infra_name"),
//                last(col("device_serial")).alias("device_serial"),
//                last(col("userdevice_status")).alias("userdevice_status"),
//                last(col("network_id")).alias("network_id"),
//                last(col("band")).alias("band"),
//                last(col("phy")).alias("phy"),
//                last(col("rx_phy_rate")).alias("rx_phy_rate"),
//                last(col("tx_phy_rate")).alias("tx_phy_rate"),
//                last(col("channel")).alias("channel"),
//                last(col("channel_width")).alias("channel_width"),
//                last(col("connected")).alias("connected"),
//                last(col("rssi")).alias("rssi"),
//                last(col("vendor")).alias("vendor"),
//                last(col("ssid")).alias("ssid"),
//                last(col("ipv4_addresses")).alias("ipv4_addresses"),
//                last(col("ipv6_addresses")).alias("ipv6_addresses"),
//                last(col("client_type")).alias("client_type"),
//                last(col("event_type")).alias("event_type"),
//                last(col("port")).alias("port"),
//                last(col("static_vlan")).alias("static_vlan"),
//                last(col("dynamic_vlan")).alias("dynamic_vlan"),
//                last(col("vlan_id")).alias("vlan_id"),
//                last(col("aaa_server")).alias("aaa_server"),
//                last(col("aaa_port")).alias("aaa_port"),
//                last(col("aaa_username")).alias("aaa_username"),
//                last(col("aaa_replymsg")).alias("aaa_replymsg"),
//                last(col("aaa_rtt")).alias("aaa_rtt"),
//                last(col("aaa_radius_attributes"))
//                  .alias("aaa_radius_attributes")
//              )
//
//            // AAA Radius Attributes
//            onlineDF = onlineDF
//              .withColumn(
//                "aaa_attributes",
//                when(
//                  col("aaa_radius_attributes").isNotNull,
//                  getAttributeNameUDF(col("aaa_radius_attributes"))
//                )
//                  .otherwise(lit(null))
//              )
//              .withColumn(
//                "aaa_vlan_id",
//                when(
//                  col("aaa_attributes").isNotNull,
//                  extractTunnelGroupIdUDF(col("aaa_attributes"))
//                )
//                  .otherwise(lit(null))
//              )
//              .drop(col("aaa_radius_attributes"))
//
//            val drcTable = "public.device_realtime_clients_new"
//            val drcDF: DataFrame =
//              sparkClient.read.jdbc(jdbcUrl, drcTable, connectionProperties)
//            drcDF.createOrReplaceTempView("drc_table")
//
//            val drcSnapShot = sparkClient.sql(
//              s"SELECT mac, device_serial, org_id, venue_id, infra_id, ssid, band, channel, rssi, client_type, vlan_id as vlan, case when client_type = 'wired' then port else null end as port FROM drc_table WHERE userdevice_status = 'connected' and (infra_id != -1 or infra_id is null) and NOW() - last_status_at > interval '1 minute' and device_serial in ($onlineDeviceSerialsString)"
//            )
//            val macLookupTable = "userdevice_lookup"
//            val nickNameDF: DataFrame = sparkClient.read
//              .jdbc(jdbcUrl, macLookupTable, connectionProperties)
//            nickNameDF.createOrReplaceTempView("nickname_table")
//            val nickNameSnapShot = sparkClient.sql(
//              "SELECT client_name, mac, org_id FROM nickname_table"
//            )
//
//            val currentOnlineClientsDF = onlineDF
//              .as("onlineDF")
//              .join(
//                drcSnapShot.as("drcSnapShot"),
//                onlineDF("mac") === drcSnapShot("mac") && onlineDF(
//                  "device_serial"
//                ) === drcSnapShot("device_serial"),
//                "left_anti"
//              )
//              .select(
//                col("onlineDF.mac"),
//                col("onlineDF.timestamp"),
//                col("onlineDF.org_id"),
//                col("onlineDF.venue_id"),
//                col("onlineDF.infra_id"),
//                col("onlineDF.infra_name"),
//                col("onlineDF.device_serial"),
//                col("onlineDF.network_id"),
//                col("onlineDF.band"),
//                col("onlineDF.rx_phy_rate"),
//                col("onlineDF.tx_phy_rate"),
//                col("onlineDF.channel"),
//                col("onlineDF.channel_width"),
//                col("onlineDF.connected"),
//                col("onlineDF.rssi"),
//                col("onlineDF.vendor"),
//                col("onlineDF.ssid"),
//                col("onlineDF.ipv4_addresses"),
//                col("onlineDF.ipv6_addresses"),
//                col("onlineDF.client_type"),
//                col("onlineDF.port"),
//                col("onlineDF.vlan_id"),
//                col("onlineDF.aaa_server"),
//                col("onlineDF.aaa_port"),
//                col("onlineDF.aaa_username"),
//                col("onlineDF.aaa_replymsg"),
//                col("onlineDF.aaa_rtt")
//              )
//
//            val currentOnlineDF = currentOnlineClientsDF
//              .as("currentOnlineClientsDF")
//              .join(
//                nickNameSnapShot.as("nickNameSnapShot"),
//                currentOnlineClientsDF("mac") === nickNameSnapShot(
//                  "mac"
//                ) && currentOnlineClientsDF("org_id") === nickNameSnapShot(
//                  "org_id"
//                ),
//                "left_outer"
//              )
//              .select(
//                "currentOnlineClientsDF.*",
//                "nickNameSnapShot.client_name"
//              )
//
//            val offlineDF = drcSnapShot
//              .as("drcSnapShot")
//              .join(
//                onlineDF.as("onlineDF"),
//                drcSnapShot("mac") === onlineDF("mac") && drcSnapShot(
//                  "org_id"
//                ) === onlineDF("org_id"),
//                "left"
//              )
//              .where(col("onlineDF.mac").isNull)
//              .select(
//                "drcSnapshot.mac",
//                "drcSnapshot.device_serial",
//                "drcSnapshot.org_id",
//                "drcSnapshot.venue_id",
//                "drcSnapshot.infra_id",
//                "drcSnapshot.client_type",
//                "drcSnapshot.port",
//                "drcSnapshot.vlan",
//                "drcSnapshot.ssid",
//                "drcSnapshot.band",
//                "drcSnapshot.channel",
//                "drcSnapshot.rssi"
//              )
//              .withColumn("timestamp", current_timestamp())
//
//            onlineDF.write
//              .mode("append")
//              .jdbc(jdbcUrl, "client_historical_state", connectionProperties)
//
////            onlineDF.show()
//            val online = updateOnlineClient(onlineDF, currentOnlineDF)
////            offlineDF.show()
//            val offline = updateOfflineClient(offlineDF)
//
//            val payloadToProcessSize = SizeEstimator.estimate(payloadToProcess)
//            val interfacesDFSize = SizeEstimator.estimate(interfacesDF)
//
//            println(s"Size of PayloadToProcess DF: ", payloadToProcessSize)
//            println(s"Size of interfaces DF: ", interfacesDFSize)
//
//            payloadToProcess.unpersist(blocking = true)
//            interfacesDF.unpersist(blocking = true)
//            val totalTime = System.currentTimeMillis - before
//            println(s"Time taken by batch AP $batchId: " + totalTime)
//          }
//        } catch {
//          case e: Exception =>
//            println(s"Error processing batch AP $batchId: ${e.getMessage}")
//            println(s"Stack Trace batch AP $batchId:")
//            e.printStackTrace()
//        }
//      })
//      .start()
//
//    switchDFWriteStream.awaitTermination()
//    accessPointDFWriteStream.awaitTermination()
//  }
//}
