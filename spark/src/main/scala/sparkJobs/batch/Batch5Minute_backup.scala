//package shasta.telemetry.datapipeline;
//package sparkJobs.batch
//
//import configManager.AppConfig
//
//import org.apache.spark.sql.{DataFrame, Row}
//import org.apache.spark.sql.functions.{col, from_json, from_unixtime, hour, lit, lower, to_date}
//import org.apache.spark.sql.streaming.Trigger
//import org.apache.spark.sql.types.{ByteType, StructType, TimestampType}
//import org.apache.spark.storage.StorageLevel.MEMORY_AND_DISK_SER
//import shasta.telemetry.datapipeline.configManager.Schemas._
//import shasta.telemetry.datapipeline.sparkJobs.batch.batchTransformations.{aggregateInfraInterfaces5Minutes, aggregateInfraNetworks5Minutes, aggregateInfraRadios5Minutes, aggregateInfraStatistics5Minutes, aggregateInfraStatus5Minutes, aggregateInfraTraffic5Minutes, aggregateInfraUserdevices5Minutes}
//import shasta.telemetry.datapipeline.utilsManager.CustomUtils.{generateTableName, getTablePrefix}
//import shasta.telemetry.datapipeline.utilsManager.SparkManager
//
//import java.time.ZoneOffset
//import java.time.format.DateTimeFormatter
//import java.time.LocalDateTime
//import java.util.Properties;
//
//object Batch5Minute_backup extends AppConfig {
//  private final val deltalakeCheckpointPrefix: String = DELTALAKE_CHECKPOINT_PREFIX
//  val TABLE_PREFIX: String = getTablePrefix
//
//  private val infraStatusTableName: String = generateTableName(BRONZE_BUCKET, TIME_PREFIX_5M, TABLE_PREFIX, "infra_connection_stats")
//  private val unitStatsTableName: String = generateTableName(BRONZE_BUCKET, TIME_PREFIX_5M, TABLE_PREFIX, "infra_unit_stats")
//  private val radioStatsTableName: String = generateTableName(BRONZE_BUCKET, TIME_PREFIX_5M, TABLE_PREFIX, "infra_radio_stats")
//  private val interfacesStatsTableName: String = generateTableName(BRONZE_BUCKET, TIME_PREFIX_5M, TABLE_PREFIX, "infra_interfaces_stats")
//  private val ssidsStatsTableName: String = generateTableName(BRONZE_BUCKET, TIME_PREFIX_5M, TABLE_PREFIX, "infra_ssids_stats")
//  private val linkstateStatsTableName: String = generateTableName(BRONZE_BUCKET, TIME_PREFIX_5M, TABLE_PREFIX, "infra_link_state_stats")
//  private val userdeviceStatsTableName: String = generateTableName(BRONZE_BUCKET, TIME_PREFIX_5M, TABLE_PREFIX, "infra_userdevice_stats")
//
//  private val orgStateTableName: String = generateTableName(BRONZE_BUCKET, TIME_PREFIX_5M, TABLE_PREFIX, "org_state")
//  private val venueStateTableName: String = generateTableName(BRONZE_BUCKET, TIME_PREFIX_5M, TABLE_PREFIX, "venue_state")
//  private val infraStateTableName: String = generateTableName(BRONZE_BUCKET, TIME_PREFIX_5M, TABLE_PREFIX, "infra_state")
//
//  private val kafkaCheckpointLocation: String = "s3a://" + CODEBASE_BUCKET + "/kafka_checkpoints/" + TIME_PREFIX_5M + "_checkpoint"
//
//  val connectionProperties = new Properties()
//  connectionProperties.setProperty("user", DATABASE_USER)
//  connectionProperties.setProperty("password", DATABASE_PASSWORD)
//  connectionProperties.setProperty("Driver", "org.postgresql.Driver")
//  connectionProperties.setProperty("serverTimezone", "UTC")
//
//  private def writeBatchToDeltaLake(dfToWrite: DataFrame, tablePath: String): Unit = {
//    dfToWrite
//      .write
//      .format("delta")
//      .mode("append")
//      .partitionBy("dt", "hr")
//      .option("mergeSchema", "true")
//      .option("checkpointLocation", tablePath + deltalakeCheckpointPrefix)
//      .save(tablePath)
//  }
//
//  def writeBatchToDatabase(dfToWrite: DataFrame, tableName: String): Unit = {
//    println("Writing in database for table: ", tableName)
//    dfToWrite
//      .write
//      .mode("append")
//      .jdbc(DATABASE_URL, tableName, connectionProperties)
//  }
//
//  def main(args: Array[String]): Unit = {
//    val sparkManagerObject = new SparkManager()
//    val sparkClient = sparkManagerObject.getOrCreateSparkSession()
//    val connectionProperties = new Properties()
//    connectionProperties.setProperty("user", DATABASE_USER)
//    connectionProperties.setProperty("password", DATABASE_PASSWORD)
//    connectionProperties.setProperty("Driver", "org.postgresql.Driver")
//    connectionProperties.setProperty("serverTimezone", "UTC")
//
//    val timestampFormatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")
//    val currentTimestamp = LocalDateTime.now(ZoneOffset.UTC).format(timestampFormatter)
//
//    // Spark stream initiated for kafka state topic
//    val kafkaStreamState = sparkClient
//      .readStream
//      .format(
//        "kafka"
//      )
//      .option(
//        "kafka.bootstrap.servers", KAFKA_URL
//      )
//      .option(
//        "subscribe", STATE_TOPIC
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
//        "groupIdPrefix", "spark5m_state_"
//      )
//      .option(
//        "maxOffsetsPerTrigger", 100000
//      )
//      .load()
//      .select(
//        from_json(col("value").cast("string"), STATE_SCHEMA).alias("state_data")
//      )
//      .select(
//        col("state_data.payload.cloud-header.shasta-org").alias("org_id"),
//        col("state_data.payload.cloud-header.shasta-venue").alias("venue_id"),
//        col("state_data.payload.cloud-header.shasta-infra").alias("infra_id"),
//        col("state_data.payload.cloud-header.shasta-infra-category").alias("infra_category"),
//        col("state_data.payload.state").alias("state"),
//        lower(col("state_data.payload.serial")).alias("device_serial")
//      )
//      .withColumn(
//        "timestamp",
//        from_unixtime(col("state.unit.localtime"))
//      )
//      .withColumn("dt", to_date(col("timestamp")))
//
//    // Spark stream initiated for kafka connection topic
//    val kafkaStreamConnection = sparkClient
//      .readStream
//      .format(
//        "kafka"
//      )
//      .option(
//        "kafka.bootstrap.servers", KAFKA_URL
//      )
//      .option(
//        "subscribe", CONNECTION_TOPIC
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
//        "groupIdPrefix", "spark5m_connection_"
//      )
//      .option(
//        "maxOffsetsPerTrigger", 100000
//      )
//      .load()
//      .select(
//        from_json(col("value").cast("string"), KAFKA_RAW_SCHEMA).alias("data")
//      )
//      .select(
//        col("data.payload")
//      )
//
//    val stateWriteStream = kafkaStreamState.writeStream
//      .trigger(Trigger.AvailableNow())
//      //      .trigger(Trigger.ProcessingTime("20 seconds"))
//      .foreachBatch((batchDF: DataFrame, batchId: Long) => {
//        if (!batchDF.isEmpty) {
//          println("total", batchDF.count())
//          println("State payloads found at: ", LocalDateTime.now())
//          batchDF.persist(MEMORY_AND_DISK_SER)
//
//          val aggregatedInfraUnitDF = aggregateInfraStatistics5Minutes(batchDF).coalesce(1)
//          val aggregatedInfraLinkStateDF = aggregateInfraTraffic5Minutes(batchDF).coalesce(1)
//          val aggregatedInfraRadiosDF = aggregateInfraRadios5Minutes(batchDF).coalesce(1)
//          val aggregatedInfraSSIDDF = aggregateInfraNetworks5Minutes(batchDF).coalesce(1)
//          val aggregatedInfraInterfacesDF = aggregateInfraInterfaces5Minutes(batchDF).coalesce(1)
//          val aggregatedInfraUserDevicesDF = aggregateInfraUserdevices5Minutes(batchDF).coalesce(1)
//
//          aggregatedInfraUnitDF.persist(MEMORY_AND_DISK_SER)
//          aggregatedInfraLinkStateDF.persist(MEMORY_AND_DISK_SER)
//          aggregatedInfraRadiosDF.persist(MEMORY_AND_DISK_SER)
//          aggregatedInfraSSIDDF.persist(MEMORY_AND_DISK_SER)
//          aggregatedInfraInterfacesDF.persist(MEMORY_AND_DISK_SER)
//          aggregatedInfraUserDevicesDF.persist(MEMORY_AND_DISK_SER)
//
//          aggregatedInfraUnitDF.show(100, truncate = false)
//          aggregatedInfraLinkStateDF.show(100, truncate = false)
//          aggregatedInfraRadiosDF.show(100, truncate = false)
//          aggregatedInfraSSIDDF.show(100, truncate = false)
//          aggregatedInfraInterfacesDF.show(100, truncate = false)
//          aggregatedInfraUserDevicesDF.show(100, truncate = false)
//
//          writeBatchToDeltaLake(aggregatedInfraUnitDF, unitStatsTableName)
//          writeBatchToDeltaLake(aggregatedInfraRadiosDF, radioStatsTableName)
//          writeBatchToDeltaLake(aggregatedInfraSSIDDF, ssidsStatsTableName)
//          writeBatchToDeltaLake(aggregatedInfraInterfacesDF, interfacesStatsTableName)
//          writeBatchToDeltaLake(aggregatedInfraLinkStateDF, linkstateStatsTableName)
//          writeBatchToDeltaLake(aggregatedInfraUserDevicesDF, userdeviceStatsTableName)
//
//          aggregatedInfraUnitDF.unpersist()
//          aggregatedInfraLinkStateDF.unpersist()
//          aggregatedInfraRadiosDF.unpersist()
//          aggregatedInfraSSIDDF.unpersist()
//          aggregatedInfraInterfacesDF.unpersist()
//          aggregatedInfraUserDevicesDF.unpersist()
//          batchDF.unpersist()
//          batchDF.rdd.unpersist(blocking = true)
//          println("processing completed for state batch at: ", LocalDateTime.now())
//        }
//      })
//      .option(
//        "checkpointLocation",
//        kafkaCheckpointLocation + "/state_topic2"
//      )
//      .start()
//
//    val connectionWriteStream = kafkaStreamConnection.writeStream
//      .trigger(Trigger.AvailableNow())
//      //      .trigger(Trigger.ProcessingTime("20 seconds"))
//      .foreachBatch((batchDF: DataFrame, batchId: Long) => {
//        if (!batchDF.isEmpty) {
//          println("Connection payloads found at: ", LocalDateTime.now())
//          batchDF.persist(MEMORY_AND_DISK_SER)
//          val aggregatedInfraConnectionDF = aggregateInfraStatus5Minutes(batchDF).coalesce(1)
//          aggregatedInfraConnectionDF.persist(MEMORY_AND_DISK_SER)
//
//          aggregatedInfraConnectionDF.show(1, truncate = false)
//
//          writeBatchToDeltaLake(aggregatedInfraConnectionDF, infraStatusTableName)
//
//          aggregatedInfraConnectionDF.unpersist()
//          batchDF.unpersist()
//          batchDF.rdd.unpersist(blocking = true)
//          println("processing completed for connection batch at: ", LocalDateTime.now())
//        }
//      })
//      .option(
//        "checkpointLocation",
//        kafkaCheckpointLocation + "/connection_topic2"
//      )
//      .start()
//
//    stateWriteStream.awaitTermination()
//    connectionWriteStream.awaitTermination()
//
//
//    /*
//      ******************************************************************************************************************
//      * Organization State DataFrame (From Database)
//      ******************************************************************************************************************
//    */
//    val orgStateQuery =
//      """(
//        |select org_id, display_name as org_name, org_type_id, parent_org_id as org_parent_id, state, children
//        |from public."Organization" where is_active = true
//        |) AS org_table""".stripMargin
//
//    val orgSateDBSnapshot = sparkClient
//      .read
//      .jdbc(DATABASE_URL, orgStateQuery, connectionProperties)
//
//    val orgStateDF = orgSateDBSnapshot
//      .withColumn(
//        "ts",
//        lit(currentTimestamp).cast(TimestampType)
//      )
//      .select(
//        to_date(col("ts")).alias("dt"),
//        hour(col("ts")).cast(ByteType).alias("hr"),
//        col("*")
//      )
//    orgStateDF.show(100)
//    /*
//      ******************************************************************************************************************
//      * Venue State DataFrame (From Database)
//      ******************************************************************************************************************
//    */
//    val venueStateQuery =
//      """(
//        |select org_id, venue_id, name as venue_name, venue_type as venue_type_id, parent_venue_id as venue_parent_id, default_venue as is_default, state, children
//        |from public."Venue" where is_active = true
//        |) AS venue_table""".stripMargin
//
//    val venueStateDBSnapshot = sparkClient
//      .read
//      .jdbc(DATABASE_URL, venueStateQuery, connectionProperties)
//
//    val venueStateDF = venueStateDBSnapshot
//      .withColumn(
//        "ts",
//        lit(currentTimestamp).cast(TimestampType)
//      )
//      .select(
//        to_date(col("ts")).alias("dt"),
//        hour(col("ts")).cast(ByteType).alias("hr"),
//        col("*")
//      )
//    venueStateDF.show(100)
//
//    /*
//      ******************************************************************************************************************
//      * Infrastructure State DataFrame (From Database)
//      ******************************************************************************************************************
//    */
//    val infraStateQuery =
//      """(
//        |select org_id, venue_id, infra_item_id as infra_id, serial_number as device_serial, infra_display_name as infra_name, infra_category, infra_type_id, type as infra_type, real_infra as is_real
//        |from public."Infrastructure" where is_active = true
//        |) AS infra_table""".stripMargin
//
//    val infraStateDBSnapshot = sparkClient
//      .read
//      .jdbc(DATABASE_URL, infraStateQuery, connectionProperties)
//
//    val infraStateDF = infraStateDBSnapshot
//      .withColumn(
//        "ts",
//        lit(currentTimestamp).cast(TimestampType)
//      )
//      .select(
//        to_date(col("ts")).alias("dt"),
//        hour(col("ts")).cast(ByteType).alias("hr"),
//        col("*")
//      )
//
//    infraStateDF.show(100)
//
//    orgStateDF.printSchema()
//    venueStateDF.printSchema()
//    infraStateDF.printSchema()
//    writeBatchToDeltaLake(orgStateDF, orgStateTableName)
//    writeBatchToDeltaLake(venueStateDF, venueStateTableName)
//    writeBatchToDeltaLake(infraStateDF, infraStateTableName)
//
//    val lastTimestamp = LocalDateTime.now(ZoneOffset.UTC).format(timestampFormatter)
//    val sparkJobId = "job_5_minute"
//
//    val jobExecutionRecord = Seq(Row(currentTimestamp, lastTimestamp, sparkJobId))
//
//    var jobExecutionRecordDF = sparkClient.createDataFrame(
//      sparkClient.sparkContext.parallelize(jobExecutionRecord),
//      StructType(JOB_EXECUTION_RECORD_SCHEMA)
//    )
//
//    jobExecutionRecordDF = jobExecutionRecordDF
//      .withColumn(
//        "execution_started_at",
//        col("execution_started_at").cast(TimestampType)
//      )
//      .withColumn(
//        "execution_completed_at",
//        col("execution_completed_at").cast(TimestampType)
//      )
//
//    jobExecutionRecordDF.show()
//    writeBatchToDatabase(jobExecutionRecordDF, "spark_execution_history")
//  }
//}
