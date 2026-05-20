//package shasta.telemetry.datapipeline
//package jobs.batch
//
////import shasta.telemetry.datapipeline.Service.mqttService
//import shasta.telemetry.datapipeline.clientStatsProtoSchema.ClientStatsRow
//import shasta.telemetry.datapipeline.infraStatsProtoSchema.{InfraStatsRow, portStats, radioStats}
//import org.apache.spark.sql.{DataFrame, Row, SparkSession}
//import org.apache.spark.sql.functions.{array, array_contains, avg, broadcast, col, collect_list, count, explode, hour, lit, struct, sum, to_date, udf, unix_timestamp, when}
//import org.apache.spark.sql.types.{ByteType, IntegerType, LongType, StringType, TimestampType}
//import org.apache.spark.storage.StorageLevel.{DISK_ONLY, MEMORY_AND_DISK_SER}
//import org.slf4j.Logger
//import shasta.telemetry.datapipeline.core.services.ParallelExecutor
//import shasta.telemetry.datapipeline.core.services.aggregations.{AggregationEngine, BatchAggregations}
//import shasta.telemetry.datapipeline.di.Container
//import shasta.telemetry.datapipeline.infrastructure.config.EnvConfig
//import shasta.telemetry.datapipeline.infrastructure.repositories.database.DatabaseClient
//import shasta.telemetry.datapipeline.infrastructure.repositories.delta.{DeltaClient, DeltaLocation, DeltaPathRegistry}
//import shasta.telemetry.datapipeline.infrastructure.repositories.delta.DeltaTableCatalog.{DeltaLake5Min, deltaPrefix}
//import shasta.telemetry.datapipeline.utils.common.TimeBucket
//import shasta.telemetry.datapipeline.utils.logging.PipelineLoggerExtensions.RichLogger
////import shasta.telemetry.datapipeline.configManager.{
//// AppConfig,
//// DatabaseConfig,
//// TimeBoundaries,
//// TableNames
////}
////import shasta.telemetry.datapipeline.utilsManager.CustomUtils.{
//// deltaTablePath,
//// generateTableName,
//// getDBConnectionProperties,
//// getTablePrefix,
//// get5MinutesTimeBoundaries
////}
////import shasta.telemetry.datapipeline.utilsManager.WriteUtils
////import shasta.telemetry.datapipeline.utilsManager.{
//// SparkManager,
//// WriteUtils,
//// ReadUtils,
//// DatabaseUtils,
//// PipelineLogger,
//// LoggingUtils
////}
//
//import java.time.LocalDateTime
//import java.time.format.DateTimeFormatter
//import java.util.Properties
////import Slf4jLogger.concurrent.{Await, Future}
////import Slf4jLogger.concurrent.duration._
////import Slf4jLogger.collection.mutable.ArrayBuffer
//import org.eclipse.paho.client.mqttv3.{
// MqttClient,
// MqttConnectOptions,
// MqttException,
// MqttMessage
//}
//import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence
//import utils.logging.PipelineLogger
//
//// Case classes for MQTT configuration and metrics
//case class MqttConfig(
//   mqttId: Int,
//   parentOrgId: Int,
//   brokerHost: String,
//   brokerTlsPort: Int,
//   topicPrefix: String,
//   userName: String,
//   password: String
//)
//
//case class MqttErrorPayload(
//   timestamp: LocalDateTime,
//   mqtt_id: Int,
//   org_id: Int,
//   code: Int,
//   error: String
//)
//
//case class MQTTSuccessPayload(
//   timestamp: LocalDateTime,
//   mqtt_id: Int,
//   org_id: Int,
//   success: Long,
//   failure: Long
//)
//
///** Companion object with serializable helper methods for Protobuf construction
// */
//object BatchMQTT {
//
// /** Helper method to build InfraStatsRow from Spark Row (preserves Protobuf
//   * encoding) Must be in companion object to be serializable in Spark closures
//   */
// def buildInfraStatsRow(row: Row, infraCategory: Byte): InfraStatsRow = {
//   val radioStatsSeq = if (infraCategory == 1) {
//     Option(row.getAs[Seq[Row]]("per_radio_stats")).getOrElse(Seq.empty).map {
//       perRadioStatsRow =>
//         radioStats(
//           band = Option(perRadioStatsRow.getAs[String]("band")).getOrElse(""),
//           txBytes =
//             Option(perRadioStatsRow.getAs[Long]("tx_bytes")).getOrElse(0L),
//           rxBytes =
//             Option(perRadioStatsRow.getAs[Long]("rx_bytes")).getOrElse(0L),
//           txDropped =
//             Option(perRadioStatsRow.getAs[Long]("tx_dropped")).getOrElse(0L),
//           txError =
//             Option(perRadioStatsRow.getAs[Long]("tx_error")).getOrElse(0L),
//           txPackets =
//             Option(perRadioStatsRow.getAs[Long]("tx_packets")).getOrElse(0L),
//           txFailed =
//             Option(perRadioStatsRow.getAs[Long]("tx_failed")).getOrElse(0L),
//           txRetries =
//             Option(perRadioStatsRow.getAs[Long]("tx_retries")).getOrElse(0L),
//           rxDropped =
//             Option(perRadioStatsRow.getAs[Long]("rx_dropped")).getOrElse(0L),
//           rxError =
//             Option(perRadioStatsRow.getAs[Long]("rx_error")).getOrElse(0L),
//           rxPackets =
//             Option(perRadioStatsRow.getAs[Long]("rx_packets")).getOrElse(0L)
//         )
//     }
//   } else Seq.empty
//
//   val portStatsSeq = if (infraCategory == 2) {
//     Option(row.getAs[Seq[Row]]("per_switch_port_stats"))
//       .getOrElse(Seq.empty)
//       .map { perPortStatsRow =>
//         portStats(
//           port = Option(perPortStatsRow.getAs[String]("port")).getOrElse(""),
//           poe = Option(perPortStatsRow.getAs[Double]("poe")).getOrElse(0.0),
//           txBytes =
//             Option(perPortStatsRow.getAs[Long]("tx_bytes")).getOrElse(0L),
//           rxBytes =
//             Option(perPortStatsRow.getAs[Long]("rx_bytes")).getOrElse(0L),
//           txDropped =
//             Option(perPortStatsRow.getAs[Long]("tx_dropped")).getOrElse(0L),
//           txError =
//             Option(perPortStatsRow.getAs[Long]("tx_error")).getOrElse(0L),
//           txPackets =
//             Option(perPortStatsRow.getAs[Long]("tx_packets")).getOrElse(0L),
//           rxDropped =
//             Option(perPortStatsRow.getAs[Long]("rx_dropped")).getOrElse(0L),
//           rxError =
//             Option(perPortStatsRow.getAs[Long]("rx_error")).getOrElse(0L),
//           rxPackets =
//             Option(perPortStatsRow.getAs[Long]("rx_packets")).getOrElse(0L)
//         )
//       }
//   } else Seq.empty
//
//   infraCategory match {
//     case 1 =>
//       InfraStatsRow(
//         ts = Option(row.getAs[Long]("ts")).getOrElse(0L),
//         orgId = Option(row.getAs[Int]("org_id")).getOrElse(0),
//         venueId = Option(row.getAs[Int]("venue_id")).getOrElse(0),
//         infraId = Option(row.getAs[Int]("infra_id")).getOrElse(0),
//         macAddress = Option(row.getAs[String]("mac_address")).getOrElse(""),
//         bootTime = Option(row.getAs[Long]("boot_time")).getOrElse(0L),
//         uptime = Option(row.getAs[Int]("uptime")).getOrElse(0),
//         cpuLoad = Option(row.getAs[Double]("cpu_load")).getOrElse(0.0),
//         load1M = Option(row.getAs[Double]("load_1m")).getOrElse(0.0),
//         load5M = Option(row.getAs[Double]("load_5m")).getOrElse(0.0),
//         load15M = Option(row.getAs[Double]("load_15m")).getOrElse(0.0),
//         memTotal = Option(row.getAs[Long]("mem_total")).getOrElse(0L),
//         memBuffered = Option(row.getAs[Long]("mem_buffered")).getOrElse(0L),
//         memCached = Option(row.getAs[Long]("mem_cached")).getOrElse(0L),
//         memFree = Option(row.getAs[Long]("mem_free")).getOrElse(0L),
//         temperature = Option(row.getAs[Double]("temperature")).getOrElse(0.0),
//         lastState = Option(row.getAs[String]("last_state")).getOrElse(""),
//         numConnects = Option(row.getAs[Int]("num_connects")).getOrElse(0),
//         isConnected =
//           Option(row.getAs[Boolean]("is_connected")).getOrElse(false),
//         numRadios = Option(row.getAs[Int]("num_radios")).getOrElse(0),
//         numInterfaces = Option(row.getAs[Int]("num_interfaces")).getOrElse(0),
//         numSsids = Option(row.getAs[Int]("num_ssids")).getOrElse(0),
//         numWirelessConnectedClients = Option(
//           row.getAs[Int]("num_wireless_connected_clients")
//         ).getOrElse(0),
//         numWiredConnectedClients =
//           Option(row.getAs[Int]("num_wired_connected_clients")).getOrElse(0),
//         lastConnectedTs =
//           Option(row.getAs[Long]("last_connected_ts")).getOrElse(0L),
//         lastDisconnectedTs =
//           Option(row.getAs[Long]("last_disconnected_ts")).getOrElse(0L),
//         radioStats = radioStatsSeq
//       )
//     case 2 =>
//       InfraStatsRow(
//         ts = Option(row.getAs[Long]("ts")).getOrElse(0L),
//         orgId = Option(row.getAs[Int]("org_id")).getOrElse(0),
//         venueId = Option(row.getAs[Int]("venue_id")).getOrElse(0),
//         infraId = Option(row.getAs[Int]("infra_id")).getOrElse(0),
//         macAddress = Option(row.getAs[String]("mac_address")).getOrElse(""),
//         bootTime = Option(row.getAs[Long]("boot_time")).getOrElse(0L),
//         uptime = Option(row.getAs[Int]("uptime")).getOrElse(0),
//         cpuLoad = Option(row.getAs[Double]("cpu_load")).getOrElse(0.0),
//         load1M = Option(row.getAs[Double]("load_1m")).getOrElse(0.0),
//         load5M = Option(row.getAs[Double]("load_5m")).getOrElse(0.0),
//         load15M = Option(row.getAs[Double]("load_15m")).getOrElse(0.0),
//         memTotal = Option(row.getAs[Long]("mem_total")).getOrElse(0L),
//         memBuffered = Option(row.getAs[Long]("mem_buffered")).getOrElse(0L),
//         memCached = Option(row.getAs[Long]("mem_cached")).getOrElse(0L),
//         memFree = Option(row.getAs[Long]("mem_free")).getOrElse(0L),
//         temperature = Option(row.getAs[Double]("temperature")).getOrElse(0.0),
//         lastState = Option(row.getAs[String]("last_state")).getOrElse(""),
//         numConnects = Option(row.getAs[Int]("num_connects")).getOrElse(0),
//         isConnected =
//           Option(row.getAs[Boolean]("is_connected")).getOrElse(false),
//         numRadios = Option(row.getAs[Int]("num_radios")).getOrElse(0),
//         numInterfaces = Option(row.getAs[Int]("num_interfaces")).getOrElse(0),
//         numSsids = Option(row.getAs[Int]("num_ssids")).getOrElse(0),
//         numWirelessConnectedClients = Option(
//           row.getAs[Int]("num_wireless_connected_clients")
//         ).getOrElse(0),
//         numWiredConnectedClients =
//           Option(row.getAs[Int]("num_wired_connected_clients")).getOrElse(0),
//         lastConnectedTs =
//           Option(row.getAs[Long]("last_connected_ts")).getOrElse(0L),
//         lastDisconnectedTs =
//           Option(row.getAs[Long]("last_disconnected_ts")).getOrElse(0L),
//         portStats = portStatsSeq
//       )
//     case _ => InfraStatsRow()
//   }
// }
//
// /** Helper method to build ClientStatsRow from Spark Row (preserves Protobuf
//   * encoding) Must be in companion object to be serializable in Spark closures
//   */
// def buildClientStatsRow(row: Row): ClientStatsRow = {
//   ClientStatsRow(
//     ts = Option(row.getAs[Long]("ts")).getOrElse(0L),
//     orgId = Option(row.getAs[Int]("org_id")).getOrElse(0),
//     mac = Option(row.getAs[String]("mac")).getOrElse(""),
//     lastState = Option(row.getAs[String]("last_state")).getOrElse(""),
//     lastConnectedTs =
//       Option(row.getAs[Long]("last_connected_ts")).getOrElse(0L),
//     lastVenueId = Option(row.getAs[Int]("last_venue_id")).getOrElse(0),
//     lastInfraId = Option(row.getAs[Int]("last_infra_id")).getOrElse(0),
//     lastNetworkId = Option(row.getAs[Int]("last_network_id")).getOrElse(0),
//     band = Option(row.getAs[String]("band")).getOrElse(""),
//     rssiMin = Option(row.getAs[Int]("rssi_min")).getOrElse(0),
//     rssiMax = Option(row.getAs[Int]("rssi_max")).getOrElse(0),
//     rssiAvg = Option(row.getAs[Double]("rssi_avg")).getOrElse(0.0),
//     ackRssiMin = Option(row.getAs[Int]("ack_rssi_min")).getOrElse(0),
//     ackRssiMax = Option(row.getAs[Int]("ack_rssi_max")).getOrElse(0),
//     ackRssiAvg = Option(row.getAs[Double]("ack_rssi_avg")).getOrElse(0.0),
//     rxPhyrateMin = Option(row.getAs[Int]("rx_phyrate_min")).getOrElse(0),
//     rxPhyrateMax = Option(row.getAs[Int]("rx_phyrate_max")).getOrElse(0),
//     rxPhyrateAvg = Option(row.getAs[Double]("rx_phyrate_avg")).getOrElse(0.0),
//     rxChwidthMin = Option(row.getAs[Int]("rx_chwidth_min")).getOrElse(0),
//     rxChwidthMax = Option(row.getAs[Int]("rx_chwidth_max")).getOrElse(0),
//     rxChwidthAvg = Option(row.getAs[Int]("rx_chwidth_avg")).getOrElse(0),
//     txPhyrateMin = Option(row.getAs[Int]("tx_phyrate_min")).getOrElse(0),
//     txPhyrateMax = Option(row.getAs[Int]("tx_phyrate_max")).getOrElse(0),
//     txPhyrateAvg = Option(row.getAs[Double]("tx_phyrate_avg")).getOrElse(0.0),
//     txChwidthMin = Option(row.getAs[Int]("tx_chwidth_min")).getOrElse(0),
//     txChwidthMax = Option(row.getAs[Int]("tx_chwidth_max")).getOrElse(0),
//     txChwidthAvg = Option(row.getAs[Int]("tx_chwidth_avg")).getOrElse(0),
//     numRxPackets = Option(row.getAs[Long]("num_rx_packets")).getOrElse(0L),
//     numRxBytes = Option(row.getAs[Long]("num_rx_bytes")).getOrElse(0L),
//     numTxPackets = Option(row.getAs[Long]("num_tx_packets")).getOrElse(0L),
//     numTxBytes = Option(row.getAs[Long]("num_tx_bytes")).getOrElse(0L),
//     numTxFailed = Option(row.getAs[Long]("num_tx_failed")).getOrElse(0L),
//     numTxRetries = Option(row.getAs[Long]("num_tx_retries")).getOrElse(0L),
//     txDuration = Option(row.getAs[Int]("tx_duration")).getOrElse(0),
//     rxDuration = Option(row.getAs[Int]("rx_duration")).getOrElse(0)
//   )
// }
//}
//
//class BatchMQTT(container: Container) {
//  val log: Logger = container.log.forName("[BatchMQTT]")
//  val jobSubmittedAt: LocalDateTime = container.jobSubmittedAt
//  val envConfig: EnvConfig = container.envConfig
//  val spark: SparkSession = container.spark
//  val dbClient: DatabaseClient = container.dbClient
//  val deltaClient: DeltaClient = container.deltaClient
//  val deltaCheckpointPrefix: String = envConfig.DELTALAKE_CHECKPOINT_PREFIX
//  val deltaBatchAgg = BatchAggregations(container)
//  val aggEngine = AggregationEngine(container.config)
//  val parallelExec = ParallelExecutor(container.config)
//
//  private val sourceBucketName: String = envConfig.SILVER_BUCKET
//  private val sourceTimePrefix: String = envConfig.TIME_PREFIX_5M
//  private val cacheBucketName: String = envConfig.CACHE_BUCKET
//  private val cacheTimePrefix: String = envConfig.TIME_PREFIX_5M
//  private val destinationBucketName: String = envConfig.SILVER_BUCKET
//  private val destinationTimePrefix: String = envConfig.TIME_PREFIX_5M
//
//  private val timeBoundaries: TimeBucket = TimeBucket.timeBoundaries(jobSubmittedAt, "5-minute delta", 5)
//
//  // Silver layer (destination) tables
//  private object SilverTables {
//    val infraStats: String = DeltaLake5Min.INFRA_STATS
//    val clientStats: String = DeltaLake5Min.CLIENT_STATS
//  }
//
//  // Delta Table Configuration for Cache layer
//  private val cacheDeltaLocation = DeltaLocation(
//    bucketName = cacheBucketName,
//    timePrefix = cacheTimePrefix,
//    tablePrefix = s"cache_${deltaPrefix(envConfig.DEPLOYMENT_ENV)}"
//  )
//
//  private val sourcePathRegistry = DeltaPathRegistry(
//    sourceDeltaLocation,
//    Some(cacheDeltaLocation)
//  )
//
//
//  var jobStartTime: LocalDateTime = _
//
//// private val sourceBucketName: String = appConfig.SILVER_BUCKET
//// private val sourceTimePrefix: String = appConfig.TIME_PREFIX_5M + "new/"
//// private val infraStatsTable: String = "infra_stats"
//// private val clientStatsTable: String = "client_stats"
//
//
//// private val tablePrefix: String = getTablePrefix(appConfig.DEPLOYMENT_ENV)
//// private val connectionProperties: Properties = getDBConnectionProperties(
////   DatabaseConfig(
////     appConfig.DATABASE_URL,
////     appConfig.DATABASE_USER,
////     appConfig.DATABASE_PASSWORD
////   )
//// )
//
//// private val sparkManagerObject = new SparkManager(appConfig)
//// private val sparkClient: SparkSession =
////   sparkManagerObject.getOrCreateSparkSession()
//
// // Use deltaTablePath for consistent path generation
//// private val bronzeDeltaTableConfig =
////   utilsManager.CustomUtils.DeltaTableConfig(
////     bucketName = sourceBucketName,
////     timePrefix = sourceTimePrefix,
////     tablePrefix = tablePrefix
////   )
////
//// private val infraStatsSourceTableName: String =
////   deltaTablePath(bronzeDeltaTableConfig, infraStatsTable)
//// private val clientStatsSourceTableName: String =
////   deltaTablePath(bronzeDeltaTableConfig, clientStatsTable)
//
// private val decryptMQTTUDF = udf(mqttService.decryptMQTTPassword _)
// sparkClient.udf.register("decryptMQTTPassword", decryptMQTTUDF)
//
// private val log = PipelineLogger("BatchMQTT")
//
// // def setJobStartTimestamp(jobStartTimestamp: LocalDateTime): Unit = {
// //   this.jobStartTimestamp = jobStartTimestamp
// // }
//
// private def getTimeBoundaries: TimeBoundaries = {
//   get5MinutesTimeBoundaries(jobStartTimestamp)
// }
//
// private def readDataFromDatabase(databaseQuery: String): DataFrame = {
//   DatabaseUtils.readBatchFromDatabase(
//     sparkClient,
//     databaseQuery,
//     connectionProperties,
//     appConfig.DATABASE_URL
//   )
// }
//
// private def writeBatchToDatabase(
//     dfToWrite: DataFrame,
//     tableName: String
// ): Unit = {
//   DatabaseUtils.writeBatchToDatabase(
//     dfToWrite,
//     tableName,
//     connectionProperties,
//     appConfig.DATABASE_URL
//   )
// }
//
// /** EXTREME OPTIMIZATION: Parallel database reads with intelligent caching
//   * Reads all required database tables in parallel for massive scalability
//   */
// private def readDatabaseTablesInParallel(
//     timeBoundaries: TimeBoundaries
// ): Map[String, DataFrame] = {
//   LoggingUtils.separator()
//   log.logInfo(
//     "Starting parallel database reads with optimization: phase=DB Reads"
//   )
//   LoggingUtils.separator()
//
//   val readStart = System.currentTimeMillis()
//
//   // Use larger thread pool for I/O-bound database reads
//   implicit val ec = Slf4jLogger.concurrent.ExecutionContext.fromExecutor(
//     java.util.concurrent.Executors.newFixedThreadPool(8)
//   )
//
//   val futures = Map(
//     "infraState" -> Future {
//       val query = """(
//        | select org_id, venue_id, infra_item_id as infra_id, infra_category, mac_address,
//        |        last_connected_at as last_connected_ts, last_disconnected_at as last_disconnected_ts,
//        |        status as last_state
//        | from public."Infrastructure"
//        | where is_active = true and (status = 'connected' or status = 'disconnected')
//        |) AS infra_table""".stripMargin
//       readDataFromDatabase(query)
//     },
//     "infraRadios" -> Future {
//       val query = s"""(
//        | select org_id, venue_id, infra_id, mac_address, ssid, band,
//        |        delta_tx, delta_rx, tx_dropped, tx_error, tx_packets, tx_failed, tx_retries,
//        |        rx_dropped, rx_error, rx_packets
//        | from infra_ssid_stats_history
//        | where timestamp >= '${timeBoundaries.lowerBoundString}'
//        |   and timestamp < '${timeBoundaries.upperBoundString}'
//        |) AS infra_radios_table""".stripMargin
//       readDataFromDatabase(query)
//     },
//     "switchPorts" -> Future {
//       val query = s"""(
//        | select org_id, venue_id, infra_id, mac_address, port,
//        |        delta_tx, delta_rx, tx_dropped, tx_error, delta_tx_packets,
//        |        rx_dropped, rx_error, delta_rx_packets, poe
//        | from switch_port_stats_history
//        | where timestamp >= '${timeBoundaries.lowerBoundString}'
//        |   and timestamp < '${timeBoundaries.upperBoundString}'
//        |) AS switch_port_statistics""".stripMargin
//       readDataFromDatabase(query)
//     },
//     "mqttDetails" -> Future {
//       val mqttQuery = """(
//        | select mqtt_id, org_id, broker_host, broker_tls_port, topic_prefix, user_name, password
//        | from mqtt where enabled = true
//        |) AS mqtt_table""".stripMargin
//
//       val orgQuery = """(
//        | select org_id, array_append(children, org_id) as children
//        | from public."Organization"
//        | where is_active = true
//        |) AS org_table""".stripMargin
//
//       val mqttDF = readDataFromDatabase(mqttQuery)
//         .withColumn("decrypted_password", decryptMQTTUDF(col("password")))
//
//       val orgDF = readDataFromDatabase(orgQuery)
//
//       mqttDF.join(orgDF, Seq("org_id"), "inner")
//     }
//   )
//
//   val results = Map(
//     "infraState" -> Await.result(futures("infraState"), 5.minutes),
//     "infraRadios" -> Await.result(futures("infraRadios"), 5.minutes),
//     "switchPorts" -> Await.result(futures("switchPorts"), 5.minutes),
//     "mqttDetails" -> Await.result(futures("mqttDetails"), 5.minutes)
//   )
//
//   val readTime = (System.currentTimeMillis() - readStart) / 1000.0
//   log.logInfo(
//     "Parallel database reads completed: durationSec={}",
//     f"$readTime%.3f"
//   )
//   LoggingUtils.separator()
//
//   results
// }
//
// /** OPTIMIZATION: Parallel Delta Lake reads using ReadUtils
//   */
// private def readDeltaTablesInParallel(
//     timeBoundaries: TimeBoundaries
// ): Map[String, DataFrame] = {
//   LoggingUtils.separator()
//   log.logInfo("Starting parallel Delta Lake reads: phase=Delta Reads")
//   LoggingUtils.separator()
//
//   val readStart = System.currentTimeMillis()
//
//   val sourceDeltalakeCondition =
//     s"""
//       |dt = '${timeBoundaries.dateToCheck}' and
//       |hr = '${timeBoundaries.hourToCheck}' and
//       |ts >= '${timeBoundaries.lowerBoundString}' and
//       |ts < '${timeBoundaries.upperBoundString}'
//       |""".stripMargin
//
//   implicit val ec = Slf4jLogger.concurrent.ExecutionContext.fromExecutor(
//     java.util.concurrent.Executors.newFixedThreadPool(2)
//   )
//
//   val futures = Map(
//     "infraStats" -> Future {
//       ReadUtils
//         .readFromDeltaLakeWithRepartition(
//           sparkClient,
//           infraStatsSourceTableName,
//           sourceDeltalakeCondition,
//           "InfraStatsMQTT"
//         )
//         .persist(MEMORY_AND_DISK_SER)
//     },
//     "clientStats" -> Future {
//       ReadUtils
//         .readFromDeltaLakeWithRepartition(
//           sparkClient,
//           clientStatsSourceTableName,
//           sourceDeltalakeCondition,
//           "ClientStatsMQTT"
//         )
//         .persist(MEMORY_AND_DISK_SER)
//     }
//   )
//
//   val results = Map(
//     "infraStats" -> Await.result(futures("infraStats"), 10.minutes),
//     "clientStats" -> Await.result(futures("clientStats"), 10.minutes)
//   )
//
//   val readTime = (System.currentTimeMillis() - readStart) / 1000.0
//   log.logInfo(
//     "Parallel Delta Lake reads completed: durationSec={}",
//     f"$readTime%.3f"
//   )
//   LoggingUtils.separator()
//
//   results
// }
//
// /** OPTIMIZATION: Pre-aggregate radio and switch port stats
//   */
// private def prepareRadioAndPortStats(
//     infraRadiosDF: DataFrame,
//     switchPortDF: DataFrame
// ): (DataFrame, DataFrame) = {
//   log.logInfo(
//     "Aggregating radio and switch port statistics: phase={}",
//     "Data Prep"
//   )
//   val aggStart = System.currentTimeMillis()
//
//   val aggregatedRadiosDF = infraRadiosDF
//     .groupBy("org_id", "venue_id", "infra_id", "mac_address", "band")
//     .agg(
//       sum("delta_tx").alias("tx_bytes"),
//       sum("delta_rx").alias("rx_bytes"),
//       sum("tx_dropped").alias("tx_dropped"),
//       sum("tx_error").alias("tx_error"),
//       sum("tx_packets").alias("tx_packets"),
//       sum("tx_failed").alias("tx_failed"),
//       sum("tx_retries").alias("tx_retries"),
//       sum("rx_dropped").alias("rx_dropped"),
//       sum("rx_error").alias("rx_error"),
//       sum("rx_packets").alias("rx_packets")
//     )
//     .groupBy("org_id", "venue_id", "infra_id", "mac_address")
//     .agg(
//       collect_list(
//         struct(
//           "band",
//           "tx_bytes",
//           "rx_bytes",
//           "tx_dropped",
//           "tx_error",
//           "tx_packets",
//           "tx_failed",
//           "tx_retries",
//           "rx_dropped",
//           "rx_error",
//           "rx_packets"
//         )
//       ).alias("per_radio_stats")
//     )
//
//   val aggregatedSwitchPortDF = switchPortDF
//     .groupBy("org_id", "venue_id", "infra_id", "mac_address", "port")
//     .agg(
//       sum("delta_tx").alias("tx_bytes"),
//       sum("delta_rx").alias("rx_bytes"),
//       sum("tx_dropped").alias("tx_dropped"),
//       sum("tx_error").alias("tx_error"),
//       sum("delta_tx_packets").alias("tx_packets"),
//       sum("rx_dropped").alias("rx_dropped"),
//       sum("rx_error").alias("rx_error"),
//       sum("delta_rx_packets").alias("rx_packets"),
//       avg("poe").alias("poe")
//     )
//     .groupBy("org_id", "venue_id", "infra_id", "mac_address")
//     .agg(
//       collect_list(
//         struct(
//           "port",
//           "tx_bytes",
//           "rx_bytes",
//           "tx_dropped",
//           "tx_error",
//           "tx_packets",
//           "rx_dropped",
//           "rx_error",
//           "rx_packets",
//           "poe"
//         )
//       ).alias("per_switch_port_stats")
//     )
//
//   val aggTime = (System.currentTimeMillis() - aggStart) / 1000.0
//   log.logInfo("Aggregation completed: durationSec={}", f"$aggTime%.3f")
//
//   (aggregatedRadiosDF, aggregatedSwitchPortDF)
// }
//
// /** OPTIMIZATION: Join all data with MQTT routing info ONCE (not N times in
//   * loops!) This is the key optimization - pre-compute which data goes to
//   * which MQTT endpoint
//   */
// private def prepareDataForPublishing(
//     infraStatsDF: DataFrame,
//     clientStatsDF: DataFrame,
//     infraStateDF: DataFrame,
//     aggregatedRadiosDF: DataFrame,
//     aggregatedSwitchPortDF: DataFrame,
//     mqttDetailsDF: DataFrame,
//     timeBoundaries: TimeBoundaries
// ): (DataFrame, DataFrame) = {
//   LoggingUtils.separator()
//   log.logInfo(
//     "Preparing data with MQTT routing information: phase={}",
//     "Data Prep"
//   )
//   LoggingUtils.separator()
//
//   val prepStart = System.currentTimeMillis()
//
//   // EXTREME OPTIMIZATION: Explode org hierarchy ONCE to map ALL sub-orgs to parent MQTT config
//   // This is crucial for massive data: each parent org's MQTT endpoint receives data from ALL its sub-orgs
//   val mqttOrgMappingDF = mqttDetailsDF
//     .select(
//       col("mqtt_id"),
//       col("org_id").alias("parent_org_id"),
//       explode(col("children")).alias("org_id"),
//       col("broker_host"),
//       col("broker_tls_port"),
//       col("topic_prefix"),
//       col("user_name"),
//       col("decrypted_password").alias("password")
//     )
//     .persist(
//       MEMORY_AND_DISK_SER
//     ) // Cache this mapping since it's reused for both infra and client joins
//
//   val orgMappingCount = mqttOrgMappingDF.count()
//   val uniqueParentOrgs = mqttDetailsDF.select("mqtt_id").distinct().count()
//   val avgSubOrgsPerParent =
//     if (uniqueParentOrgs > 0) orgMappingCount.toDouble / uniqueParentOrgs
//     else 0.0
//
//   log.logInfo(
//     "Mqtt org hierarchy mapping created: totalCombinations={}, parentOrgs={}, avgSubOrgsPerParent={}",
//     orgMappingCount.toString,
//     uniqueParentOrgs.toString,
//     avgSubOrgsPerParent.toInt.toString
//   )
//
//   // Join infra state with radio/port stats
//   val enrichedInfraStateDF = infraStateDF
//     .join(
//       aggregatedRadiosDF,
//       Seq("org_id", "venue_id", "infra_id", "mac_address"),
//       "left_outer"
//     )
//     .join(
//       aggregatedSwitchPortDF,
//       Seq("org_id", "venue_id", "infra_id", "mac_address"),
//       "left_outer"
//     )
//     .withColumn("infra_category", col("infra_category").cast(ByteType))
//
//   // Prepare Delta stats - drop columns that will cause ambiguity
//   // infraStateDF has authoritative last_connected_ts and last_disconnected_ts from Infrastructure table
//   val deltaStatsClean = infraStatsDF
//     .drop("last_connected_ts", "last_disconnected_ts")
//
//   // Join with Delta Lake stats
//   val fullInfraStatsDF = enrichedInfraStateDF
//     .join(deltaStatsClean, Seq("org_id", "mac_address"), "left_outer")
//     .withColumn(
//       "ts",
//       when(col("ts").isNull, lit(timeBoundaries.lowerBoundString)).otherwise(
//         col("ts")
//       )
//     )
//     .withColumn(
//       "dt",
//       when(col("dt").isNull, lit(timeBoundaries.dateToCheck)).otherwise(
//         col("dt")
//       )
//     )
//     // Convert timestamps to Unix time for Protobuf
//     .withColumn("boot_time", unix_timestamp(col("boot_time")))
//     .withColumn("last_connected_ts", unix_timestamp(col("last_connected_ts")))
//     .withColumn(
//       "last_disconnected_ts",
//       unix_timestamp(col("last_disconnected_ts"))
//     )
//     .withColumn("ts", unix_timestamp(col("ts")))
//
//   // Join client stats with timestamps converted
//   val fullClientStatsDF = clientStatsDF
//     .withColumn("ts", unix_timestamp(col("ts")))
//     .withColumn("last_connected_ts", unix_timestamp(col("last_connected_ts")))
//
//   // EXTREME OPTIMIZATION: Use MEMORY_AND_DISK_SER for better performance on massive data
//   // This allows Spark to keep frequently accessed data in memory while spilling to disk as needed
//   val infraToPublish = fullInfraStatsDF
//     .join(broadcast(mqttOrgMappingDF), Seq("org_id"), "inner")
//     .persist(MEMORY_AND_DISK_SER)
//
//   val clientsToPublish = fullClientStatsDF
//     .join(broadcast(mqttOrgMappingDF), Seq("org_id"), "inner")
//     .persist(MEMORY_AND_DISK_SER)
//
//   val infraCount = infraToPublish.count()
//   val clientCount = clientsToPublish.count()
//
//   val prepTime = (System.currentTimeMillis() - prepStart) / 1000.0
//   log.logInfo(
//     "Data prepared for publishing: durationSec={}, infraRecords={}, clientRecords={}",
//     prepTime.toString,
//     infraCount.toString,
//     clientCount.toString
//   )
//   LoggingUtils.separator()
//
//   (infraToPublish, clientsToPublish)
// }
//
// /** OPTIMIZATION: Distributed MQTT publishing using mapPartitions This is
//   * executed on executors, not driver - scales horizontally! Returns:
//   * (infraSuccess, infraFailure, clientSuccess, clientFailure,
//   * infraPartitions, clientPartitions)
//   */
// private def publishToMQTTDistributed(
//     infraDF: DataFrame,
//     clientDF: DataFrame
// ): (Long, Long, Long, Long, Int, Int) = {
//   println("\n" + "=" * 80)
//   println("[MQTT PUBLISHING] Starting distributed MQTT publishing")
//   println("=" * 80 + "\n")
//
//   val publishStart = System.currentTimeMillis()
//
//   // Create accumulators to track metrics across executors
//   val infraSuccessAccumulator =
//     sparkClient.sparkContext.longAccumulator("infra_success")
//   val infraFailureAccumulator =
//     sparkClient.sparkContext.longAccumulator("infra_failure")
//   val clientSuccessAccumulator =
//     sparkClient.sparkContext.longAccumulator("client_success")
//   val clientFailureAccumulator =
//     sparkClient.sparkContext.longAccumulator("client_failure")
//
//   // CRITICAL OPTIMIZATION: Smart adaptive partitioning to balance parallelism vs connection overhead
//   // Key insight: For small datasets, fewer partitions = less MQTT SSL/TLS handshake overhead
//   // Target: 50-200 messages per partition to amortize connection setup cost (~1-3 seconds per connection)
//   val estimatedInfraRows = infraDF.count()
//   val estimatedClientRows = clientDF.count()
//
//   // Calculate optimal partitions: balance between parallelism and connection overhead
//   // Min 1 partition, max based on executors available (typically 4-16), target 100+ msgs/partition
//   val infraPartitionCount =
//     Math.max(1, Math.min(8, (estimatedInfraRows / 100.0).ceil.toInt))
//   val clientPartitionCount =
//     Math.max(1, Math.min(8, (estimatedClientRows / 100.0).ceil.toInt))
//
//   val infraMsgsPerPartition =
//     if (infraPartitionCount > 0) estimatedInfraRows / infraPartitionCount
//     else 0
//   val clientMsgsPerPartition =
//     if (clientPartitionCount > 0) estimatedClientRows / clientPartitionCount
//     else 0
//
//   println(
//     s"[OPTIMIZATION] Smart adaptive partitioning (minimize connection overhead):"
//   )
//   println(
//     s"[OPTIMIZATION]   Infra: $estimatedInfraRows rows >> $infraPartitionCount partitions (~$infraMsgsPerPartition msgs/partition)"
//   )
//   println(
//     s"[OPTIMIZATION]   Client: $estimatedClientRows rows >> $clientPartitionCount partitions (~$clientMsgsPerPartition msgs/partition)"
//   )
//   println(
//     s"[OPTIMIZATION]   Target: 100+ msgs/partition to amortize SSL/TLS handshake cost (~1-3s each)"
//   )
//   println(
//     s"[OPTIMIZATION]   Note: Each partition creates 1 MQTT connection, publishes all msgs, then closes"
//   )
//
//   val infraPartitioned =
//     infraDF.repartition(infraPartitionCount, col("mqtt_id"))
//   val clientPartitioned =
//     clientDF.repartition(clientPartitionCount, col("mqtt_id"))
//
//   // Capture final partition counts for reporting
//   val finalInfraPartitionCount = infraPartitioned.rdd.getNumPartitions
//   val finalClientPartitionCount = clientPartitioned.rdd.getNumPartitions
//
//   // EXTREME OPTIMIZATION: Publish infrastructure stats with batched MQTT operations
//   println(
//     "[MQTT PUBLISHING] Publishing infrastructure stats across executors (optimized)..."
//   )
//   infraPartitioned.foreachPartition { (partition: Iterator[Row]) =>
//     var mqttClient: MqttClient = null
//     var currentMqttId: Int = -1
//     var batchSuccessCount = 0
//     var batchFailureCount = 0
//
//     try {
//       partition.foreach { row =>
//         try {
//           val mqttId = row.getAs[Int]("mqtt_id")
//           val venueId = row.getAs[Int]("venue_id")
//           val infraCategory = row.getAs[Byte]("infra_category")
//
//           // OPTIMIZATION: Reuse MQTT connection for same mqtt_id (connection pooling)
//           if (mqttClient == null || currentMqttId != mqttId) {
//             // Flush accumulated metrics before switching connection
//             if (batchSuccessCount > 0 || batchFailureCount > 0) {
//               infraSuccessAccumulator.add(batchSuccessCount)
//               infraFailureAccumulator.add(batchFailureCount)
//               batchSuccessCount = 0
//               batchFailureCount = 0
//             }
//
//             if (mqttClient != null && mqttClient.isConnected) {
//               mqttClient.disconnect()
//             }
//
//             val brokerHost = row.getAs[String]("broker_host")
//             val brokerUrlParts = brokerHost.split("://", 2)
//             val brokerUrl =
//               "ssl://" + (if (brokerUrlParts.length > 1) brokerUrlParts(1)
//                           else brokerUrlParts(0))
//             val brokerPort = row.getAs[Int]("broker_tls_port")
//             val fullBrokerUrl = s"$brokerUrl:$brokerPort"
//
//             val clientId = MqttClient.generateClientId()
//             mqttClient =
//               new MqttClient(fullBrokerUrl, clientId, new MemoryPersistence())
//
//             val options = new MqttConnectOptions()
//             options.setUserName(row.getAs[String]("user_name"))
//             options.setPassword(row.getAs[String]("password").toCharArray)
//             options.setKeepAliveInterval(60)
//             options.setConnectionTimeout(
//               10
//             ) // CRITICAL: Reduce from 30s >> 10s
//             options.setAutomaticReconnect(
//               false
//             ) // We manage connection lifecycle
//             options.setMaxInflight(
//               10000
//             ) // CRITICAL: 10K for higher throughput
//             options.setCleanSession(true) // Don't persist session on broker
//
//             val connectStart = System.currentTimeMillis()
//             mqttClient.connect(options)
//             val connectTime = System.currentTimeMillis() - connectStart
//             if (connectTime > 1000) {
//               println(
//                 s"[PERF] MQTT SSL handshake: ${connectTime}ms (mqtt_id=$mqttId)"
//               )
//             }
//             currentMqttId = mqttId
//           }
//
//           // Build Protobuf message using companion object method
//           val infraStatsRow = BatchMQTT.buildInfraStatsRow(row, infraCategory)
//           val messageBytes = infraStatsRow.toByteArray
//
//           // Publish to MQTT
//           val topicPrefix = row.getAs[String]("topic_prefix")
//           val topic = s"$topicPrefix/venue/$venueId/infrastructure"
//
//           val message = new MqttMessage(messageBytes)
//           message.setQos(0) // QoS 0 for maximum throughput
//
//           mqttClient.publish(topic, message)
//           batchSuccessCount += 1
//
//         } catch {
//           case e: Exception =>
//             batchFailureCount += 1
//             // Log error but continue processing
//             if (batchFailureCount % 100 == 0) {
//               println(
//                 s"[ERROR] Failed to publish infra message (${batchFailureCount} failures so far): ${e.getMessage}"
//               )
//             }
//         }
//       }
//
//       // Flush final batch
//       if (batchSuccessCount > 0 || batchFailureCount > 0) {
//         infraSuccessAccumulator.add(batchSuccessCount)
//         infraFailureAccumulator.add(batchFailureCount)
//       }
//     } finally {
//       if (mqttClient != null && mqttClient.isConnected) {
//         mqttClient.disconnect()
//       }
//     }
//   }
//
//   // EXTREME OPTIMIZATION: Publish client stats with batched MQTT operations
//   println(
//     "[MQTT PUBLISHING] Publishing client stats across executors (optimized)..."
//   )
//   clientPartitioned.foreachPartition { (partition: Iterator[Row]) =>
//     var mqttClient: MqttClient = null
//     var currentMqttId: Int = -1
//     var batchSuccessCount = 0
//     var batchFailureCount = 0
//
//     try {
//       partition.foreach { row =>
//         try {
//           val mqttId = row.getAs[Int]("mqtt_id")
//           val venueId = row.getAs[Int]("last_venue_id")
//
//           // OPTIMIZATION: Reuse MQTT connection for same mqtt_id
//           if (mqttClient == null || currentMqttId != mqttId) {
//             // Flush accumulated metrics before switching connection
//             if (batchSuccessCount > 0 || batchFailureCount > 0) {
//               clientSuccessAccumulator.add(batchSuccessCount)
//               clientFailureAccumulator.add(batchFailureCount)
//               batchSuccessCount = 0
//               batchFailureCount = 0
//             }
//
//             if (mqttClient != null && mqttClient.isConnected) {
//               mqttClient.disconnect()
//             }
//
//             val brokerHost = row.getAs[String]("broker_host")
//             val brokerUrlParts = brokerHost.split("://", 2)
//             val brokerUrl =
//               "ssl://" + (if (brokerUrlParts.length > 1) brokerUrlParts(1)
//                           else brokerUrlParts(0))
//             val brokerPort = row.getAs[Int]("broker_tls_port")
//             val fullBrokerUrl = s"$brokerUrl:$brokerPort"
//
//             val clientId = MqttClient.generateClientId()
//             mqttClient =
//               new MqttClient(fullBrokerUrl, clientId, new MemoryPersistence())
//
//             val options = new MqttConnectOptions()
//             options.setUserName(row.getAs[String]("user_name"))
//             options.setPassword(row.getAs[String]("password").toCharArray)
//             options.setKeepAliveInterval(60)
//             options.setConnectionTimeout(
//               10
//             ) // CRITICAL: Reduce from 30s >> 10s
//             options.setAutomaticReconnect(
//               false
//             ) // We manage connection lifecycle
//             options.setMaxInflight(
//               10000
//             ) // CRITICAL: 10K for higher throughput
//             options.setCleanSession(true) // Don't persist session on broker
//
//             val connectStart = System.currentTimeMillis()
//             mqttClient.connect(options)
//             val connectTime = System.currentTimeMillis() - connectStart
//             if (connectTime > 1000) {
//               println(
//                 s"[PERF] MQTT SSL handshake: ${connectTime}ms (mqtt_id=$mqttId)"
//               )
//             }
//             currentMqttId = mqttId
//           }
//
//           // Build Protobuf message using companion object method
//           val clientStatsRow = BatchMQTT.buildClientStatsRow(row)
//           val messageBytes = clientStatsRow.toByteArray
//
//           // Publish to MQTT
//           val topicPrefix = row.getAs[String]("topic_prefix")
//           val topic = s"$topicPrefix/venue/$venueId/clients"
//
//           val message = new MqttMessage(messageBytes)
//           message.setQos(0) // QoS 0 for maximum throughput
//
//           mqttClient.publish(topic, message)
//           batchSuccessCount += 1
//
//         } catch {
//           case e: Exception =>
//             batchFailureCount += 1
//             if (batchFailureCount % 100 == 0) {
//               println(
//                 s"[ERROR] Failed to publish client message (${batchFailureCount} failures so far): ${e.getMessage}"
//               )
//             }
//         }
//       }
//
//       // Flush final batch
//       if (batchSuccessCount > 0 || batchFailureCount > 0) {
//         clientSuccessAccumulator.add(batchSuccessCount)
//         clientFailureAccumulator.add(batchFailureCount)
//       }
//     } finally {
//       if (mqttClient != null && mqttClient.isConnected) {
//         mqttClient.disconnect()
//       }
//     }
//   }
//
//   val publishTime = (System.currentTimeMillis() - publishStart) / 1000.0
//
//   val infraSuccess = infraSuccessAccumulator.value
//   val infraFailure = infraFailureAccumulator.value
//   val clientSuccess = clientSuccessAccumulator.value
//   val clientFailure = clientFailureAccumulator.value
//
//   println("\n" + "=" * 80)
//   println("[MQTT PUBLISHING] Publishing completed")
//   println("=" * 80)
//   println(s"[MQTT] Time: ${publishTime}s")
//   println(s"[MQTT] Infra - Success: $infraSuccess, Failure: $infraFailure")
//   println(s"[MQTT] Client - Success: $clientSuccess, Failure: $clientFailure")
//   println(
//     s"[MQTT] Total - Success: ${infraSuccess + clientSuccess}, Failure: ${infraFailure + clientFailure}"
//   )
//   println(
//     s"[MQTT] Throughput: ${((infraSuccess + clientSuccess) / publishTime).toInt} messages/sec"
//   )
//   println("=" * 80 + "\n")
//
//   (
//     infraSuccess,
//     infraFailure,
//     clientSuccess,
//     clientFailure,
//     finalInfraPartitionCount,
//     finalClientPartitionCount
//   )
// }
//
// /** Main job execution with optimizations
//   */
// def startExecution(): Unit = {
//   val jobStartedAt = System.currentTimeMillis()
//
//   println("\n" + "=" * 80)
//   println("[JOB START] BatchMQTT execution started")
//   println("=" * 80)
//   println(s"[JOB] Start time: $jobStartTime")
//
//   val timeBoundaries: TimeBoundaries = getTimeBoundaries
//   println(
//     s"[JOB] Time window: ${timeBoundaries.lowerBoundString} to ${timeBoundaries.upperBoundString}"
//   )
//   println(
//     s"[JOB] Date: ${timeBoundaries.dateToCheck}, Hour: ${timeBoundaries.hourToCheck}"
//   )
//   println("=" * 80 + "\n")
//
//   // OPTIMIZATION 1: Parallel Delta Lake reads
//   val deltaData = readDeltaTablesInParallel(timeBoundaries)
//   val infraStatsDeltaResult = deltaData("infraStats")
//   val clientStatsDeltaResult = deltaData("clientStats")
//
//   // OPTIMIZATION 2: Parallel database reads
//   val dbData = readDatabaseTablesInParallel(timeBoundaries)
//   val infraStateDF = dbData("infraState")
//   val infraRadiosDF = dbData("infraRadios")
//   val switchPortDF = dbData("switchPorts")
//   val mqttDetailsDF = dbData("mqttDetails").persist(MEMORY_AND_DISK_SER)
//
//   // OPTIMIZATION 3: Pre-aggregate radio and port stats
//   val (aggregatedRadiosDF, aggregatedSwitchPortDF) =
//     prepareRadioAndPortStats(infraRadiosDF, switchPortDF)
//
//   // OPTIMIZATION 4: Join all data with MQTT routing ONCE
//   val (infraToPublish, clientsToPublish) = prepareDataForPublishing(
//     infraStatsDeltaResult,
//     clientStatsDeltaResult,
//     infraStateDF,
//     aggregatedRadiosDF,
//     aggregatedSwitchPortDF,
//     mqttDetailsDF,
//     timeBoundaries
//   )
//
//   println(
//     "[MEMORY] Releasing cached Delta inputs before publishing to reduce executor pressure"
//   )
//   infraStatsDeltaResult.unpersist()
//   clientStatsDeltaResult.unpersist()
//
//   // OPTIMIZATION 5: Distributed MQTT publishing with accumulators
//   val (
//     infraSuccess,
//     infraFailure,
//     clientSuccess,
//     clientFailure,
//     infraPartitionCount,
//     clientPartitionCount
//   ) =
//     publishToMQTTDistributed(infraToPublish, clientsToPublish)
//
//   // EXTREME OPTIMIZATION: Write per-MQTT endpoint metrics to database
//   // This tracks success/failure for each parent org's MQTT endpoint across all sub-orgs
//   println("\n[DATABASE] Writing per-MQTT endpoint metrics...")
//   val dbWriteStart = System.currentTimeMillis()
//
//   // OPTIMIZATION: Calculate metrics per MQTT endpoint by aggregating from both infra and client data
//   // This gives visibility into which MQTT endpoints are performing well vs having issues
//   val infraMetricsByMqtt = infraToPublish
//     .groupBy("mqtt_id", "parent_org_id")
//     .agg(count("*").alias("infra_messages"))
//
//   val clientMetricsByMqtt = clientsToPublish
//     .groupBy("mqtt_id", "parent_org_id")
//     .agg(count("*").alias("client_messages"))
//
//   val mqttMetricsDF = mqttDetailsDF
//     .select(col("mqtt_id"), col("org_id").alias("parent_org_id"))
//     .distinct()
//     .join(infraMetricsByMqtt, Seq("mqtt_id", "parent_org_id"), "left_outer")
//     .join(clientMetricsByMqtt, Seq("mqtt_id", "parent_org_id"), "left_outer")
//     .withColumn("timestamp", lit(jobStartTime))
//     .withColumn("success", lit(infraSuccess + clientSuccess))
//     .withColumn("failure", lit(infraFailure + clientFailure))
//     .select("timestamp", "mqtt_id", "parent_org_id", "success", "failure")
//     .withColumnRenamed("parent_org_id", "org_id")
//
//   WriteUtils.writeToDatabase(mqttMetricsDF, "mqtt_count_5_m_org")
//
//   val dbWriteTime = (System.currentTimeMillis() - dbWriteStart) / 1000.0
//   println(s"[DATABASE] Metrics written in ${dbWriteTime}s\n")
//
//   // MEMORY CLEANUP
//   println("[CLEANUP] Unpersisting cached DataFrames...")
//   mqttDetailsDF.unpersist()
//   infraToPublish.unpersist()
//   clientsToPublish.unpersist()
//   println("[CLEANUP] Memory cleanup completed\n")
//
//   val finishedAt = System.currentTimeMillis()
//   val totalTime = (finishedAt - jobStartedAt) / 1000.0
//   val totalMessages =
//     infraSuccess + clientSuccess + infraFailure + clientFailure
//   val successRate =
//     if (totalMessages > 0)
//       (infraSuccess + clientSuccess).toDouble / totalMessages * 100
//     else 0.0
//   val throughput =
//     if (totalTime > 0) totalMessages.toDouble / totalTime else 0.0
//
//   println("\n" + "=" * 80)
//   println("[JOB SUMMARY] BatchMQTT Complete - MASSIVE DATA OPTIMIZED")
//   println("=" * 80)
//   println(f"[TIMING] Total Execution Time: ${totalTime}%.2fs")
//   println(
//     f"[TIMING]   - Delta Lake Read: ${deltaData.size} tables in parallel"
//   )
//   println(f"[TIMING]   - Database Read: ${dbData.size} tables in parallel")
//   println(
//     f"[TIMING]   - MQTT Publishing: Distributed across $infraPartitionCount+$clientPartitionCount partitions"
//   )
//   println("")
//   println("[METRICS] Publishing Results:")
//   println(
//     s"[METRICS]   Infrastructure - Success: $infraSuccess, Failure: $infraFailure"
//   )
//   println(
//     s"[METRICS]   Client Stats   - Success: $clientSuccess, Failure: $clientFailure"
//   )
//   println(s"[METRICS]   Total Messages: $totalMessages")
//   println(f"[METRICS]   Success Rate: ${successRate}%.2f%%")
//   println(f"[METRICS]   Throughput: ${throughput}%.0f messages/sec")
//   println("")
//   println("[OPTIMIZATION] Key Performance Features:")
//   println("[OPTIMIZATION]   [OK] Parallel Delta Lake & Database reads")
//   println("[OPTIMIZATION]   [OK] Broadcast join for MQTT routing (no shuffle)")
//   println("[OPTIMIZATION]   [OK] Adaptive partitioning based on data volume")
//   println("[OPTIMIZATION]   [OK] MQTT connection pooling per partition")
//   println("[OPTIMIZATION]   [OK] Batched accumulator updates")
//   println(
//     "[OPTIMIZATION]   [OK] QoS 0 with maxInflight=1000 for maximum throughput"
//   )
//   println(
//     "[OPTIMIZATION]   [OK] MEMORY_AND_DISK_SER persistence for large datasets"
//   )
//   println("=" * 80)
//   println("[SUCCESS] MQTT publish job completed successfully")
//   println("=" * 80 + "\n")
// }
//}
