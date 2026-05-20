package shasta.telemetry.datapipeline
package infrastructure.spark

import org.apache.spark.sql.SparkSession
import infrastructure.config.EnvConfig

import utils.logging.LogSep
import utils.logging.PipelineLogger
import utils.logging.Slf4jLogger._

trait SparkSessionProvider {
  def getOrCreateSparkSession(): SparkSession
}

class SparkSessionProviderImpl(envConfig: EnvConfig) extends SparkSessionProvider {
  private val log = PipelineLogger("SparkSessionProvider")

  override def getOrCreateSparkSession(): SparkSession = {
    log.logInfo("Initializing Spark session: appName={}", envConfig.APP_NAME)
    val spark: SparkSession = SparkSession
      .builder()
      .master("local[1]")
      .appName(envConfig.APP_NAME)
      .config(
        "spark.sql.extensions",
        "io.delta.sql.DeltaSparkSessionExtension"
      )
      .config(
        "spark.sql.catalog.spark_catalog",
        "org.apache.spark.sql.delta.catalog.DeltaCatalog"
      )
      .config(
        "spark.hadoop.fs.s3a.impl",
        "org.apache.hadoop.fs.s3a.S3AFileSystem"
      )
      // Use default AWS credential chain (works with AWS CLI credentials)
      .config(
        "spark.hadoop.fs.s3a.aws.credentials.provider",
        "com.amazonaws.auth.DefaultAWSCredentialsProviderChain"
      )
      .config(
        "spark.hadoop.fs.s3a.connection.ssl.enabled",
        "true"
      )
      .config(
        "spark.hadoop.fs.s3a.path.style.access",
        "false"
      )
      .config(
        "spark.hadoop.fs.s3a.endpoint",
        envConfig.S3_ENDPOINT
      )
      .config(
        "spark.hadoop.fs.s3a.endpoint.region",
        envConfig.REGION
      )
      .config(
        "spark.hadoop.fs.s3a.connection.maximum",
        "200"
      )
      .config(
        "spark.hadoop.fs.s3a.threads.max",
        "128"
      )
      .config(
        "spark.hadoop.fs.s3a.fast.upload",
        "true"
      )
      .config(
        "spark.hadoop.fs.s3a.fast.upload.buffer",
        "disk"
      )
      .config(
        "spark.hadoop.fs.s3a.multipart.size",
        "104857600"
      )
      .config(
        "spark.hadoop.fs.s3a.connection.timeout",
        "200000"
      )
      .config(
        "spark.hadoop.fs.s3a.attempts.maximum",
        "20"
      )
      .config(
        "spark.hadoop.fs.s3a.retry.limit",
        "10"
      )
      .config(
        "spark.hadoop.fs.s3a.retry.interval",
        "500ms"
      )
      .config(
        "spark.delta.enableFastS3AListFrom",
        "true"
      )
      .config(
        "spark.hadoop.fs.s3a.committer.name",
        "magic"
      )
      .config(
        "spark.hadoop.fs.s3a.committer.magic.enabled",
        "true"
      )
      .config(
        "spark.hadoop.mapreduce.outputcommitter.factory.scheme.s3a",
        "org.apache.hadoop.fs.s3a.commit.S3ACommitterFactory"
      )
      .config(
        "spark.serializer",
        "org.apache.spark.serializer.KryoSerializer"
      )
      .config(
        "spark.kryoserializer.buffer.max",
        "1024m"
      )
      .config(
        "spark.sql.shuffle.partitions",
        50
      )
      .config(
        "spark.sql.streaming.stateStore.providerClass",
        "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider"
      )
      .config(
        "spark.sql.streaming.stateStore.rocksdb.changelogCheckpointing.enabled",
        "true"
      )
      .config(
        "spark.sql.streaming.stateStore.rocksdb.boundedMemoryUsage",
        "true"
      )
      .config("spark.sql.streaming.stateStore.rocksdb.maxMemoryUsageMB", 50)
      .config(
        "spark.sql.streaming.noDataProgressEventInterval",
        "5s"
      )
      .config(
        "spark.sql.streaming.metricsEnabled",
        "true"
      )
      .config(
        "spark.sql.streaming.minBatchesToRetain",
        "10"
      )
      .config(
        "spark.sql.streaming.kafka.consumer.pollTimeoutMs",
        "5000"
      )
      .config(
        "spark.sql.streaming.kafka.consumer.cache.capacity",
        "64"
      )
      // .config("spark.sql.streaming.kafka.consumer.cache.timeout", "300s")
      .config(
        "spark.sql.streaming.kafka.minPartitions",
        "8"
      )

      // Executor and Task Optimizations
      // .config("spark.task.maxFailures", "4")
      .config(
        "spark.speculation",
        "false"
      )
      .config(
        "spark.sql.adaptive.enabled",
        "true"
      )
      .config(
        "spark.sql.adaptive.coalescePartitions.enabled",
        "true"
      )
      .config(
        "spark.databricks.delta.schema.autoMerge.enabled",
        "true"
      )
      .config(
        "spark.databricks.delta.properties.defaults.enableChangeDataFeed",
        "false"
      )
      .config(
        "spark.sql.metadataCacheTTLSeconds",
        180
      )
      .config(
        "spark.databricks.delta.properties.defaults.autoOptimize.optimizeWrite",
        "false"
      )
      .config(
        "spark.databricks.delta.optimizeWrite.enabled",
        "false"
      )
      .config(
        "spark.databricks.delta.properties.defaults.autoOptimize.autoCompact",
        "false"
      )
      .config(
        "spark.databricks.delta.autoCompact.enabled",
        "false"
      )
      .config(
        "spark.databricks.delta.checkpoint.writeStatsAsJson",
        "false"
      )
      .config(
        "spark.databricks.delta.checkpoint.writeStatsAsStruct",
        "true"
      )

      // OpenSearch Configuration
      // .config("es.index.auto.create", "true")
      // .config("opensearch.nodes", envConfig.OPENSEARCH_HOST)
      // .config("opensearch.port", envConfig.OPENSEARCH_PORT)
      // .config("opensearch.net.http.auth.user", envConfig.OPENSEARCH_USER)
      // .config("opensearch.net.http.auth.pass", envConfig.OPENSEARCH_PASSWORD)
      // .config("opensearch.net.ssl", "true")
      // .config("opensearch.nodes.wan.only", "true")
      .getOrCreate()

    import org.apache.logging.log4j.{LogManager, Level}
    import org.apache.logging.log4j.core.config.Configurator
    
    val logLevel = sys.env.getOrElse("PIPELINE_LOG_LEVEL", "DEBUG").toUpperCase match {
      case "TRACE" => Level.TRACE
      case "DEBUG" => Level.DEBUG
      case "INFO" => Level.INFO
      case "WARN" => Level.WARN
      case "ERROR" => Level.ERROR
      case _ => Level.DEBUG
    }
    
    // Set application logger back to configured level
    Configurator.setLevel("shasta.telemetry.datapipeline", logLevel)
    
    // Keep Spark framework at ERROR to reduce noise
    Configurator.setLevel("org.apache.spark", Level.ERROR)
    Configurator.setLevel("org.apache.hadoop", Level.ERROR)
    
    log.logInfo("Spark session created successfully: sparkVersion={}, scalaVersion={}",
      spark.version, scala.util.Properties.versionNumberString)

    val oldTimezone = spark.conf.get("spark.sql.session.timeZone")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    val newTimezone = spark.conf.get("spark.sql.session.timeZone")
    log.logInfo(
      """
        |Timezone configuration set [OK]
        |  >> old: {} | new: {}
        |
        |Spark configuration:
        |  >> optimize_write: DISABLED (prevents OOM)
        |  >> auto_compact: DISABLED (prevents write stalls)
        |  >> manual_optimize: Run scheduled OPTIMIZE commands separately
        |  >> s3a_magic_committer: {}
        |  >> s3a_max_connections: {}
        |  >> s3a_max_threads: {}
        |  >> adaptive_query_execution: {}
        |""".stripMargin,
      oldTimezone,
      newTimezone,
      spark.conf.get("spark.hadoop.fs.s3a.committer.name"),
      spark.conf.get("spark.hadoop.fs.s3a.connection.maximum"),
      spark.conf.get("spark.hadoop.fs.s3a.threads.max"),
      spark.conf.get("spark.sql.adaptive.enabled")
    )

//        spark.streams.addListener(new StreamingQueryListener() {
//          override def onQueryStarted(queryStarted: QueryStartedEvent): Unit = {
//            println("Query started: " + queryStarted.id)
//          }
//
//          override def onQueryTerminated(queryTerminated: QueryTerminatedEvent): Unit = {
//            println("Query terminated: " + queryTerminated.id)
//          }
//
//          override def onQueryProgress(queryProgress: QueryProgressEvent): Unit = {
//            println("Query made progress: " + queryProgress.progress)
//          }
//        })
    spark
  }
}

object SparkSessionProvider {
  def apply(envConfig: EnvConfig): SparkSessionProviderImpl =
    new SparkSessionProviderImpl(envConfig)
}
