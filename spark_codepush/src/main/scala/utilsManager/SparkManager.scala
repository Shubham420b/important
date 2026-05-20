package shasta.telemetry.datapipeline
package utilsManager

import org.apache.spark.SparkException
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.streaming.StreamingQueryListener
import org.apache.spark.sql.streaming.StreamingQueryListener.{QueryProgressEvent, QueryStartedEvent, QueryTerminatedEvent}
import shasta.telemetry.datapipeline.configManager.AppConfig

import java.net.UnknownHostException
import scala.collection.mutable

class SparkManager(val appConfig: AppConfig) {
  def readOUIFile(spark: SparkSession): mutable.Map[String, String] = {
    println("inside readOUI file")
    val mappingVendorMAC: mutable.Map[String, String] = mutable.Map[String, String]()
    val ouiS3 = spark.read.textFile(appConfig.OUI_PATH)

    ouiS3.collect().foreach(line => {
      if (line.contains("(base 16)")) {
        val splines = line.split("\\(base 16\\)")
        mappingVendorMAC += (splines(0).toLowerCase().trim() -> splines(1).trim())
      }
    })
    mappingVendorMAC
  }

  def getOrCreateSparkSession(): SparkSession = {
    println("-- Initializing spark session")
    val spark: SparkSession = SparkSession.builder()
      .master("local[1]")
      .appName(appConfig.APP_NAME)
      .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .config("spark.hadoop.fs.s3a.access.key", appConfig.AWS_ACCESS_KEY_ID)
      .config("spark.hadoop.fs.s3a.secret.key", appConfig.AWS_SECRET_ACCESS_KEY)
      .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
      .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
      .config("spark.hadoop.fs.s3a.session.token", "FwoGZXIvYXdzEKX//////////wEaDCSIg3phDdEWXzk52SKHAj32I8X8Zf4lsLDeDGtXCCFbu//qh8UIEv8mLIxPE9I3AGu760PUOHyZeTAaCtIT/RvyDU7LlC9sWUoEtG/bM2snvnTojlxD1q8LizM8hwktNBq5zU5dEYVfX91/fApUF18GLtWFX+3XdH1UowJer8ZN7UymYXolTnUWqeKlZm/jcb0auLVBMKuM6+6Gettore1N3zOMUnHjhylSTk92aAyEqOlZ1rnv+nRZ+rjQ0hWXEl99exbqlnQrSesBoEG5Zm/QGTWV/jIatKgEcWdhGozwmq+9DUVBqRHM5Io6FHnmUyEuGiS8+1w41yGOi4jA6gQGGwRiArNrYVRcq7tHVXhnGQKNYXlgKIvnltAGMi2f3hfwwq2je/4nTrZe5lHoVCn+hBbzgUvfmbYU/bDiOdQrYPaD+7AUH54haEI=")
      //      .config("spark.hadoop.fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider")
      .config("spark.sql.streaming.stateStore.providerClass", "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider") // enable rocksDB for state store
      .config("spark.sql.streaming.stateStore.rocksdb.changelogCheckpointing.enabled", "true")
      .config("spark.kryoserializer.buffer.max", "1024m")
      .config("spark.sql.metadataCacheTTLSeconds", 180)
      .config("spark.sql.shuffle.partitions", 50)
      .config("fs.s3a.endpoint", appConfig.S3_ENDPOINT) // For S3 API
      .config("fs.s3a.aws.region", appConfig.REGION) // Alternative for SDK-based access
      .config("spark.sql.streaming.stateStore.rocksdb.boundedMemoryUsage", "true")
      .config("spark.sql.streaming.stateStore.rocksdb.maxMemoryUsageMB", 50)
      .config("spark.databricks.delta.schema.autoMerge.enabled", "true")
      .config("es.index.auto.create", "true")

      .config("opensearch.nodes", appConfig.OPENSEARCH_HOST)
      .config("opensearch.port", appConfig.OPENSEARCH_PORT)
      .config("opensearch.net.http.auth.user", appConfig.OPENSEARCH_USER)
      .config("opensearch.net.http.auth.pass", appConfig.OPENSEARCH_PASSWORD)
      .config("opensearch.net.ssl", "true")
      .config("opensearch.nodes.wan.only", "true")
      .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    val oldTimezone = spark.conf.get("spark.sql.session.timeZone")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    val newTimezone = spark.conf.get("spark.sql.session.timeZone")
    println("Changing timezone config from " + oldTimezone + " to " + newTimezone)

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

