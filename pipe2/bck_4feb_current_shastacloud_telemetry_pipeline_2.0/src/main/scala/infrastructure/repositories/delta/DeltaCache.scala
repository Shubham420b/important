package shasta.telemetry.datapipeline
package infrastructure.repositories.delta

import java.util.UUID
import scala.util.{Failure, Success, Try}
import org.apache.hadoop.fs.{FileSystem, Path}
import org.apache.spark.sql.{DataFrame, SparkSession}

import utils.logging.Slf4jLogger._
import utils.logging.PipelineLogger

case class CacheMetadata(
    cacheId: String,
    basePath: String,
    tableNames: Seq[String],
    timestampMs: Long,
    expiryMs: Long,
    dateToCheck: String,
    hourToCheck: String
) {
  def isExpired: Boolean = System.currentTimeMillis() > expiryMs

  def age: Long = System.currentTimeMillis() - timestampMs

  def ageMinutes: Long = age / (60 * 1000)

  def toLogString: String = {
    s"CacheMetadata(id=$cacheId, tables=${tableNames.size}, age=${ageMinutes}min, expired=$isExpired)"
  }
}

object CacheMetadata {
  def create(
      basePath: String,
      tableNames: Seq[String],
      dateToCheck: String,
      hourToCheck: String,
      ttlHours: Int = 2
  ): CacheMetadata = {
    val now = System.currentTimeMillis()
    CacheMetadata(
      cacheId = UUID.randomUUID().toString,
      basePath = basePath,
      tableNames = tableNames,
      timestampMs = now,
      expiryMs = now + (ttlHours * 60 * 60 * 1000),
      dateToCheck = dateToCheck,
      hourToCheck = hourToCheck
    )
  }
}

object DeltaCache {
  private val log = PipelineLogger("DeltaCache")

  def writeToCache(
      aggregations: Map[String, DataFrame],
      cacheBucket: String,
      dateToCheck: String,
      hourToCheck: String,
      compressionCodec: String = "snappy",
      ttlHours: Int = 2
  )(implicit spark: SparkSession): Try[CacheMetadata] = Try {

    val cacheId = UUID.randomUUID().toString
    val basePath =
      s"s3a://${cacheBucket}/temp_cache_5min/dt=${dateToCheck}/hr=${hourToCheck}/${cacheId}/"

    log.logInfo(
      """Writing Delta cache to S3
        |  >> Tables: {}
        |  >> Path: {}
        |  >> Codec: {}
        |  >> TTL: {} hours""".stripMargin,
      aggregations.size,
      basePath,
      compressionCodec,
      ttlHours
    )
    val writeStart = System.currentTimeMillis()

    // Write all DataFrames in parallel
    val writeResults = aggregations.par.map { case (tableName, df) =>
      try {
        val tablePath = s"${basePath}${tableName}/"

        df.write
          .mode("overwrite")
          .option("compression", compressionCodec)
          .parquet(tablePath)

        log.logDebug("Cache table written >> Table: {}, Path: {}", tableName, tablePath)
        Success(tableName)
      } catch {
        case ex: Exception =>
          log.logError("Cache write failed >> Table: {}, Error: {}", tableName, ex.getMessage)
          Failure(ex)
      }
    }.toList

    // Check for failures
    val failures = writeResults.collect { case Failure(ex) => ex }
    if (failures.nonEmpty) {
      throw new RuntimeException(
        s"Failed to write ${failures.size} tables to cache: ${failures.head.getMessage}"
      )
    }

    val writeEnd = System.currentTimeMillis()
    val writeDuration = (writeEnd - writeStart) / 1000.0

    log.logInfo(
      """Delta cache write complete
        |  >> Tables written: {}
        |  >> Duration: {} s
        |  >> TTL: {} hours""".stripMargin,
      aggregations.size,
      f"$writeDuration%.3f",
      ttlHours
    )

    CacheMetadata.create(
      basePath,
      aggregations.keys.toSeq,
      dateToCheck,
      hourToCheck,
      ttlHours
    )
  }

  /** Read DataFrames from S3 Parquet cache (lazy loading)
    */
  def readFromCache(
      cacheMetadata: CacheMetadata,
      repartitionCount: Int = 200
  )(implicit spark: SparkSession): Try[Map[String, DataFrame]] = Try {

    log.logInfo(
      """Reading Delta cache from S3
        |  >> Tables: {}
        |  >> Cache age: {} minutes""".stripMargin,
      cacheMetadata.tableNames.size,
      cacheMetadata.ageMinutes
    )

    val readStart = System.currentTimeMillis()

    // Read all tables
    val dataFrames = cacheMetadata.tableNames.map { tableName =>
      val tablePath = s"${cacheMetadata.basePath}${tableName}/"

      val df = spark.read
        .parquet(tablePath)
        .repartition(repartitionCount)

      log.logDebug("Cache table loaded >> Table: {}, Path: {}", tableName, tablePath)
      tableName -> df
    }.toMap

    val readEnd = System.currentTimeMillis()
    val readDuration = (readEnd - readStart) / 1000.0

    log.logInfo(
      """Delta cache read complete (lazy load)
        |  >> Tables loaded: {}
        |  >> Duration: {} s""".stripMargin,
      dataFrames.size,
      f"$readDuration%.3f"
    )

    dataFrames
  }

  /** Check if cache path exists in S3
    */
  def cacheExists(
      basePath: String
  )(implicit spark: SparkSession): Boolean = Try {
    val path = new Path(basePath)
    val fs = FileSystem.get(path.toUri, spark.sparkContext.hadoopConfiguration)
    fs.exists(path)
  }.getOrElse(false)

  def isCacheValid(
      cacheMetadata: CacheMetadata
  )(implicit spark: SparkSession): Boolean = {
    if (cacheMetadata.isExpired) {
      log.logWarn("Cache expired >> Age: {} minutes", cacheMetadata.ageMinutes)
      false
    } else if (!cacheExists(cacheMetadata.basePath)) {
      log.logWarn("Cache path not found >> Path: {}", cacheMetadata.basePath)
      false
    } else {
      log.logDebug("Cache valid >> Age: {} minutes", cacheMetadata.ageMinutes)
      true
    }
  }

  def cleanupCache(
      cacheMetadata: CacheMetadata
  )(implicit spark: SparkSession): Try[Unit] = Try {
    log.logInfo("Cache cleanup initiated >> Cache ID: {}", cacheMetadata.cacheId)

    val path = new Path(cacheMetadata.basePath)
    val fs = FileSystem.get(path.toUri, spark.sparkContext.hadoopConfiguration)

    if (fs.exists(path)) {
      fs.delete(path, true)
      log.logInfo("Cache deleted >> Path: {}", cacheMetadata.basePath)
    } else {
      log.logDebug("Cache already deleted >> Path: {}", cacheMetadata.basePath)
    }
  }

  def getCacheStats(
      cacheMetadata: CacheMetadata
  )(implicit spark: SparkSession): Try[CacheStats] = Try {
    val path = new Path(cacheMetadata.basePath)
    val fs = FileSystem.get(path.toUri, spark.sparkContext.hadoopConfiguration)

    def getDirectorySize(path: Path): Long = {
      if (fs.exists(path)) {
        val contentSummary = fs.getContentSummary(path)
        contentSummary.getLength
      } else {
        0L
      }
    }

    val totalSizeBytes = getDirectorySize(path)
    val sizeMB = totalSizeBytes / (1024.0 * 1024.0)
    val sizeGB = totalSizeBytes / (1024.0 * 1024.0 * 1024.0)

    CacheStats(
      cacheId = cacheMetadata.cacheId,
      tableCount = cacheMetadata.tableNames.size,
      totalSizeBytes = totalSizeBytes,
      sizeMB = sizeMB,
      sizeGB = sizeGB,
      ageMinutes = cacheMetadata.ageMinutes,
      isExpired = cacheMetadata.isExpired
    )
  }

  case class CacheStats(
      cacheId: String,
      tableCount: Int,
      totalSizeBytes: Long,
      sizeMB: Double,
      sizeGB: Double,
      ageMinutes: Long,
      isExpired: Boolean
  ) {
    def toLogString: String = {
      s"CacheStats(tables=$tableCount, size=${sizeGB}GB, age=${ageMinutes}min, expired=$isExpired)"
    }
  }
}
