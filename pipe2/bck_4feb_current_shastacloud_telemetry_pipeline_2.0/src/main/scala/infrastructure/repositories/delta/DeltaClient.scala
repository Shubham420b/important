package shasta.telemetry.datapipeline
package infrastructure.repositories.delta

import org.slf4j.Logger
import scala.util.{Failure, Success, Try}
import org.apache.spark.storage.StorageLevel
import org.apache.spark.sql.{DataFrame, SparkSession}

import utils.logging.Slf4jLogger._
import di.{ConfigModule, Container}
import utils.logging.PipelineLoggerExtensions.{LoggerOps, RichLogger}

trait DeltaClient {
  def writeToDeltaCache(
      df: DataFrame,
      path: String,
      partitionBy: Seq[String] = Seq.empty
  ): Try[Unit]
  def writeToDeltaBronze(
      df: DataFrame,
      path: String,
      partitionBy: Seq[String] = Seq.empty
  ): Try[Unit]
  def writeToDeltaSilver(
      df: DataFrame,
      path: String,
      partitionBy: Seq[String] = Seq.empty
  ): Try[Unit]
  def deleteCache(
      cachePath: String
  ): Try[Unit]
  def readFromDeltaLakeSafeWithRepartition(
      tablePath: String,
      condition: String,
      tableName: String,
      useAdaptivePartitioning: Boolean = true
  ): Option[DataFrame]
}

final class DeltaClientImpl(configModule: ConfigModule) extends DeltaClient {
  val log: Logger = configModule.log.forName("[DeltaClient]")
  val spark: SparkSession = configModule.spark

  private def writeToDelta(
      df: DataFrame,
      path: String,
      mode: String = "append",
      partitionBy: Seq[String] = Seq.empty,
      enableOptimizeWrite: Boolean = true,
      coalescePartitions: Option[Int] = Some(
        1
      ),
      checkpointPrefix: String = ""
  ): Try[Unit] = {
    Try {
      val tableName = path.split("/").last // Extract table name for logging
      
      if (df.isEmpty) {
        log.logWarn(
          "Delta: Skipping empty DataFrame for '{}' -> {}",
          tableName,
          path
        )
      }
      
      val writeTimer = log.startTimer(s"delta-write-${tableName}")
      val startTime = System.currentTimeMillis()

      log.logInfo(
        """Delta write
          |   >> Table: '{}'
          |   >> Path: {}
          |   >> Mode: {}
          |   >> Partitions: [{}]
          |   >> Optimize write: {}""".stripMargin,
        tableName,
        path,
        mode,
        partitionBy.mkString(","),
        enableOptimizeWrite.toString.asInstanceOf[AnyRef]
      )


      val optimizedDF = coalescePartitions match {
        case Some(targetPartitions) =>
          val currentPartitions = df.rdd.getNumPartitions
          if (currentPartitions > targetPartitions) {
            df.coalesce(targetPartitions)
          } else {
            df
          }
        case None =>
          df
      }
      val writer = optimizedDF.write
        .format("delta")
        .mode(mode)
        .option("mergeSchema", "true")
        .option("overwriteSchema", "true")

      val optimizedWriter = if (enableOptimizeWrite) {
        writer
          .option(
            "optimizeWrite",
            "true"
          )
          .option("dataChange", "true")
      } else {
        writer
      }

      val finalWriter = if (partitionBy.nonEmpty) {
        optimizedWriter.partitionBy(partitionBy: _*)
      } else {
        optimizedWriter
      }

      finalWriter.save(path)
      val duration = System.currentTimeMillis() - startTime
      val recordCount = Try(df.count()).getOrElse(-1L)

      log.logDeltaWrite(
        tableName,
        path,
        recordCount,
        mode,
        duration,
        success = true
      )
      writeTimer.stop()
      ()
    }.recoverWith { case e: Exception =>
      val tableName = path.split("/").last
      log.logError(
        "Delta write failed: '{}' -> {} - {} (type: {}), stackTrace={}",
        tableName,
        path,
        e.getMessage,
        e.getClass.getSimpleName,
        e.getStackTrace.mkString("\n")
      )
      log.logDeltaWrite(tableName, path, -1, mode, -1, success = false)
      Failure(e)
    }
  }

  override def writeToDeltaCache(
      df: DataFrame,
      path: String,
      partitionBy: Seq[String] = Seq("dt", "hr")
  ): Try[Unit] = {
    writeToDelta(
      df = df,
      path = path,
      mode = "append",
      partitionBy = partitionBy,
      enableOptimizeWrite = true,
      coalescePartitions = None
    )
  }

  override def writeToDeltaBronze(
      df: DataFrame,
      path: String,
      partitionBy: Seq[String] = Seq("dt", "hr")
  ): Try[Unit] = {
    writeToDelta(
      df = df,
      path = path,
      mode = "append",
      partitionBy = partitionBy,
      enableOptimizeWrite = true,
      coalescePartitions = Some(1)
    )
  }

  override def writeToDeltaSilver(
      df: DataFrame,
      path: String,
      partitionBy: Seq[String] = Seq("dt", "hr")
  ): Try[Unit] = {
    writeToDelta(
      df = df,
      path = path,
      mode = "append",
      partitionBy = partitionBy,
      enableOptimizeWrite = true,
      coalescePartitions = Some(1)
    )
  }

  override def deleteCache(
      cachePath: String
  ): Try[Unit] = {
    Try {
      val cacheTimer = log.startTimer("cache-cleanup")
      val startTime = System.currentTimeMillis()
      log.logDebug("Delta cache: Cleaning directory '{}'", cachePath)

      // Parse S3 URI and get appropriate filesystem
      val path = new org.apache.hadoop.fs.Path(cachePath)
      val conf = spark.sparkContext.hadoopConfiguration

      // Get filesystem from the path's URI (handles s3a:// correctly)
      val fs = path.getFileSystem(conf)

      if (fs.exists(path)) {
        val deleted = fs.delete(path, true)
        val duration = System.currentTimeMillis() - startTime

        if (deleted) {
          log.logDebug(
            "Delta cache: Cleaned directory '{}' ({}ms)",
            cachePath,
            duration.toString.asInstanceOf[AnyRef]
          )
        } else {
          log.logWarn(
            "Delta cache: Cleanup returned false for '{}' ({}ms)",
            cachePath,
            duration.toString.asInstanceOf[AnyRef]
          )
        }
      } else {
        log.logDebug(
          "Delta cache: Directory does not exist, nothing to clean '{}'",
          cachePath
        )
      }
      cacheTimer.stop()
      () // Explicit Unit return
    }.recoverWith { case e: Exception =>
      log.logWarn(
        "Delta cache: Cleanup failed (non-fatal) for '{}' - {}",
        cachePath,
        e.getMessage
      )
      Success(())
    }
  }

  private def deltaTableExists(
      tablePath: String
  ): Boolean = {
    try {
      spark.read.format("delta").load(tablePath).limit(1).count()
      true
    } catch {
      case _: Exception => false
    }
  }

  override def readFromDeltaLakeSafeWithRepartition(
      tablePath: String,
      condition: String,
      tableName: String,
      useAdaptivePartitioning: Boolean = true
  ): Option[DataFrame] = {
    val readTimer =
      log.startTimer(s"delta-read-safe-repartition-${tableName}")

    // LOG: Display complete location and conditions before reading
    println("=" * 80)
    println(s"[DeltaClient] ATTEMPTING TO READ FROM DELTA LAKE")
    println(s"  Table Name: $tableName")
    println(s"  Full Path: $tablePath")
    println(s"  Condition: $condition")
    println(s"  Adaptive Partitioning: $useAdaptivePartitioning")

    // Check if running locally
    val sparkMaster = spark.conf.get("spark.master", "unknown")
    val isLocal = sparkMaster.startsWith("local")
    println(s"  Spark Master: $sparkMaster")
    println(s"  Running Locally: $isLocal")
    if (isLocal && tablePath.startsWith("s3a://")) {
      println("  ⚠️  WARNING: Running locally but trying to access S3!")
      println("  ⚠️  This requires AWS credentials to be configured.")
      println("  ⚠️  Check: ~/.aws/credentials or AWS environment variables")
    }
    println("=" * 80)

    log.logInfo("=" * 80)
    log.logInfo(s"[DeltaClient] ATTEMPTING TO READ FROM DELTA LAKE")
    log.logInfo(s"  Table Name: $tableName")
    log.logInfo(s"  Full Path: $tablePath")
    log.logInfo(s"  Condition: $condition")
    log.logInfo(s"  Adaptive Partitioning: $useAdaptivePartitioning")
    log.logInfo("=" * 80)

    Try {
      // Check if path exists
      val hadoopConf = spark.sparkContext.hadoopConfiguration
      val path = new org.apache.hadoop.fs.Path(tablePath)

      println(s"[DeltaClient] Getting filesystem for path: $tablePath")
      println(s"[DeltaClient] AWS credentials configured: access_key=${Option(hadoopConf.get("fs.s3a.access.key")).map(_ => "***SET***").getOrElse("NOT SET")}")
      println(s"[DeltaClient] AWS credentials provider: ${Option(hadoopConf.get("fs.s3a.aws.credentials.provider")).getOrElse("NOT SET")}")
      println(s"[DeltaClient] S3 endpoint: ${Option(hadoopConf.get("fs.s3a.endpoint")).getOrElse("default")}")
      println(s"[DeltaClient] S3 region: ${Option(hadoopConf.get("fs.s3a.endpoint.region")).getOrElse("NOT SET")}")
      log.logInfo(s"[DeltaClient] Getting filesystem for path: $tablePath")

      val fs = Try(path.getFileSystem(hadoopConf)) match {
        case Success(filesystem) =>
          println(s"[DeltaClient] ✓ Filesystem obtained: ${filesystem.getClass.getSimpleName}")
          log.logInfo(s"[DeltaClient] ✓ Filesystem obtained: ${filesystem.getClass.getSimpleName}")
          filesystem
        case Failure(e) =>
          println(s"[DeltaClient] ❌ FAILED TO GET FILESYSTEM: ${e.getMessage}")
          println(s"[DeltaClient] Error type: ${e.getClass.getSimpleName}")
          log.logError(s"[DeltaClient] ❌ FAILED TO GET FILESYSTEM: ${e.getMessage}")
          throw e
      }

      // INCREMENTAL PATH CHECKING - Check bucket root first
      val pathParts = tablePath.replace("s3a://", "").split("/")
      if (pathParts.length > 0) {
        val bucketName = pathParts(0)
        val bucketPath = new org.apache.hadoop.fs.Path(s"s3a://$bucketName/")

        println(s"[DeltaClient] Step 1/3: Checking bucket root access: s3a://$bucketName/")
        val bucketCheckStart = System.currentTimeMillis()
        Try(fs.exists(bucketPath)) match {
          case Success(exists) =>
            val duration = System.currentTimeMillis() - bucketCheckStart
            println(s"[DeltaClient] ✓ Bucket accessible in ${duration}ms: exists=$exists")
            if (!exists) {
              println(s"[DeltaClient] ❌ BUCKET DOES NOT EXIST OR NO ACCESS: s3a://$bucketName/")
              return None
            }
          case Failure(e) =>
            val duration = System.currentTimeMillis() - bucketCheckStart
            println(s"[DeltaClient] ❌ BUCKET CHECK FAILED after ${duration}ms: ${e.getMessage}")
            println(s"[DeltaClient] This usually means: wrong region, no network access, or invalid credentials")
            throw e
        }
      }

      // Check the full table path
      println(s"[DeltaClient] Step 2/3: Checking table path: $tablePath")
      log.logInfo(s"[DeltaClient] Checking if path exists: $tablePath")

      val pathCheckStart = System.currentTimeMillis()
      val pathExists = Try(fs.exists(path)) match {
        case Success(exists) =>
          val checkDuration = System.currentTimeMillis() - pathCheckStart
          println(s"[DeltaClient] Path existence check completed in ${checkDuration}ms: exists=$exists")
          log.logInfo(s"[DeltaClient] Path existence check completed in ${checkDuration}ms: exists=$exists")
          exists
        case Failure(e) =>
          val checkDuration = System.currentTimeMillis() - pathCheckStart
          println(s"[DeltaClient] ❌ PATH EXISTENCE CHECK FAILED after ${checkDuration}ms: ${e.getMessage}")
          println(s"[DeltaClient] Error type: ${e.getClass.getSimpleName}")
          println(s"[DeltaClient] Stack trace: ${e.getStackTrace.take(5).mkString("\n  ")}")
          log.logError(s"[DeltaClient] ❌ PATH EXISTENCE CHECK FAILED: ${e.getMessage}")
          throw e
      }

      if (!pathExists) {
        println(s"[DeltaClient] ❌ TABLE PATH DOES NOT EXIST: $tablePath")
        println(s"[DeltaClient] This means the table has never been created or written to.")
        println(s"[DeltaClient] Check if the 5-minute ingestion job has run successfully.")
        log.logDebug(
          "Delta: Path does not exist for '{}' -> {}, skipping read",
          tableName,
          tablePath
        )
        return None
      }

      println(s"[DeltaClient] ✓ Table path exists: $tablePath")
      log.logInfo(s"[DeltaClient] ✓ Path exists: $tablePath")

      // Check for _delta_log
      val deltaLogPath = new org.apache.hadoop.fs.Path(tablePath, "_delta_log")
      println(s"[DeltaClient] Checking for _delta_log at: $deltaLogPath")
      log.logInfo(s"[DeltaClient] Checking for _delta_log at: $deltaLogPath")

      if (!fs.exists(deltaLogPath)) {
        println(s"[DeltaClient] ❌ NOT A DELTA TABLE (missing _delta_log): $deltaLogPath")
        log.logWarn(
          "Delta: Path exists but not a Delta table for '{}' -> {}, skipping read",
          tableName,
          deltaLogPath
        )
        return None
      }

      println(s"[DeltaClient] ✓ Valid Delta table found: $deltaLogPath")
      log.logInfo(s"[DeltaClient] ✓ Valid Delta table found: $deltaLogPath")

      // Read and apply condition
      println(s"[DeltaClient] Reading Delta table with condition...")
      log.logInfo(s"[DeltaClient] Reading Delta table with condition...")

      val df = spark.read
        .format("delta")
        .load(tablePath)
        .where(condition)

      // Count and apply adaptive partitioning
      println(s"[DeltaClient] Counting records after applying condition: $condition")
      log.logInfo(s"[DeltaClient] Counting records after applying condition: $condition")

      val recordCount = df.count()

      println(s"[DeltaClient] ✓ Records found: $recordCount")
      log.logInfo(s"[DeltaClient] ✓ Records found: $recordCount")

      if (useAdaptivePartitioning) {
        val optimalPartitions = recordCount match {
          case n if n < 100    => 1
          case n if n < 1000   => 5
          case n if n < 10000  => 10
          case n if n < 50000  => 20
          case n if n < 100000 => 50
          case n if n < 500000 => 100
          case _               => 200
        }

        val optimizedDF = df
          .coalesce(optimalPartitions)
          .persist(StorageLevel.MEMORY_AND_DISK_SER)

        log.logInfo(
          s"""Delta: Read records:\n  count={}\n  table='{}'\n  partitions={}""",
          recordCount.toString.asInstanceOf[AnyRef],
          tableName,
          optimalPartitions.toString.asInstanceOf[AnyRef]
        )
        optimizedDF
      } else {
        df.persist(StorageLevel.MEMORY_AND_DISK_SER)
      }
    } match {
      case Success(df) =>
        val duration = readTimer.stop()
        log.logInfo(
          "Delta: Read complete from '{}' -> {} in {}ms",
          tableName,
          tablePath,
          duration.toString.asInstanceOf[AnyRef]
        )
        Some(df)
      case Failure(e) =>
        readTimer.stop()
        log.logError(
          "Delta: Failed to read '{}' -> {} - {}",
          tableName,
          tablePath,
          e.getMessage
        )
        None
    }
  }
}

object DeltaClient {
  def apply(configModule: ConfigModule): DeltaClient = new DeltaClientImpl(
    configModule
  )
}
