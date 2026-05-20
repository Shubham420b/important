package shasta.telemetry.datapipeline
package infrastructure.repositories.database

import org.slf4j.Logger

import java.util.Properties
import scala.util.{Failure, Success, Try}
import org.apache.spark.sql.{DataFrame, SparkSession}

import di.ConfigModule
import utils.logging.Slf4jLogger._
import utils.logging.PipelineLoggerExtensions.{LoggerOps, RichLogger}
import infrastructure.config.EnvConfig

case class DatabaseConfig(
    dbURL: String,
    dbUserName: String,
    dbPassword: String
)

object JdbcPropertiesBuilder {
  def dbProperties(databaseConfig: DatabaseConfig): Properties = {
    val connectionProperties = new Properties()
    connectionProperties.setProperty("user", databaseConfig.dbUserName)
    connectionProperties.setProperty("password", databaseConfig.dbPassword)
    connectionProperties.setProperty("Driver", "org.postgresql.Driver")
    connectionProperties.setProperty("serverTimezone", "UTC")
    connectionProperties
  }
}

trait DatabaseClient {
  def writeToDatabase(
      dataFrame: DataFrame,
      tableName: String
  ): Try[Unit]
  def readFromDatabase(
      query: String,
      tableName: String = ""
  ): DataFrame
}

final private class DatabaseClientImpl(configModule: ConfigModule)
    extends DatabaseClient {
  val log: Logger = configModule.log.forName("[DbClient]")
  val envConfig: EnvConfig = configModule.config
  val spark: SparkSession = configModule.spark

  val databaseUrl: String = envConfig.DATABASE_URL
  val connectionProperties: Properties = dbProperties()

  private def dbProperties(): Properties = {
    val connectionProperties = new Properties()
    connectionProperties.setProperty("user", envConfig.DATABASE_USER)
    connectionProperties.setProperty("password", envConfig.DATABASE_PASSWORD)
    connectionProperties.setProperty("Driver", "org.postgresql.Driver")
    connectionProperties.setProperty("serverTimezone", "UTC")
    connectionProperties
  }

  override def writeToDatabase(
      dataFrame: DataFrame,
      tableName: String
  ): Try[Unit] = {

    val writeTimer = log.startTimer(s"db-write-$tableName")
    Try {
      val rowCount = dataFrame.count()
      
      dataFrame.write
        .mode("append")
        .jdbc(databaseUrl, tableName, connectionProperties)
      
      rowCount // return row count for logging
    }.map { rowCount =>
      val duration = writeTimer.stop()      
      val durationSec = duration / 1000.0
      val throughput = if (durationSec > 0) f"${rowCount.toDouble / durationSec}%.0f" else "N/A"
      val status = if (rowCount == 0) "schema verified" else f"$rowCount records"
      log.logInfo(
        "Database write [OK] '{}': {} in {}ms ({} rec/s)",
        tableName,
        status,
        duration.asInstanceOf[AnyRef],
        throughput
      )
    }.recover { case e =>
      writeTimer.stop() // ensure timer is stopped
      log.logError(
        "Database write failed: '{}' - {}",
        tableName,
        e.getMessage
      )

      log.logDatabaseOperations(
        operation = "write",
        tableName = tableName,
        recordCount = -1,
        durationMs = -1,
        success = false
      )
      ()
    }
  }
  
  private def isDatabaseTableExists(
      tableName: String
  ): Boolean = {
    try {
      // Extract schema and table name
      val parts = tableName.split("\\.")
      val (schema, table) = if (parts.length == 2) {
        (parts(0), parts(1))
      } else {
        ("public", tableName)
      }

      // This query returns 1 row if table exists, 0 rows if not
      val checkQuery = s"""(
        |SELECT 1 
        |FROM information_schema.tables 
        |WHERE table_schema = '$schema' 
        |  AND table_name = '$table'
        |LIMIT 1
        |) AS table_check""".stripMargin

      val result = spark.read
        .jdbc(databaseUrl, checkQuery, connectionProperties)
        .count()

      val exists = result > 0

      if (!exists) {
        log.logDebug(
          "Table '{}' does not exist in schema '{}'",
          tableName,
          schema
        )
      }

      exists
    } catch {
      case e: Exception =>
        log.logError(
          "Failed to check table '{}' existence: {}",
          tableName,
          e.getMessage
        )
        false
    }
  }

  def readFromDatabase(
      query: String,
      tableName: String = ""
  ): DataFrame = {
    val readTimer = log.startTimer(s"db-read-${tableName}")
    Try {
      // Check if table exists (only if tableName is provided)
      if (tableName.nonEmpty && !isDatabaseTableExists(tableName)) {
        log.logWarn("Database read: Table '{}' not found, returning empty DataFrame", tableName)
        return spark.emptyDataFrame
      }

      // Table exists or no table name provided, proceed with read
      log.logInfo(
        "Database read: '{}'",
        if (tableName.nonEmpty) tableName else "custom query"
      )
      spark.read.jdbc(databaseUrl, query, connectionProperties)
    } match {
      case Success(df) =>
        val duration = readTimer.stop()
        val recordCount = Try(df.count()).getOrElse(-1L)
        // Restored - this is the ONLY place showing read performance metrics
        log.logDatabaseOperations(
          operation = "read",
          tableName = tableName,
          recordCount = recordCount,
          durationMs = duration,
          success = true
        )
        df
      case Failure(e) =>
        readTimer.stop()
        log.logError(
          "Database read failed: '{}' - {}",
          tableName,
          e.getMessage
        )
        // Restored - tracks failed read metrics
        log.logDatabaseOperations(
          operation = "read",
          tableName = tableName,
          recordCount = -1,
          durationMs = -1,
          success = false
        )
        spark.emptyDataFrame
    }
  }
}

object DatabaseClient {
  def apply(configModule: ConfigModule): DatabaseClient =
    new DatabaseClientImpl(configModule)
}
