package shasta.telemetry.datapipeline
package Service

import configManager.{AppConfig, DatabaseConfig}

import org.apache.spark.sql.{DataFrame, SparkSession}
import shasta.telemetry.datapipeline.utilsManager.CustomUtils.getDBConnectionProperties

import java.util.Properties

object DatabaseService extends AppConfig {
  private val connectionProperties: Properties = getDBConnectionProperties(DatabaseConfig(DATABASE_URL, DATABASE_USER, DATABASE_PASSWORD))

  def writeBatchToDatabase(dfToWrite: DataFrame, tableName: String): Unit = {
    println("Writing in database for table: ", tableName)
    try {
      dfToWrite
        .write
        .mode("append")
        .jdbc(DATABASE_URL, tableName, connectionProperties)
    }
    catch {
      case e: Exception => {
        println("Error while writing to db: ", e)
        throw e
      }
    }
  }
  def readDataFromDatabase(sparkClient: SparkSession, databaseQuery: String): DataFrame = {
    sparkClient
      .read
      .jdbc(
        DATABASE_URL, databaseQuery, connectionProperties
      )
  }
}
