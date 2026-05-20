package shasta.telemetry.datapipeline
package utilsManager

import org.apache.spark.sql.DataFrame
import shasta.telemetry.datapipeline.configManager.{AppConfig, DatabaseConfig}
import software.amazon.awssdk.regions.Region
import software.amazon.awssdk.services.kafka.KafkaClient
import software.amazon.awssdk.services.kafka.model.{DescribeClusterRequest, DescribeClusterResponse, GetBootstrapBrokersRequest, GetBootstrapBrokersResponse}

import java.util.Properties

object CustomUtils{
  val alert_code_map: Map[String, Map[String, String]] = Map(
    "venue_alr_1" -> Map(
      "display_name" -> "Cloud has lost connection to more than 30% of the venue infrastructures",
      "alert_impact" -> "Major"
    ),
    "venue_alr_6" -> Map(
      "display_name" -> "AAA server not responding",
      "alert_impact" -> "Major"
    ),
    "venue_alr_7" -> Map(
      "display_name" -> "AAA server slow response",
      "alert_impact" -> "Major"
    ),
    "venue_alr_8" -> Map(
      "display_name" -> "DNS server is unreachable",
      "alert_impact" -> "Major"
    ),
    "venue_alr_9" -> Map(
      "display_name_1" -> "Rogue Wireless AP Detected",
      "display_name_2" -> "AP disconnected from Cloud and still transmitting SSID",
      "alert_impact" -> "Major"
    ),
    "venue_alr_14" -> Map(
      "display_name" -> "Cloud has more than 10 reboots for the venue infrastructures",
      "alert_impact" -> "Critical"
    ),
    "alr_14" -> Map(
      "display_name" -> "Infrastructure Reboot",
      "alert_impact" -> "Critical"
    )
  )

  def getTablePrefix(deploymentEnv: String): String = {
    val tablePrefix: String = if (deploymentEnv == "dev") {
      "dev_aps1_red_"
    } else if (deploymentEnv == "test") {
      "test_aps1_red_"
    } else if (deploymentEnv == "staging") {
      "stage_usw2_red_"
    } else if (deploymentEnv == "prod") {
      "prod_usw2_red_"
    } else {
      "dev_aps1_red_"
    }
    tablePrefix
  }

  def generateTableName(bucketName: String, timePrefix: String, tablePrefix: String,  tableSuffix: String): String = {
    val tableName: String = "s3a://" + bucketName + timePrefix + tablePrefix + tableSuffix
    tableName
  }

  private def writeBatchToConsole(dfToWrite: DataFrame): Unit = {
    dfToWrite
      .write
      .format("console")
      .mode("append")
      .option("truncate", "false")
      .option("numRows", 1000)
      .option("numRows", 10)
      .save()
  }

  def writeBatchToDeltaLake(dfToWrite: DataFrame, partitionCol: Seq[String], tablePath: String, deltalakeCheckpointPrefix: String): Unit = {
    println("Writing data to deltalake table: ", tablePath)
    dfToWrite
      .write
      .format("delta")
      .mode("append")
      .partitionBy(partitionCol:_*)
      .option("mergeSchema", "true")
      .option("checkpointLocation", tablePath + deltalakeCheckpointPrefix)
      .save(tablePath)
  }

  def getDBConnectionProperties(databaseConfig: DatabaseConfig): Properties = {
    val connectionProperties = new Properties()
    connectionProperties.setProperty("user", databaseConfig.dbUserName)
    connectionProperties.setProperty("password", databaseConfig.dbPassword)
    connectionProperties.setProperty("Driver", "org.postgresql.Driver")
    connectionProperties.setProperty("serverTimezone", "UTC")
    connectionProperties
  }
  def getMSKBrokers(clusterArn: String, region: Region): String = {
    val kafkaClient = KafkaClient.builder().region(region).build()
    val request = GetBootstrapBrokersRequest.builder().clusterArn(clusterArn).build()
    val response: GetBootstrapBrokersResponse = kafkaClient.getBootstrapBrokers(request)
    val brokerList = response.bootstrapBrokerStringTls()

    brokerList
  }
}
