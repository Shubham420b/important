package shasta.telemetry.datapipeline
package infrastructure.repositories.database

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.slf4j.Logger
import shasta.telemetry.datapipeline.di.{ConfigModule, InfraModule}
import shasta.telemetry.datapipeline.utils.common.TimeBucket

import java.util.Properties
import shasta.telemetry.datapipeline.utils.logging.PipelineLogger
import shasta.telemetry.datapipeline.utils.logging.PipelineLoggerExtensions.RichLogger

trait OrganizationRepository {
  def fetchHistoricalMqttStats(timeBoundaries: TimeBucket): DataFrame
  def fetchCurrentOrgState: DataFrame
}

final class OrganizationRepositoryImpl(
    configModule: ConfigModule,
    infraModule: InfraModule
) extends OrganizationRepository {
  val log: Logger = configModule.log.forName("[OrgRepo]")
  val spark: SparkSession = configModule.spark
  val dbClient: DatabaseClient = infraModule.database

  override def fetchCurrentOrgState: DataFrame = {
    val dbQuery =
      """(
        |select org_id, 
        |       display_name as name, 
        |       org_type_id, 
        |       parent_org_id as org_parent_id, 
        |       state, 
        |       children
        |from public."Organization" 
        |where is_active = true
        |) AS org_table""".stripMargin

    dbClient.readFromDatabase(
      dbQuery,
      "Organization"
    )
  }

  override def fetchHistoricalMqttStats(timeBoundaries: TimeBucket): DataFrame = {
    val dbQuery =
      s"""(
        |select timestamp,
        |       mqtt_id,
        |       org_id,
        |       success,
        |       failure
        |from mqtt_count_5_m_org
        |where timestamp >= '${timeBoundaries.lowerBoundString}' and timestamp < '${timeBoundaries.upperBoundString}'
        |) AS org_mqtt_stats_table""".stripMargin

    dbClient.readFromDatabase(
      dbQuery,
      "mqtt_count_5_m_org"
    )
  }
}

object OrganizationRepository {
  def apply(
      configModule: ConfigModule,
      infraModule: InfraModule
  ): OrganizationRepository = new OrganizationRepositoryImpl(configModule: ConfigModule, infraModule: InfraModule)
}
