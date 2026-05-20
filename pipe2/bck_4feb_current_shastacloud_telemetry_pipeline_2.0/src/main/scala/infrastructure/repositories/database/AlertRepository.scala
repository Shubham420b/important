package shasta.telemetry.datapipeline
package infrastructure.repositories.database

import org.slf4j.Logger
import org.apache.spark.sql.{DataFrame, SparkSession}
import utils.logging.PipelineLoggerExtensions.RichLogger
import di.{ConfigModule, InfraModule}

import shasta.telemetry.datapipeline.utils.common.TimeBucket

trait AlertRepository {
  def fetchActiveAlarms: DataFrame
  def fetchActiveAlerts: DataFrame
  def fetchActiveRebootEvents(timeBoundaries: TimeBucket): DataFrame
  def fetchHistoricalWebhookEvents(timeBoundaries: TimeBucket): DataFrame
}

final class AlertRepositoryImpl(
    configModule: ConfigModule,
    infraModule: InfraModule
) extends AlertRepository {
  val log: Logger = configModule.log.forName("[AlertRepo]")
  val spark: SparkSession = configModule.spark
  val dbClient: DatabaseClient = infraModule.database

  override def fetchActiveAlarms: DataFrame = {
    val dbQuery =
      """
        |(
        | SELECT
        |   org_id,
        |   venue_id,
        |   alert_id
        | FROM
        |   alerts
        | WHERE
        |   alert_status = 'open'
        |   AND alert_type = 'alarm'
        |) AS alerts_table""".stripMargin

    dbClient.readFromDatabase(
      dbQuery,
      "alerts"
    )
  }

  override def fetchActiveAlerts: DataFrame = {
    val dbQuery =
      s"""
         |(
         | SELECT
         |  *
         | FROM
         |   alerts
         | WHERE
         |   updated_at is not null
         |   AND is_active = true
         |   AND alert_status not in ('silent', 'silent_acknowledge')
         |   AND CASE
         |     WHEN alert_code ilike 'venue_%' THEN infra_id is null
         |     ELSE infra_id is not null END
         |) as alerts_table""".stripMargin

    dbClient.readFromDatabase(
      dbQuery,
      "alerts"
    )
  }

  override def fetchActiveRebootEvents(timeBoundaries: TimeBucket): DataFrame = {
    val dbQuery =
      s"""
         |(
         | SELECT
         |    timestamp,
         |    org_id,
         |    venue_id,
         |    device_serial,
         |    (payload->>'infra_id')::int as infra_id,
         |    (payload->>'site_id')::int as site_id,
         |    payload->>'reason' as reason,
         |    payload->>'infra_name' as infra_name,
         |    payload->>'infra_category_name' as infra_category
         | FROM
         |    events
         | WHERE
         |    event_type = 'pipeline.unit.boot-up'
         |    AND timestamp >= '${timeBoundaries.lowerBoundString}'
         |    AND timestamp < '${timeBoundaries.upperBoundString}'
         | ORDER BY
         |    timestamp DESC
         |) as reboot_events_table""".stripMargin

    dbClient.readFromDatabase(
      dbQuery,
      "events"
    )
  }

  override def fetchHistoricalWebhookEvents(timeBoundaries: TimeBucket): DataFrame = {
    val dbQuery =
      s"""
        |(
        | SELECT
        |   org_id,
        |   count(case when status_code >= 200 and status_code <300 then status_code end) as success,
        |   count(case when status_code >= 400 and status_code < 500 then status_code end) as series400,
        |   count(case when status_code >= 500 and status_code < 600 then status_code end) as series500,
        |   count(case when status_code = 999 then status_code end) as rate_limit
        | FROM
        |   webhook_events
        | WHERE
        |   timestamp >= '${timeBoundaries.lowerBoundString}'
        |   AND timestamp < '${timeBoundaries.upperBoundString}'
        | GROUP BY
        |   org_id
        |) AS webhook_events_table""".stripMargin

    dbClient.readFromDatabase(
      dbQuery,
      "webhook_events"
    )
  }
}

object AlertRepository {
  def apply(
      configModule: ConfigModule,
      infraModule: InfraModule
  ): AlertRepositoryImpl = new AlertRepositoryImpl(
    configModule: ConfigModule,
    infraModule: InfraModule
  )
}
