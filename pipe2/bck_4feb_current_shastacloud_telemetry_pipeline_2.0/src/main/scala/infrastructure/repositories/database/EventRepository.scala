package shasta.telemetry.datapipeline
package infrastructure.repositories.database

import org.slf4j.Logger
import org.apache.spark.sql.{DataFrame, SparkSession}

import di.{ConfigModule, InfraModule}
import utils.common.TimeBucket
import utils.logging.PipelineLoggerExtensions.RichLogger

trait EventRepository {
  def fetchHistoricalRebootEvents(timeBoundaries: TimeBucket): DataFrame
}

final class EventRepositoryImpl(configModule: ConfigModule, infraModule: InfraModule) extends EventRepository {
  val log: Logger = configModule.log.forName("[EventRepo]")
  val spark: SparkSession = configModule.spark
  val dbClient: DatabaseClient = infraModule.database

  override def fetchHistoricalRebootEvents(timeBoundaries: TimeBucket): DataFrame = {
    val dbQuery =
      """(
        |SELECT org_id,
        |       venue_id,
        |       device_id,
        |       event_timestamp,
        |       event_type,
        |       event_details
        |FROM events
        |WHERE event_type = 'reboot'
        |) AS reboot_events_table""".stripMargin

    dbClient.readFromDatabase(
      dbQuery,
      "events"
    )
  }
}

object EventRepository {
  def apply(
      configModule: ConfigModule,
      infraModule: InfraModule
  ): EventRepositoryImpl = new EventRepositoryImpl(
    configModule: ConfigModule,
    infraModule: InfraModule
  )
}
