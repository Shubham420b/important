package shasta.telemetry.datapipeline
package infrastructure.repositories.database

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.slf4j.Logger
import shasta.telemetry.datapipeline.di.{ConfigModule, InfraModule}

import java.util.Properties
import shasta.telemetry.datapipeline.utils.logging.PipelineLogger
import shasta.telemetry.datapipeline.utils.logging.PipelineLoggerExtensions.RichLogger

trait VenueRepository {
  def fetchCurrentVenueState: DataFrame
}
final class VenueRepositoryImpl(
    configModule: ConfigModule,
    infraModule: InfraModule
) extends VenueRepository {
  val log: Logger = configModule.log.forName("[VenueRepo]")
  val spark: SparkSession = configModule.spark
  val dbClient: DatabaseClient = infraModule.database

  override def fetchCurrentVenueState: DataFrame = {
    val dbQuery =
      """(
        |select org_id, 
        |       venue_id, 
        |       name as venue_name, 
        |       venue_type as venue_type_id, 
        |       parent_venue_id as venue_parent_id, 
        |       state, 
        |       children, 
        |       venue_address as address,
        |       vstack,
        |       time_zone
        |from public."Venue" 
        |where is_active = true
        |) AS venue_table""".stripMargin

    dbClient.readFromDatabase(
      dbQuery,
      "Venue"
    )
  }
}

object VenueRepository {
  def apply(
      configModule: ConfigModule,
      infraModule: InfraModule
  ): VenueRepository = new VenueRepositoryImpl(configModule, infraModule)
}
