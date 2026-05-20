package shasta.telemetry.datapipeline
package infrastructure.repositories.database

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.slf4j.Logger
import shasta.telemetry.datapipeline.di.{ConfigModule, InfraModule}

import java.util.Properties
import shasta.telemetry.datapipeline.utils.logging.PipelineLogger
import shasta.telemetry.datapipeline.utils.logging.PipelineLoggerExtensions.RichLogger

trait ClientRepository {
  def fetchClientNickname: DataFrame
}

final class ClientRepositoryImpl(
    configModule: ConfigModule,
    infraModule: InfraModule
) extends ClientRepository {
  val log: Logger = configModule.log.forName("[ClientRepo]")
  val spark: SparkSession = configModule.spark
  val dbClient: DatabaseClient = infraModule.database

  override def fetchClientNickname: DataFrame = {
    val dbQuery =
      """(
        |select org_id, 
        |       mac, 
        |       client_name as nickname
        |from userdevice_lookup
        |) AS ue_table""".stripMargin

    dbClient.readFromDatabase(
      dbQuery,
      "userdevice_lookup"
    )
  }
}

object ClientRepository {
  def apply(
      configModule: ConfigModule,
      infraModule: InfraModule
  ): ClientRepository = new ClientRepositoryImpl(configModule, infraModule)
}
