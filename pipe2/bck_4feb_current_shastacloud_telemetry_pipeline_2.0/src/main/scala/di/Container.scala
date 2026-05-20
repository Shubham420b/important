package shasta.telemetry.datapipeline
package di

import org.slf4j.Logger
import java.time.LocalDateTime
import org.apache.spark.sql.SparkSession

import utils.logging.Slf4jLogger._
import utils.logging.PipelineLogger
import infrastructure.config.EnvConfig
import infrastructure.spark.SparkSessionProvider
import infrastructure.messaging.kafka.KafkaEventPublisher
import infrastructure.repositories.database.{
  AlertRepository,
  ClientRepository,
  DatabaseClient,
  InfrastructureRepository,
  OrganizationRepository,
  VenueRepository
}
import infrastructure.repositories.delta.DeltaClient

final case class Container(
    jobSubmittedAt: LocalDateTime,
    config: ConfigModule,
    infra: InfraModule,
    repos: RepositoriesModule
)

final case class ConfigModule(
    config: EnvConfig,
    spark: SparkSession,
    log: Logger
)

final case class InfraModule(
    database: DatabaseClient,
    delta: DeltaClient,
    kafka: KafkaEventPublisher
)

final case class RepositoriesModule(
    orgRepo: OrganizationRepository,
    venueRepo: VenueRepository,
    infraRepo: InfrastructureRepository,
    clientRepo: ClientRepository,
    alertRepo: AlertRepository
)

object Container {
  val log: Logger = PipelineLogger("[ContainerFactory]")
  def build(jobStartedAt: LocalDateTime): Container = {
    log.logInfo("Creating BatchContainer")
    val jobSubmittedAt: LocalDateTime = jobStartedAt
    log.logInfo(
      "Job start time captured: timestamp={}",
      jobSubmittedAt.toString
    )

    lazy val configModule: ConfigModule = {
      log.logInfo("Initializing EnvConfig from environment")
      val envConfig: EnvConfig = EnvConfig()
      val sparkProvider = SparkSessionProvider(envConfig)
      log.logInfo("Creating Spark session")
      val sparkSession = sparkProvider.getOrCreateSparkSession()
      log.logInfo("Spark session created")
      log.logInfo(
        "Spark session ready: appId={}, master={}",
        sparkSession.sparkContext.applicationId,
        sparkSession.sparkContext.master
      )
      ConfigModule(envConfig, sparkSession, log)
    }
    lazy val infraModule: InfraModule = {
      log.logInfo("Creating Infrastructure Module")
      val databaseClient = DatabaseClient(configModule)
      val deltaClient = DeltaClient(configModule)
      val kafkaProducer = KafkaEventPublisher(configModule)
      InfraModule(databaseClient, deltaClient, kafkaProducer)
    }
    lazy val repositoriesModule: RepositoriesModule = {
      log.logInfo("Creating Repositories Module")
      val orgRepo = OrganizationRepository(configModule, infraModule)
      val venueRepo = VenueRepository(configModule, infraModule)
      val infraRepo = InfrastructureRepository(configModule, infraModule)
      val userRepo = ClientRepository(configModule, infraModule)
      val alertRepo = AlertRepository(configModule, infraModule)
      RepositoriesModule(orgRepo, venueRepo, infraRepo, userRepo, alertRepo)
    }
    lazy val containerInstance: Container = {
      log.logInfo("Creating Container instance")
      Container(
        jobSubmittedAt,
        configModule,
        infraModule,
        repositoriesModule
      )
    }
    containerInstance
  }

  def shutdown(container: Container): Unit = {
    log.logInfo("Starting container shutdown")
    try {
      if (container.config.spark != null) {
        log.logInfo("Stopping Spark session")
        container.config.spark.stop()
      }
    } catch {
      case e: Throwable =>
        log.logError("Error stopping Spark session: {}", e.getMessage)
    }
    log.logInfo("Container shutdown complete")
  }
  implicit class ContainerOps(private val c: Container) extends AnyVal {
    def jobSubmittedAt: LocalDateTime = c.jobSubmittedAt
    def spark: SparkSession = c.config.spark
    def envConfig: EnvConfig = c.config.config
    def log: Logger = c.config.log

    def dbClient: DatabaseClient = c.infra.database
    def deltaClient: DeltaClient = c.infra.delta
    def kafkaClient: KafkaEventPublisher = c.infra.kafka

    def orgRepo: OrganizationRepository = c.repos.orgRepo
    def venueRepo: VenueRepository = c.repos.venueRepo
    def infraRepo: InfrastructureRepository = c.repos.infraRepo
    def userRepo: ClientRepository = c.repos.clientRepo
    def alertRepo: AlertRepository = c.repos.alertRepo
  }
}
