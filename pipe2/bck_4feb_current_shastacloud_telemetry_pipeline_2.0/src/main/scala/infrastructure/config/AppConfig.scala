package shasta.telemetry.datapipeline
package infrastructure.config

import com.typesafe.config.{
  Config => TypesafeConfig,
  ConfigFactory,
  ConfigException
}
import utils.logging.Slf4jLogger._
import utils.logging.PipelineLogger
import scala.util.{Try, Success, Failure}

trait EnvConfig {
  // Environment & Application
  def CGW_MODE: String
  def ENV: String
  def APP_NAME: String
  def DEPLOYMENT_ENV: String

  // AWS Configuration
  def AWS_ACCESS_KEY_ID: String
  def AWS_SECRET_ACCESS_KEY: String
  def REGION: String
  def S3_ENDPOINT: String

  // Database Configuration
  def DATABASE_URL: String
  def DATABASE_USER: String
  def DATABASE_PASSWORD: String

  // Kafka Configuration
  def KAFKA_TYPE: String
  def MSK_CLUSTER_ARN: String
  def KAFKA_URL: String
  def CONNECTION_TOPIC: String
  def STATE_TOPIC: String
  def CLOUD_EVENT_QUEUE_TOPIC: String
  def EMAIL_TOPIC: String

  // Redis Configuration
  def REDIS_HOST: String
  def REDIS_PORT: Int
  def REDIS_PASSWORD: String

  // S3 Buckets
  def BRONZE_BUCKET: String
  def SILVER_BUCKET: String
  def GOLD_BUCKET: String
  def ARTIFACTS_BUCKET: String
  def CACHE_BUCKET: String

  // OpenSearch Configuration
  def OPENSEARCH_HOST: String
  def OPENSEARCH_PORT: String
  def OPENSEARCH_USER: String
  def OPENSEARCH_PASSWORD: String

  // File Paths
  def OUI_PATH: String
  def RADIUS_FILES_PATH: String

  // Categories
  def FAILED_CATEGORY: String
  def RATE_LIMIT_CATEGORY: String

  // Encryption
  def KEY_HEX: String
  def IV_HEX: String

  // Time Window Constants
  def TIME_PREFIX_5M: String
  def TIME_PREFIX_15M: String
  def TIME_PREFIX_30M: String
  def WINDOW_TIME_1M: String
  def WINDOW_TIME_5M: String
  def WINDOW_TIME_15M: String
  def WINDOW_TIME_30M: String
  def DELTALAKE_CHECKPOINT_PREFIX: String

  // Logging
  def PIPELINE_LOG_LEVEL: String
}

class EnvConfigImpl extends EnvConfig {

  // Deployment environment constants
  private object DeploymentEnv {
    val Local: String = "local"
    val DuploStaging: String = "duplo_stg"
    val DuploProduction: String = "duplo_prod"
    val Staging: String = "staging"
    val Production: String = "prod"
  }

  // Time window constants (immutable)
  object TimeWindows {
    val Prefix5M: String = "/5m/"
    val Prefix15M: String = "/15m/"
    val Prefix30M: String = "/30m/"
    val Window1M: String = "1 minute"
    val Window5M: String = "5 minute"
    val Window15M: String = "15 minute"
    val Window30M: String = "30 minute"
  }

  private val log = PipelineLogger("[AppConfig]")

  val deploymentEnv: String = sys.env.getOrElse("ENV", DeploymentEnv.Local)
  log.logInfo("Configuration loaded >> Deployment environment: {}", deploymentEnv)
  val opensearchEnv: String = deploymentEnv match {
    case DeploymentEnv.DuploStaging    => DeploymentEnv.Staging
    case DeploymentEnv.DuploProduction => DeploymentEnv.Production
    case other                         => other
  }

  private lazy val configObj: TypesafeConfig = {
    Try {
      if (deploymentEnv == DeploymentEnv.Local) {
        ConfigFactory.load("application.local.conf")
      } else {
        val envConfig: TypesafeConfig = ConfigFactory.systemEnvironment()
        ConfigFactory.load(envConfig)
      }
    } match {
      case Success(config) => config
      case Failure(exception) =>
        throw new ConfigException.Generic(
          s"Failed to load configuration for environment: $deploymentEnv. Error: ${exception.getMessage}"
        )
    }
  }

  private def getConfigString(key: String): String = {
    Try(configObj.getString(key)) match {
      case Success(value) => value
      case Failure(exception) =>
        throw new ConfigException.Missing(key)
    }
  }

  private def getConfigInt(key: String): Int = {
    Try(configObj.getInt(key)) match {
      case Success(value) => value
      case Failure(exception) =>
        throw new ConfigException.Missing(key)
    }
  }

  // Environment & Application - lazy initialization for performance
  val DEPLOYMENT_ENV: String = sys.env.getOrElse("ENV", "local")
  val OPENSEARCH_ENV: String =
    if (DEPLOYMENT_ENV == "duplo_stg") "staging"
    else if (DEPLOYMENT_ENV == "duplo_prod") "prod"
    else DEPLOYMENT_ENV
  lazy val CGW_MODE: String = getConfigString("CGW_MODE")
  lazy val ENV: String = getConfigString("ENV")
  lazy val APP_NAME: String = getConfigString("APP_NAME")

  lazy val USE_CACHE_OPTIMIZATION: Boolean = true

  // AWS Configuration
  lazy val AWS_ACCESS_KEY_ID: String = getConfigString("AWS_ACCESS_KEY_ID")
  lazy val AWS_SECRET_ACCESS_KEY: String = getConfigString(
    "AWS_SECRET_ACCESS_KEY"
  )
  lazy val REGION: String = getConfigString("REGION")
  lazy val S3_ENDPOINT: String = getConfigString("S3_ENDPOINT")

  // Database Configuration
  lazy val DATABASE_URL: String = getConfigString("DATABASE_URL")
  lazy val DATABASE_USER: String = getConfigString("DATABASE_USER")
  lazy val DATABASE_PASSWORD: String = getConfigString("DATABASE_PASSWORD")

  // Kafka Configuration
  lazy val KAFKA_TYPE: String = getConfigString("KAFKA_TYPE")
  lazy val MSK_CLUSTER_ARN: String = getConfigString("MSK_CLUSTER_ARN")
  lazy val KAFKA_URL: String = getConfigString("KAFKA_URL")
  lazy val CONNECTION_TOPIC: String = getConfigString("CONNECTION_TOPIC")
  lazy val STATE_TOPIC: String = getConfigString("STATE_TOPIC")
  lazy val CLOUD_EVENT_QUEUE_TOPIC: String = getConfigString(
    "CLOUD_EVENT_QUEUE_TOPIC"
  )
  lazy val EMAIL_TOPIC: String = getConfigString("EMAIL_TOPIC")

  // Redis Configuration
  lazy val REDIS_HOST: String = getConfigString("REDIS_HOST")
  lazy val REDIS_PORT: Int = getConfigInt("REDIS_PORT")
  lazy val REDIS_PASSWORD: String = getConfigString("REDIS_PASSWORD")

  // S3 Buckets
  val BRONZE_BUCKET: String = getConfigString("BRONZE_BUCKET")
  val SILVER_BUCKET: String = getConfigString("SILVER_BUCKET")
  val GOLD_BUCKET: String = getConfigString("GOLD_BUCKET")

  val CACHE_BUCKET: String = getConfigString("ARTIFACTS_BUCKET")
  lazy val ARTIFACTS_BUCKET: String = getConfigString("ARTIFACTS_BUCKET")

  // OpenSearch Configuration
  lazy val OPENSEARCH_HOST: String = getConfigString("OPENSEARCH_HOST")
  lazy val OPENSEARCH_PORT: String = getConfigString("OPENSEARCH_PORT")
  lazy val OPENSEARCH_USER: String = getConfigString("OPENSEARCH_USER")
  lazy val OPENSEARCH_PASSWORD: String = getConfigString("OPENSEARCH_PASSWORD")

  // File Paths
  lazy val OUI_PATH: String = getConfigString("OUI_PATH")
  lazy val RADIUS_FILES_PATH: String = getConfigString("RADIUS_FILES_PATH")

  // Categories
  lazy val FAILED_CATEGORY: String = getConfigString("FAILED_CATEGORY")
  lazy val RATE_LIMIT_CATEGORY: String = getConfigString("RATE_LIMIT_CATEGORY")

  // Encryption
  lazy val KEY_HEX: String = getConfigString("KEY_HEX")
  lazy val IV_HEX: String = getConfigString("IV_HEX")

  // Time Window Constants (final values - no config lookup needed)
  final val TIME_PREFIX_5M: String = TimeWindows.Prefix5M
  final val TIME_PREFIX_15M: String = TimeWindows.Prefix15M
  final val TIME_PREFIX_30M: String = TimeWindows.Prefix30M
  final val WINDOW_TIME_1M: String = TimeWindows.Window1M
  final val WINDOW_TIME_5M: String = TimeWindows.Window5M
  final val WINDOW_TIME_15M: String = TimeWindows.Window15M
  final val WINDOW_TIME_30M: String = TimeWindows.Window30M
  final val DELTALAKE_CHECKPOINT_PREFIX: String = "/_delta_checkpoint1"

  // Logging
  lazy val PIPELINE_LOG_LEVEL: String = getConfigString("PIPELINE_LOG_LEVEL")
}

object EnvConfig {
  def apply(): EnvConfig = new EnvConfigImpl()
}
