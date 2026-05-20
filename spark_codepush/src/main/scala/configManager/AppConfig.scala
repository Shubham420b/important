package shasta.telemetry.datapipeline
package configManager

import com.typesafe.config
import com.typesafe.config.ConfigFactory

trait Config {
  def CGW_MODE: String
  def ENV: String
  def APP_NAME: String
  def AWS_ACCESS_KEY_ID: String
  def AWS_SECRET_ACCESS_KEY: String
  def DATABASE_URL: String
  def DATABASE_USER: String
  def DATABASE_PASSWORD: String
  def KAFKA_TYPE: String
  def MSK_CLUSTER_ARN: String
  def KAFKA_URL: String
  def CONNECTION_TOPIC: String
  def STATE_TOPIC: String
  def CLOUD_EVENT_QUEUE_TOPIC: String
  def REDIS_HOST: String
  def REDIS_PORT: Integer
  def REDIS_PASSWORD: String
  def BRONZE_BUCKET: String
  def SILVER_BUCKET: String
  def GOLD_BUCKET: String
  def CODEBASE_BUCKET: String
  def OUI_PATH: String
  def OPENSEARCH_HOST: String
  def OPENSEARCH_PORT: String
  def OPENSEARCH_USER: String
  def OPENSEARCH_PASSWORD: String
  def REGION: String
  def S3_ENDPOINT: String
  def EMAIL_TOPIC: String
  def FAILED_CATEGORY: String
  def RATE_LIMIT_CATEGORY: String
  def KEY_HEX: String
  def IV_HEX: String
  def RADIUS_FILES_PATH: String
  def CNC_RES_TOPIC: String
}

class AppConfig extends Config {
  val DEPLOYMENT_ENV: String = sys.env.getOrElse("ENV", "local")
  println("Setting up EMR job for env: ", DEPLOYMENT_ENV)
  val OPENSEARCH_ENV: String =
    if (DEPLOYMENT_ENV == "duplo_stg") "staging"
    else if (DEPLOYMENT_ENV == "duplo_prod") "prod"
    else DEPLOYMENT_ENV
private val configObj: config.Config = if (DEPLOYMENT_ENV == "local") {
  println("Setting up local deployment env")
  ConfigFactory.load("application.local.conf")
} else {
  println("Setting up cloud deployment env")
  val envVariables: java.util.Map[String, String] = System.getenv()
  val envConfig: config.Config = ConfigFactory.parseMap(envVariables)
  ConfigFactory.load(envConfig)
}
  val CGW_MODE: String = configObj.getString("CGW_MODE")
  val ENV: String = configObj.getString("ENV")
  val APP_NAME: String = configObj.getString("APP_NAME")
  val AWS_ACCESS_KEY_ID: String = configObj.getString("AWS_ACCESS_KEY_ID")
  val AWS_SECRET_ACCESS_KEY: String = configObj.getString("AWS_SECRET_ACCESS_KEY")
  val DATABASE_URL: String = configObj.getString("DATABASE_URL")
  val DATABASE_USER: String = configObj.getString("DATABASE_USER")
  val DATABASE_PASSWORD: String = configObj.getString("DATABASE_PASSWORD")
  val KAFKA_TYPE: String = configObj.getString("KAFKA_TYPE")
  val MSK_CLUSTER_ARN: String = configObj.getString("MSK_CLUSTER_ARN")
  val KAFKA_URL: String = configObj.getString("KAFKA_URL")
  val CONNECTION_TOPIC: String = configObj.getString("CONNECTION_TOPIC")
  val STATE_TOPIC: String = configObj.getString("STATE_TOPIC")
  val CLOUD_EVENT_QUEUE_TOPIC: String = configObj.getString("CLOUD_EVENT_QUEUE_TOPIC")
  val REDIS_HOST: String = configObj.getString("REDIS_HOST")
  val REDIS_PORT: Integer = configObj.getInt("REDIS_PORT")
  val REDIS_PASSWORD: String = configObj.getString("REDIS_PASSWORD")
  val BRONZE_BUCKET: String = configObj.getString("BRONZE_BUCKET")
  val SILVER_BUCKET: String = configObj.getString("SILVER_BUCKET")
  val GOLD_BUCKET: String = configObj.getString("GOLD_BUCKET")
  val CODEBASE_BUCKET: String = configObj.getString("CODEBASE_BUCKET")
  val OPENSEARCH_HOST: String = configObj.getString("OPENSEARCH_HOST")
  val OPENSEARCH_PORT: String = configObj.getString("OPENSEARCH_PORT")
  val OPENSEARCH_USER: String = configObj.getString("OPENSEARCH_USER")
  val OPENSEARCH_PASSWORD: String = configObj.getString("OPENSEARCH_PASSWORD")
  val REGION: String = configObj.getString("REGION")
  val S3_ENDPOINT: String = configObj.getString("S3_ENDPOINT")
  val TIME_PREFIX_5M: String = "/5m/"
  val TIME_PREFIX_15M: String= "/15m/"
  val TIME_PREFIX_30M: String= "/30m/"
  val WINDOW_TIME_1M: String = "1 minute"
  val WINDOW_TIME_5M: String = "5 minute"
  val WINDOW_TIME_15M: String = "15 minute"
  val WINDOW_TIME_30M: String = "30 minute"
  val DELTALAKE_CHECKPOINT_PREFIX = "/_delta_checkpoint1"
  val OUI_PATH: String = configObj.getString("OUI_PATH")
  val EMAIL_TOPIC:String = configObj.getString("EMAIL_TOPIC")
  val FAILED_CATEGORY:String = configObj.getString("FAILED_CATEGORY")
  val RATE_LIMIT_CATEGORY:String = configObj.getString("RATE_LIMIT_CATEGORY")
  val KEY_HEX: String = configObj.getString("KEY_HEX")
  val IV_HEX: String = configObj.getString("IV_HEX")
  val RADIUS_FILES_PATH: String = configObj.getString("RADIUS_FILES_PATH")
  val CNC_RES_TOPIC:String = configObj.getString("CNC_RES_TOPIC")
}