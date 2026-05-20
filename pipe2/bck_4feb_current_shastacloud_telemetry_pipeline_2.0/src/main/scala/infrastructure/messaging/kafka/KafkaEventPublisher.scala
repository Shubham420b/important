package shasta.telemetry.datapipeline
package infrastructure.messaging.kafka

import org.slf4j.Logger

import scala.util.{Failure, Try}
import software.amazon.awssdk.regions.Region
import org.apache.kafka.clients.CommonClientConfigs
import org.apache.kafka.clients.producer.{KafkaProducer, ProducerConfig, ProducerRecord}

import di.ConfigModule
import utils.logging.Slf4jLogger._
import utils.logging.PipelineLoggerExtensions.{LoggerOps, RichLogger}
import infrastructure.config.EnvConfig

trait KafkaEventPublisher {
  def send(record: String, topic: String, key: String): Try[Unit]
  def flush(): Unit
  def close(): Unit
}

final class KafkaEventPublisherImpl(configModule: ConfigModule)
    extends KafkaEventPublisher {
  val log: Logger = configModule.log.forName("[KafkaClient]")

  val envConfig: EnvConfig = configModule.config
  private implicit val region: Region = Region.of(envConfig.REGION)

  private lazy val producer: KafkaProducer[String, String] = {
    val props = new java.util.Properties()
    val brokers = resolveBrokers()
    props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers)
    props.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, "SSL")
    props.put(
      ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
      "org.apache.kafka.common.serialization.StringSerializer"
    )
    props.put(
      ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
      "org.apache.kafka.common.serialization.StringSerializer"
    )
    // Add: props.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, "0") if needed

    log.logInfo(
      """Kafka producer initialized
        |  >> Brokers: {}
        |  >> Broker count: {}
        |  >> Security: SSL""".stripMargin,
      brokers.take(50),
      brokers.split(",").length
    )
    new KafkaProducer[String, String](props)
  }

  // Broker resolution logic - can be called from companion object
  private def resolveBrokers(): String = envConfig.KAFKA_TYPE match {
    case "msk" =>
      val brokers = MskBootstrapResolver.resolve(
        envConfig.MSK_CLUSTER_ARN,
        Region.of(envConfig.REGION)
      )
      log.logInfo(
        """Resolving MSK brokers
          |  >> Cluster ARN: {}
          |  >> Region: {}""".stripMargin,
        envConfig.MSK_CLUSTER_ARN,
        envConfig.REGION
      )
      brokers
    case "kafka" =>
      log.logInfo("Using standard Kafka brokers >> URL: {}", envConfig.KAFKA_URL)
      envConfig.KAFKA_URL
    case invalid =>
      log.logError("Invalid Kafka type: {} >> Expected: msk or kafka", invalid)
      throw new IllegalArgumentException(
        s"Invalid Kafka type: $invalid (expected: msk, kafka)"
      )
  }

  override def send(
      record: String,
      topic: String,
      key: String = null
  ): Try[Unit] = Try {
    val timer = log.startTimer(s"kafka-send-$topic")
    val message = new ProducerRecord[String, String](topic, null, record)
    producer.send(message) // Async — non-blocking

    val duration = timer.stop()
    log.logDebug(
      """Kafka message sent
        |  >> Topic: {}
        |  >> Message size: {} bytes
        |  >> Duration: {} ms""".stripMargin,
      topic,
      record.length,
      duration
    )
  }.recoverWith { case e: Exception =>
    log.logError(
      """Kafka send failed
        |  >> Topic: {}
        |  >> Error: {}
        |  >> Message size: {} bytes""".stripMargin,
      topic,
      e.getMessage,
      record.length
    )
    Failure(e)
  }

  override def flush(): Unit = {
    producer.flush()
    log.logInfo("Kafka producer flushed")
  }

  override def close(): Unit = {
    producer.close()
    log.logInfo("Kafka producer closed")
  }
}

object KafkaEventPublisher {
  def apply(configModule: ConfigModule): KafkaEventPublisherImpl = new KafkaEventPublisherImpl(configModule)
  def resolveBrokers(
      kafkaType: String,
      kafkaUrl: String,
      mskClusterArn: String,
      region: String
  ): String = kafkaType match {
    case "msk" =>
      MskBootstrapResolver.resolve(mskClusterArn, Region.of(region))
    case "kafka" =>
      kafkaUrl
    case invalid =>
      throw new IllegalArgumentException(
        s"Invalid Kafka type: $invalid (expected: msk, kafka)"
      )
  }
}
