package shasta.telemetry.datapipeline
package Service

import configManager.AppConfig

import org.apache.kafka.clients.CommonClientConfigs
import org.apache.kafka.clients.producer.{KafkaProducer, ProducerConfig, ProducerRecord}
import shasta.telemetry.datapipeline.utilsManager.CustomUtils.getMSKBrokers
import software.amazon.awssdk.regions.Region

import java.util.Properties

object KafkaService extends AppConfig{
  private val props = new Properties()
  private val kafkaBrokers: String = if (KAFKA_TYPE == "msk") {
    getMSKBrokers(MSK_CLUSTER_ARN, Region.of(REGION))
  } else if (KAFKA_TYPE == "kafka") {
    KAFKA_URL
  } else {
    println("Error in configure kafka type")
    sys.exit(1)
  }
  props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaBrokers)
  props.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, "SSL")
  props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringSerializer")
  props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringSerializer")
  //  props.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, "0")
  val producer = new KafkaProducer[String, String](props)

  def sendToKafka(record: String, topic: String): Unit = {
    try{
//      val producer = new KafkaProducer[String, String](props)
      val message = new ProducerRecord[String, String](topic, null, record)
      producer.send(message)
//      producer.close()
    }catch {
      case e: Exception =>
        println("Function: sendToKafka")
        e.printStackTrace()
    }
  }

}
