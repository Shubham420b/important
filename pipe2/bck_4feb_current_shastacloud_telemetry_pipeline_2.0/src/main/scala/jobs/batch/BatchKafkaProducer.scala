// package shasta.telemetry.datapipeline.jobs.batchpackage



// import org.apache.kafka.clients.CommonClientConfigs
// import org.apache.kafka.clients.producer.{KafkaProducer, ProducerConfig, ProducerRecord}
// import software.amazon.awssdk.regions.Region
// import scala.util.Try

// /**
//  * Singleton Kafka producer for BatchNotification to avoid serialization issues in Spark.
//  * This object can be safely referenced from Spark closures without causing serialization errors.
//  */
// object BatchKafkaProducer {
  
//   @transient private lazy val producer: KafkaProducer[String, String] = {
//     val kafkaType = sys.env.getOrElse("KAFKA_TYPE", "kafka")
//     val kafkaUrl = sys.env.getOrElse("KAFKA_URL", "localhost:9092")
//     val mskClusterArn = sys.env.getOrElse("MSK_CLUSTER_ARN", "")
//     val region = sys.env.getOrElse("REGION", "ap-south-1")
    
//     val props = new java.util.Properties()
    
//     val brokers = kafkaType match {
//       case "msk" =>
//         // Resolve MSK brokers - implement MskBootstrapResolver or use kafkaUrl
//         kafkaUrl
//       case "kafka" =>
//         kafkaUrl
//       case _ =>
//         throw new IllegalArgumentException(s"Invalid KAFKA_TYPE: $kafkaType")
//     }
    
//     props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers)
//     props.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, "SSL")
//     props.put(
//       ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
//       "org.apache.kafka.common.serialization.StringSerializer"
//     )
//     props.put(
//       ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
//       "org.apache.kafka.common.serialization.StringSerializer"
//     )
    
//     new KafkaProducer[String, String](props)
//   }
  
//   def send(record: String, topic: String, key: String = null): Try[Unit] = Try {
//     val message = new ProducerRecord[String, String](topic, key, record)
//     producer.send(message)
//   }
  
//   def flush(): Unit = producer.flush()
  
//   def close(): Unit = producer.close()
// }
