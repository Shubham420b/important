package shasta.telemetry.datapipeline
package infrastructure.messaging.kafka

import software.amazon.awssdk.regions.Region
import software.amazon.awssdk.services.kafka.KafkaClient
import software.amazon.awssdk.services.kafka.model.{
  GetBootstrapBrokersRequest,
  GetBootstrapBrokersResponse
}

object MskBootstrapResolver {
  def resolve(clusterArn: String, region: Region): String = {
    val kafkaClient = KafkaClient.builder().region(region).build()
    val request =
      GetBootstrapBrokersRequest.builder().clusterArn(clusterArn).build()
    val response: GetBootstrapBrokersResponse =
      kafkaClient.getBootstrapBrokers(request)
    val brokerList = response.bootstrapBrokerStringTls()
    kafkaClient.close()
    brokerList
  }
}
