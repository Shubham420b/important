import { bind, BindingScope, config, ContextTags, inject, Provider } from "@loopback/core";
import { KafkaClient } from "@aws-sdk/client-kafka"
import { AWSBindings } from "../keys";
import { AWSConfig } from "../types";

/**
 * Provides an instance of the AWS Kafka client.
 *
 * This provider initializes an Kafka client with the provided AWS region and credentials.
 * The credentials are fetched from environment variables.
 *
 * @class KafkaClientProvider
 * @implements {Provider<KafkaClient>}
 * @property {KafkaClient} kafkaClient - An instance of the AWS Kafka client.
 */
@bind({
    tags: { [ContextTags.KEY]: AWSBindings.KAFKA_CLIENT },
    scope: BindingScope.SINGLETON,
})
export class KafkaClientProvider implements Provider<KafkaClient> {
    kafkaClient: KafkaClient;
    constructor(@inject(AWSBindings.CONFIG) private options: AWSConfig) {
        this.kafkaClient = new KafkaClient({
            ...options
        })
    }
    /**
     * Provides an instance of the AWS Kafka client.
     *
     * @returns {KafkaClient} An instance of the AWS Kafka client.
     */
    value(): KafkaClient {
        return this.kafkaClient;
    }
}