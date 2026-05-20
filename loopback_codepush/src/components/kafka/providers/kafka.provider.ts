import { bind, BindingScope, config, ContextTags, Provider } from "@loopback/core";
import { Kafka, KafkaConfig } from "kafkajs";
import { KafkaBindings } from "../keys";
import { kafka } from "../decorators";


/**
 * Initializes and provides an instance of the Kafka client.
 *
 * This function creates and configures an instance of the Kafka client using the provided
 * configuration options. The Kafka client is initialized with the client ID, broker addresses,
 * and SSL settings.
 *
 * @returns {Kafka} An instance of the Kafka client.
 * The Kafka client instance is used for interacting with the Kafka broker.
 */
@kafka.config({ ssl: process.env.KAFKA_SSL == 'true' })
@bind({
    tags: { [ContextTags.KEY]: KafkaBindings.KAFKA },
    scope: BindingScope.SINGLETON,
})
export class KafkaProvider implements Provider<Kafka> {
    kafka: Kafka;
    constructor(@config() private options: KafkaConfig) {
        this.kafka = new Kafka(options);
    }
    /**
     * Provides an instance of the Kafka client.
     *
     * This function is responsible for returning an instance of the Kafka client.
     * The Kafka client is initialized with the provided configuration, including
     * the client ID, broker addresses, and SSL settings.
     *
     * @returns {Kafka} An instance of the Kafka client.
     * The Kafka client instance is used for interacting with the Kafka broker.
     */
    value(): Kafka {
        return this.kafka;
    }
}