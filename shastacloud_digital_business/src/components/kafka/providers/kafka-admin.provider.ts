import { ContextTags, BindingScope, Provider, inject, bind } from "@loopback/core";
import { Kafka } from "kafkajs";
import { KafkaAdmin } from "../types";
import { KafkaBindings } from "../keys";

/**
 * Provides a singleton instance of Kafka Admin.
 * This class is responsible for creating and managing a Kafka admin instance.
 *
 * @class KafkaAdminProvider
 * @implements {Provider<KafkaAdmin>}
 */
@bind({
    tags: { [ContextTags.KEY]: KafkaBindings.ADMIN },
    scope: BindingScope.SINGLETON,
})
export class KafkaAdminProvider implements Provider<KafkaAdmin> {
    /**
     * Creates an instance of KafkaAdminProvider.
     *
     * @param {Kafka} kafka - The Kafka instance provided by the ProviderBindings.KAFKA binding.
     * @memberof KafkaAdminProvider
     */
    constructor(@inject(KafkaBindings.KAFKA) private kafka: Kafka) {

    }

    /**
     * Returns a Kafka Admin instance.
     *
     * @returns {KafkaAdmin} - The Kafka Admin instance.
     * @memberof KafkaAdminProvider
     */
    value(): KafkaAdmin {
        return this.kafka.admin();
    }
}
