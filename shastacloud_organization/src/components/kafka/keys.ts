import { BindingKey, MetadataAccessor } from "@loopback/core";
import { KafkaAdmin, KafkaConsumerOptions, KafkaProducer, TopicJson } from "./types";
import { Kafka, KafkaConfig } from "kafkajs";
import { KafkaComponent } from "./kafka.component";
import { KafkaProducerHandler, KafkaAdminHandler } from "./services";
import { KafkaConsumerObserver } from "./observers";

/**
 * This namespace contains constants representing binding keys for various Kafka-related components.
 * These binding keys can be used to inject instances of Kafka, KafkaProducer, KafkaAdmin, and KafkaComponent into other parts of the application.
 */

export namespace KafkaBindings {
    /**
     * Binding key for the KafkaComponent.
     * This key can be used to inject an instance of KafkaComponent into other parts of the application.
     */
    export const COMPONENT = BindingKey.create<KafkaComponent>('components.KafkaComponent');

    /**
     * Binding key for the Kafka client.
     * This key can be used to inject an instance of Kafka into other parts of the application.
     */
    export const KAFKA = BindingKey.create<Kafka>('kafka.Kafka');

    /**
     * Binding key for the KafkaProducer.
     * This key can be used to inject an instance of KafkaProducer into other parts of the application.
     */
    export const PRODUCER = BindingKey.create<KafkaProducer>('kafka.Producer');

    /**
     * Binding key for the KafkaAdmin.
     * This key can be used to inject an instance of KafkaAdmin into other parts of the application.
     */
    export const ADMIN = BindingKey.create<KafkaAdmin>('kafka.Admin');

    /**
     * Binding key for the KafkaProducerHandler.
     * This key can be used to inject an instance of KafkaProducerHandler into other parts of the application.
     */
    export const PRODUCER_HANDLER = BindingKey.create<KafkaProducerHandler>('kafka.Producer.Handler');

    /**
     * Binding key for the KafkaAdminHandler.
     * This key can be used to inject an instance of KafkaAdminHandler into other parts of the application.
     */
    export const ADMIN_HANDLER = BindingKey.create<KafkaAdminHandler>('kafka.Admin.Handler');

    export const CONSUMER_OBSERVER = BindingKey.create<KafkaConsumerObserver>('kafka.Consumer.Observer')
    export const CONSUMER_ENABLED = BindingKey.create<boolean>('kafka.Consumer.Enabled')
    export const KAFKA_TOPIC_MANAGE_ENABLED = BindingKey.create<boolean>('kafka.TopicManage.Enabled')
    export const TOPIC_JSON = BindingKey.create<TopicJson[]>('kafka.TopicJson')

    /**
     * The key used to store class-level metadata for `@kafka.consumerOption`
     */
    export const CONSUMER_OPTION_METADATA_CLASS_KEY = MetadataAccessor.create<
        KafkaConsumerOptions,
        ClassDecorator
    >('kafka:class.consumerOption');

    export const KAFKA_OPTION_METADATA_CLASS_KEY = MetadataAccessor.create<
        Omit<KafkaConfig, 'brokers'>,
        MethodDecorator
    >('kafka:class.config');

}
