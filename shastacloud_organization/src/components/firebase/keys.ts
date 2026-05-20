import { BindingKey } from "@loopback/core";
import { FirebaseComponent } from "./firebase.component";
import { FirebaseAdmin, FirebaseConfig } from "./types";
import { NotificationHandler } from "./services/notification.service";
/**
 * This namespace contains constants representing binding keys for various Firebase-related components.
 */

export namespace FirebaseBindings {
    /**
     * Binding key for the FirebaseComponent.
     * This key can be used to inject an instance of FirebaseComponent into other parts of the application.
     */
    export const COMPONENT = BindingKey.create<FirebaseComponent>('components.FirebaseComponent');

    /**
     * Binding key for the Firebase client.
     * This key can be used to inject an instance of Firebase-client instance into other parts of the application.
     */
    export const FIREBASE = BindingKey.create<FirebaseAdmin>('firebase.admin');
    export const CONFIG = BindingKey.create<FirebaseConfig>('firebase.config');

    export const NOTIFICATION_HANDLER = BindingKey.create<NotificationHandler>('firebase.notification.handler');

    /**
     * Binding key for the KafkaAdminHandler.
     * This key can be used to inject an instance of KafkaAdminHandler into other parts of the application.
     */
    // export const ADMIN_HANDLER = BindingKey.create<KafkaAdminHandler>('kafka.Admin.Handler');

    // export const CONSUMER_OBSERVER = BindingKey.create<KafkaConsumerObserver>('kafka.Consumer.Observer')
    // export const CONSUMER_ENABLED = BindingKey.create<boolean>('kafka.Consumer.Enabled')
    // export const TOPIC_JSON = BindingKey.create<TopicJson[]>('kafka.TopicJson')

    /**
     * The key used to store class-level metadata for `@kafka.consumerOption`
     */
    // export const CONSUMER_OPTION_METADATA_CLASS_KEY = MetadataAccessor.create<
    //     KafkaConsumerOptions,
    //     ClassDecorator
    // >('kafka:class.consumerOption');

    // export const KAFKA_OPTION_METADATA_CLASS_KEY = MetadataAccessor.create<
    //     Omit<KafkaConfig, 'brokers'>,
    //     MethodDecorator
    // >('kafka:class.config');

}
