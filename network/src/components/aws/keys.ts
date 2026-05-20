import { BindingKey } from "@loopback/core";
import { AWSComponent } from "./aws.component";
import { AWSConfig } from "./types";
import { KafkaClient } from "@aws-sdk/client-kafka";
import { KafkaClientHandler} from "./services";

export namespace AWSBindings {
    export const COMPONENT = BindingKey.create<AWSComponent>('components.AWSComponent');

    export const CONFIG = BindingKey.create<AWSConfig>('aws.config');

    export const KAFKA_CLIENT = BindingKey.create<KafkaClient>('aws.KafkaClient');
    export const KAFKA_HANDLER = BindingKey.create<KafkaClientHandler>('aws.KafkaClient.Handler');

  //  export const ADMIN_HANDLER = BindingKey.create<KafkaAdminHandler>('kafka.Admin.Handler');
}
