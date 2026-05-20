import { BindingKey } from "@loopback/core";
import { AWSComponent } from "./aws.component";
import { AWSConfig } from "./types";
import { S3Client } from "@aws-sdk/client-s3";
import { SESClient } from "@aws-sdk/client-ses";
import { KafkaClient } from "@aws-sdk/client-kafka";
import { KafkaClientHandler, S3ClientHandler } from "./services";

export namespace AWSBindings {
    export const COMPONENT = BindingKey.create<AWSComponent>('components.AWSComponent');

    export const CONFIG = BindingKey.create<AWSConfig>('aws.config');

    export const S3_CLIENT = BindingKey.create<S3Client>('aws.S3Client');
    export const SES_CLIENT = BindingKey.create<SESClient>('aws.SESClient');
    export const KAFKA_CLIENT = BindingKey.create<KafkaClient>('aws.KafkaClient');
    export const S3_HANDLER = BindingKey.create<S3ClientHandler>('aws.S3Client.Handler');
    export const KAFKA_HANDLER = BindingKey.create<KafkaClientHandler>('aws.KafkaClient.Handler');

  //  export const ADMIN_HANDLER = BindingKey.create<KafkaAdminHandler>('kafka.Admin.Handler');
}
