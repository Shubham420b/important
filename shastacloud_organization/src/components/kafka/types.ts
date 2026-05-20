import { BindingKey } from "@loopback/core";
import { Admin, ConsumerConfig, EachMessagePayload, ProducerBatch, ProducerRecord } from "kafkajs"
export type KafkaAdmin = Admin
export interface KafkaProducer {
    send: (record: ProducerRecord) => Promise<void>,
    sendBatch: (record: ProducerBatch) => Promise<void>,
    stop: () => Promise<void>
}


export interface KafkaConsumerOptions {
    topics: (string | RegExp)[];
    config: ConsumerConfig;
    fromBeginning?: boolean;
    processorBindingKey?: BindingKey<MessageProcessor>
    useRandomGroupId?: boolean
    tag?: string,
    maxConsumer?: number
}

export interface MessageProcessor {
    process: (payload: EachMessagePayload) => Promise<void>;
}

export interface CloudKafkaMessage {
    id: string
    message: {
      category: string
      data: any
    },
    timestamp?: number,
}
export type VenueAlarmItem = {
    venueId: number,
    orgId: number,
    infras: [{ infraItemId: number, macAddress: string, displayName: string, type: string, infraType: string, infraCategory: number, status: string, lastStatusAt: Date }]
}
export type TopicJson = {
        topic: string | RegExp,
        numPartitions: string,
        replicationFactor: string,
        configEntries: {name?: string, value?: string}[]
};
