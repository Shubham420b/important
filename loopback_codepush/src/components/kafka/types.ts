import { BindingKey } from "@loopback/core";
import { ConsumerConfig, EachMessagePayload, ProducerBatch, ProducerRecord } from "kafkajs"
import { Admin } from "kafkajs"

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
    maxConsumer?: number,
    tag?: string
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



