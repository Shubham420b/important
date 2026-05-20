import { bind, BindingScope, ContextTags, inject, injectable, Provider } from "@loopback/core";
import { Kafka, Producer, ProducerBatch, ProducerRecord, RecordMetadata } from "kafkajs";
import { KafkaProducer } from "../types";
import { KafkaBindings } from "../keys";
import { MetricsBindings } from "../../metrics/keys";
import { MetricsKafkaProducerCollector } from "../../metrics/metrics-collector/kafka-producer.collector";


import { kafka } from '../decorators';
import { KAFKA_PRODUCER_EVENT } from "../../metrics/constant";



@injectable({
    tags: { [ContextTags.KEY]: KafkaBindings.PRODUCER },
    scope: BindingScope.SINGLETON,
})
export class KafkaProducerProvider implements Provider<KafkaProducer> {
    private producer: Producer;
    private isConnected: boolean = false;
    private connectionLock: Promise<void> | null = null;

    constructor(
        @inject(KafkaBindings.KAFKA)
        private kafka: Kafka,
        @inject(MetricsBindings.KAFKA_PRODUCER_COLLECTOR) private kafkaProducerCollector: MetricsKafkaProducerCollector,

    ) {
        this.producer = kafka.producer();
        this.producer.on('producer.connect', () => {
            this.isConnected = true;
            console.log('Kafka producer connected');
            this.kafkaProducerCollector.add({
                name: KAFKA_PRODUCER_EVENT.connect
            })
            this.kafkaProducerCollector.add({
                name: KAFKA_PRODUCER_EVENT.connection_status,
                status: 1
            })
        });
        this.producer.on('producer.disconnect', () => {
            this.isConnected = false;
            console.log('Kafka producer disconnected');
            this.kafkaProducerCollector.add({
                name: KAFKA_PRODUCER_EVENT.disconnect
            })
            this.kafkaProducerCollector.add({
                name: KAFKA_PRODUCER_EVENT.connection_status,
                status: 0
            })
        });
        this.producer.on('producer.network.request_timeout', () => {
            console.log('Kafka producer request timeout');
            this.kafkaProducerCollector.add({
                name: KAFKA_PRODUCER_EVENT.request_timeout
            })
        })
        
    }

    value(): KafkaProducer {
        return {
            send: (record: ProducerRecord) => this.produce(record),
            sendBatch: (record: ProducerBatch) => this.produceAsBatch(record),
            stop: () => this.stop()
        };
    }

    @kafka.EnsureConnected()
    private async produce(record: ProducerRecord): Promise<void> {
        try {
            await this.producer.send(record);
            this.kafkaProducerCollector.add({
                name: KAFKA_PRODUCER_EVENT.produce,
                topic: record.topic,
            })
        } catch (error) {
            console.error('Error sending message to Kafka:', error);
            this.kafkaProducerCollector.add({
                name: KAFKA_PRODUCER_EVENT.produce_error,
                topic: record.topic,
            })
            throw error;
        }
    }

    @kafka.EnsureConnected()
    private async produceAsBatch(record: ProducerBatch): Promise<void> {
        try {
            await this.producer.sendBatch(record);
            if(record.topicMessages){
                for(const topicMessages of record.topicMessages){
                    this.kafkaProducerCollector.add({
                        name: KAFKA_PRODUCER_EVENT.produce,
                        topic: topicMessages.topic,
                    })
                }
            }
        } catch (error) {
            console.error('Error sending message to Kafka:', error);
            if(record.topicMessages){
                for(const topicMessages of record.topicMessages){
                    this.kafkaProducerCollector.add({
                        name: KAFKA_PRODUCER_EVENT.produce_error,
                        topic: topicMessages.topic,
                    })
                }
            }
            throw error;
        }
    }

    /**
     * Establishes a connection to the Kafka producer.
     *
     * This method is idempotent, meaning it can be called multiple times
     * without causing issues. It returns a promise that resolves when the
     * connection is successfully established or rejects if there's an error.
     *
     * The connection is locked during the process to prevent concurrent
     * connection attempts. If a connection attempt is already in progress,
     * it returns the existing promise.
     *
     * @returns A promise that resolves when the connection is established.
     * @throws An error if the connection fails.
     */
    private async establishConnection(): Promise<void> {
        if(this.connectionLock){
            return this.connectionLock;
        }

        this.connectionLock = new Promise(async (resolve, reject) => {
            try {
                await this.producer.connect();
                resolve();
            } catch (error) {
                console.error('Error connecting Kafka producer:', error);
                reject(error);
            } finally {
                this.connectionLock = null;
            }
        });

        return this.connectionLock;
    }

    private async stop() {
        try {
            if(this.isConnected) {
                await this.producer.disconnect();
                this.isConnected = false;
            }
        } catch (error) {
            console.error('Error stopping Kafka producer:', error);
            throw error;
        }
    }
}