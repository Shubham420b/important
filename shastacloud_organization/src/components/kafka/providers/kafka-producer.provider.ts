import { BindingScope, ContextTags, inject, injectable, Provider } from '@loopback/core';
import { Kafka, Producer, ProducerBatch, ProducerRecord } from "kafkajs";
import { KafkaProducer } from "../types";
import { KafkaBindings } from "../keys";
import { kafka } from '../decorators';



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
        private kafka: Kafka
    ) {
        this.producer = kafka.producer();
        this.producer.on('producer.connect', () => {
            this.isConnected = true;
            console.log('Kafka producer connected');
        });
        this.producer.on('producer.disconnect', () => {
            this.isConnected = false;
            console.log('Kafka producer disconnected');
        });
        this.producer.on('producer.network.request_timeout', () => {
            console.log('Kafka producer request timeout');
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
        } catch (error) {
            console.error('Error sending message to Kafka:', error);
            throw error;
        }
    }

    @kafka.EnsureConnected()
    private async produceAsBatch(record: ProducerBatch): Promise<void> {
        try {
            await this.producer.sendBatch(record);
        } catch (error) {
            console.error('Error sending message to Kafka:', error);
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
            }
        } catch (error) {
            console.error('Error stopping Kafka producer:', error);
            throw error;
        }
    }
}