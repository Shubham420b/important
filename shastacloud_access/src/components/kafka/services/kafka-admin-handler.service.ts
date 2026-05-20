import { BindingScope, ContextTags, inject, injectable } from "@loopback/core";
import { KafkaAdmin } from "../types";
import { KafkaBindings } from "../keys";
import { BaseLogger } from "../../../logging";
import { RetryUtil, UtilBindings } from "../../../components/util";

import { kafka } from "../../../components/kafka/decorators";
import { GroupDescriptions } from "kafkajs";

@injectable({
    scope: BindingScope.SINGLETON,
    tags: {[ContextTags.KEY]: KafkaBindings.ADMIN_HANDLER},
})
/**
 * A service class responsible for handling Kafka admin operations.
 * It extends the BaseLogger class for logging purposes.
 */
export class KafkaAdminHandler extends BaseLogger {
    private isConnected: boolean = false;
    private connectionLock: Promise<void> | null = null;

    constructor(@inject(KafkaBindings.ADMIN) private kafkaAdmin: KafkaAdmin,
    @inject(UtilBindings.RETRY_UTIL) private retryUtil: RetryUtil,

    ) {
        super({ method: 'kafkaadmin', identifier: 'organization-group-' + process.env.NODE_ENV || 'Kafka' })
        this.kafkaAdmin.on('admin.connect', () => {
            this.isConnected = true;
            console.log('Kafka admin connected');
        });
        this.kafkaAdmin.on('admin.disconnect', () => {
            this.isConnected = false;
            console.log('Kafka admin disconnected');
        });
    }

    
    
    /**
     * Disconnects from the Kafka admin client.
     * @returns A promise that resolves when the disconnection is complete.
     */
    async disconnect(){
        if(this.isConnected){
            await this.kafkaAdmin.disconnect()
        }
    }

    @kafka.EnsureConnected()
    async describeGroups(groupIds: string[]): Promise<GroupDescriptions> {
        return this.kafkaAdmin.describeGroups(groupIds)
    }

    /**
     * Fetches consumer group offsets for specific topics.
     * @param options Object containing groupId and topics
     * @returns A promise that resolves with the offset information
     */
    @kafka.EnsureConnected()
    async fetchOffsets(options: { groupId: string; topics: string[] }): Promise<Array<{ topic: string; partitions: Array<{ partition: number; offset: string }> }>> {
        try {
            this.info(`Fetching offsets for group ${options.groupId} and topics ${options.topics.join(', ')}`);
            const result = await this.kafkaAdmin.fetchOffsets(options);
            return result;
        } catch (e) {
            this.error(`Error fetching offsets for group ${options.groupId}:`, e);
            throw e;
        }
    }

    /**
     * Fetches metadata for specific topics.
     * @param options Object containing topics array
     * @returns A promise that resolves with the topic metadata
     */
    @kafka.EnsureConnected()
    async fetchTopicMetadata(options: { topics: string[] }): Promise<{ topics: Array<{ name: string; partitions: Array<{ partitionId: number }> }> }> {
        try {
            this.info(`Fetching metadata for topics ${options.topics.join(', ')}`);
            const result = await this.kafkaAdmin.fetchTopicMetadata(options);
            return result;
        } catch (e) {
            this.error(`Error fetching topic metadata for ${options.topics.join(', ')}:`, e);
            throw e;
        }
    }

    /**
     * Fetches offsets for a specific topic.
     * @param topic The topic to fetch offsets for
     * @returns A promise that resolves with the topic offset information
     */
    @kafka.EnsureConnected()
    async fetchTopicOffsets(topic: string): Promise<Array<{ partition: number; offset: string; high: string; low: string }>> {
        try {
            this.info(`Fetching offsets for topic ${topic}`);
            const result = await this.kafkaAdmin.fetchTopicOffsets(topic);
            return result;
        } catch (e) {
            this.error(`Error fetching topic offsets for ${topic}:`, e);
            throw e;
        }
    }

    /**
     * Establishes a connection to the Kafka admin client.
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
        if (this.connectionLock) {
            return this.connectionLock;
        }

        this.connectionLock = new Promise(async (resolve, reject) => {
            try {
                await this.retryUtil.retry(async () => {
                    await this.kafkaAdmin.connect();
                }, {
                    maxRetry: 3,
                    waitingPeriodMS: [0, 3000, 5000],
                    tag: 'kafka-admin-connection',
                }
                );
                resolve();
            } catch (error) {
                console.error('Error connecting Kafka admin:', error);
                reject(error);
            } finally {
                this.connectionLock = null;
            }
        });

        return this.connectionLock;
    }
}