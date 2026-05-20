import { BindingScope, config, inject, injectable } from "@loopback/core";
import { KafkaConsumerOptions, MessageProcessor } from "../types";
import { EachMessagePayload } from "kafkajs";
import { BaseLogger } from "../../../logging";
import { kafka } from "../decorators";
import { extractKafkaPayload } from "../utils";
import { SocketMessageHandler } from "../../../services";
import { ServiceBindings } from "../../../keys";
import { repository } from "@loopback/repository";
import { ReaderUserRepository, UserRepository } from "../../../repositories";
import { APIClient, APIClientBindings } from "../../api-client";
import { CacheBindings, OrgCache } from "../../cache";
import { jobRepository } from "../../../repositories/job.repository";
import { job } from "../../../models/job.model";
import { VenueBindings, VenueHandler } from "../../venue";
import { KafkaBindings } from "../keys";
import { KafkaProducerHandler } from "../services/kafka-producer-handler.service";


interface MetricCounter {
    success: number;
    failed: number;
    total: number;
}

/**
 * Defines the structure for the overall counter object (e.g., "venues").
 */
interface Counter {
    [key: string]: MetricCounter;
}

/**
 * This class is responsible for processing Kafka messages related to cloud WebSocket.
 * It receives messages from different microservices and sends them to WebUI via WebSocket.
 */
@injectable({ scope: BindingScope.SINGLETON, })
@kafka.consumerOption({
    topics: [
        KAFKA.TOPIC.CLOUD_JOB,
    ],
    config: { groupId: 'cloud-job' },
    fromBeginning: true,
    useRandomGroupId: false,
})
export class CloudJobProcessor extends BaseLogger implements MessageProcessor {
    constructor(
        @config() options: KafkaConsumerOptions,
        @repository(jobRepository)
        public jobRepository: jobRepository,
        @inject(KafkaBindings.PRODUCER_HANDLER) private producer: KafkaProducerHandler,
        
        @inject(VenueBindings.VENUE_HANDLER) public venueHandler: VenueHandler,

    ) {
        super({ method: 'msgproc', identifier: options?.config?.groupId || 'Kafka' })
    }

    /**
     * Processes a Kafka message and performs the necessary actions.
     *
     * @param payload - The Kafka message payload containing the message value.
     * @returns A Promise that resolves when the message processing is complete.
     */
    async process({ topic, message }: EachMessagePayload): Promise<void> {
        try {
            const messageValue = message.value?.toString();
            if (messageValue) {
                let { id, category, raw_data, data } = extractKafkaPayload(topic, messageValue)
                if (topic == KAFKA.TOPIC.CLOUD_JOB)
                    this.debug(`process: [${id}] travel_time:${Date.now() - parseInt(message.timestamp)}ms, topic: ${topic}, message: ${messageValue}`);
                switch (category) {
                    case KAFKA.CATEGORY.CLOUD_JOB_UPDATE:
                        await this.jobUpdate(data);
                        break

                    default:
                }

            }
        }
        catch (e) {
            this.error(`process: [topic: ${topic}] Error processing message: `, e);
        }
    }
    async duplicateVenueJobUpdate(job: job, payload: any): Promise<void> {
        const { jobId, action, counter, result, errorMessage } = payload;
        try {


            let payloadToUpdate: any = {};
            let status = job.status;
            const { updatedCounter, metrics } = this.updateCounter(((job.counter || {}) as Counter), counter);
            const updatedResult = this.updateResult(((job.result || {}) as any), result);
            if (metrics.total > 0 && metrics.total == (metrics.success + metrics.failed)) {
                status = 'completed';
                payloadToUpdate.status = status;
                payloadToUpdate.completedAt = new Date();
            }
            if (errorMessage) {
                status = 'failed';
                payloadToUpdate.status = status;
                payloadToUpdate.errorMessage = errorMessage;
                payloadToUpdate.completedAt = new Date();

            }
            payloadToUpdate.counter = updatedCounter;
            payloadToUpdate.result = updatedResult;
            payloadToUpdate.updatedAt = new Date();

            this.debug(`jobUpdate: [${jobId}][${action}] Updating job: `, payloadToUpdate);
            await this.jobRepository.updateById(jobId, payloadToUpdate);
            this.debug(`jobUpdate: [${jobId}][${action}] Updated job`);
            const { identityId } = (job.initiatedBy || {}) as any;
            if (identityId && !Number.isInteger(identityId)) {
                let body: any = {
                    id: identityId,
                    message: {
                        category: action.toUpperCase(),
                        data: {
                            status,
                            jobId,
                            errorMessage,
                            action,
                            counter:{
                                ...counter?.venue,
                            },
                            siteId:result?.venues?.length > 0 ? result.venues[0].siteId : null,
                            venueId: result?.venues?.length > 0 ? result.venues[0].venueId : null,
                        }
                    }
                }
                this.producer.send(
                    KAFKA.TOPIC.CLOUD_WEB_SOCKET,
                    identityId,
                    [{
                        value: JSON.stringify({
                            id: identityId,
                            message: {
                                category: KAFKA.TOPIC.CLOUD_WEB_SOCKET,
                                data: body
                            }
                        })
                    }]
                );

            }
            if (status == 'failed') {
                const { destSiteId } = job.metadata || {} as any;
                if (!destSiteId) {
                    this.debug(`jobUpdate: [${jobId}][${action}] No destSiteId found in metadata`);
                    return;
                }
                this.debug(`jobUpdate: [${jobId}][${action}] [siteId:${destSiteId}] Rolling back venues`);
                await this.rollbackVenues(destSiteId,{...(job.payload as any)?.duplicateOptions, jobId,action});
                this.debug(`jobUpdate: [${jobId}][${action}] [siteId:${destSiteId}] Rolled back venues`);
            }


        } catch (e) {
            this.error(`jobUpdate: [${jobId}][${action}] Error: `, e);
        }
    }

    rollbackVenues = async (siteId: number, duplicateOptions?: any) => {

        const venuesTree: any = await this.jobRepository.execute(
            `SELECT venue_id  
        FROM "Venue" WHERE is_active = true AND site_id = $1 ORDER BY level desc, venue_id desc`,
            [siteId],
        );
        for (const venue of venuesTree) {
            try {
                this.info(`Rolling back venue with ID ${venue.venue_id}`);
                await this.venueHandler.deleteVenue(venue.venue_id, { hardDelete: true,duplicateOptions });
                this.info(`Successfully rolled back venue with ID ${venue.venue_id}`);
            } catch (error) {
                this.error(`Failed to rollback venue with ID ${venue.venue_id}:`, error);
            }
        }
    }
    async jobUpdate(payload: any): Promise<void> {
        const { jobId, action, counter, result, status = 'completed' } = payload;
        try {
            const job = await this.jobRepository.findById(jobId);
            if (!job) {
                this.debug(`jobUpdate: [${jobId}][${action}] Job not found`);
                return;
            }
            switch (action) {
                case 'venue_duplication':
                   await this.duplicateVenueJobUpdate(job, payload);
                    break;
                default:
                    break;
            }
        } catch (e) {
            this.error(`jobUpdate: [${jobId}][${action}] Error: `, e);
        }
    }

    /**
     * Updates an existing counter by adding the values from a new payload.
     *
     * @param currentCounter The existing counter object to be updated.
     * @param newCounter The incoming new counter values.
     * @returns The updated counter object.
     */
    private updateCounter(currentCounter: Counter, newCounter: Counter): { updatedCounter: Counter, metrics: MetricCounter } {
        let metrics: MetricCounter = { success: 0, failed: 0, total: 0 };
        if (!newCounter) {
            return { updatedCounter: currentCounter, metrics };
        }
        // Iterate through the top-level keys in the new counter (e.g., "venues")
        for (const key in newCounter) {
            if (newCounter.hasOwnProperty(key)) {
                const newMetrics = newCounter[key];
                const currentMetrics = currentCounter[key];

                if (currentMetrics) {
                    // Key exists in the current counter: SUM the metrics
                    currentMetrics.success += (newMetrics.success || 0);
                    currentMetrics.failed += (newMetrics.failed || 0);
                    metrics = { ...currentMetrics };
                } else {
                    // Key does not exist: Initialize it in the current counter with the new metrics
                    currentCounter[key] = { ...newMetrics };
                    metrics = { ...newMetrics };
                }
            }
        }

        return { updatedCounter: currentCounter, metrics };
    }
    private updateResult(currentResult: any, newResult: any): any {
        if (!newResult) {
            return currentResult;
        }
        // Iterate through the top-level keys in the new counter (e.g., "venues")
        for (const key in newResult) {
            if (newResult.hasOwnProperty(key)) {
                const newMetrics = newResult[key];
                const currentMetrics = currentResult[key];

                if (currentMetrics) {
                    currentResult[key] = Array.isArray(newMetrics) ? [...currentMetrics, ...newMetrics] : [...currentMetrics, newMetrics];
                } else {
                    // Key does not exist: Initialize it in the current counter with the new metrics
                    currentResult[key] = Array.isArray(newMetrics) ? [...newMetrics] : [newMetrics];
                }
            }
        }

        return currentResult;
    }


}
