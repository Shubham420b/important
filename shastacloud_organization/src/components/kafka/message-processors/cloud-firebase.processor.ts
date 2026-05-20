import { BindingScope, config, inject, injectable } from "@loopback/core";
import { KafkaConsumerOptions, MessageProcessor } from "../types";
import { EachMessagePayload } from "kafkajs";
import { BaseLogger } from "../../../logging";
import { kafka } from "../decorators";
import { extractKafkaPayload } from "../utils";
import { ReaderDbDataSource } from "../../../datasources";
import { NotificationHandler } from '../../firebase/services/notification.service';
import { FirebaseBindings } from "../../firebase";
import { CacheBindings, VenueCache } from '../../cache';

@injectable({ scope: BindingScope.SINGLETON })
@kafka.consumerOption({
    topics: [KAFKA.TOPIC.CLOUD_FIREBASE],
    config: { groupId: 'cloud-firebase' },
    fromBeginning: false,
})
export class CloudFirebaseProcessor extends BaseLogger implements MessageProcessor {
    constructor(
        @config() options: KafkaConsumerOptions,
        @inject(FirebaseBindings.NOTIFICATION_HANDLER) 
        private notificationHandler: NotificationHandler,
        @inject('datasources.reader_db') private readerDbDataSource: ReaderDbDataSource,
        @inject(CacheBindings.VENUE_CACHE) private venueCache: VenueCache,
    ) {
        super({ method: 'msgproc', identifier: options?.config?.groupId || 'Kafka', log_level: 'error' })
    }

    /**
     * Processes each Kafka message payload.
     *
     * @param payload - The Kafka message payload containing the message value.
     * @returns A Promise that resolves when the message processing is complete.
     */
    async process({ topic, message }: EachMessagePayload): Promise<void> {
        try {
            const messageValue = message.value?.toString();
            if(messageValue){
                let { id, category, raw_data, data } = extractKafkaPayload(topic, messageValue)
                this.debug(`travel_time:${Date.now() - parseInt(message.timestamp)}ms, topic: ${topic}, message: ${messageValue}`);

                await this.getSubscription(raw_data)

            }
        } catch (e) {
            this.error(`process: [topic: ${topic}] Error processing message: `, e);
        }
    }

    async getSubscription(message_value: any): Promise<void> {
        if(!message_value) { return }
        const {title, body, data} = message_value

        try {
            if (!data?.payload?.venue_id) {
                this.debug("Missing venue_id in payload");
                return;
            }
            const venueId = data?.payload?.venue_id;
            const venue = await this.venueCache.get(venueId);

            if(!venue){
                this.debug(`Venue ${venueId} not found in cache or inactive`);
                return
            }

            let site_venue_id = venue.siteId;            
            const result: { device_tokens: string[] | null }[] = await this.readerDbDataSource.execute(
                `SELECT array_agg(device_token) AS device_tokens 
                 FROM public.notification_subscriptions 
                 WHERE venue_id = $1 AND expired_at > NOW()`, 
                [site_venue_id]
            );
            
            const deviceTokens: string[] = result[0]?.device_tokens || [];
            if (!deviceTokens.length) {
                //this.debug(`No active device tokens found for venue_id: ${site_venue_id}`);
                return;
            }

            await this.notificationHandler.sendPushNotification(deviceTokens, title, body, data);
                
        } catch(e) {
            this.error(`getSubscription: Error: `, e);
        }
    }
}
