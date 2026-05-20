import { BindingScope, inject, injectable } from "@loopback/core";
import { BaseLogger } from "../../../logging";
import { CacheBindings } from "../../cache/keys";
import { WebhookCache } from "../../cache/services/webhook-cache.service";
import { WebhookBindings } from "../keys";
import { ContextTags } from "@loopback/core";
import { KafkaBindings } from "../../kafka/keys";
import { KafkaConsumerObserver } from "../../kafka/observers";
import { KafkaConsumerOptions } from "../../kafka/types";

@injectable({ tags: { [ContextTags.KEY]: WebhookBindings.WEBHOOK_MANAGER }, scope: BindingScope.SINGLETON })
export class WebhookManager extends BaseLogger {
    private maxConsumers = 0;
    private webhookOptions: {topics: (string | RegExp)[], groupId: string}[] = [];
    private tag: string;
    private id: string;
    constructor(
        @inject(CacheBindings.WEBHOOK_CACHE) private webhookCache: WebhookCache,
        @inject(KafkaBindings.CONSUMER_ENABLED) private enabled: boolean,
        @inject(KafkaBindings.CONSUMER_OBSERVER) private consumerObserver: KafkaConsumerObserver,
    ) {
        super({ method: 'msgproc', identifier: 'WebhookManager' })
        this.tag = 'WebhookManager';
        this.id = `${this.tag}-${Math.floor(Math.random() * 1000000)}`;
    }

    async init() {
        if (!this.enabled) {
            this.warn('Kafka consumer is disabled');
            return;
        }
        this.info('Starting webhook manager...');
        const webhookMSP = await this.webhookCache.getAllWebhooks();
        const options = this.consumerObserver.getOptions();
        for (const option of options) {
            if (option?.tag == 'cloud-webhook-msp') {
                for (const msp of webhookMSP) {
                    await this.applyWebhook(msp.org_id, option);
                }
            }
        }
    }

    async addNewConsumer(mspOrgId: number) {
        if (this.maxConsumers >= 50) {
            this.warn(`Max consumers reached ${this.maxConsumers}`);
            return;
        }
        const options = this.consumerObserver.getOptions();
        for (const option of options) {
            if (option?.tag == 'cloud-webhook-msp') {
                await this.applyWebhook(mspOrgId, option);
            }
        }
    }
    async applyWebhook(mspOrgId: number, option: KafkaConsumerOptions) {
        let newOption = { ...option, config: { ...option.config } };
        newOption.topics = [KAFKA.TOPIC.WEBHOOK_TOPIC + '_' + mspOrgId];
        newOption.config.groupId = option.config.groupId + '-' + mspOrgId;
        delete newOption.tag;
        await this.consumerObserver.createConsumer(newOption);
        this.webhookOptions.push({topics: newOption.topics, groupId: newOption.config.groupId});
        this.info(`Started webhook consumer for msp ${mspOrgId}`);
        this.maxConsumers++;
        this.debug(`Current consumers: ${this.maxConsumers}`);
    }
    async removeConsumer(mspOrgId: number) {
        let removed = false;
        const options = this.consumerObserver.getOptions();
        for (const option of options) {
            if (option?.tag == 'cloud-webhook-msp') {
                const groupId = option.config.groupId + '-' + mspOrgId;
                removed = await this.consumerObserver.removeConsumer(groupId);
                this.webhookOptions = this.webhookOptions.filter(_option => _option.groupId != groupId);
            }
        }
        if(removed){
            this.info(`Removed webhook consumer for msp ${mspOrgId}`);
            this.maxConsumers--;
            this.debug(`Current consumers: ${this.maxConsumers}`);
        }
    }
    storageInfo(): any {
        return {
            id: this.id,
            tag: this.tag,
            maxConsumers: this.maxConsumers,
            webhookOptions: this.webhookOptions
        }
    }
}