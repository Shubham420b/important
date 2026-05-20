import { BindingScope, config, inject, injectable } from "@loopback/core";
import { KafkaConsumerOptions, MessageProcessor } from "../types";
import { EachMessagePayload } from "kafkajs";
import { BaseLogger } from "../../../logging";
import { kafka } from "../decorators";
import { extractKafkaPayload } from "../utils";
import { OrganizationMasterDBRepository } from "../../../repositories";
import { repository } from "@loopback/repository";
import PromisePool from "@supercharge/promise-pool";
import { SessionBindings, SessionManager } from "../../session";
import { MPSKAPI, MPSKBindings } from "../../mpsk";
import { InfraDbDataSourceMaster } from "../../../datasources";


@injectable({ scope: BindingScope.SINGLETON })
@kafka.consumerOption({
    topics: [KAFKA.TOPIC.NETWORK_TOPIC],
    config: { groupId: 'cloud-network' },
    fromBeginning: true,
    maxConsumer: 2
})
export class CloudNetworkProcessor extends BaseLogger implements MessageProcessor {
    constructor(
        @config() options: KafkaConsumerOptions,
        @repository(OrganizationMasterDBRepository) private organizationMasterDBRepository: OrganizationMasterDBRepository,
        @inject('datasources.infra_db_master') private infraDataSourceMaster: InfraDbDataSourceMaster,
        @inject(MPSKBindings.MPSK_API) private mpskAPI: MPSKAPI,
        @inject(SessionBindings.SESSION_MANAGER)
        private sessionManager: SessionManager,
    ) {
        super({ method: 'msgproc', identifier: options?.config?.groupId || 'Kafka' })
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
            if (messageValue) {
                let { id, category, raw_data, data } = extractKafkaPayload(topic, messageValue)
                this.debug(`process: [${id}] travel_time:${Date.now() - parseInt(message.timestamp)}ms, topic: ${topic}, message: ${messageValue}`);

                if (topic == KAFKA.TOPIC.NETWORK_TOPIC) {
                    switch (category) {
                        case KAFKA.CATEGORY.UPDATE_NETWORK:
                            await this.updateNetwork(data, id);
                            break;
                        case KAFKA.CATEGORY.DELETE_NETWORK:
                            await this.deleteNetwork(data, id);
                            break;
                        default:
                    }
                }

            }
        }
        catch (e) {
            this.error(`process: [topic: ${topic}] Error processing message: `, e);
        }
    }

    private async _deleteNetwork(data: any, identityId: string = 'unknown') {
        
        const networkId = data?.networkId;
        // Network delete logic
        try {
            const item = Util._objectWithProperties(data, ['networkId'])
            this.info(`deleteNetwork: [${identityId}][${networkId}] payload : ${JSON.stringify(item)}`);

            // Soft Delete Passphrases
            const deletePassphraseQuery = `
                UPDATE pan_passphrases pp
                SET is_active = false, updated_at = now()
                FROM pan p
                WHERE pp.pan_id = p.pan_id AND p.network_id = $1 AND pp.is_active = TRUE
            `;
            await this.organizationMasterDBRepository.execute(deletePassphraseQuery, [networkId]);
            this.debug(`deleteNetwork: [${identityId}][${networkId}] Deleted Passphrases for Network Id: ${networkId}`);

            // Soft delete PAN Query
            const deletePanQuery  = `
                UPDATE pan 
                SET is_active = false, updated_at = now()
                WHERE network_id = $1 AND is_active = true
            `;

            await this.organizationMasterDBRepository.execute(deletePanQuery, [networkId]);
            this.debug(`deleteNetwork: [${identityId}][${networkId}] Deleted PANs from Telemetry DB for Network Id: ${networkId}`);

            await this.infraDataSourceMaster.execute(deletePanQuery, [networkId]);
            this.debug(`deleteNetwork: [${identityId}][${networkId}] Deleted PANs from Infrastructure DB for Network Id: ${networkId}`);

            try {
                // Delete Network from MPSK Service
                let deleteNetworksPayload = {
                    db_list: [`network_${networkId}`]
                }

                // Delete MPSK entries
                let mpskDeleteNetworkResponse = await this.mpskAPI.deletePassphrasesByNetworkId(deleteNetworksPayload);
                if (mpskDeleteNetworkResponse.success) {
                    this.info(`Successfully deleted new passphrase values from MPSK`);
                } else {
                    this.warn(`MPSK deletion of new values partially failed: ${JSON.stringify(mpskDeleteNetworkResponse)}`);
                }
            } catch (mpskError) {
                this.error(`deleteNetwork: [${identityId}][${networkId}] Error deleting passphrases from MPSK: `, mpskError);
            }

            this.debug(`deleteNetwork: [${identityId}][${networkId}] done`);
        } catch (e) {
            this.error(`deleteNetwork: [${identityId}][${networkId}]:`, e);
        }
    }
    async deleteNetwork(data: any, identityId: string = 'unknown') {
        try {
            data = Array.isArray(data) ? data : [data];
            if (data?.length)
                await PromisePool.withConcurrency(1)
                    .for(data)
                    .process(async (item: any) => {
                        await this._deleteNetwork(item, identityId)
                    })
        } catch (e) {
            this.error(`deleteNetwork: [${identityId}]:`, e);
        }
    }

    private async _updateNetwork(data: any, identityId: string = 'unknown') {
        const networkId = data?.networkId;
        // SSID Update in MPSK Service logic
        try {
            const item = Util._objectWithProperties(data, ['networkId', 'ssid'])
            this.info(`updateNetwork: [${identityId}][${networkId}] payload : ${JSON.stringify(item)}`);

            // Update the PSK List in MPSK Service with new Network Name
            try {
                let updateSSIDPayload = {
                    db_name: `network_${networkId}`,
                    entry_list: [item.ssid]
                }

                // Update MPSK entries
                let mpskUpdateNetworkResponse = await this.mpskAPI.updateSSID(updateSSIDPayload);
                if (mpskUpdateNetworkResponse.success) {
                    this.info(`Successfully updated network name in MPSK for Network ID: ${networkId}`);
                } else {
                    this.error(`MPSK update of network name failed: ${JSON.stringify(mpskUpdateNetworkResponse)}`);
                }
            } catch (mpskError) {
                this.error(`updateNetwork: [${identityId}][${networkId}] Error updating network name in MPSK: `, mpskError);
            }

            this.debug(`updateNetwork: [${identityId}][${networkId}] done`);
        }
        catch (e) {
            this.error(`updateNetwork: [${identityId}][${networkId}]:`, e);
        }
    }


    async updateNetwork(data: any, identityId: string = 'unknown') {
        try {
            data = Array.isArray(data) ? data : [data];
            if (data?.length)
                await PromisePool.withConcurrency(1)
                    .for(data)
                    .process(async (item: any) => {
                        await this._updateNetwork(item, identityId)
                    })
        } catch (e) {
            this.error(`updateNetwork: [${identityId}]:`, e);
        }
    }
}