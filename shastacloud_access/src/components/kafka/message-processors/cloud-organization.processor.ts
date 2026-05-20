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
    topics: [KAFKA.TOPIC.ORG_TOPIC],
    config: { groupId: 'cloud-organization' },
    fromBeginning: true,
    maxConsumer: 2
})
export class CloudOrganizationProcessor extends BaseLogger implements MessageProcessor {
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

                if (topic == KAFKA.TOPIC.ORG_TOPIC) {
                    switch (category) {
                        case KAFKA.CATEGORY.HARD_DELETE_ORG:
                            await this.hardDeleteOrg(data, id);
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

    private async _hardDeleteOrg(data: any, identityId: string = 'unknown') {
        const _orgId = data['orgId']
        try {
            const item = Util._objectWithProperties(data, ['orgId'])
            this.info(`hardDeleteOrg: [${identityId}][${_orgId}] payload : ${JSON.stringify(item)}`);

            const getNetworkIdsQuery = `
                SELECT DISTINCT network_id from pan WHERE org_id = $1
            `
            const networkIdsRes = await this.organizationMasterDBRepository.execute(getNetworkIdsQuery, [item.orgId]);
            const networkIds = networkIdsRes?.map((ele: any) => ele.network_id);

            // Hard Delete Passphrases
            const deletePassphraseQuery = `
                DELETE FROM pan_passphrases pp
                USING pan p
                WHERE pp.pan_id = p.pan_id
                AND p.org_id = $1;
            `;

            await this.organizationMasterDBRepository.execute(deletePassphraseQuery, [item.orgId]);
            this.debug(`hardDeleteOrg: [${identityId}][${_orgId}] Deleted Passphrases for Organization`);

            const deletePanQuery  = `
                DELETE
                FROM pan 
                WHERE org_id = $1
            `;

            // Hard Delete PANs from Telemetry DB
            await this.organizationMasterDBRepository.execute(deletePanQuery, [item.orgId]);
            this.debug(`hardDeleteOrg: [${identityId}][${_orgId}] Deleted PANs from Telemetry DB for Organization: ${item.orgId}`);
            
            // Hard Delete PANs from Infrastructure DB
            await this.infraDataSourceMaster.execute(deletePanQuery, [item.orgId]);
            this.debug(`hardDeleteOrg: [${identityId}][${_orgId}] Deleted PANs from Infrastructure DB for Organization: ${item.orgId}`);

            try{
                // Delete MPSK entries
                if(networkIds && networkIds.length > 0) {
                     let deleteNetworksPayload = {
                        entry_list: networkIds.map((id: number) => (`network_${id}`))
                     }

                    // Delete MPSK entries
                    let mpskDeleteNetworkResponse = await this.mpskAPI.deletePassphrasesByNetworkId(deleteNetworksPayload);
                    if (mpskDeleteNetworkResponse.success) {
                        this.info(`Successfully deleted new passphrase values from MPSK`);
                    } else {
                        this.warn(`MPSK deletion of new values partially failed: ${JSON.stringify(mpskDeleteNetworkResponse)}`);
                    }
                }
            } catch(e){
                this.error(`hardDeleteOrg: [${identityId}][${_orgId}] Error deleting MPSK entries: `, e);
            }

            this.sessionManager.delByOrg(item.orgId);
            this.debug(`hardDeleteOrg: [${identityId}][${_orgId}] done`);
        } catch (e) {
            this.error(`hardDeleteOrg: [${identityId}][${_orgId}]:`, e);
        }
    }
    async hardDeleteOrg(data: any, identityId: string = 'unknown') {
        try {
            data = Array.isArray(data) ? data : [data];
            if (data?.length)
                await PromisePool.withConcurrency(1)
                    .for(data)
                    .process(async (item: any) => {
                        await this._hardDeleteOrg(item, identityId)
                    })
        } catch (e) {
            this.error(`hardDeleteOrg: [${identityId}]:`, e);
        }
    }

}