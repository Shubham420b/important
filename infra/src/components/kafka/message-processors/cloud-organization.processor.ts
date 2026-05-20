import {BindingScope, config, inject, injectable} from "@loopback/core";
import {KafkaConsumerOptions, MessageProcessor} from "../types";
import {EachMessagePayload} from "kafkajs";
import {BaseLogger} from "../../../logging";
import {kafka} from "../decorators";
import {extractKafkaPayload} from "../utils";
import {
    InfraTypeRepository,
    InfrastructureRepository,
    OrganizationRepository,
    VenueRepository,
} from "../../../repositories";
import {repository} from "@loopback/repository";
import PromisePool from "@supercharge/promise-pool";
import {SessionBindings, SessionManager} from '../../session';
import {EntityBindings, EntityHandler} from '../../entity';
import {CGWBindings} from '../../cgw';
import {BackProcessUtil, ProfileUtil, UtilBindings} from '../../util';
import {ProfileRepository} from '../../../repositories/profile.repository';
import {KafkaBindings} from '../keys';
import {KafkaProducerHandler} from '../services';
import {defaultOrgCapabilities} from '../../../models/organization';

@injectable({scope: BindingScope.SINGLETON})
@kafka.consumerOption({
    topics: [KAFKA.TOPIC.ORG_TOPIC],
    config: {groupId: "cloud-organization"},
    fromBeginning: true,
})
export class CloudOrganizationProcessor
    extends BaseLogger
    implements MessageProcessor {
    constructor(
        @config() options: KafkaConsumerOptions,
        @repository(OrganizationRepository)
        private organizationRepository: OrganizationRepository,
        @repository(VenueRepository)
        public venueRepository: VenueRepository,
        @repository(InfrastructureRepository)
        public infrastructureRepository: InfrastructureRepository,
        @repository(ProfileRepository)
        public profileRepository: ProfileRepository,
        @inject(KafkaBindings.PRODUCER_HANDLER)
        private producer: KafkaProducerHandler,
        @inject(EntityBindings.ENTITY_HANDLER) private entityHandler: EntityHandler,
        @inject(SessionBindings.SESSION_MANAGER)
        private sessionManager: SessionManager,
        @repository(InfraTypeRepository)
        public InfraTypeRepository: InfraTypeRepository,
        @inject(UtilBindings.BACKPROCESS_UTIL)
        private backProcessUtil: BackProcessUtil,
        @inject(UtilBindings.PROFILE_UTIL)
        private profileUtil: ProfileUtil,
        @inject(CGWBindings.CGW_ENABLED, {optional: true}) private CGW_ENABLED: boolean,

    ) {
        super({
            method: "msgproc",
            identifier: options?.config?.groupId || "Kafka",
        });
    }

    /**
     * Processes each Kafka message payload.
     *
     * @param payload - The Kafka message payload containing the message value.
     * @returns A Promise that resolves when the message processing is complete.
     */
    async process({topic, message}: EachMessagePayload): Promise<void> {
        try {
            const messageValue = message.value?.toString();
            if (messageValue) {
                let {id, category, raw_data, data} = extractKafkaPayload(
                    topic,
                    messageValue
                );
                this.debug(
                    `process: [${id}] travel_time:${Date.now() - parseInt(message.timestamp)
                    }ms, topic: ${topic}, message: ${messageValue}`
                );

                if (topic == KAFKA.TOPIC.ORG_TOPIC) {
                    switch (category) {
                        case KAFKA.CATEGORY.CREATE_ORG:
                            await this.createOrg(data, id);
                            break;
                        case KAFKA.CATEGORY.UPDATE_ORG:
                            await this.updateOrg(data, id);
                            break;
                        case KAFKA.CATEGORY.DELETE_ORG:
                            await this.deleteOrg(data, id);
                            break;
                        case KAFKA.CATEGORY.HARD_DELETE_ORG:
                            await this.hardDeleteOrg(data, id);
                            break;
                        case KAFKA.CATEGORY.CREATE_ORG_INFRA:
                            await this.createOrg(data, id);
                            break;
                        case KAFKA.CATEGORY.UPDATE_ORG_INFRA:
                            await this.updateOrg(data, id);
                            break;
                        case KAFKA.CATEGORY.DELETE_ORG_INFRA:
                            await this.deleteOrg(data, id);
                            break;
                        case KAFKA.CATEGORY.HARD_DELETE_ORG_INFRA:
                            await this.hardDeleteOrg(data, id);
                            break;
                        default:
                    }
                }
            }
        } catch (e) {
            this.error(`process: [topic: ${topic}] Error processing message: `, e);
        }
    }

    private async _createOrg(data: any, identityId: string = "unknown") {
        const _orgId = data["orgId"];
        if (!_orgId) {
            this.error(`createOrg: [${identityId}][${_orgId}] :`, "No orgId passed");
            return;
        }
        const tx = await this.venueRepository.dataSource.beginTransaction({});
        const options = {transaction: tx};
        try {
            this.info(`createOrg: [${identityId}][${_orgId}] payload : ${JSON.stringify(data)}`);

            const item = Util._objectWithProperties(data, [
                "orgId",
                "tipEntityId",
                "orgDisplayName",
                "orgTypeId",
                "parentOrgId",
                "topMspId",
                "parentPath",
                "level",
                "capabilities"
            ]);

            if (!item.capabilities) {
                item.capabilities = defaultOrgCapabilities;
            }

            const query = `INSERT INTO public."Organization"(
                                org_id, display_name, tip_entity_id, is_active, org_type_id, parent_org_id, top_msp_id, parent_path, level, capabilities)
                                VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10::jsonb)`

            const params = [item.orgId, item.orgDisplayName, item.tipEntityId, true, item.orgTypeId, item.parentOrgId, item.topMspId, item.parentPath, item.level, JSON.stringify(item.capabilities)];
            this.debug(`createOrg: [${identityId}][${_orgId}] query : ${query}`);
            this.debug(`createOrg: [${identityId}][${_orgId}] params : ${JSON.stringify(params)}`);

            await this.organizationRepository.execute(query, params, options);
            this.debug(`createOrg: [${identityId}][${_orgId}] created org`);

            if (item?.parentPath && item.parentPath?.length > 0 && item.orgTypeId != CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID) {
                const updateChildrenQuery = `UPDATE "Organization" SET children = array_append(children, $1) where org_id = any($2)`;
                const updateChildrenParams = [item.orgId, item.parentPath]
                this.debug(`createOrg: [${identityId}][${_orgId}] updateChildrenQuery : ${updateChildrenQuery}`);
                this.debug(`createOrg: [${identityId}][${_orgId}] updateChildrenParams : ${JSON.stringify(updateChildrenParams)}`);
                await this.organizationRepository.execute(updateChildrenQuery, updateChildrenParams, options)
                this.debug(`createOrg: [${identityId}][${_orgId}] updated children`);
            }
            if ([CONSTANT.LEVEL_TYPE.BUSINESS.ID, CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID].includes(item.orgTypeId)) {
                await this.profileUtil.createDefaultProfiles(item.orgId, identityId, this.toString(), options);
                this.info(`createOrg: [${identityId}][${_orgId}] created default profiles`);
            }
            await tx.commit();
            this.info(`createOrg: [${identityId}][${_orgId}] committed transaction`);
            this.info(`createOrg: [${identityId}][${_orgId}] done`);
        } catch (e) {
            await tx.rollback();
            this.info(`createOrg: [${identityId}][${_orgId}] rolled back transaction`);

            this.error(`createOrg: [${identityId}][${_orgId}] :`, e);

        }
    }

    async createOrg(data: any, identityId: string = "unknown") {
        try {
            data = Array.isArray(data) ? data : [data];
            if (data?.length)
                await PromisePool.withConcurrency(1)
                    .for(data)
                    .process(async (item: any) => {
                        await this._createOrg(item, identityId);
                    });
        } catch (e) {
            this.error(`createOrg: [${identityId}]:`, e);
        }
    }

    private async _updateOrg(data: any, identityId: string = "unknown") {
        const _orgId = data["orgId"];
        const logPrefix = `updateOrg: [${identityId}][${_orgId}]`;

        if (!_orgId) {
            this.error(`${logPrefix}`, "No orgId passed");
            return;
        }

        const tx = await this.organizationRepository.dataSource.beginTransaction({
            isolationLevel: "READ COMMITTED",
            timeout: 60000
        });
        const options = { transaction: tx };
        let isCommitted = false;

        try {
            this.info(`${logPrefix} payload: ${JSON.stringify(data)}`);

            const keys = ["orgDisplayName", "capabilities"];
            const item = Util._objectWithoutUndefined(
                Util._objectWithProperties(data, keys),
                keys
            );

            if (Object.keys(item).length === 0) {
                this.info(`${logPrefix} No data to update`);
                await tx.rollback();
                return;
            }

            this.debug(`${logPrefix} item: ${JSON.stringify(item)}`);

            // FETCH OLD VALUES BEFORE UPDATE
            const oldOrgQuery = `
                SELECT org_type_id,
                       capabilities->'passpoint'->'ok' as old_passpoint_ok,
                       capabilities->'advanced_passpoint'->'ok' as old_advanced_passpoint_ok
                FROM "Organization"
                WHERE org_id = $1
            `;

            const oldOrgResult = await this.organizationRepository.execute(
                oldOrgQuery,
                [_orgId],
                options
            );

            if (!oldOrgResult || oldOrgResult.length === 0) {
                this.warn(`${logPrefix} No organization found with org_id ${_orgId}`);
                await tx.rollback();
                return;
            }

            const orgTypeId = oldOrgResult[0].org_type_id;
            const oldPasspointOk = oldOrgResult[0].old_passpoint_ok;
            const oldAdvancedPasspointOk = oldOrgResult[0].old_advanced_passpoint_ok;

            this.debug(`${logPrefix} old values - passpoint: ${oldPasspointOk}, advanced: ${oldAdvancedPasspointOk}`);

            // DETECT PASSPOINT CAPABILITY CHANGES
            const hasPasspoint = item.capabilities?.passpoint && item.capabilities?.passpoint?.ok !== undefined;
            const hasAdvancedPasspoint = item.capabilities?.advanced_passpoint && item.capabilities?.advanced_passpoint?.ok !== undefined;
            const needsChildPropagation = hasPasspoint || hasAdvancedPasspoint;

            // BUILD MAIN UPDATE QUERY
            const setClauses: string[] = [];
            const params: any[] = [];

            if (item.orgDisplayName !== undefined) {
                params.push(item.orgDisplayName);
                setClauses.push(`display_name = $${params.length}`);
            }

            if (item.capabilities !== undefined && Object.keys(item.capabilities).length > 0) {
                params.push(JSON.stringify(item.capabilities));
                setClauses.push(`capabilities = COALESCE(capabilities, '{}'::jsonb) || $${params.length}::jsonb`);
            }

            if (setClauses.length === 0) {
                this.info(`${logPrefix} No valid fields to update after filtering`);
                await tx.rollback();
                return;
            }

            params.push(_orgId);

            // MAIN UPDATE QUERY
            const query = `
                UPDATE public."Organization"
                SET ${setClauses.join(', ')}
                WHERE org_id = $${params.length}
                RETURNING org_id
            `;

            this.debug(`${logPrefix} query: ${query}`);
            this.debug(`${logPrefix} params: ${JSON.stringify(params)}`);

            const result = await this.organizationRepository.execute(query, params, options);

            if (!result || result.length === 0) {
                this.warn(`${logPrefix} Update failed - no rows affected`);
                await tx.rollback();
                return;
            }

            this.info(`${logPrefix} updated main org`);

            // PROPAGATE TO CHILD MSPs (ONLY IF CHANGED)
            if (orgTypeId === CONSTANT.LEVEL_TYPE.MSP.ID && needsChildPropagation) {

                // Check if passpoint actually changed
                if (hasPasspoint && item.capabilities.passpoint.ok !== oldPasspointOk) {
                    this.info(`${logPrefix} passpoint changed from ${oldPasspointOk} to ${item.capabilities.passpoint.ok}`);

                    const passpointResult = await this.organizationRepository.execute(
                        `UPDATE "Organization"
                         SET capabilities = jsonb_set(
                             COALESCE(capabilities, '{}'::jsonb),
                             '{passpoint}',
                             $1::jsonb
                         )
                         WHERE org_id IN (
                             SELECT org_id
                             FROM "Organization"
                             WHERE $2 = ANY(parent_path)
                               AND is_active = true
                         )
                         RETURNING org_id`,
                        [JSON.stringify({ ok: item.capabilities.passpoint.ok }), _orgId],
                        options
                    );
                    this.info(`${logPrefix} propagated passpoint to ${passpointResult.length} child MSPs`);
                } else if (hasPasspoint) {
                    this.debug(`${logPrefix} passpoint unchanged (${oldPasspointOk}) - skipped propagation`);
                }

                // Check if advanced_passpoint actually changed
                if (hasAdvancedPasspoint && item.capabilities.advanced_passpoint.ok !== oldAdvancedPasspointOk) {
                    this.info(`${logPrefix} advanced_passpoint changed from ${oldAdvancedPasspointOk} to ${item.capabilities.advanced_passpoint.ok}`);

                    const advancedResult = await this.organizationRepository.execute(
                        `UPDATE "Organization"
                         SET capabilities = jsonb_set(
                             COALESCE(capabilities, '{}'::jsonb),
                             '{advanced_passpoint}',
                             $1::jsonb
                         )
                         WHERE org_id IN (
                             SELECT org_id
                             FROM "Organization"
                             WHERE $2 = ANY(parent_path)
                               AND is_active = true
                         )
                         RETURNING org_id`,
                        [JSON.stringify({ ok: item.capabilities.advanced_passpoint.ok }), _orgId],
                        options
                    );
                    this.info(`${logPrefix} propagated advanced_passpoint to ${advancedResult.length} child MSPs`);
                } else if (hasAdvancedPasspoint) {
                    this.debug(`${logPrefix} advanced_passpoint unchanged (${oldAdvancedPasspointOk}) - skipped propagation`);
                }
            } else if (!needsChildPropagation) {
                this.info(`${logPrefix} no passpoint capability changes - skipped propagation`);
            } else if (orgTypeId !== CONSTANT.LEVEL_TYPE.MSP.ID) {
                this.debug(`${logPrefix} org is not MSP (type: ${orgTypeId}) - skipped propagation`);
            }

            await tx.commit();
            isCommitted = true;
            this.info(`${logPrefix} committed transaction successfully`);

        } catch (e) {
            if (!isCommitted) {
                await tx.rollback();
                this.info(`${logPrefix} rolled back transaction`);
            }
            this.error(`${logPrefix}`, e);
        }
    }

    async updateOrg(data: any, identityId: string = "unknown") {
        try {
            data = Array.isArray(data) ? data : [data];
            if (data?.length)
                await PromisePool.withConcurrency(Math.min(10, data.length))
                    .for(data)
                    .process(async (item: any) => {
                        await this._updateOrg(item, identityId);
                    });
        } catch (e) {
            this.error(`updateOrg: [${identityId}] :`, e);
        }
    }

    private async _deleteOrg(data: any, identityId: string = "unknown") {
        const _orgId = data["orgId"];
        const logPrefix = `deleteOrg: [${identityId}][${_orgId}]`;
        if (!_orgId) {
            this.error(`${logPrefix} :`, "No orgId passed");
            return;
        }
        const tx = await this.organizationRepository.dataSource.beginTransaction({});
        const options = {transaction: tx};
        try {

            this.info(`${logPrefix} payload : ${JSON.stringify(data)}`);
            const org = data;

            let item: any = Util._objectWithProperties(data, [
                "orgId",
                "vwhVenueId",
                "vwhOrgId",
                "orgTypeId",
                "parentPath"
            ]);
            item.isActive = false;

            this.debug(`${logPrefix} item : ${JSON.stringify(item)}`);

            this.sessionManager.delByOrg(_orgId);

            const orgData = await this.organizationRepository.findOne({
                where: {orgId: _orgId, isActive: true},
                fields: {
                    orgId: true,
                    orgTypeId: true,
                    tipEntityId: true,
                }
            });
            if (!orgData) {
                this.info(`${logPrefix} org not found`);
                throw new Error("Org not found");
            }
            this.debug(`${logPrefix} orgData : ${JSON.stringify(orgData)}`);

            await this.organizationRepository.execute(
                `UPDATE "Organization" SET is_active = false WHERE org_id = $1`,
                [_orgId],
                options
            );
            this.info(`${logPrefix} marked org as inactive`);
            if (item.orgTypeId != CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID && item?.parentPath?.length > 0) {
                const updateChildrenQuery = `UPDATE "Organization" SET children = array_remove(children, $1) where org_id = any($2)`;
                const updateChildrenParams = [item.orgId, item.parentPath]
                this.debug(`${logPrefix} updateChildrenQuery : ${updateChildrenQuery}`);
                this.debug(`${logPrefix} updateChildrenParams : ${JSON.stringify(updateChildrenParams)}`);
                await this.organizationRepository.execute(updateChildrenQuery, updateChildrenParams, options)
                this.info(`${logPrefix} updated parent's children field`);
            }
            let infraItems: any = [];
            let venues: any = [];
            let infraIds: any = [];
            let panNetworkList: any = [];

            if (orgData && [CONSTANT.LEVEL_TYPE.BUSINESS.ID, CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID].includes((orgData.orgTypeId!))) {
                venues = await this.venueRepository.find({
                    where: {orgId: _orgId, isActive: true},
                });
                infraItems = await this.infrastructureRepository.find({
                    where: {orgId: _orgId, isActive: true},
                });
                infraIds = infraItems.map((infra: any) => infra.infraItemId);

                panNetworkList = await this.venueRepository.execute(`select network_id as "networkId" from "Network" where org_id = $1 and is_active = true and network_service_type = $2`, [_orgId, 'PERSONAL_AREA_NETWORK']);
                const netIds = await this.venueRepository.execute(`select array_agg(network_id) as netids from "Network" where org_id = $1 and is_active = true`, [_orgId]);
                if (netIds.length > 0 && netIds[0].netids?.length > 0) {


                    await this.venueRepository.execute(`UPDATE "BlockClient"
                                SET is_active = false
                                WHERE block_client_id IN (
                                    SELECT
                                        block_client_id
                                    FROM
                                        "BlockNetwork"
                                    GROUP BY
                                        block_client_id
                                    HAVING
                                        bool_and(network_id = ANY($1))
                                ) and is_active = true;`,
                        [netIds[0].netids], options);
                    this.info(`${logPrefix} marked block clients as inactive`);

                    await this.venueRepository.execute(`delete from public."BlockNetwork" where network_id = any($1)`, [netIds[0].netids], options);
                    this.info(`${logPrefix} deleted block networks`);
                }
                await this.venueRepository.execute(
                    `UPDATE "Venue" SET is_active = false WHERE org_id = $1 AND is_active = true`,
                    [_orgId], options
                );
                this.info(`${logPrefix} marked venues as inactive`);

                await this.venueRepository.execute(
                    `UPDATE "Profile" SET is_active = false WHERE org_id = $1 AND is_active = true`,
                    [_orgId], options
                );
                this.info(`${logPrefix} marked profiles as inactive`);

                await this.venueRepository.execute(
                    `UPDATE "Network" SET is_active = false WHERE org_id = $1 AND is_active = true`,
                    [_orgId], options
                );
                this.info(`${logPrefix} marked networks as inactive`);

                await this.venueRepository.execute(
                    `DELETE FROM "Failed Operation" WHERE org_id = $1`,
                    [_orgId], options
                );
                this.info(`${logPrefix} deleted failed operations`);

                if (venues?.length) {
                    await this.venueRepository.execute(
                        `DELETE FROM "AttachedNetwork" WHERE venueid = any($1)`,
                        [venues.map((venue: any) => venue.venueId)], options
                    );
                    this.info(`${logPrefix} deleted attached networks`);
                }

                if (infraIds?.length) {
                    await this.venueRepository.execute(
                        `DELETE FROM "InfraNetwork" WHERE infra_item_id = any($1)`,
                        [infraIds], options
                    );
                    this.info(`${logPrefix} deleted infra networks`);
                }
            }

            let virtualVenue;
            if (infraItems && infraItems?.length) {
                this.info(`${logPrefix} total infras : ${infraItems.length}`);

                // If vwhOrgId and vwhVenueId are provided, move infra to virtual warehouse/venue
                if (item?.vwhOrgId && item?.vwhVenueId) {
                    // Fetch the virtual venue
                    virtualVenue = await this.venueRepository.findOne({
                        where: {
                            venueId: item.vwhVenueId,
                            orgId: item.vwhOrgId,
                        },
                        fields: {
                            venueId: true,
                            venueName: true,
                            orgId: true,
                            tipVenueId: true,
                            siteId: true,
                            rfProfileId: true,
                            apProfileId: true,
                            switchProfileId: true,
                            venueAddress: true,
                            vstack: true,
                        }
                    });
                    if (!virtualVenue) {
                        this.error(`${logPrefix} virtualVenue not found`);
                        throw new Error(`${logPrefix} virtualVenue not found`);
                    }
                    if (!virtualVenue.orgId) {
                        this.error(`${logPrefix} virtualVenue orgId is null`);
                        throw new Error(`${logPrefix} virtualVenue orgId is null`);
                    }
                    this.debug(`${logPrefix} virtualVenue : ${JSON.stringify(virtualVenue)}`);
                    // Update all infra to point to the virtual venue/org
                    await this.infrastructureRepository.execute(
                        `UPDATE "Infrastructure" SET venue_id = $1, venue_name = $2, org_id = $3, enabled = $4, updated_at = NOW() WHERE org_id = $5 AND is_active = true`,
                        [
                            virtualVenue?.venueId,
                            virtualVenue?.venueName,
                            virtualVenue?.orgId,
                            true,
                            _orgId
                        ], options
                    );
                    this.info(`${logPrefix} moved infra to virtual warehouse venue`);


                } else {
                    await this.infrastructureRepository.execute(
                        `UPDATE "Infrastructure" SET is_active = false, updated_at = NOW() WHERE org_id = $1 AND is_active = true`,
                        [_orgId], options
                    );
                    this.info(`${logPrefix} marked infra as inactive`);

                    if(infraIds?.length){

                        // Delete WiredPortNetworkMapping first (has foreign keys to WiredPorts and Network)
                        await this.venueRepository.execute(
                            `DELETE FROM "WiredPortNetworkMapping" WHERE infra_item_id = any($1)`,
                            [infraIds], options
                        );
                        this.info(`${logPrefix} deleted wired port network mappings`);

                        // Then delete WiredPorts
                        await this.venueRepository.execute(
                            `DELETE FROM "WiredPorts" WHERE infra_item_id = any($1)`,
                            [infraIds], options
                        );
                        this.info(`${logPrefix} deleted wired ports`);

                        await this.venueRepository.execute(
                            `DELETE FROM "Inherit" WHERE infra_item_id = any($1)`,
                            [infraIds], options
                        );
                        this.info(`${logPrefix} deleted inherit`);
                        await this.venueRepository.execute(
                            `UPDATE "InfraPassword" SET is_active = false WHERE infra_item_id = any($1) AND is_active = true`,
                            [infraIds], options
                        );
                        this.info(`${logPrefix} marked infra password as inactive`);
                    }

                }
            }
            await tx.commit();
            this.info(`${logPrefix} committed transaction`);

            if (panNetworkList?.length > 0) {

                await this.producer.send(KAFKA.TOPIC.NETWORK_TOPIC, identityId,
                    [{
                        value: JSON.stringify({
                            id: identityId,
                            message: {
                                category: KAFKA.CATEGORY.DELETE_NETWORK,
                                data: panNetworkList
                            }
                        })
                    }])

            }
            if (infraItems && infraItems?.length) {
                if (item?.vwhOrgId && item?.vwhVenueId) {
                    await this.entityHandler.bulkUpdateInfras(infraItems, venues, virtualVenue, logPrefix);
                    const apAttached = infraItems.filter((infra: any) => infra.infraCategory == 1)
                    const switchAttached = infraItems.filter((infra: any) => infra.infraCategory == 2);

                    if (apAttached?.length) {
                        this.backProcessUtil.buildInfraConfig(
                            apAttached, {
                            venue: virtualVenue,
                            identityId,
                            logPrefix: this.toString(),
                        });
                    }

                    if (switchAttached?.length) {
                        this.backProcessUtil.buildSwitchConfig(
                            switchAttached,
                            {
                                venue: virtualVenue,
                                identityId,
                                logPrefix: this.toString()
                            },
                        );
                    }

                } else {
                    if (!this.CGW_ENABLED) {
                        await this.entityHandler.bulkDeleteInfras(infraItems, venues, logPrefix);
                    }
                }
            }


            if (venues && venues?.length) {
                this.info(`${logPrefix} total venues : ${venues.length}`);
                await this._deleteVenuesFromSDK(venues, logPrefix);
            }
            await this._deleteOrgFromSDK(orgData, logPrefix);
            this.info(`${logPrefix} deleted org from sdk`);
            this.info(`${logPrefix} done`);
        } catch (e) {
            await tx.rollback();
            this.info(`${logPrefix} rolled back transaction`);
            this.error(`${logPrefix} Error: `, e);
        }
    }


    async deleteOrg(data: any, identityId: string = "unknown") {
        try {
            data = Array.isArray(data) ? data : [data];
            if (data?.length)
                await PromisePool.withConcurrency(1)
                    .for(data)
                    .process(async (item: any) => {
                        await this._deleteOrg(item, identityId);
                    });
        } catch (e) {
            this.error(`deleteOrg: [${identityId}]:`, e);
        }
    }

    private async _hardDeleteOrg(data: any, identityId: string = "unknown") {
        const _orgId = data["orgId"];
        const logPrefix = `hardDeleteOrg: [${identityId}][${_orgId}]`;
        if (!_orgId) {
            this.error(`${logPrefix} :`, "No orgId passed");
            return;
        }
        const tx = await this.venueRepository.dataSource.beginTransaction({});
        const options = {transaction: tx};

        try {

            this.info(`${logPrefix} payload : ${JSON.stringify(data)}`);

            let item: any = Util._objectWithProperties(data, [
                "orgId",
                "orgTypeId",
                "parentPath"
            ]);
            this.sessionManager.delByOrg(_orgId);

            const orgData = await this.organizationRepository.findOne({
                where: {orgId: _orgId, isActive: true},
                fields: {
                    orgId: true,
                    orgTypeId: true,
                    tipEntityId: true,
                }
            });
            if (!orgData) {
                this.info(`${logPrefix} org not found`);
                throw new Error("Org not found");
            }
            this.debug(`${logPrefix} orgData : ${JSON.stringify(orgData)}`);
            if (item.orgTypeId != CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID && item?.parentPath?.length > 0) {
                const updateChildrenQuery = `UPDATE "Organization" SET children = array_remove(children, $1) where org_id = any($2)`;
                const updateChildrenParams = [item.orgId, item.parentPath]
                this.debug(`${logPrefix} updateChildrenQuery : ${updateChildrenQuery}`);
                this.debug(`${logPrefix} updateChildrenParams : ${JSON.stringify(updateChildrenParams)}`);
                await this.organizationRepository.execute(updateChildrenQuery, updateChildrenParams, options)
                this.info(`${logPrefix} updated parent's children field`);
            }

            let infrItems: any = [];
            let venues: any = [];
            if (orgData && [CONSTANT.LEVEL_TYPE.BUSINESS.ID, CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID].includes(orgData.orgTypeId!)) {
                venues = await this.venueRepository.find({
                    where: {orgId: _orgId, isActive: true},
                });
                infrItems = await this.infrastructureRepository.find({
                    where: {orgId: _orgId, isActive: true},
                });
                let infraIds = [];
                if (infrItems?.length) {
                    infraIds = infrItems.map((infra: any) => infra.infraItemId);
                }
                const netIds = await this.venueRepository.execute(`select array_agg(network_id) as netids from "Network" where org_id = $1 and is_active = true`, [_orgId]);
                if (netIds.length > 0 && netIds[0].netids?.length > 0) {
                    await this.venueRepository.execute(`DELETE from "BlockClient"
                                WHERE block_client_id IN (
                                    SELECT
                                        block_client_id
                                    FROM
                                        "BlockNetwork"
                                    GROUP BY
                                        block_client_id
                                    HAVING
                                        bool_and(network_id = ANY($1))
                                )`,
                        [netIds[0].netids], options);
                    this.info(`${logPrefix} deleted block clients`);

                    await this.venueRepository.execute(`delete from public."BlockNetwork" where network_id = any($1)`, [netIds[0].netids], options);
                    this.info(`${logPrefix} deleted block networks`);
                }
                await this.infrastructureRepository.execute(
                    `DELETE FROM "Infrastructure" WHERE org_id = $1`,
                    [_orgId],
                    options
                );
                this.info(`${logPrefix} deleted infras from db`);

                await this.venueRepository.execute(
                    `DELETE FROM "Venue" WHERE org_id = $1`,
                    [_orgId],
                    options
                );
                this.info(`${logPrefix} deleted venues from db`);

                await this.venueRepository.execute(
                    `DELETE FROM "Profile" WHERE org_id = $1`,
                    [_orgId],
                    options
                );
                this.info(`${logPrefix} deleted profiles`);

                await this.venueRepository.execute(
                    `DELETE FROM "Network" WHERE org_id = $1`,
                    [_orgId],
                    options
                );
                this.info(`${logPrefix} deleted networks`);

                await this.venueRepository.execute(
                    `DELETE FROM "Failed Operation" WHERE org_id = $1`,
                    [_orgId],
                    options
                );
                this.info(`${logPrefix} deleted failed operations`);

                if (venues?.length) {
                    await this.venueRepository.execute(
                        `DELETE FROM "AttachedNetwork" WHERE venueid = any($1)`,
                        [venues.map((venue: any) => venue.venueId)],
                        options
                    );
                    this.info(`${logPrefix} deleted attached networks`);
                }

                if (infraIds?.length) {
                    await this.venueRepository.execute(
                        `DELETE FROM "InfraNetwork" WHERE infra_item_id = any($1)`,
                        [infraIds],
                        options
                    );
                    this.info(`${logPrefix} deleted infra networks`);

                    await this.venueRepository.execute(
                        `DELETE FROM "Inherit" WHERE infra_item_id = any($1)`,
                        [infraIds],
                        options
                    );
                    this.info(`${logPrefix} deleted inherit`);
                    await this.venueRepository.execute(
                        `DELETE FROM "InfraPassword" WHERE infra_item_id = any($1)`,
                        [infraIds],
                        options
                    );
                    this.info(`${logPrefix} deleted infra password`);
                }
            }
            await this.venueRepository.execute(
                `DELETE FROM "Organization" WHERE org_id = $1`,
                [_orgId],
                options
            );
            this.info(`${logPrefix} deleted org from db`);

            await tx.commit();
            this.info(`${logPrefix} committed transaction successfully`);

            if (infrItems && infrItems.length && !this.CGW_ENABLED) {
                await this.entityHandler.bulkDeleteInfras(infrItems, venues, logPrefix);
            }

            if (venues && venues?.length) {
                await this._deleteVenuesFromSDK(venues, logPrefix);
            }

            await this._deleteOrgFromSDK(orgData, logPrefix);
            this.info(`${logPrefix} deleted org from sdk`);
            this.info(`${logPrefix} done`);

        } catch (e) {
            await tx.rollback();
            this.info(`${logPrefix} rolled back transaction`);
            this.error(`${logPrefix} Error: `, e);
        }
    }

    async hardDeleteOrg(data: any, identityId: string = "unknown") {
        try {
            data = Array.isArray(data) ? data : [data];
            if (data?.length)
                await PromisePool.withConcurrency(1)
                    .for(data)
                    .process(async (item: any) => {
                        await this._hardDeleteOrg(item, identityId);
                    });
        } catch (e) {
            this.error(`hardDeleteOrg: [${identityId}]:`, e);
        }
    }
    private async _deleteVenuesFromSDK(venues: any, logPrefix: string) {

        if (venues && venues?.length) {
            await PromisePool.withConcurrency(Math.min(20, venues.length))
                .for(venues)
                .process(async (venue: any) => {
                    const venueSDKID = this.CGW_ENABLED ? venue?.siteId : (venue?.tipVenueId ?? 'tip_venue_id');
                    if ((this.CGW_ENABLED && venue.venueType == 1) || !this.CGW_ENABLED) {
                        const deleteVenueRes = await this.entityHandler.deleteVenue({id: venueSDKID, venueType: venue?.venueType});
                        if (deleteVenueRes.error) {
                            this.error(`${logPrefix} venue delete error: `, deleteVenueRes.error);
                        }
                        this.info(`${logPrefix} venue deleted`);
                    }
                });
        }
    }

    private async _deleteOrgFromSDK(org: any, logPrefix: string) {
        const orgDeleteResponse = await this.entityHandler.deleteEntity(
            {id: org?.tipEntityId}
        );
        if (orgDeleteResponse.error) {
            this.error(`${logPrefix} error while deleting org from tip `, orgDeleteResponse.error);
            return;
        }
        this.info(`${logPrefix} deleted org from sdk`);
    }


}
