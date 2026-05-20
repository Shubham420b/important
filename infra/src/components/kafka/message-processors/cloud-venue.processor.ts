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
    VStackRepository,
    VenueRepository,
    WiredPortsRepository,
} from "../../../repositories";
import {Options, repository} from "@loopback/repository";
import PromisePool from "@supercharge/promise-pool";
import {TipBindings, TipRestAPI} from '../../tip';
import {EntityBindings, EntityHandler} from '../../entity';
import {CGWBindings} from '../../cgw/keys';
import {STATUS_DEMO} from '../../../constants/string';
import {UtilBindings} from '../../util/keys';
import {BackProcessUtil, NetworkUtil} from '../../util/sevices';
import {DbDataSource} from '../../../datasources';
import {ProfileRepository} from '../../../repositories/profile.repository';
import {KafkaBindings} from '../keys';
import {KafkaProducerHandler} from '../services';
import {NetworkRepository} from '../../../repositories/network.repository';
import {InfraController} from '../../../controllers/infra.controller';
import {InfraPasswordRepository} from '../../../repositories/infra-password.repository';
import {ConfigUtil} from '../../util/sevices/config-util.service';
import {InfraNetworkRepository} from '../../../repositories/infra-network.repository';
import {goldenConfiguration, switchGoldenConfiguration} from '../../../constants';
import {CacheBindings, InfraModelCache} from '../../cache';
import {InheritRepository} from '../../../repositories/inherit.repository';
import {vStackBindings, vStackService} from '../../vstack';
import {VenueGroup, VenueType} from '../../../models';

@injectable({scope: BindingScope.SINGLETON})
@kafka.consumerOption({
    topics: [KAFKA.TOPIC.VENUE_TOPIC],
    config: {groupId: "cloud-venue"},
    fromBeginning: true,
})
export class CloudVenueProcessor
    extends BaseLogger
    implements MessageProcessor {
    constructor(
        @config() options: KafkaConsumerOptions,
        @repository(VenueRepository)
        public venueRepository: VenueRepository,
        @repository(InfrastructureRepository)
        public infrastructureRepository: InfrastructureRepository,
        @repository(InfraTypeRepository)
        public InfraTypeRepository: InfraTypeRepository,
        @repository(InheritRepository)
        public inheritRepository: InheritRepository,
        @repository(ProfileRepository)
        public profileRepository: ProfileRepository,
        @repository(NetworkRepository)
        public networkRepository: NetworkRepository,
        @repository(InfraPasswordRepository)
        public infraPasswordRepository: InfraPasswordRepository,
        @repository(InfraNetworkRepository)
        public infraNetworkRepository: InfraNetworkRepository,
        @repository(OrganizationRepository)
        public organizationRepository: OrganizationRepository,
        @repository(VStackRepository)
        public vStackRepository: VStackRepository,
        @repository(WiredPortsRepository)
        public wiredPortsRepository: WiredPortsRepository,
        @inject(UtilBindings.NETWORK_UTIL) private networkUtil: NetworkUtil,
        @inject(UtilBindings.CONFIG_UTIL) private configUtil: ConfigUtil,
        @inject(CacheBindings.INFRA_MODEL_CACHE) private infraModelCache: InfraModelCache,
        @inject(TipBindings.REST_API) public tipapi: TipRestAPI,
        @inject(EntityBindings.ENTITY_HANDLER) private entityHandler: EntityHandler,
        @inject(UtilBindings.BACKPROCESS_UTIL) private backProcessUtil: BackProcessUtil,
        @inject(vStackBindings.VSTACK_SERVICE) private vStackService: vStackService,
        @inject('datasources.db') private dataSource: DbDataSource,
        @inject(KafkaBindings.PRODUCER_HANDLER) private producer: KafkaProducerHandler,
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
                this.debug(`process: [${id}] travel_time:${Date.now() - parseInt(message.timestamp)}ms, topic: ${topic}, message: ${messageValue}`);

                if (topic == KAFKA.TOPIC.VENUE_TOPIC) {
                    switch (category) {
                        case KAFKA.CATEGORY.CREATE_VENUE:
                            await this.createVenue(data, id);
                            break;
                        case KAFKA.CATEGORY.UPDATE_VENUE:
                            await this.updateVenue(data, id);
                            break;
                        case KAFKA.CATEGORY.DELETE_VENUE:
                            await this.deleteVenue(data, id);
                            break;
                        case KAFKA.CATEGORY.HARD_DELETE_VENUE:
                            await this.hardDeleteVenue(data, id);
                            break;
                        case KAFKA.CATEGORY.CREATE_VENUE_INFRA:
                            await this.createVenue(data, id);
                            break;
                        case KAFKA.CATEGORY.UPDATE_VENUE_INFRA:
                            await this.updateVenue(data, id);
                            break;
                        case KAFKA.CATEGORY.DELETE_VENUE_INFRA:
                            await this.deleteVenue(data, id);
                            break;
                        case KAFKA.CATEGORY.HARD_DELETE_VENUE_INFRA:
                            await this.hardDeleteVenue(data, id);
                            break;
                        case KAFKA.CATEGORY.POST_DUPLICATE_VENUE_ACTION:
                            await this.postDuplicateVenueAction(data, id);
                            break;
                        default:
                    }
                }
            }
        } catch (e) {
            this.error(`process: [topic: ${topic}] Error processing message: `, e);
        }
    }

    private async _updateParentChildren(venueId: string, parentPath: string[] | null, logPrefix: string, options: any) {
        if (!parentPath || parentPath.length === 0) return;

        const updateChildrenQuery =
            `UPDATE "Venue" SET children = array_append(children, $1) WHERE venue_id = ANY($2)`;

        const updateChildrenParams = [venueId, parentPath];

        this.debug(`${logPrefix} updateChildrenQuery : ${updateChildrenQuery}`);
        this.debug(`${logPrefix} updateChildrenParams : ${JSON.stringify(updateChildrenParams)}`);

        await this.venueRepository.execute(updateChildrenQuery, updateChildrenParams, options);

        this.info(`${logPrefix} updated children`);
    }


    private async _createVenue(data: any, identityId: string = "unknown") {
        const _venueId = data["venueId"];
        const logPrefix = `createVenue: [${identityId}] [venueId: ${_venueId}]`;
        if (!_venueId) {
            this.error(`${logPrefix} No venueId passed`);
            return;
        }
        const isVenueDuplicate = data?.duplicateOptions && data?.duplicateOptions?.jobId;
        const tx = await this.venueRepository.dataSource.beginTransaction({});
        const options = {transaction: tx};
        let isCommitted = false;
        try {
            this.info(`${logPrefix} payload : ${JSON.stringify(data)}`);
            let item = Util._objectWithProperties(data, [
                "orgId",
                "tipVenueId",
                "venueName",
                "venueId",
                "siteId",
                "venueType",
                "parentVenueId",
                "timeZone",
                "venueAddress",
                "radiusLocation",
                "country",
                "vstack",
                "passpoint"
            ]);

            // Merge flat venue_group / venue_type into passpoint (handles both missing and empty passpoint)
            if (data.venue_group !== undefined || data.venue_type !== undefined) {
                item.passpoint = item.passpoint ?? {};
                if (data.venue_group !== undefined && item.passpoint.venue_group === undefined) item.passpoint.venue_group = data.venue_group;
                if (data.venue_type !== undefined && item.passpoint.venue_type === undefined) item.passpoint.venue_type = data.venue_type;
            }

            // Transform passpoint from string enums to numbers
            if (item.passpoint) {
                try {
                    item.passpoint = this.transformPasspoint(item.passpoint);
                    this.debug(`${logPrefix} Transformed passpoint: ${JSON.stringify(item.passpoint)}`);
                } catch (e) {
                    this.error(`${logPrefix} Failed to transform passpoint string to number: ${e.message}`);
                    throw e;
                }
            }

            if(item.tipVenueId === null){
                delete item.tipVenueId;
            }
            item.parentVenueId = item.parentVenueId || null;
            const profiles = await this.handleProfileDuplication(item.venueId, data, options, logPrefix) ?? await this.backProcessUtil.getParentVenueProfilesIds(item.parentVenueId, item.orgId, item.vstack, identityId);
            item = {...item, ...profiles}

            this.info(`${logPrefix} item : ${JSON.stringify(item)}`);

            let venueRes = await this.venueRepository.create(item, options);
            this.info(`${logPrefix} created venue: ${JSON.stringify(venueRes)}`);


            let vstackConfig = {} as any;
            if (item.vstack) {
                this.info(`${logPrefix} creating vstack configuration for venueId: ${JSON.stringify(venueRes.venueId)}`);
                vstackConfig = await this.backProcessUtil.createVstackForVenue(venueRes, data, identityId, logPrefix, options);
            }
            await this._updateParentChildren(item.venueId, data.parentPath, logPrefix, options);


            let duplicatedInfras: any = [];
            if (isVenueDuplicate) {
                await this.handleNetworkDuplication(item.venueId, data, options, logPrefix);
                duplicatedInfras = await this.handleInfraDuplication(item.venueId, data, vstackConfig, options, logPrefix);
            } else {
                await this.backProcessUtil.assignParentNetworks(item.venueId, item.parentVenueId ? [item.parentVenueId] : [], identityId, this.toString(), options);
            }
            await tx.commit();
            this.info(`${logPrefix} committed transaction`);
            isCommitted = true;

            if (isVenueDuplicate) {
                this.info(`${logPrefix} duplicated infrastructures : ${JSON.stringify(duplicatedInfras?.length || 0)}`);
                if (duplicatedInfras?.length > 0) {
                    const profilesIds = duplicatedInfras.reduce((acc: any, infra: any) => {
                        if (infra.apProfileId) {
                            acc.add(infra.apProfileId);
                        }
                        if (infra.rfProfileId) {
                            acc.add(infra.rfProfileId);
                        }
                        if (infra.switchProfileId) {
                            acc.add(infra.switchProfileId);
                        }
                        return acc;
                    }, new Set());
                    const profileIdsArr = Util.sanitizeNumericArray(Array.from(profilesIds));
                    const profilePlaceholders = profileIdsArr.map((_: any, i: number) => `$${i + 1}`).join(',');
                    const profiles = profileIdsArr.length > 0 ? await this.profileRepository.execute(`select profile_name as "profileName", profile_id as "profileId" from "Profile" where profile_id in (${profilePlaceholders})`, profileIdsArr) : [];
                    this.info(`${logPrefix} profiles : ${JSON.stringify(profiles)}`);
                    const orgData = await this.organizationRepository.findOne({where: {orgId: item.orgId}});
                    this.info(`${logPrefix} orgData : ${JSON.stringify(orgData)}`);
                    await PromisePool.withConcurrency(Math.min(100, duplicatedInfras.length))
                        .for(duplicatedInfras)
                        .process(async (infra: any) => {
                            try{
                            this.info(`${logPrefix} infra : ${JSON.stringify(infra)}`);
                            const infraType = await this.infraModelCache.get(infra.infraTypeId)

                            let profileDataForTelemetry = {};
                            if (infra.infraCategory == 1) {
                                profileDataForTelemetry = {
                                    apProfileId: infra.apProfileId,
                                    rfProfileId: infra.rfProfileId,
                                    apProfile: profiles.find((profile: any) => profile.profileId == infra.apProfileId)?.profileName,
                                    rfProfile: profiles.find((profile: any) => profile.profileId == infra.rfProfileId)?.profileName,
                                }
                            } else if (!data?.vstack) {
                                profileDataForTelemetry = {
                                    switchProfileId: infra.switchProfileId,
                                    switchProfile: profiles.find((profile: any) => profile.profileId == infra.switchProfileId)?.profileName,
                                }
                            }
                            const kafkaPayload =
                                [{
                                    key: infra?.macAddress ?? infra?.infraItemId + '',
                                    value: JSON.stringify({
                                        id: identityId,
                                        message: {
                                            category: KAFKA.CATEGORY.CREATE_INFRASTRUCTURE,
                                            data: {
                                                venueId: item?.venueId,
                                                venueName: item?.venueName,
                                                infraItemId: infra?.infraItemId,
                                                macAddress: infra?.macAddress,
                                                serialNumber: infra?.serialNumber,
                                                infraDisplayName: infra?.infraDisplayName,
                                                infraTypeId: infra?.infraTypeId,
                                                orgDisplayName: orgData?.orgDisplayName,
                                                isActive: true,
                                                orgId: infra?.orgId,
                                                infraCategory: infra?.infraCategory,
                                                realInfra: infra?.realInfra,
                                                status: infra?.status,
                                                createdAt: infra?.createdAt,
                                                type: infraType?.type,
                                                infraType: infraType?.infraType,
                                                sourceId: infra?.sourceId,
                                                bands: infraType?.bands,
                                                assetTag: infra?.assetTag,
                                                enabled: infra?.enabled,
                                                provisioned: infra.provisioned,
                                                ...profileDataForTelemetry
                                            }
                                        }
                                    })
                                }]



                            this.debug(`kafkaPayload: ${JSON.stringify(kafkaPayload)}`);
                            await this.producer.send(
                                KAFKA.TOPIC.INFRASTRUCTURE_TOPIC,
                                identityId,
                                kafkaPayload
                            );

                            if (infra.infraCategory == 1) {
                                this.backProcessUtil.buildInfraConfig([infra], {venue: item, profiles, publishOnKafka: true, logPrefix: this.toString(), pushVenueConfig: false, identityId})
                            } else {
                                this.backProcessUtil.buildSwitchConfig([infra], {venue: item, profiles, publishOnKafka: true, logPrefix: this.toString(), pushVenueConfig: false, identityId})
                            }
                        } catch (e) {
                            this.error(`${logPrefix} Error publishing infrastructure`, e);
                        }

                        })
                }
                await this.publishJobUpdate(data?.duplicateOptions?.jobId, 'success', null, data, identityId, logPrefix);
            }
            this.info(`${logPrefix} done`);
        } catch (e) {
            this.error(`${logPrefix} Error creating venue`, e);
            if(!isCommitted){
                await tx.rollback();
                this.info(`${logPrefix} rolled back transaction`);
            }
            if (isVenueDuplicate) {
                await this.publishJobUpdate(data?.duplicateOptions?.jobId, 'failed', Util.extractErrorMessage(e), data, identityId, logPrefix);
            }
        }
    }

    async postDuplicateVenueAction(data: any, identityId: string = "unknown") {
        const {jobId, orgId, venueId, status} = data;
        const logPrefix = `postDuplicateVenueAction: jobId:${jobId}`;
        try {
            const job = await this.venueRepository.execute(`select * from temp_job where job_id = $1`, [jobId]);

        } catch (e) {
            this.error(`${logPrefix} Error creating venue`, e);

        }

    }
    async publishJobUpdate(jobId: string, status: string, errorMessage: string | null, data: any, identityId: string = "unknown", logPrefix: string) {
        this.info(`${logPrefix} payload : ${JSON.stringify(data)}`);
        let body: any = {
            status: status,
            jobId: jobId,
            errorMessage: errorMessage,
            action: 'venue_duplication',
            counter: {
                venues: {
                    success: status == 'success' ? 1 : 0,
                    failed: status == 'failed' ? 1 : 0,
                }
            },
            result: status == 'success' ? {
                venues: [
                    {
                        "venueId": data.venueId,
                        "parentVenueId": data.parentVenueId,
                        "orgId": data.orgId,
                        "venueName": data.venueName,
                        "venueAddress": data.venueAddress,
                        "state": data.state,
                        "siteId": data.siteId
                    }
                ]
            } : null
        }

        this.producer.send(
            KAFKA.TOPIC.CLOUD_JOB,
            identityId,
            [{
                key: jobId,
                value: JSON.stringify({
                    id: identityId,
                    message: {
                        category: KAFKA.CATEGORY.CLOUD_JOB_UPDATE,
                        data: body
                    }
                })
            }]
        );
    }
    /**
     * Handles profile duplication logic for a venue based on duplicateOptions.profiles:
     *  - 'default': assign org default profiles
     *  - 'inherit': inherit profiles from sourceVenueId
     *  - 'duplicate': create new profile copies and map them
     */
    private async handleProfileDuplication(venueId: number, data: any, options: Options, logPrefix: string = '') {
        const duplicateOptions = data?.duplicateOptions;
        const mode = duplicateOptions?.profiles;
        const vstack = data?.vstack ?? false;
        const sourceVenueId: number = duplicateOptions?.sourceVenueId;
        if (!mode) {
            this.infoWithPrefix(logPrefix, `handleProfileDuplication: venueId:${venueId} No profiles mode specified`);
            return;
        }
        try {
            if (mode === 'default') {
                // Fetch default profiles
                const updateObj: any = await this.fetchDefaultProfiles(data.orgId);
                if (Object.keys(updateObj).length) {
                    this.infoWithPrefix(logPrefix, `handleProfileDuplication: venueId:${venueId} default profiles for orgId:${data.orgId}: ${JSON.stringify(updateObj)}`);
                    if (vstack) {
                        updateObj.apProfileId = 0;
                        updateObj.switchProfileId = 0;
                    }
                    return updateObj;
                } else {
                    this.infoWithPrefix(logPrefix, `handleProfileDuplication: venueId:${venueId} No default profiles found for orgId:${data.orgId}`);
                }
                return;
            }

            if (mode === 'inherit') {
                if (!sourceVenueId) {
                    this.errorWithPrefix(logPrefix, `handleProfileDuplication: venueId:${venueId} inherit mode requires sourceVenueId`);
                    return;
                }
                const inheritQuery = `select ap_profile_id as "apProfileId", rf_profile_id as "rfProfileId", switch_profile_id as "switchProfileId" from "Venue" where venue_id = $1 and is_active = true`;
                const existingProfiles = await this.dataSource.execute(inheritQuery, [sourceVenueId]);
                if (existingProfiles && existingProfiles[0]) {
                    this.infoWithPrefix(logPrefix, `handleProfileDuplication: venueId:${venueId} inherited profiles from source venue ${sourceVenueId}: ${JSON.stringify(existingProfiles)}`);
                    if (vstack) {
                        existingProfiles[0].apProfileId = 0;
                        existingProfiles[0].switchProfileId = 0;
                    }
                    return existingProfiles[0];
                } else {
                    this.infoWithPrefix(logPrefix, `handleProfileDuplication: venueId:${venueId} No profiles found to inherit from sourceVenueId:${sourceVenueId}`);
                }
                return;
            }

            if (mode === 'duplicate') {
                if (!sourceVenueId) {
                    this.errorWithPrefix(logPrefix, `handleProfileDuplication: venueId:${venueId} duplicate mode requires sourceVenueId`);
                    return;
                }
                const duplicateQuery = `WITH venue_data AS (
                SELECT
                    ap_profile_id,
                    rf_profile_id,
                    switch_profile_id,
                    org_id
                FROM "Venue"
                WHERE venue_id = $1
                AND is_active = true
                ),
                expanded AS (
                    SELECT
                        CASE
                            WHEN ap_profile_id = 0 THEN (
                                SELECT profile_id
                                FROM "Profile"
                                WHERE default_profile = true
                                AND org_id = venue_data.org_id
                                AND profile_type_id = 1
                                LIMIT 1
                            )
                            ELSE ap_profile_id
                        END AS profile_id
                    FROM venue_data

                    UNION ALL

                    SELECT
                        CASE
                            WHEN rf_profile_id = 0 THEN (
                                SELECT profile_id
                                FROM "Profile"
                                WHERE default_profile = true
                                AND org_id = venue_data.org_id
                                AND profile_type_id = 2
                                LIMIT 1
                            )
                            ELSE rf_profile_id
                        END AS profile_id
                    FROM venue_data

                    UNION ALL

                    SELECT
                        CASE
                            WHEN switch_profile_id = 0 THEN (
                                SELECT profile_id
                                FROM "Profile"
                                WHERE default_profile = true
                                AND org_id = venue_data.org_id
                                AND profile_type_id = 3
                                LIMIT 1
                            )
                            ELSE switch_profile_id
                        END AS profile_id
                    FROM venue_data
                )
                SELECT
                    p.profile_id AS "profileId",
                    p.profile_name AS "profileName",
                    p.description,
                    p.profile_configuration AS "profileConfiguration",
                    p.apply_to_org AS "applyToOrg",
                    p.org_id AS "orgId",
                    p.profile_type_id AS "profileTypeId"
                FROM expanded e
                JOIN "Profile" p ON p.profile_id = e.profile_id;
                `;

                const existingProfiles = await this.dataSource.execute(duplicateQuery, [sourceVenueId]);
                let updateObj: any = {};
                if (existingProfiles?.length) {
                    this.infoWithPrefix(logPrefix, `handleProfileDuplication: venueId:${venueId} profiles from source venue ${sourceVenueId}: ${JSON.stringify(existingProfiles)}`);
                    for (const prof of existingProfiles) {
                        // Skip AP and switch profile if vstack is enabled
                        if ((prof.profileTypeId === 1 || prof.profileTypeId === 3) && vstack) continue;
                        const originalProfileId = prof.profileId;
                        // Check if already duplicated in temp_job
                        const existsQuery = `SELECT (elem->>'duplicatedProfileId')::int AS "duplicatedProfileId" FROM "temp_job", jsonb_array_elements(profiles) AS elem WHERE job_id = $1 AND (elem->>'originalProfileId')::int = $2::int LIMIT 1;`;
                        const duplicateProfileExists = await this.dataSource.execute(existsQuery, [duplicateOptions?.jobId, originalProfileId], options);
                        if (duplicateProfileExists.length > 0) {
                            this.infoWithPrefix(logPrefix, `handleProfileDuplication: venueId:${venueId} profile already duplicated: ${JSON.stringify(duplicateProfileExists)}`);
                            const dupId = duplicateProfileExists[0].duplicatedProfileId;
                            if (prof.profileTypeId === 1) updateObj.apProfileId = dupId;
                            else if (prof.profileTypeId === 2) updateObj.rfProfileId = dupId;
                            else if (prof.profileTypeId === 3) updateObj.switchProfileId = dupId;
                            continue;
                        }
                        updateObj = await this.createDuplicateProfile(originalProfileId, prof, updateObj, venueId, duplicateOptions?.jobId, options);
                    }
                    return updateObj;
                } else {
                    this.infoWithPrefix(logPrefix, `handleProfileDuplication: venueId:${venueId} No profiles found to duplicate from sourceVenueId:${sourceVenueId}`);
                }
                return;
            }
        } catch (e) {
            this.errorWithPrefix(logPrefix, `handleProfileDuplication: venueId:${venueId} Error processing profiles mode '${mode}'`, e);
            throw e
        }
    }

    // Helper: insert attached networks safely
    async insertAttachedNetworks(venueId: number, networks: {networkid: number, bands?: string[]}[], options: any) {
        if (!networks.length) return;

        const placeholders: string[] = [];
        const values: any[] = [];
        let p = 1;

        for (const net of networks) {
            placeholders.push(`($${p++}, $${p++}, $${p++}::text[])`);
            values.push(net.networkid, venueId, net.bands ?? []);
        }

        const sql = `INSERT INTO public."AttachedNetwork" (networkid, venueid, bands)
                VALUES ${placeholders.join(", ")} ON CONFLICT (networkid, venueid) DO NOTHING;`;

        await this.dataSource.execute(sql, values, options);
    };

    // Helper: fetch AttachedNetwork rows
    async fetchVenueNetworks(venue: number) {
        const rows = await this.dataSource.execute(
            `SELECT networkid, bands FROM "AttachedNetwork" WHERE venueid = $1`,
            [venue]
        );
        return rows ?? [];
    };

    // Helper: fetch InfraNetwork rows
    async fetchInfraNetworks(infra: number) {
        const rows = await this.dataSource.execute(
            `SELECT * FROM "InfraNetwork" WHERE infra_item_id = $1`,
            [infra]
        );
        return rows ?? [];
    };

    /**
    * Handles network duplication logic for a venue based on duplicateOptions.networks:
    *  - 'none': no networks to be assigned
    *  - 'inherit': inherit networks from sourceVenueId
    *  - 'duplicate': create new network copies and map them
    */
    private async handleNetworkDuplication(venueId: number, data: any, options: Options, logPrefix: string = '') {
        const duplicateOptions = data?.duplicateOptions;
        const mode = duplicateOptions?.networks;
        const sourceVenueId: number = duplicateOptions?.sourceVenueId;
        if (!mode) {
            this.infoWithPrefix(logPrefix, `handleNetworkDuplication: venueId:${venueId} No networks mode specified`);
            return;
        }
        try {
            if (mode === 'none') {
                this.infoWithPrefix(logPrefix, `handleNetworkDuplication: venueId:${venueId} No networks to be assigned as per 'none' mode`);
                return;
            }

            if (mode === 'inherit') {
                if (!sourceVenueId) {
                    this.errorWithPrefix(logPrefix, `handleNetworkDuplication: venueId:${venueId} inherit mode requires sourceVenueId`);
                    return;
                }
                const existingNetworks = await this.fetchVenueNetworks(sourceVenueId);
                if (existingNetworks?.length > 0) {
                    this.infoWithPrefix(logPrefix, `handleNetworkDuplication: venueId:${venueId} inherited networks from source venue ${sourceVenueId}: ${JSON.stringify(existingNetworks)}`);

                    const uniqueNetworks: any = [...new Map(existingNetworks.map((n: any) => [n.networkid, n])).values()];

                    await this.insertAttachedNetworks(venueId, uniqueNetworks, options);
                    this.infoWithPrefix(logPrefix, `handleNetworkDuplication: venueId:${venueId} updated venue with inherited networks`);
                } else {
                    this.infoWithPrefix(logPrefix, `handleNetworkDuplication: venueId:${venueId} No networks found to inherit from sourceVenueId:${sourceVenueId}`);
                }
                return;
            }

            if (mode === 'duplicate') {
                if (!sourceVenueId) {
                    this.errorWithPrefix(logPrefix, `handleNetworkDuplication: venueId:${venueId} duplicate mode requires sourceVenueId`);
                    return;
                }
                const existingNetworks = await this.fetchVenueNetworks(sourceVenueId);

                if (existingNetworks?.length) {
                    this.infoWithPrefix(logPrefix, `handleNetworkDuplication: venueId:${venueId} profiles from source venue ${sourceVenueId}: ${JSON.stringify(existingNetworks)}`);
                    for (const network of existingNetworks) {
                        const originalNetworkId = network.networkid;
                        // Check if already duplicated in temp_job
                        const existsQuery = `SELECT (elem->>'duplicatedNetworkId')::int AS "duplicatedNetworkId" FROM "temp_job", jsonb_array_elements(networks) AS elem WHERE job_id = $1 AND (elem->>'originalNetworkId')::int = $2::int LIMIT 1;`;
                        const duplicateNetworkExists = await this.dataSource.execute(existsQuery, [duplicateOptions?.jobId, originalNetworkId], options);
                        if (duplicateNetworkExists.length > 0) {
                            this.infoWithPrefix(logPrefix, `handleNetworkDuplication: venueId:${venueId} network already duplicated: ${JSON.stringify(duplicateNetworkExists)}`);
                            const dupId = duplicateNetworkExists[0].duplicatedNetworkId;
                            await this.insertAttachedNetworks(venueId, [{networkid: dupId, bands: network.bands}], options);

                            continue;
                        }

                        await this.createDuplicateNetwork(originalNetworkId, network.bands, true, venueId, duplicateOptions?.jobId, options, logPrefix);
                    }
                } else {
                    this.infoWithPrefix(logPrefix, `handleNetworkDuplication: venueId:${venueId} No networks found to duplicate from sourceVenueId:${sourceVenueId}`);
                }
                return;
            }

            this.infoWithPrefix(logPrefix, `handleNetworkDuplication: venueId:${venueId} Unsupported networks mode '${mode}'`);
        } catch (e) {
            this.errorWithPrefix(logPrefix, `handleNetworkDuplication: venueId:${venueId} Error processing networks mode '${mode}'`, e);
            throw e
        }
    }

    async fetchDefaultProfiles(orgId: number, logPrefix: string = '') {
        // Fetch default profiles
        let updateObj: any = {};
        const query = `select profile_id as "profileId", profile_type_id as "profileTypeId" from "Profile" where is_active = true and default_profile = true and org_id = $1`;
        const defaultProfiles = await this.dataSource.execute(query, [orgId]);
        if (defaultProfiles?.length) {
            this.infoWithPrefix(logPrefix, `fetchDefaultProfiles: orgId:${orgId} default profiles: ${JSON.stringify(defaultProfiles)}`);
            defaultProfiles.forEach((prof: any) => {
                //Use the fetched profileId for mapping
                if (prof.profileTypeId === 1) updateObj.apProfileId = prof.profileId;
                else if (prof.profileTypeId === 2) updateObj.rfProfileId = prof.profileId;
                else if (prof.profileTypeId === 3) updateObj.switchProfileId = prof.profileId;
            });
        }
        return updateObj;
    }

    async createDuplicateNetwork(originalNetworkId: number, bands: string[] | undefined, venueNtwk: boolean, venueId: number, jobId: number, options: Options, logPrefix: string = '') {
        let networkRes = await this.networkRepository.findById(originalNetworkId);

        if (!networkRes) {
            this.errorWithPrefix(logPrefix, `createDuplicateNetwork: venueId:${venueId} Network not found for networkId:${originalNetworkId}`);
            return;
        }

        // Prepare new network payload
        const newNetworkPayload = {
            networkName: networkRes?.networkName,
            description: networkRes?.description,
            configuration: networkRes?.configuration,
            orgId: networkRes?.orgId,
            networkTypeId: networkRes?.networkTypeId,
            networkServiceType: networkRes?.networkServiceType

        } as any;

        const newNetworkRes: any = await this.networkRepository.create(newNetworkPayload);
        this.infoWithPrefix(logPrefix, `createDuplicateNetwork: venueId:${venueId} created duplicate network: ${JSON.stringify(newNetworkRes)}`);

        if (venueNtwk != undefined && venueNtwk === true) {
            await this.insertAttachedNetworks(venueId, [{networkid: newNetworkRes?.networkId, bands: bands}], options);
        }

        // Upsert into temp_job
        const upsertTempJob = `INSERT INTO "temp_job" (job_id, networks)
                        VALUES ( $1, jsonb_build_array( jsonb_build_object( 'originalNetworkId', $2::int, 'duplicatedNetworkId', $3::int)))
                        ON CONFLICT (job_id) DO UPDATE SET networks = COALESCE("temp_job".networks, '[]'::jsonb)
                        || jsonb_build_array(jsonb_build_object('originalNetworkId', $2::int, 'duplicatedNetworkId', $3::int));
                        `;
        this.infoWithPrefix(logPrefix, `createDuplicateNetwork: venueId:${venueId} upserting temp job: ${JSON.stringify([jobId, originalNetworkId, newNetworkRes?.networkId])}`);
        await this.dataSource.execute(upsertTempJob, [jobId, originalNetworkId, newNetworkRes?.networkId], options);
        this.infoWithPrefix(logPrefix, `createDuplicateNetwork: venueId:${venueId} upserted temp job: ${JSON.stringify([jobId, originalNetworkId, newNetworkRes?.networkId])}`);

        return newNetworkRes
    }

    async createDuplicateProfile(originalProfileId: number, prof: any, updateObj: any, venueId: number, jobId: number, options: Options, logPrefix: string = '') {
        // Prepare new profile payload
        const newProfilePayload = {
            profileName: `Copy of ${prof.profileName}`,
            description: prof.description,
            profileConfiguration: prof.profileConfiguration,
            defaultProfile: false,
            applyToOrg: prof.applyToOrg,
            orgId: prof.orgId,
            profileTypeId: prof.profileTypeId
        } as any;

        const profileRes = await this.profileRepository.create(newProfilePayload, options);
        this.infoWithPrefix(logPrefix, `createDuplicateProfile: venueId:${venueId} created duplicate profile: ${JSON.stringify(profileRes)}`);
        if (profileRes.profileTypeId === 1) updateObj.apProfileId = profileRes.profileId;
        else if (profileRes.profileTypeId === 2) updateObj.rfProfileId = profileRes.profileId;
        else if (profileRes.profileTypeId === 3) updateObj.switchProfileId = profileRes.profileId;
        // Upsert into temp_job
        const upsertTempJob = `INSERT INTO "temp_job" (job_id, profiles)
        VALUES ($1, jsonb_build_array(jsonb_build_object('originalProfileId', $2::int, 'duplicatedProfileId', $3::int)))
        ON CONFLICT (job_id) DO UPDATE SET profiles = COALESCE("temp_job".profiles, '[]'::jsonb)
        || jsonb_build_array(jsonb_build_object('originalProfileId', $2::int,'duplicatedProfileId', $3::int));
        `;
        this.infoWithPrefix(logPrefix, `createDuplicateProfile: venueId:${venueId} upserting temp job: ${JSON.stringify([jobId, originalProfileId, profileRes.profileId])}`);
        await this.dataSource.execute(upsertTempJob, [jobId, originalProfileId, profileRes.profileId], options);
        this.infoWithPrefix(logPrefix, `createDuplicateProfile: venueId:${venueId} upserted temp job: ${JSON.stringify([jobId, originalProfileId, profileRes.profileId])}`);
        return updateObj;
    }

    /**
    * Handles infrastructure duplication logic for a venue based on duplicateOptions.infrastructureShells:
    *  - 'none': no infrastructure shells to be created
    *  - 'duplicate': create new infrastructure shells and map them
    */
    private async handleInfraDuplication(venueId: number, data: any, vstackConfig: any, options: Options, logPrefix: string) {
        const duplicateOptions = data?.duplicateOptions;
        const mode = duplicateOptions?.infrastructureShells;
        const vstack = data?.vstack ?? false;
        const sourceVenueId: number = duplicateOptions?.sourceVenueId;
        const sourceSiteId: number = duplicateOptions?.sourceSiteId;
        const siteId: number = data?.siteId;
        if (!mode) {
            this.infoWithPrefix(logPrefix, `handleInfraDuplication: venueId:${venueId} No infrastructureShells mode specified`);
            return [];
        }
        try {
            if (mode === 'none') {
                this.infoWithPrefix(logPrefix, `handleInfraDuplication: venueId:${venueId} No infrastructure shells to be created as per 'none' mode`);
                return [];
            }

            if (mode === 'duplicate') {
                if (!sourceVenueId) {
                    this.errorWithPrefix(logPrefix, `handleInfraDuplication: venueId:${venueId} duplicate mode requires sourceVenueId`);
                    return [];
                }
                const existingInfras = await this.infrastructureRepository.find({where: {venueId: sourceVenueId, isActive: true, realInfra: true}});

                if (existingInfras?.length) {
                    this.infoWithPrefix(logPrefix, `handleInfraDuplication: venueId:${venueId} real infras from source venue ${sourceVenueId}: ${JSON.stringify(existingInfras.length)}`);
                    let infrasToCreate = [] as any;

                    let defaultProfiles = {} as any;
                    let existingStackOrder = [] as any;

                    if (vstack) {
                        const sourceStackOrder = await this.vStackRepository.findOne({where: {venueId: sourceSiteId, isActive: true}, fields: ['stackOrder']});
                        existingStackOrder = sourceStackOrder?.stackOrder ?? [];
                    }

                    //if (duplicateOptions?.profiles === 'default') {
                    defaultProfiles = await this.fetchDefaultProfiles(data.orgId, logPrefix);
                    // }

                    let profilsToDuplicates = new Set();
                    const duplicatedProfilesMap: Record<number, number> = {};
                    const duplicatedNetworksMap: Record<number, number> = {};

                    if (duplicateOptions?.profiles == 'duplicate') {
                        for (const infra of existingInfras) {
                            if (infra.infraCategory == 1) {
                                if (!vstack) {
                                    if (infra.apProfileId) {
                                        profilsToDuplicates.add(infra.apProfileId);
                                    } else {
                                        profilsToDuplicates.add(defaultProfiles.apProfileId);
                                    }
                                }
                                if (infra.rfProfileId) {
                                    profilsToDuplicates.add(infra.rfProfileId);
                                } else {
                                    profilsToDuplicates.add(defaultProfiles.rfProfileId);
                                }
                            } else if (infra.infraCategory == 2 && !vstack) {
                                if (infra.switchProfileId) {
                                    profilsToDuplicates.add(infra.switchProfileId);
                                } else {
                                    profilsToDuplicates.add(defaultProfiles.switchProfileId);
                                }
                            }
                        }
                        this.infoWithPrefix(logPrefix, `handleInfraDuplication: fetching temp profiles for job ${duplicateOptions?.jobId}`);
                        const checkDuplicate = await this.dataSource.execute(`select * from "temp_job" where job_id = $1 limit 1`, [duplicateOptions?.jobId], options);
                        const tempProfiles = checkDuplicate?.length > 0 ? checkDuplicate[0].profiles : null;
                        this.infoWithPrefix(logPrefix, `handleInfraDuplication: temp profiles for job ${duplicateOptions?.jobId}: ${JSON.stringify(tempProfiles)}`);
                        if (tempProfiles?.length > 0) {
                            for (const item of tempProfiles) {
                                if (profilsToDuplicates.has(item.originalProfileId)) {
                                    profilsToDuplicates.delete(item.originalProfileId);
                                    duplicatedProfilesMap[item.originalProfileId] = item.duplicatedProfileId;
                                }
                            }
                        }

                        if (profilsToDuplicates.size > 0) {
                            const profiles: any = await this.profileRepository.find({where: {profileId: {inq: Array.from(profilsToDuplicates)}}});
                            for (const prof of profiles) {
                                if ((prof.profileTypeId == 1 || prof.profileTypeId == 3) && vstack) {
                                    continue;
                                }
                                const originalProfileId = prof.profileId;
                                this.infoWithPrefix(logPrefix, `handleInfraDuplication: venueId:${venueId} duplicating profile: ${originalProfileId}`);
                                const updateObj = await this.createDuplicateProfile(originalProfileId, prof, {}, venueId, duplicateOptions?.jobId, options);
                                duplicatedProfilesMap[originalProfileId] = updateObj.apProfileId || updateObj.rfProfileId || updateObj.switchProfileId;
                                this.infoWithPrefix(logPrefix, `handleInfraDuplication: venueId:${venueId} duplicated profile: ${originalProfileId} to ${JSON.stringify(updateObj)}`);
                            }
                        }
                    }

                    let infraNetworkList: any = [];
                    const infraIds = existingInfras.map((infra: any) => infra.infraItemId);
                    let infraHeritList: any = await this.inheritRepository.find({where: {infraItemId: {inq: infraIds}}}, options);
                    if (duplicateOptions?.networks === 'duplicate') {
                        infraNetworkList = await this.infraNetworkRepository.find({where: {infraItemId: {inq: infraIds}}}, options);
                        if (infraNetworkList?.length > 0) {
                            const infraNetSet = new Set(infraNetworkList.map((infraNet: any) => infraNet.networkId));
                            const checkDuplicate = await this.dataSource.execute(`select * from "temp_job" where job_id = $1 limit 1`, [duplicateOptions?.jobId], options);
                            const tempNetworks = checkDuplicate?.length > 0 ? checkDuplicate[0].networks : null;

                            if (tempNetworks?.length > 0) {
                                for (const item of tempNetworks) {
                                    if (infraNetSet.has(item.originalNetworkId)) {
                                        infraNetSet.delete(item.originalNetworkId);
                                        duplicatedNetworksMap[item.originalNetworkId] = item.duplicatedNetworkId;
                                    }
                                }
                            }

                            if (infraNetSet.size > 0) {
                                for (const net of Array.from(infraNetSet)) {
                                    this.infoWithPrefix(logPrefix, `handleInfraDuplication: venueId:${venueId} duplicating network: ${net}`);
                                    let duplicatedNetwork = await this.createDuplicateNetwork(net as number, [], false, venueId, duplicateOptions?.jobId, options, logPrefix);
                                    duplicatedNetworksMap[net as number] = duplicatedNetwork.networkId;
                                    this.infoWithPrefix(logPrefix, `handleInfraDuplication: venueId:${venueId} duplicated network: ${net} to ${JSON.stringify(duplicatedNetwork)}`);
                                }
                            }
                            infraNetworkList = infraNetworkList.map((infraNet: any) => {
                                return {
                                    ...infraNet,
                                    networkId: duplicatedNetworksMap[infraNet.networkId]
                                }
                            });
                        }
                    } else if (duplicateOptions?.networks === 'inherit') {
                        this.infoWithPrefix(logPrefix, `handleInfraDuplication: venueId:${venueId} fetching networks from sourceVenueId:${sourceVenueId}`);
                        infraNetworkList = await this.infraNetworkRepository.find({where: {infraItemId: {inq: infraIds}}}, options);
                        this.infoWithPrefix(logPrefix, `handleInfraDuplication: venueId:${venueId} fetched networks from sourceVenueId:${sourceVenueId}: ${JSON.stringify(infraNetworkList)}`);
                    }

                    for (const infra of existingInfras) {
                        const originalInfraId: any = infra.infraItemId;
                        let payload = {
                            infraDisplayName: infra.infraDisplayName,
                            description: infra.description,
                            infraTypeId: infra.infraTypeId,
                            infraCategory: infra.infraCategory,
                            customConfig: infra.customConfig,
                            realInfra: false,
                            status: 'shell',
                            sourceId: infra.sourceId,
                            serialNumber: infra.serialNumber,
                            assetTag: infra.assetTag,
                            enabled: infra.enabled,
                            venueId: venueId,
                            orgId: infra.orgId,
                            provisioned: new Date(),
                            venueName: data.venueName,
                            configuration: infra.customConfig ? infra.configuration : (infra.infraCategory == 1 ? JSON.parse(
                                JSON.stringify(goldenConfiguration)
                            ) : JSON.parse(
                                JSON.stringify(switchGoldenConfiguration)
                            )),
                            metadata: {duplicatedFrom: originalInfraId}
                        } as any;

                        if (duplicateOptions?.profiles == 'default') {
                            if (infra.infraCategory == 1) {
                                payload['apProfileId'] = vstack ? 0 : defaultProfiles.apProfileId;
                                payload['rfProfileId'] = defaultProfiles.rfProfileId;
                            } else if (infra.infraCategory == 2 && !vstack) {
                                payload['switchProfileId'] = defaultProfiles.switchProfileId;
                            }
                        }

                        if (duplicateOptions?.profiles == 'inherit') {
                            if (infra.infraCategory == 1) {
                                payload['apProfileId'] = vstack ? 0 : infra.apProfileId;
                                payload['rfProfileId'] = infra.rfProfileId;
                            } else if (infra.infraCategory == 2 && !vstack) {
                                payload['switchProfileId'] = infra.switchProfileId;
                            }
                        }

                        if (duplicateOptions?.profiles == 'duplicate') {
                            if (infra.infraCategory == 1) {
                                payload['apProfileId'] = vstack ? 0 : duplicatedProfilesMap[infra.apProfileId || defaultProfiles.apProfileId];
                                payload['rfProfileId'] = duplicatedProfilesMap[infra.rfProfileId || defaultProfiles.rfProfileId];
                            } else if (infra.infraCategory == 2 && !vstack) {
                                payload['switchProfileId'] = duplicatedProfilesMap[infra.switchProfileId || defaultProfiles.switchProfileId];
                            }
                        }

                        // if (duplicateOptions?.networks === 'inherit') {
                        //     // Fetch attached networks from source infra
                        //     const infraNetworks = await this.fetchInfraNetworks(originalInfraId);
                        //     payload['duplicationOptions'] = {...duplicateOptions, infraNetworks: infraNetworks};
                        // }

                        // if (duplicateOptions?.networks === 'duplicate') {
                        //     // Fetch attached networks from source infra
                        //     const infraNetworks = await this.fetchInfraNetworks(originalInfraId);
                        //     let duplicatedInfraNetworks: any[] = [];
                        //     for (let infraNet of infraNetworks) {
                        //         const originalNetworkId = infraNet.network_id;
                        //         // Check if already duplicated in temp_job
                        //         const existsQuery = `SELECT (elem->>'duplicatedNetworkId')::int AS "duplicatedNetworkId" FROM "temp_job", jsonb_array_elements(networks) AS elem WHERE job_id = $1 AND (elem->>'originalNetworkId')::int = $2::int LIMIT 1;`;
                        //         const duplicateNetworkExists = await this.dataSource.execute(existsQuery, [duplicateOptions?.jobId, originalNetworkId], options);
                        //         if (duplicateNetworkExists.length > 0) {
                        //             this.info(`handleInfraDuplication: venueId:${venueId} infra network already duplicated: ${JSON.stringify(duplicateNetworkExists)}`);
                        //             infraNet.network_id = duplicateNetworkExists[0].duplicatedNetworkId;
                        //             infraNet.bands = infraNet.bands;
                        //             duplicatedInfraNetworks.push(infraNet);
                        //         } else {
                        //             let duplicatedNetwork = await this.createDuplicateNetwork(originalNetworkId, infraNet.bands, false, venueId, duplicateOptions?.jobId, 'handleInfraDuplication', options);
                        //             infraNet.network_id = duplicatedNetwork.networkId;
                        //             infraNet.bands = infraNet.bands;
                        //             duplicatedInfraNetworks.push(infraNet);
                        //         }
                        //     }
                        //     payload['duplicationOptions'] = {...duplicateOptions, infraNetworks: duplicatedInfraNetworks};
                        // }

                        this.info(`handleInfraDuplication: venueId:${venueId} infra payload for infraId:${originalInfraId}: ${JSON.stringify(payload)}`);
                        infrasToCreate.push(payload);

                    }

                    this.infoWithPrefix(logPrefix, `handleInfraDuplication: venueId:${venueId} infra to create: ${infrasToCreate.length}`);
                    if (infrasToCreate.length === 0) {
                        this.infoWithPrefix(logPrefix, `handleInfraDuplication: venueId:${venueId} No infras to create, exiting duplication process`);
                        return;
                    }
                    const infraRes = await this.infrastructureRepository.createAll(infrasToCreate, options);
                    this.infoWithPrefix(logPrefix, `handleInfraDuplication: venueId:${venueId} infra created: ${infraRes.length}`);

                    const infraIdsMap = infraRes.reduce((acc: any, infra: any) => {
                        acc[infra.metadata.duplicatedFrom] = infra.infraItemId;
                        return acc;
                    }, {});

                    const passwordLists = infraRes.reduce((acc: any, infra: any) => {
                        acc.push({
                            infraItemId: infra.infraItemId,
                            passwordTypeId: 1,
                            password: this.configUtil.encryptRandomPassword(Util.getRandomString(10))
                        });
                        acc.push({
                            infraItemId: infra.infraItemId,
                            passwordTypeId: 2,
                            password: this.configUtil.encryptRandomPassword(Util.getRandomString(10))
                        });
                        return acc;
                    }, []);
                    this.infoWithPrefix(logPrefix, `handleInfraDuplication: venueId:${venueId} infra password lists: ${passwordLists.length}`);
                    if (passwordLists.length > 0) {
                        await this.infraPasswordRepository.createAll(passwordLists, options);
                        this.infoWithPrefix(logPrefix, `handleInfraDuplication: venueId:${venueId} infra password lists created`);
                    }

                    let wiredPortList: any = [];
                    for (let infra of infraRes) {
                        const _wiredPortList = await this.backProcessUtil.getWiredPortsForInfrastructure(infra, infra.infraCategory);
                        wiredPortList = wiredPortList.concat(_wiredPortList);
                    }
                    this.infoWithPrefix(logPrefix, `handleInfraDuplication: venueId:${venueId} wired port list: ${wiredPortList.length}`);
                    if (wiredPortList.length > 0) {
                        await this.wiredPortsRepository.createAll(wiredPortList, options);
                        this.infoWithPrefix(logPrefix, `handleInfraDuplication: venueId:${venueId} wired ports created`);
                    }

                    if (vstack) {
                        let vstackOrderInfras: any = []
                        this.infoWithPrefix(logPrefix, `handleInfraDuplication: venueId:${venueId} adding switches in vstack order`);
                        if (existingStackOrder?.length) {
                            vstackOrderInfras = existingStackOrder.map((infra: any) => {
                                return infraIdsMap[infra.infraItemId]
                            }).filter((infra: any) => infra)

                            vstackConfig.lag = vstackConfig.lag?.map((lag: any) => {
                                if (lag.infraItemId && infraIdsMap[lag.infraItemId]) {
                                    return {
                                        ...lag,
                                        infraItemId: infraIdsMap[lag.infraItemId]
                                    }
                                }
                                return lag;
                            })
                            vstackConfig.mlag = vstackConfig.mlag?.map((mlag: any) => {
                                mlag.infrastructures = mlag.infrastructures?.map((infra: any) => {
                                    if (infra.infraItemId && infraIdsMap[infra.infraItemId]) {
                                        return {
                                            ...infra,
                                            infraItemId: infraIdsMap[infra.infraItemId]
                                        }
                                    }
                                    return infra;
                                })
                                return mlag;
                            })
                            vstackConfig.portMirror = vstackConfig.portMirror?.map((portMirror: any) => {
                                if (portMirror.infraItemId && infraIdsMap[portMirror.infraItemId]) {
                                    return {
                                        ...portMirror,
                                        infraItemId: infraIdsMap[portMirror.infraItemId]
                                    }
                                }
                                return portMirror;
                            })


                        } else {
                            vstackOrderInfras = infraRes.filter((infra: any) => infra.infraCategory == 2).map((infra: any) => {
                                return infra.infraItemId
                            })
                        }
                        this.infoWithPrefix(logPrefix, `handleInfraDuplication: venueId:${venueId} vstackOrderInfras: ${JSON.stringify(vstackOrderInfras)}`);
                        if (vstackOrderInfras.length) {
                            const safeVstackInfras = Util.sanitizeNumericArray(vstackOrderInfras);
                            const vstackPlaceholders = safeVstackInfras.map((_: any, i: number) => `$${i + 3}`).join(',');
                            await this.vStackRepository.execute(`UPDATE "vstack" SET stack_order = stack_order || array[${vstackPlaceholders}],vstack_config = $2 WHERE "venue_id" = $1`, [siteId, vstackConfig, ...safeVstackInfras], options)
                            this.infoWithPrefix(logPrefix, `handleInfraDuplication: venueId:${venueId} vstackOrderInfras updated`);
                        }
                    }
                    if (infraNetworkList.length > 0 && (duplicateOptions?.networks === 'duplicate' || duplicateOptions?.networks === 'inherit' )) {
                        infraNetworkList = infraNetworkList.map((infraNet: any) => {
                            return {
                                ...infraNet,
                                infraItemId: infraIdsMap[infraNet.infraItemId]
                            }
                        });
                    }
                    infraHeritList = infraHeritList.map((infraHerit: any) => {
                        delete infraHerit.inheritId;
                        return {
                            ...infraHerit,
                            infraItemId: infraIdsMap[infraHerit.infraItemId]
                        }
                    });
                    if (infraNetworkList.length > 0 && infraRes?.length > 0) {
                        this.info(`handleInfraDuplication: venueId:${venueId} infra networks to create: ${infraNetworkList.length}`);
                        const infraNetParams: any[] = [];
                        const infraNetPlaceholders: string[] = [];
                        for (let k = 0; k < infraNetworkList.length; k++) {
                            this.info(`handleInfraDuplication: venueId:${venueId} infra network: ${JSON.stringify(infraNetworkList[k])}`);
                            const offset = k * 3;
                            infraNetPlaceholders.push(`($${offset + 1}, $${offset + 2}, $${offset + 3}::text[])`);
                            infraNetParams.push(infraNetworkList[k].networkId, infraNetworkList[k].infraItemId, `{${(infraNetworkList[k].bands || []).join(',')}}`);
                        }
                        const infraNetworkquery = `INSERT INTO public."InfraNetwork"(
	                        network_id, infra_item_id, bands)
	                            VALUES ${infraNetPlaceholders.join(',')}`;
                        this.info(`handleInfraDuplication: venueId:${venueId} infra networks query: ${infraNetworkquery}`);

                        await this.infraNetworkRepository.execute(infraNetworkquery, infraNetParams, options);
                        this.info(`handleInfraDuplication: venueId:${venueId} infra networks created: ${infraNetworkList.length}`);
                    }
                    if (infraHeritList.length > 0) {
                        this.info(`handleInfraDuplication: venueId:${venueId} infra herit to create: ${infraHeritList.length}`);
                        await this.inheritRepository.createAll(infraHeritList, options);
                        this.info(`handleInfraDuplication: venueId:${venueId} infra herit created: ${infraHeritList.length}`);
                    }
                    this.info(`handleInfraDuplication: venueId:${venueId} infra duplication completed`);
                    return infraRes;

                } else {
                    this.info(`handleInfraDuplication: venueId:${venueId} No real infrastructures found to duplicate from sourceVenueId:${sourceVenueId}`);
                    return [];
                }
            }

            this.info(`handleInfraDuplication: venueId:${venueId} Unsupported infrastructureShells mode '${mode}'`);
        } catch (e) {
            this.error(`handleInfraDuplication: venueId:${venueId} Error processing infrastructureShells mode '${mode}'`, e);
            throw e
        }
    }

    async createVenue(data: any, identityId: string = "unknown") {
        try {
            data = Array.isArray(data) ? data : [data];
            if (data?.length)
                await PromisePool.withConcurrency(Math.min(10, data.length))
                    .for(data)
                    .process(async (item: any) => {
                        await this._createVenue(item, identityId);
                    });
        } catch (e) {
            this.error(`createVenue: [${identityId}]:`, e);
        }
    }

    private async _updateVenue(data: any, identityId: string = "unknown") {
        const _venueId = data["venueId"];
        const logPrefix = `updateVenue: [${identityId}] [venueId: ${_venueId}]`;
        if (!_venueId) {
            this.error(`${logPrefix} No venueId passed`);
            return;
        }
        const tx = await this.venueRepository.dataSource.beginTransaction({});
        const options = {transaction: tx};
        let isCommitted = false;
        try {
            this.info(`${logPrefix} payload : ${JSON.stringify(data)}`);

            const keys = ["venueName", "venueAddress", "radiusLocation", "timeZone", "passpoint", "country"];

            let item = Util._objectWithoutUndefined(
                Util._objectWithProperties(data, keys),
                keys
            );

            // Merge flat venue_group / venue_type into passpoint (handles both missing and empty passpoint)
            if (data.venue_group !== undefined || data.venue_type !== undefined) {
                item.passpoint = item.passpoint ?? {};
                if (data.venue_group !== undefined && item.passpoint.venue_group === undefined) item.passpoint.venue_group = data.venue_group;
                if (data.venue_type !== undefined && item.passpoint.venue_type === undefined) item.passpoint.venue_type = data.venue_type;
            }

            // Transform passpoint from string enums to numbers if present
            if (item.passpoint) {
                try {
                    item.passpoint = this.transformPasspoint(item.passpoint);
                    this.debug(`${logPrefix} Transformed passpoint: ${JSON.stringify(item.passpoint)}`);
                } catch (e) {
                    this.error(`${logPrefix} Failed to transform passpoint string to number: ${e.message}`);
                    throw e;
                }
            }
            if (Object.keys(item).length === 0) {
                this.info(`${logPrefix} No data to update`);
                await tx.rollback();
                this.info(`${logPrefix} rolled back transaction`);
                return;
            }
            item.updatedAt = new Date();
            this.info(`${logPrefix} item : ${JSON.stringify(item)}`);

            let prevVenue;
            if (item.venueAddress || item.passpoint) {
                prevVenue = await this.venueRepository.findById(_venueId);
            }
            await this.venueRepository.updateById(
                _venueId,
                item,
                options
            );
            this.info(`${logPrefix} updated venue`);
            if (item.venueName) {
                await this.infrastructureRepository.execute(
                    `UPDATE "Infrastructure" SET venue_name = $1, updated_at = NOW() WHERE venue_id = $2 AND venue_name != $1 AND is_active = true`,
                    [item.venueName, _venueId],
                    options
                );
                this.info(`${logPrefix} updated infra`);
            }

            await tx.commit();
            this.info(`${logPrefix} committed transaction`);
            isCommitted = true;

            const addressChanged = prevVenue && (prevVenue?.venueAddress as any)?.addressLine !== item?.venueAddress?.addressLine;
            const passpointChanged = prevVenue && JSON.stringify(prevVenue?.passpoint) !== JSON.stringify(item?.passpoint);

            this.info(`${logPrefix} changeDetection: addressChanged=${addressChanged} passpointChanged=${passpointChanged} prevPasspoint=${JSON.stringify(prevVenue?.passpoint)} newPasspoint=${JSON.stringify(item?.passpoint)}`);

            if (addressChanged || passpointChanged) {

                const allInfras = await this.infrastructureRepository.find({where: {venueId: _venueId, isActive: true, status: {nin: [STATUS_DEMO]}, enabled: true, infraCategory: 1}});

                this.info(`${logPrefix} found ${allInfras.length} active APs in venue`);

                let infrasToRebuild = allInfras;
                // filter to separate infra with passpoint only
                // If ONLY passpoint changed (not address), filter to Passpoint-enabled infras only
                if (passpointChanged && !addressChanged) {
                    this.info(`${logPrefix} Passpoint configuration changed - filtering infrastructures with Passpoint networks`);

                    const infraIds = allInfras
                            .map(i => i.infraItemId)
                            .filter((id): id is number => id !== undefined);

                    if (infraIds.length > 0) {
                        // Do not pass committed transaction; use a fresh read
                        const passpointInfraIds = await this.filterInfrasWithPasspointNetworks(infraIds);

                        this.info(`${logPrefix} Found ${passpointInfraIds.length} infrastructures with Passpoint networks out of ${allInfras.length} total: [${passpointInfraIds.join(',')}]`);

                        // Filter to only infras with Passpoint networks
                        infrasToRebuild = allInfras.filter(infra =>
                            infra.infraItemId !== undefined &&
                            passpointInfraIds.includes(infra.infraItemId)
                        );
                    }
                }

                this.info(`${logPrefix} rebuilding config for ${infrasToRebuild.length} infras: [${infrasToRebuild.map((i: any) => i.infraItemId).join(',')}]`);

                this.backProcessUtil.buildInfraConfig(
                    infrasToRebuild, {
                    venue: {...prevVenue, ...item},
                    identityId,
                    logPrefix: this.toString()
                });
            } else {
                this.info(`${logPrefix} no address or passpoint changes detected, skipping config push`);
            }
            this.info(`${logPrefix} done`);
        } catch (e) {
            this.error(`${logPrefix} Error updating venue`, e);
            if(!isCommitted){
                await tx.rollback();
                this.info(`${logPrefix} rolled back transaction`);
            }
        }
    }


    /**
     * Filters infrastructures that have at least one Passpoint network attached
     * @param infraIds - Array of infrastructure IDs to filter
     * @param options - Transaction options
     * @returns Array of infrastructure IDs that have Passpoint networks
     */
    private async filterInfrasWithPasspointNetworks(infraIds: number[], options?: Options): Promise<number[]> {
        if (!infraIds || infraIds.length === 0) {
            return [];
        }

        const query = `
            SELECT DISTINCT infra_item_id FROM (
                -- Direct infra-level attachments (InfraNetwork)
                SELECT in2.infra_item_id
                FROM "InfraNetwork" in2
                INNER JOIN "Network" n ON n.network_id = in2.network_id
                WHERE in2.infra_item_id = ANY($1)
                AND n.is_active = true
                AND (n.network_type_id = 6
                     OR (n.configuration->'wireless'->'passpoint'->>'enable')::boolean = true)

                UNION

                -- Venue-level attachments (AttachedNetwork)
                SELECT i.infra_item_id
                FROM "Infrastructure" i
                INNER JOIN "AttachedNetwork" an ON an.venueid = i.venue_id
                INNER JOIN "Network" n ON n.network_id = an.networkid
                WHERE i.infra_item_id = ANY($1)
                AND n.is_active = true
                AND (n.network_type_id = 6
                     OR (n.configuration->'wireless'->'passpoint'->>'enable')::boolean = true)
            ) combined
        `;

        const result = await this.infrastructureRepository.execute(query, [infraIds], options);

        this.debug(`filterInfrasWithPasspointNetworks: Found ${result.length} infrastructures with Passpoint networks`);

        return result.map((row: any) => row.infra_item_id);
    }

    private transformPasspoint(passpoint: any): {venue_group?: number; venue_type?: number} | undefined {
        if (!passpoint) return undefined;

        const result: any = {};
        const validGroups = [0, 1, 2, 6];
        const validTypes = [0, 1, 2, 3, 4, 5, 8];

        // Handle venue_group
        if (passpoint.venue_group !== undefined && passpoint.venue_group !== null) {
            const raw = passpoint.venue_group;
            // Coerce numeric strings ("2") to numbers first to avoid enum reverse-mapping issues
            const asNum = typeof raw === 'string' && /^\d+$/.test(raw) ? Number(raw) : raw;

            if (typeof asNum === 'number') {
                if (!validGroups.includes(asNum)) {
                    throw new Error(`Invalid venue_group value: ${raw}. Valid values: ${validGroups.join(', ')}`);
                }
                result.venue_group = asNum;
            } else if (typeof asNum === 'string') {
                // Named enum value like "Business"
                const groupValue = VenueGroup[asNum as keyof typeof VenueGroup];
                if (typeof groupValue !== 'number') {
                    throw new Error(`Invalid venue_group: ${raw}. Valid values: ${Object.keys(VenueGroup).filter(k => isNaN(Number(k))).join(', ')}`);
                }
                result.venue_group = groupValue;
            }
        }

        // Handle venue_type
        if (passpoint.venue_type !== undefined && passpoint.venue_type !== null) {
            const raw = passpoint.venue_type;
            const asNum = typeof raw === 'string' && /^\d+$/.test(raw) ? Number(raw) : raw;

            if (typeof asNum === 'number') {
                if (!validTypes.includes(asNum)) {
                    throw new Error(`Invalid venue_type value: ${raw}. Valid values: ${validTypes.join(', ')}`);
                }
                result.venue_type = asNum;
            } else if (typeof asNum === 'string') {
                const typeValue = VenueType[asNum as keyof typeof VenueType];
                if (typeof typeValue !== 'number') {
                    throw new Error(`Invalid venue_type: ${raw}. Valid values: ${Object.keys(VenueType).filter(k => isNaN(Number(k))).join(', ')}`);
                }
                result.venue_type = typeValue;
            }
        }

        return Object.keys(result).length > 0 ? result : undefined;
    }

    async updateVenue(data: any, identityId: string = "unknown") {
        try {
            data = Array.isArray(data) ? data : [data];
            if (data?.length)
                await PromisePool.withConcurrency(Math.min(10, data.length))
                    .for(data)
                    .process(async (item: any) => {
                        await this._updateVenue(item, identityId);
                    });
        } catch (e) {
            this.error(`updateVenue: [${identityId}] :`, e);
        }
    }

    private async _deleteVenue(data: any, identityId: string = "unknown") {
        const _venueId = data["venueId"];
        const logPrefix = `deleteVenue: [${identityId}] [venueId: ${_venueId}]`;
        if (!_venueId) {
            this.error(`${logPrefix} No venueId passed`);
            return;
        }
        const tx = await this.venueRepository.dataSource.beginTransaction({});
        const options = {transaction: tx};
        let isCommitted = false;
        try {
            this.info(`${logPrefix} payload : ${JSON.stringify(data)}`);
            const item = Util._objectWithProperties(data, ['venueId', 'parentVenueId', 'parentPath', 'orgId', 'vwhVenueId', 'vwhOrgId'])

            this.info(`${logPrefix} item : ${JSON.stringify(item)}`);

            const venue = await this.venueRepository.findOne({where: {venueId: _venueId, isActive: true}});
            if (!venue) {
                this.error(`${logPrefix} Venue not found`);
                await tx.rollback();
                this.info(`${logPrefix} rolled back transaction`);
                return;
            }
            this.info(`${logPrefix} venue : ${JSON.stringify(venue)}`);
            const infras = await this.infrastructureRepository.find({where: {venueId: _venueId, isActive: true}});
            if (!infras?.length) {
                this.info(`${logPrefix} Venue has no infrastructures`);
            }
            this.info(`${logPrefix} infrastructures : ${infras?.length}`);
            await this.venueRepository.execute(
                `DELETE FROM "AttachedNetwork" WHERE venueid = $1`,
                [_venueId], options
            );
            this.info(`${logPrefix} deleted attached networks`);
            const venueSDKID = this.CGW_ENABLED ? venue?.siteId : (venue?.tipVenueId ?? 'tip_venue_id');
            const movedToVirtualVenue = item?.vwhVenueId && item?.vwhOrgId && item?.vwhVenueId != _venueId;
            let virtualVenue;
            if (infras?.length) {
                const infraIds = infras.map((infra: any) => infra.infraItemId);
                await this.venueRepository.execute(
                    `DELETE FROM "Failed Operation" WHERE infra_item_id = any($1)`,
                    [infraIds], options
                );
                this.info(`${logPrefix} deleted failed operations`);

                await this.venueRepository.execute(
                    `DELETE FROM "InfraNetwork" WHERE infra_item_id = any($1)`,
                    [infraIds], options
                );
                this.info(`${logPrefix} deleted infra networks`);



                if (movedToVirtualVenue) {
                    virtualVenue = await this.venueRepository.findOne({
                        where: {
                            venueId: item?.vwhVenueId,
                            orgId: item?.vwhOrgId,
                        },
                    });
                    if (!virtualVenue) {
                        this.error(`${logPrefix} virtualVenue not found`);
                        throw new Error(`${logPrefix} virtualVenue not found`);
                    }
                    await this.infrastructureRepository.updateAll(
                        {
                            venueId: virtualVenue?.venueId,
                            venueName: virtualVenue?.venueName,
                            orgId: virtualVenue?.orgId,
                            enabled: true
                        },
                        {venueId: _venueId, isActive: true},
                        options
                    );
                    this.info(`${logPrefix} Infrastructure assigned to virtual venue`);

                } else {
                    await this.infrastructureRepository.updateAll(
                        {isActive: false},
                        {venueId: _venueId, isActive: true},
                        options
                    );
                    await this.venueRepository.execute(
                        `DELETE FROM "Inherit" WHERE infra_item_id = any($1)`,
                        [infraIds], options
                    );
                    this.info(`${logPrefix} deleted inherit`);
                    await this.venueRepository.execute(
                        `UPDATE "InfraPassword" SET is_active = false WHERE infra_item_id = any($1) AND is_active = true`,
                        [infraIds], options
                    );
                    this.info(`${logPrefix} deleted infra passwords`);

                    const switchAttachedIds = infras.filter((infra: any) => infra.infraCategory === 2).map((infra: any) => infra.infraItemId);

                    await this.vStackService.deleteInfrastructuresFromVstackOrder(venue, switchAttachedIds, identityId, options);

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


                }
            }

            // Delete vStack entry if venue has vStack enabled (before making venue inactive)
            if (venue?.vstack && venue.venueId == venue?.siteId) {
                const siteVenueId = venue?.siteId;
                this.info(`${logPrefix} Deleting vStack for venue ${_venueId} (siteId: ${siteVenueId})`);
                await this.vStackRepository.updateAll(
                    { isActive: false, updatedAt: new Date() },
                    { venueId: siteVenueId, isActive: true },
                    options
                );
                this.info(`${logPrefix} vStack entry made inactive`);

                await this.networkUtil.deleteBuiltInNetworks(venue.siteId, venue.orgId, identityId, logPrefix);
            }

            this.info(`${logPrefix} Venue deleted at SDK`);
            await this.venueRepository.updateById(_venueId, {
                isActive: false,
            }, options);
            this.info(`${logPrefix} Venue made inactive`);

            if (data?.parentPath && data.parentPath?.length > 0) {
                const updateChildrenQuery = `UPDATE "Venue" SET children = array_remove(children, $1) where venue_id = any($2)`;
                const updateChildrenParams = [item.venueId, data.parentPath]
                this.debug(`${logPrefix} updateChildrenQuery : ${updateChildrenQuery}`);
                this.debug(`${logPrefix} updateChildrenParams : ${JSON.stringify(updateChildrenParams)}`);
                await this.venueRepository.execute(updateChildrenQuery, updateChildrenParams, options)
                this.info(`${logPrefix} updated children`);
            }
            await tx.commit();
            this.info(`${logPrefix} committed transaction`);
            isCommitted = true;

            if (movedToVirtualVenue) {
                await this.entityHandler.bulkUpdateInfras(infras, [venue], virtualVenue, logPrefix);
                const apAttached = infras.filter((infra: any) => infra.infraCategory == 1)
                const switchAttached = infras.filter((infra: any) => infra.infraCategory == 2);

                if (apAttached?.length) {
                    this.backProcessUtil.buildInfraConfig(
                        apAttached, {
                        venue: virtualVenue,
                        identityId,
                        logPrefix: this.toString()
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

                    // Migrate switch infrastructures to virtual warehouse vStack
                    await this.vStackService.migrateInfrastructuresToVirtualWarehouseVstack(
                        venue,
                        virtualVenue,
                        switchAttached,
                        identityId,
                        options,
                        logPrefix
                    );
                }
            } else {
                if (!this.CGW_ENABLED) {
                    await this.entityHandler.bulkDeleteInfras(infras, [venue], logPrefix);
                }
            }

            const removeVenue = await this.entityHandler.deleteVenue({id: venueSDKID, venueType: venue?.venueType});
            if (removeVenue.error) {
                this.error(`${logPrefix} Error deleting venue at SDK`, removeVenue.error);
            }
            this.info(`${logPrefix} done`);
        } catch (e) {
            this.error(`${logPrefix} Error deleting venue`, e);
            if(!isCommitted){
                await tx.rollback();
                this.info(`${logPrefix} rolled back transaction`);
            }
        }
    }

    async deleteVenue(data: any, identityId: string = "unknown") {
        try {
            data = Array.isArray(data) ? data : [data];
            if (data?.length)
                await PromisePool.withConcurrency(1)
                    .for(data)
                    .process(async (item: any) => {
                        await this._deleteVenue(item, identityId);
                    });
        } catch (e) {
            this.error(`deleteVenue: [${identityId}]:`, e);
        }
    }
    private async _hardDeleteVenue(data: any, identityId: string = "unknown") {
        const _venueId = data["venueId"];
        const logPrefix = `hardDeleteVenue: [${identityId}] [venueId: ${_venueId}]`;
        if (!_venueId) {
            this.error(`${logPrefix} No venueId passed`);
            return;
        }
        const tx = await this.venueRepository.dataSource.beginTransaction({});
        const options = {transaction: tx};
        let isCommitted = false;
        try {
            this.info(`${logPrefix} payload : ${JSON.stringify(data)}`);
            const item = Util._objectWithProperties(data, ['venueId', 'parentVenueId', 'parentPath', 'orgId', 'vwhVenueId', 'vwhOrgId'])

            this.info(`${logPrefix} item : ${JSON.stringify(item)}`);

            const venue = await this.venueRepository.findOne({where: {venueId: _venueId, isActive: true}});
            if (!venue) {
                this.error(`${logPrefix} Venue not found`);
                await tx.rollback();
                this.info(`${logPrefix} rolled back transaction`);
                return;
            }
            this.info(`${logPrefix} venue : ${JSON.stringify(venue)}`);
            const infras = await this.infrastructureRepository.find({where: {venueId: _venueId, isActive: true}});
            if (!infras?.length) {
                this.info(`${logPrefix} Venue has no infrastructures`);
            }
            this.info(`${logPrefix} infrastructures : ${infras?.length}`);
            await this.venueRepository.execute(
                `DELETE FROM "AttachedNetwork" WHERE venueid = $1`,
                [_venueId], options
            );
            this.info(`${logPrefix} deleted attached networks`);
            const venueSDKID = this.CGW_ENABLED ? venue?.siteId : (venue?.tipVenueId ?? 'tip_venue_id');
            const movedToVirtualVenue = false;
            let virtualVenue;
            if (infras?.length) {
                const infraIds = infras.map((infra: any) => infra.infraItemId);
                await this.venueRepository.execute(
                    `DELETE FROM "Failed Operation" WHERE infra_item_id = any($1)`,
                    [infraIds], options
                );
                this.info(`${logPrefix} deleted failed operations`);

                await this.venueRepository.execute(
                    `DELETE FROM "InfraNetwork" WHERE infra_item_id = any($1)`,
                    [infraIds], options
                );
                this.info(`${logPrefix} deleted infra networks`);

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


                await this.infrastructureRepository.deleteAll(
                    {venueId: _venueId, isActive: true},
                    options
                );
                await this.venueRepository.execute(
                    `DELETE FROM "Inherit" WHERE infra_item_id = any($1)`,
                    [infraIds], options
                );
                this.info(`${logPrefix} deleted inherit`);
                await this.venueRepository.execute(
                    `DELETE FROM "InfraPassword" WHERE infra_item_id = any($1)`,
                    [infraIds], options
                );
                this.info(`${logPrefix} deleted infra passwords`);


            }

            if (data?.duplicateOptions != undefined && Object.keys(data?.duplicateOptions)?.length != 0 && data?.parentVenueId == null) {
                this.error(`${logPrefix} hard delete duplicated profiles and networks`);
                let duplicatedData = await this.dataSource.execute(`select * from "temp_job" where job_id = $1`, [data?.duplicateOptions?.jobId], options);
                duplicatedData = duplicatedData?.length > 0 ? duplicatedData[0] : null;

                if (duplicatedData != null) {
                    const profiles = duplicatedData?.profiles;
                    if (profiles?.length > 0) {
                        await this.profileRepository.execute(`DELETE FROM "Profile" WHERE id = any($1)`, [profiles.map((profile: any) => profile?.duplicatedProfileId)], options);
                        this.info(`${logPrefix} deleted duplicated profiles`);
                    }

                    const networks = duplicatedData?.networks;
                    if (networks?.length > 0) {
                        await this.networkRepository.execute(`DELETE FROM "Network" WHERE id = any($1)`, [networks.map((network: any) => network?.duplicatedNetworkId)], options);
                        this.info(`${logPrefix} deleted duplicated networks`);
                    }
                }

                await this.dataSource.execute(`delete from "temp_job" where job_id = $1`, [data?.duplicateOptions?.jobId], options);
                this.info(`${logPrefix} cleaned up temp_job for job id: ${data?.duplicateOptions?.jobId}`);
            }

            // Delete vStack entry if venue has vStack enabled (before deleting venue)
            if (venue?.vstack && venue.venueId == venue?.siteId) {
                const siteVenueId = venue?.siteId;
                this.info(`${logPrefix} Deleting vStack for venue ${_venueId} (siteId: ${siteVenueId})`);
                await this.vStackRepository.deleteAll(
                    { venueId: siteVenueId, isActive: true },
                    options
                );
                this.info(`${logPrefix} vStack entry deleted`);
            }

            const switchAttachedIds = infras.filter((infra: any) => infra.infraCategory === 2).map((infra: any) => infra.infraItemId);

            this.vStackService.deleteInfrastructuresFromVstackOrder(venue, switchAttachedIds, identityId, options);

            this.info(`${logPrefix} Venue deleted at SDK`);
            await this.venueRepository.deleteById(_venueId, options);
            this.info(`${logPrefix} Venue deleted`);

            if (data?.parentPath && data.parentPath?.length > 0) {
                const updateChildrenQuery = `UPDATE "Venue" SET children = array_remove(children, $1) where venue_id = any($2)`;
                const updateChildrenParams = [item.venueId, data.parentPath]
                this.debug(`${logPrefix} updateChildrenQuery : ${updateChildrenQuery}`);
                this.debug(`${logPrefix} updateChildrenParams : ${JSON.stringify(updateChildrenParams)}`);
                await this.venueRepository.execute(updateChildrenQuery, updateChildrenParams, options)
                this.info(`${logPrefix} updated children`);
            }
            await tx.commit();
            this.info(`${logPrefix} committed transaction`);
            isCommitted = true;
            if (!this.CGW_ENABLED || venue.venueType != 1) {
                await this.entityHandler.bulkDeleteInfras(infras, [venue], logPrefix);
            }


            const removeVenue = await this.entityHandler.deleteVenue({id: venueSDKID, venueType: venue?.venueType});
            if (removeVenue.error) {
                this.error(`${logPrefix} Error deleting venue at SDK`, removeVenue.error);
            }
            this.info(`${logPrefix} done`);
        } catch (e) {
            this.error(`${logPrefix} Error deleting venue`, e);
            if(!isCommitted){
                await tx.rollback();
                this.info(`${logPrefix} rolled back transaction`);
            }
        }
    }
    async hardDeleteVenue(data: any, identityId: string = "unknown") {
        try {
            data = Array.isArray(data) ? data : [data];
            if (data?.length)
                await PromisePool.withConcurrency(1)
                    .for(data)
                    .process(async (item: any) => {
                        await this._hardDeleteVenue(item, identityId);
                    });
        } catch (e) {
            this.error(`hardDeleteVenue: [${identityId}]:`, e);
        }
    }
}
