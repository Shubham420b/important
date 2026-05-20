import {BindingScope, ContextTags, inject, injectable} from "@loopback/core";
import {repository} from "@loopback/repository";
import {HttpErrors} from "@loopback/rest";
import PromisePool from "@supercharge/promise-pool/dist";
import _ from "lodash";

import {UtilBindings} from '../keys';
import {BaseLogger} from '../../../logging/base-logger';
import {InfrastructureRepository, ModelMismatchRepository, VenueRepository, WiredPortsRepository, WiredPortNetworkMappingRepository, VenueNetworkPortMappingRepository} from '../../../repositories';
import {AttachedNetworkRepository} from '../../../repositories/attached-network.repository';
import {InheritRepository} from '../../../repositories/inherit.repository';
import {InfraNetworkRepository} from '../../../repositories/infra-network.repository';
import {NetworkRepository} from '../../../repositories/network.repository';
import {ProfileRepository} from '../../../repositories/profile.repository';
import {EntityBindings, EntityHandler} from '../../entity';
import {SwitchConfigUtil} from './switchconfig-util.service';
import {APConfigUtil} from './apconfig-util.service';
import {NetworkUtil} from './network-util.service';
import {ProfileUtil} from './profile-util.service';
import {ConfigUtil} from './config-util.service';
import {ModelMismatchUtil} from './model-mismatch.service';
import {BackProcessUtil} from './backprocess-util.service';
import {ACCESS_NETWORK_SERVICE_TYPES, OPERATION_APPROFILE, OPERATION_NETWORK, OPERATION_RFPROFILE, OPERATION_SWITCHPROFILE, wiredAPPortConfigTemplate, wiredSwitchPortConfigWithPOETemplate, wiredSwitchPortConfigWithoutPOETemplate} from '../../../constants/constant';
import {portsOf} from '../../../models/infra-type/helpers';
import {InfraModelCache} from '../../cache/services';
import {CacheBindings} from '../../cache';
import {CATEGORY_ALL, CATEGORY_AP, CATEGORY_SWITCH, STATUS_DEMO} from '../../../constants';
import {APIClient} from '../../api-client';
import {APIClientBindings} from '../../api-client/keys';
import {Infrastructure} from '../../../models';

const UNIQUEKEYS: any = {
    "radios": "band",
    "Ports": "name"
}

const EMPTY_OBJECTS = ["ssh", "log", "http", "ieee8021x"]
@injectable({tags: {[ContextTags.KEY]: UtilBindings.INFRA_PROCESS_UTIL}, scope: BindingScope.SINGLETON})
export class InfraProcessUtil extends BaseLogger {
    private venueConfigQueue: Map<number, Promise<void>> = new Map();

    constructor(
        @repository(InfrastructureRepository)
        public infrastructureRepository: InfrastructureRepository,
        @repository(InheritRepository)
        public inheritRepository: InheritRepository,
        @repository(AttachedNetworkRepository)
        public attachedNetworkRepository: AttachedNetworkRepository,
        @repository(InfraNetworkRepository)
        public infraNetworkRepository: InfraNetworkRepository,
        @repository(VenueRepository)
        public venueRepository: VenueRepository,
        @repository(ProfileRepository)
        public profileRepository: ProfileRepository,
        @repository(WiredPortsRepository)
        public wiredPortsRepository: WiredPortsRepository,
        @repository(WiredPortNetworkMappingRepository)
        public wiredPortNetworkMappingRepository: WiredPortNetworkMappingRepository,
        @repository(VenueNetworkPortMappingRepository)
        public venueNetworkPortMappingRepository: VenueNetworkPortMappingRepository,
        @repository(NetworkRepository)
        public networkRepository: NetworkRepository,
        @repository(ModelMismatchRepository)
        public modelMismatchRepository: ModelMismatchRepository,
        @inject(EntityBindings.ENTITY_HANDLER) private entityHandler: EntityHandler,
        @inject(UtilBindings.SWITCHCONFIG_UTIL) private switchConfigUtil: SwitchConfigUtil,
        @inject(UtilBindings.APCONFIG_UTIL) public apConfigUtil: APConfigUtil,
        @inject(UtilBindings.NETWORK_UTIL) private networkUtil: NetworkUtil,
        @inject(UtilBindings.PROFILE_UTIL) private profileUtil: ProfileUtil,
        @inject(UtilBindings.CONFIG_UTIL) private configUtil: ConfigUtil,
        @inject(UtilBindings.MODEL_MISMATCH_UTIL) private modelMismatchUtil: ModelMismatchUtil,
        @inject(UtilBindings.BACKPROCESS_UTIL) private backProcessUtil: BackProcessUtil,
        @inject(CacheBindings.INFRA_MODEL_CACHE) private infraModelCache: InfraModelCache,
        @inject(APIClientBindings.CLIENT) private apiClient: APIClient,
    ) {
        super({
            identifier: "InfraProcessUtil",
        });
    }

    /**
     * Serializes config builds per venue to prevent race conditions
     * when consecutive network operations (e.g. unassign + assign) overlap.
     * Uses a promise chain per venue so the second build always waits for the first to complete,
     * ensuring it reads the fully-committed DB state.
     */
    private async withVenueConfigLock(venueIds: number[], fn: () => Promise<void>): Promise<void> {
        const uniqueVenueIds = [...new Set(venueIds)];

        // Capture in-flight operations for these venues before registering ours
        const pendingPromises = uniqueVenueIds
            .map(id => this.venueConfigQueue.get(id))
            .filter((p): p is Promise<void> => !!p);

        let resolveLock: () => void;
        const lockPromise = new Promise<void>(r => { resolveLock = r; });

        // Register this operation as the latest for all involved venues
        for (const venueId of uniqueVenueIds) {
            this.venueConfigQueue.set(venueId, lockPromise);
        }

        try {
            // Wait for previous operations on these venues to complete
            if (pendingPromises.length) {
                this.info(`withVenueConfigLock: waiting for in-flight config build on venues [${uniqueVenueIds}]`);
                await Promise.allSettled(pendingPromises);
                this.info(`withVenueConfigLock: lock acquired for venues [${uniqueVenueIds}]`);
            }
            await fn();
        } finally {
            resolveLock!();
            for (const venueId of uniqueVenueIds) {
                if (this.venueConfigQueue.get(venueId) === lockPromise) {
                    this.venueConfigQueue.delete(venueId);
                }
            }
        }
    }

    getOrgList(params: {orgId: number, children: number[], orgTypeId: number, orgIds: string, includeChildren: boolean}): {orglist: number[], proceed: boolean} {
        const {orgId, children, orgTypeId, orgIds, includeChildren} = params;
        let _children = children;
        if (orgTypeId != CONSTANT.LEVEL_TYPE.BUSINESS.ID && (!includeChildren || !children.length)) {
            return {proceed: false, orglist: []};
        }
        if ([CONSTANT.LEVEL_TYPE.BUSINESS.ID, CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID].includes(orgTypeId))
            _children = includeChildren ? [orgId, ..._children] : [orgId];

        let orglist = Util.toArray(orgIds);
        if (!orglist?.length)
            return {orglist: _children, proceed: _children?.length > 0};
        const org_set: Set<number> = new Set(_children);
        orglist = Array.from(new Set(orglist.filter((it: number) => org_set.has(it))));
        return {orglist, proceed: orglist?.length > 0}
    }

    mapEntriesToString = (entries: any) => {
        return Array.from(entries, ([k, v]) => `${k}: ${v}, `).join("") + "\n";
    };


    async buildWiredPortConfigFromPatch(identId: string, infraItemId: number, portConfigPatch: any): Promise<any> {

        const tx = await this.wiredPortsRepository.dataSource.beginTransaction({});
        const txOptions = {transaction: tx};

        try {
            this.info(
                `buildWiredPortConfigFromPatch: user ${identId} building wired port config from patch for infraItemId=${infraItemId}`,
            );

            if (!Array.isArray(portConfigPatch) || portConfigPatch.length === 0) {
                this.info('No port config patches provided; nothing to do.');
                await tx.rollback();
                return;
            }

            const failures: Array<number> = [];


            // process sequentially so we don't overload DB and to keep deterministic logging
            for (const portPatch of portConfigPatch) {
                try {
                    if (!portPatch || portPatch?.portId === undefined || portPatch?.portId === null) {
                        this.warn(`Skipping entry without portId: ${JSON.stringify(portPatch)}`);
                        continue;
                    }

                    const updatePayload: any = {};
                    const portId = portPatch.portId;
                    const shouldPatchConfig = portPatch?.portConfig && Object.keys(portPatch.portConfig).length > 0;
                    const shouldPatchName = portPatch?.portName !== undefined && portPatch?.portName !== null;
                    const shouldPatchNotes = portPatch.hasOwnProperty('notes');

                    if (shouldPatchConfig) {
                        const existingPort = await this.wiredPortsRepository.findOne({
                            where: {infraItemId, portId},
                        });

                        const mergedPortConfig = await this.configUtil.applyConfigPatch(
                            identId,
                            existingPort?.portConfig,
                            portPatch.portConfig,
                        );

                        this.info(
                            `Merged port config for infraItemId=${infraItemId} portId=${portId}; changes=${Object.keys(
                                portPatch.portConfig,
                            ).join(',')}`,
                        );

                        updatePayload.portConfig = this.switchConfigUtil.flattenVlanConfig(mergedPortConfig);
                    }

                    if (shouldPatchName) {
                        updatePayload.portName = portPatch.portName;
                    }

                    if (shouldPatchNotes) {
                        updatePayload.notes = portPatch.notes ?? null;
                    }

                    if (Object.keys(updatePayload).length > 0) {
                        await this.wiredPortsRepository.updateAll(updatePayload, {infraItemId, portId}, txOptions);
                    } else {
                        this.info(`Nothing to update for infraItemId=${infraItemId} portId=${portId}`);
                    }

                } catch (err) {
                    this.error(
                        `buildWiredPortConfigFromPatch: user ${identId} failed updating infraItemId=${infraItemId} portId=${portPatch?.portId}:`,
                        err,
                    );
                    failures.push(portPatch?.portId);
                    // continue processing other ports — change to `throw err` if you want fail-fast
                }
            }

            await tx.commit();

            if (failures.length > 0) {
                return {
                    "statusCode": 500,
                    "message": ErrorMessage.SOMETHING_WENT_WRONG,
                    "code": ErrorCode.SOMETHING_WENT_WRONG,
                    "details": `Failed to update ports: ${failures.join(", ")}`,
                } as dynamicErrorBody
            }

            return;
        } catch (err) {
            this.error(`buildWiredPortConfigFromPatch: user${identId} Failed to merge partial config: `, err);
            await tx.rollback();
            throw err;
        }
    }

    mergeDeep(target: any, source: any, identityId: any, logPrefix: string = '') {
        try {

            this.infoWithPrefix(logPrefix, `mergeDeep: user:${identityId} target: ${JSON.stringify(target)} source: ${JSON.stringify(source)}`)

            for (const key in source) {
                if (source[key] === null) {
                    // Remove the key if explicitly set to null in the source
                    if (key in target) {
                        delete target[key];
                    }
                } else if (Array.isArray(source[key])) {

                    if (source[key].length === 0) {
                        // Replace the target's array with the empty array from the source
                        target[key] = [];
                        continue;
                    }

                    if (!target[key]) {
                        target[key] = [...source[key]]; // Copy array if it doesn’t exist in target
                    } else {

                        source[key].forEach((sourceItem: any) => {
                            if (sourceItem[UNIQUEKEYS[key]]) {
                                const targetItemIndex = target[key].findIndex(
                                    (targetItem: any) => targetItem[UNIQUEKEYS[key]] === sourceItem[UNIQUEKEYS[key]]
                                );
                                if (targetItemIndex !== -1) {

                                    // If matching item found, merge deeply
                                    this.mergeDeep(target[key][targetItemIndex], sourceItem, identityId, logPrefix);

                                } else {

                                    // If no match, add the new item
                                    // target[key].push(sourceItem);
                                }
                            } else {
                                // Handle arrays without unique identifiers by replacing directly
                                target[key] = [...source[key]];
                            }
                        });
                    }
                } else if (
                    source[key] && typeof source[key] === "object" &&
                    !Array.isArray(source[key]) && typeof target[key] === "object"
                ) {

                    if (Object.keys(source[key]).length === 0 && EMPTY_OBJECTS.includes(key)) {
                        target[key] = source[key];
                        continue;
                    }

                    if (!target[key]) target[key] = {}; // Create nested object if it doesn’t exist
                    this.mergeDeep(target[key], source[key], identityId, logPrefix); // Recursively merge objects

                } else {
                    target[key] = source[key]; // Assign new value for non-object or changed-type fields
                }
            }

            this.infoWithPrefix(logPrefix, `mergeDeep: user:${identityId} merged configuration: ${JSON.stringify(target)}`)
            return target;

        } catch (err) {
            this.errorWithPrefix(logPrefix, `mergeDeep: user:${identityId} Error while merging configuration : `, err);
            throw err;
        }
    }

    /**
     * Triggered when CGW reports a `uuid` change on an `infrastructure_group_infra_capabilities_changed`
     * event — i.e. the device has applied (or is asking for) a configuration revision. We re-fetch the
     * device's venue + firmware-upgrade-pending state, then either push the user's stored manual config
     * (when `customConfig` is enabled) or rebuild and push the auto-managed config.
     *
     * The caller (DeviceConnectionObserverUtil) has already resolved the Infrastructure, so we accept
     * it directly and skip the redundant `findOne` the prior in-processor implementation did.
     */
    async pushConfigOnCapabilitiesUuidChange(infra: Infrastructure, siteId: number | undefined): Promise<void> {
        const macAddress = infra?.macAddress;
        try {
            this.info(`pushConfigOnCapabilitiesUuidChange: macAddress:${macAddress} siteId:${siteId}`);

            const venueData = await this.venueRepository.findOne({where: {venueId: infra.venueId, isActive: true, siteId}});
            if (!venueData) {
                this.info(`pushConfigOnCapabilitiesUuidChange: macAddress:${macAddress} venue not found for venueId:${infra.venueId} siteId:${siteId} — skipping push`);
                return;
            }

            const updatePending = await this.apiClient.interMicroServiceCall({
                method: 'GET',
                url: `${process.env.FIRMWARE_URL}/firmware/upgrade/infra/${infra.infraItemId}`,
            });
            this.info(`pushConfigOnCapabilitiesUuidChange: macAddress:${macAddress} updatePending ${JSON.stringify(updatePending)}`);

            const infraData: any = {...infra, updatePending: updatePending?.data};

            if (infraData.customConfig) {
                this.info(`pushConfigOnCapabilitiesUuidChange: macAddress:${macAddress} customConfig enabled, pushing stored manual config`);
                const inf = JSON.parse(JSON.stringify(infraData));
                if (inf.configuration) {
                    inf.configuration.uuid = Math.floor(Date.now() / 1000);
                }
                this.configUtil.batchPushInfraConfiguration([inf], "CAPABILITIES", new Date(), 'CAPABILITIES');
            } else {
                const category = await this.infraModelCache.getCategory(infraData.infraTypeId);
                this.info(`pushConfigOnCapabilitiesUuidChange: macAddress:${macAddress} customConfig disabled, pushing auto-managed config (category:${category})`);
                this.updateInfrastructureConfiguration([infraData], "CAPABILITIES", category!, "CAPABILITIES");
            }
        } catch (e) {
            this.error(`pushConfigOnCapabilitiesUuidChange: [${macAddress}] Error: `, e);
        }
    }

    async updateInfrastructureConfiguration(
        infrastructures: any,
        operation: any,
        category: string,
        identityId: string,
        logPrefix: string = ''
    ) {

        if (
            !infrastructures ||
            (infrastructures && Array.isArray(infrastructures) && !infrastructures.length)
        ) {
            this.infoWithPrefix(logPrefix,
                `updateInfrastructureConfiguration: user:${identityId} No infrastructures to update`
            );
            return;
        }

        const venueIds = [...new Set(infrastructures.map((infra: any) => infra.venueId).filter(Boolean))] as number[];

        await this.withVenueConfigLock(venueIds, async () => {
            try {

                this.infoWithPrefix(logPrefix,
                    `updateInfrastructureConfiguration: user:${identityId} infrastructures: ${JSON.stringify(infrastructures)}
      operation: ${operation} category: ${category}`)

                var batchProcessInfras = [] as any;

                const uniqueSet = new Set(infrastructures.map((infra: any) => JSON.stringify(infra)));
                infrastructures = Array.from(uniqueSet).map((infra: any) => JSON.parse(infra));

                infrastructures.sort((a: any, b: any) => b.infraItemId - a.infraItemId);
                await PromisePool.withConcurrency(Math.min(infrastructures.length, 10))
                    .for(infrastructures)
                    .process(async (infraItem: any) => {
                        try {

                            let infras = _.cloneDeep(infraItem);
                            let config = {} as any;

                            if (category == CATEGORY_AP) {

                                if (infraItem.apProfileId) {
                                    let profiles: any = await Promise.all([
                                        this.profileRepository.findOne({where: {profileId: infraItem.apProfileId, isActive: true}}),
                                        this.profileRepository.findOne({where: {profileId: infraItem.rfProfileId, isActive: true}})
                                    ])

                                    let apProfileData = await this.profileUtil.buildApConfig(infraItem, profiles[0]?.profileConfiguration.apProfile, logPrefix);

                                    let rfProfileData = await this.profileUtil.buildRfConfig(infraItem, profiles[1]?.profileConfiguration.rfProfile, {logPrefix});

                                    config = await this.apConfigUtil.infraConfigBuilder(infraItem, apProfileData, rfProfileData, {identityId, logPrefix});
                                } else {
                                    let rfProfile: any = await this.profileRepository.findOne({where: {profileId: infraItem.rfProfileId, isActive: true}})

                                    let rfProfileData = await this.profileUtil.buildRfConfig(infraItem, rfProfile?.profileConfiguration.rfProfile, {logPrefix});

                                    config = await this.apConfigUtil.apInfraConfigBuilder(infraItem, rfProfileData, identityId, logPrefix);
                                }
                            } else {

                                if (infraItem.switchProfileId) {
                                    let profile: any = await this.profileRepository.findOne({where: {profileId: infraItem.switchProfileId, isActive: true}})

                                    var typeData = await this.infraModelCache.get(
                                        infraItem.infraTypeId
                                    );
                                    var prfConf = profile.profileConfiguration.switchProfile.switchModels[infraItem.infraTypeId];
                                    prfConf["services"] = profile.profileConfiguration.switchProfile.services;
                                    config = await this.switchConfigUtil.inheritBuilder(
                                        infraItem,
                                        prfConf,
                                        typeData,
                                        identityId,
                                        logPrefix
                                    );
                                } else {
                                    config = await this.switchConfigUtil.switchInfraConfigBuilder(infraItem, identityId, logPrefix);
                                }

                            }


                            await this.infrastructureRepository.updateById(
                                infraItem.infraItemId,
                                {
                                    configuration: config,
                                }
                            );

                            infras.configuration = config;
                            infras.operation = operation;
                            batchProcessInfras.push(infras);
                        } catch (e) {
                            this.error(
                                `updateInfrastructureConfiguration: [macAddress:${infraItem.macAddress
                                }] Error while creating the configuration :  ${Util.stringifyError(
                                    e
                                )}`
                            );
                            return "";
                        }
                    });

                await this.configUtil.batchPushInfraConfiguration(
                    batchProcessInfras,
                    identityId,
                    new Date(),
                    logPrefix
                );
            } catch (err) {
                this.errorWithPrefix(logPrefix,
                    `updateInfrastructureConfiguration: user:${identityId} Error while updating network information :  `, err
                );
            }
        });
    }

    async assignProfile(
        infrastructures: number[],
        venues: number[],
        orgId: any,
        applyToOrg: boolean,
        profileId: any,
        profileTypeId: any,
        affectedAPs: any,
        identityId: string,
        logPrefix: string = ''
    ) {

        try {

            this.infoWithPrefix(logPrefix,
                `assignProfile: user:${identityId} infrastructures: ${JSON.stringify(infrastructures)} venues: ${JSON.stringify(venues)}
      profileId: ${profileId} profileTypeId: ${profileTypeId} orgId: ${orgId} applyToOrg: ${applyToOrg}
      affectedAPs: ${JSON.stringify(affectedAPs)}`)

            let operation = OPERATION_APPROFILE;
            let category = profileTypeId == 3 ? CATEGORY_SWITCH : CATEGORY_AP;
            var profileObj = {} as any;

            if (profileTypeId == 1) {
                operation = OPERATION_APPROFILE;
                profileObj = {
                    apProfileId: profileId
                }
            } else if (profileTypeId == 2) {
                operation = OPERATION_RFPROFILE;
                profileObj = {
                    rfProfileId: profileId
                }
            } else if (profileTypeId == 3) {
                operation = OPERATION_SWITCHPROFILE;
                profileObj = {
                    switchProfileId: profileId
                }
                if (venues?.length || infrastructures?.length) {
                    let combinedQuery: string;
                    const params: any = [];

                    if (venues?.length && infrastructures?.length) {
                        params.push(...[venues, orgId, infrastructures]);
                        combinedQuery = `
					WITH filtered_venues AS (
						SELECT venue_id
						FROM public."Venue"
						WHERE venue_id = ANY($1::int[])
						AND org_id = $2
						AND is_active = true
						AND (vstack = false OR vstack IS NULL)
					),
					filtered_infras AS (
						SELECT i.infra_item_id
						FROM public."Infrastructure" i
						INNER JOIN public."Venue" v ON i.venue_id = v.venue_id
						WHERE i.infra_item_id = ANY($3::int[])
						AND i.org_id = $2
						AND i.is_active = true
						AND v.is_active = true
						AND (v.vstack = false OR v.vstack IS NULL)
					)
					SELECT
						(SELECT json_agg(venue_id) FROM filtered_venues) as venues,
						(SELECT json_agg(infra_item_id) FROM filtered_infras) as infrastructures
					`;
                    } else if (venues?.length) {
                        params.push(...[venues, orgId]);
                        combinedQuery = `
					WITH filtered_venues AS (
						SELECT venue_id
						FROM public."Venue"
						WHERE venue_id = ANY($1::int[])
						AND org_id = $2
						AND is_active = true
						AND (vstack = false OR vstack IS NULL)
					)
					SELECT
						(SELECT json_agg(venue_id) FROM filtered_venues) as venues
					`;
                    } else {
                        params.push(...[orgId, infrastructures]);
                        combinedQuery = `
					WITH
					filtered_infras AS (
						SELECT i.infra_item_id
						FROM public."Infrastructure" i
						INNER JOIN public."Venue" v ON i.venue_id = v.venue_id
						WHERE i.infra_item_id = ANY($2::int[])
						AND i.org_id = $1
						AND i.is_active = true
						AND v.is_active = true
						AND (v.vstack = false OR v.vstack IS NULL)
					)
					SELECT
						(SELECT json_agg(infra_item_id) FROM filtered_infras) as infrastructures
					`;

                    }

                    const result = await this.venueRepository.execute(combinedQuery, params);
                    venues = result[0]?.venues || [];
                    infrastructures = result[0]?.infrastructures || [];
                }





            }

            let infras = [] as any;

            if (applyToOrg) {

                const promises: Promise<any>[] = [];
                let infraUpdateWhere: any;
                let venueUpdatrWhere: any;
                let nonVstackVenues: any = [];
                if (profileTypeId === 3) {
                    nonVstackVenues = await this.venueRepository.execute(`select array_agg(venue_id) as non_vstack_venues from "Venue" where org_id = $1 and is_active = true and vstack = false`, [orgId]);
                    nonVstackVenues = nonVstackVenues[0]?.non_vstack_venues || [];

                    if (nonVstackVenues && nonVstackVenues.length > 0) {
                        venueUpdatrWhere = {isActive: true, orgId: orgId, vstack: false};
                        infraUpdateWhere = {isActive: true, orgId: orgId, infraTypeId: {inq: affectedAPs}, venueId: {inq: nonVstackVenues}};
                    }
                } else {
                    venueUpdatrWhere = {isActive: true, orgId: orgId};
                    infraUpdateWhere = {isActive: true, orgId: orgId, infraTypeId: {inq: affectedAPs}};

                }
                if (venueUpdatrWhere) {
                    promises.push(this.venueRepository.updateAll({...profileObj}, venueUpdatrWhere));
                }
                if (infraUpdateWhere) {
                    promises.push(this.infrastructureRepository.updateAll({...profileObj}, infraUpdateWhere));
                }

                await Promise.all([
                    ...promises,
                    this.profileRepository.updateAll(
                        {applyToOrg: false},
                        {
                            orgId: orgId,
                            isActive: true,
                            profileId: {nin: [profileId]},
                            profileTypeId: profileTypeId,
                        }
                    ),
                ])


                const infraFindWhere: any = {
                    orgId: orgId,
                    isActive: true,
                    infraTypeId: {inq: affectedAPs},
                    status: {nin: [STATUS_DEMO]},
                    enabled: true,
                    customConfig: false,
                };
                if (profileTypeId === 3 && nonVstackVenues.length > 0) {
                    infraFindWhere.venueId = {inq: nonVstackVenues};
                    infras = await this.infrastructureRepository.find({
                        where: infraFindWhere
                    })
                } else if (profileTypeId != 3) {
                    infras = await this.infrastructureRepository.find({
                        where: infraFindWhere
                    })
                }



            } else {
                const infraFindWhere: any = [];
                const promises: Promise<any>[] = [];
                if (venues?.length > 0) {
                    promises.push(this.venueRepository.updateAll({...profileObj}, {venueId: {inq: venues}, isActive: true, orgId: orgId}));
                    infraFindWhere.push(
                        {
                            venueId: {inq: venues}
                        }
                    )
                }
                if (infrastructures?.length > 0) {
                    promises.push(this.infrastructureRepository.updateAll({...profileObj}, {
                        infraItemId: {inq: infrastructures},
                        isActive: true,
                        orgId: orgId,
                        infraTypeId: {inq: affectedAPs},
                        enabled: true,
                        customConfig: false
                    }));
                    infraFindWhere.push({
                        infraItemId: {inq: infrastructures}
                    });
                }

                await Promise.all(promises);

                await this.profileRepository.updateAll(
                    {applyToOrg: false},
                    {
                        orgId: orgId,
                        isActive: true,
                        profileTypeId: profileTypeId,
                    }
                )

                if(infraFindWhere?.length > 0) {
                    this.debugWithPrefix(logPrefix, "assignProfile: Finding infrastructures with conditions:", JSON.stringify(infraFindWhere));
                    infras = await this.infrastructureRepository.find({
                        where: {
                            enabled: true,
                            customConfig: false,
                            isActive: true,
                            orgId: orgId,
                            infraTypeId: {inq: affectedAPs},
                            status: {nin: [STATUS_DEMO]},
                            or: infraFindWhere
                        }
                    });
                }
            }



            this.infoWithPrefix(logPrefix,
                `assignProfile: user:${identityId} infrastructure response: ${JSON.stringify(infras)}`)

            this.updateInfrastructureConfiguration(infras, operation, category, identityId, logPrefix);

        } catch (err) {
            this.errorWithPrefix(logPrefix,
                `assignProfile: user:${identityId} Error while assigning profile :  `, err
            );
        }
    }

    async createValidationNetwork(
        infraData: any,
        networkId: any,
        identityId: string,
        logPrefix: string = ''
    ) {

        try {

            this.infoWithPrefix(logPrefix,
                `createValidationNetwork: user:${identityId} infraData: ${JSON.stringify(infraData)} networkId: ${networkId}`)

            let response = await this.networkUtil.createInfraNetworks([infraData.infraItemId], networkId, identityId, logPrefix);

            this.infoWithPrefix(logPrefix,
                `createValidationNetwork: user:${identityId} infrastructure response: ${JSON.stringify(response)}`)

            let profiles: any = await Promise.all([
                this.profileRepository.findOne({where: {profileId: infraData.apProfileId, isActive: true}}),
                this.profileRepository.findOne({where: {profileId: infraData.rfProfileId, isActive: true}})
            ])

            let profileData = await Promise.all([
                this.profileUtil.buildApConfig(infraData, profiles[0]?.profileConfiguration.apProfile, logPrefix),
                this.profileUtil.buildRfConfig(infraData, profiles[1]?.profileConfiguration.rfProfile, {logPrefix})
            ])

            const venueData = await this.venueRepository.findOne({where: {venueId: infraData.venueId, isActive: true, orgId: infraData.orgId}});

            let finalConfiguration;
            if (venueData?.vstack) {
                this.infoWithPrefix(logPrefix,
                    `createValidationNetwork: [macAddress:${infraData.macAddress}] Venue is vStack enabled, building configuration accordingly`);
                finalConfiguration = await this.apConfigUtil.apInfraConfigBuilder(infraData, profileData[1], identityId, logPrefix);
            } else {
                this.infoWithPrefix(logPrefix,
                    `createValidationNetwork: [macAddress:${infraData.macAddress}] Venue is not vStack enabled, building configuration accordingly`);
                finalConfiguration = await this.apConfigUtil.infraConfigBuilder(infraData, profileData[0], profileData[1], {identityId, logPrefix});
            }

            infraData.siteId = venueData?.siteId;
            infraData.configuration = finalConfiguration;

            this.infoWithPrefix(logPrefix,
                `createValidationNetwork: [macAddress:${infraData.macAddress}] Validation Network: Final Configuration: ${JSON.stringify(finalConfiguration)}`)

            const options = {
                callback: (response: any, options: any) => {
                    this.configUtil.smartRetryCallback(response, {
                        infrastructure: infraData,
                        lastUpdated: new Date(),
                        identityId: identityId
                    }, logPrefix)
                }
            }

            infraData.identityId = identityId;

            const res = await this.entityHandler.createConfiguration(infraData, options);

            if (res.error) {

                this.infoWithPrefix(logPrefix,
                    `createValidationNetwork: [macAddress:${infraData.macAddress}] Validation Network failed`)
                return false;

            } else {
                this.infoWithPrefix(logPrefix,
                    `createValidationNetwork: [macAddress:${infraData.macAddress}] Validation Network Successfully pushed`)
                await this.infrastructureRepository.updateById(
                    infraData.infraItemId,
                    {
                        configuration: finalConfiguration,
                    }
                );
                return true;
            }

        } catch (err) {
            this.errorWithPrefix(logPrefix,
                `createValidationNetwork: user:${identityId} Error while creating validation network information :  `, err
            );
        }
    }

    async createNetworkProcess(
        infrastructures: number[],
        venues: number[],
        networkId: any,
        identityId: string,
        logPrefix: string = ''
    ) {

        try {

            this.infoWithPrefix(logPrefix,
                `createNetworkProcess: user:${identityId} infrastructures: ${JSON.stringify(infrastructures)} venues: ${JSON.stringify(venues)} networkId: ${networkId}`)

            const AP = await this.infraModelCache.getInfraTypes(CATEGORY_AP);

            let response = await Promise.all([
                this.networkUtil.createInfraNetworks(infrastructures, networkId, identityId, logPrefix),
                this.networkUtil.createVenueNetworks(venues, networkId, identityId, logPrefix),
                venues.length > 0 ? this.infrastructureRepository.find({where: {venueId: {inq: venues}, isActive: true, enabled: true, customConfig: false, infraTypeId: {inq: AP}, status: {nin: [STATUS_DEMO]}}}) : Promise.resolve([]),
                infrastructures.length > 0 ? this.infrastructureRepository.find({where: {infraItemId: {inq: infrastructures}, enabled: true, isActive: true, customConfig: false, infraTypeId: {inq: AP}, status: {nin: [STATUS_DEMO]}}}) : Promise.resolve([])
            ])

            this.infoWithPrefix(`createNetworkProcess: user:${identityId} infrastructure response: ${JSON.stringify(response[0])} venue response: ${JSON.stringify(response[1])}`)

            let infrasToProcess = [...response[2], ...response[3]];

            this.infoWithPrefix(logPrefix, `createNetworkProcess: user:${identityId} infrastructures process: ${JSON.stringify(infrasToProcess)}`)

            this.updateInfrastructureConfiguration(infrasToProcess, OPERATION_NETWORK, CATEGORY_AP, identityId, logPrefix);

        } catch (err) {
            this.errorWithPrefix(logPrefix,
                `createNetworkProcess: user:${identityId} Error while creating network information :`, err
            );
        }
    }


    async createV2NetworkProcess(
        infrastructures: any[],
        venues: any[],
        networkId: any,
        identityId: string,
        logPrefix: string = ''
    ) {

        try {

            this.infoWithPrefix(logPrefix,
                `createNetworkProcess: user:${identityId} infrastructures: ${JSON.stringify(infrastructures)} venues: ${JSON.stringify(venues)} networkId: ${networkId}`)

            const AP = await this.infraModelCache.getInfraTypes(CATEGORY_AP);

            const {vIds, infraIds} = this.networkUtil.getIdsFromMapping(venues, infrastructures, identityId) || {vIds: [], infraIds: []};

            let response = await Promise.all([
                this.networkUtil.createInfraV2Networks(infrastructures, networkId, identityId, logPrefix),
                this.networkUtil.createVenueV2Networks(venues, networkId, identityId, logPrefix),
                vIds.length > 0 ? this.infrastructureRepository.find({where: {venueId: {inq: vIds}, isActive: true, enabled: true, customConfig: false, infraTypeId: {inq: AP}, status: {nin: [STATUS_DEMO]}}}) : Promise.resolve([]),
                infraIds.length > 0 ? this.infrastructureRepository.find({where: {infraItemId: {inq: infraIds}, enabled: true, isActive: true, customConfig: false, infraTypeId: {inq: AP}, status: {nin: [STATUS_DEMO]}}}) : Promise.resolve([])
            ])

            this.infoWithPrefix(`createNetworkProcess: user:${identityId} infrastructure response: ${JSON.stringify(response[0])} venue response: ${JSON.stringify(response[1])}`)

            let infrasToProcess = [...response[2], ...response[3]];

            this.infoWithPrefix(logPrefix, `createNetworkProcess: user:${identityId} infrastructures process: ${JSON.stringify(infrasToProcess)}`)

            this.updateInfrastructureConfiguration(infrasToProcess, OPERATION_NETWORK, CATEGORY_AP, identityId, logPrefix);

        } catch (err) {
            this.errorWithPrefix(logPrefix,
                `createNetworkProcess: user:${identityId} Error while creating network information :`, err
            );
        }
    }

    /**
     * DB-only portion of v2 network attachment.
     *
     * Awaited inside a transaction so the InfraNetwork/AttachedNetwork inserts share
     * visibility with the parent Network row. Errors propagate so the outer transaction
     * can roll back. The post-commit AP config push lives in {@link pushV2NetworkConfigs}.
     */
    async createV2NetworkAssociations(
        infrastructures: any[],
        venues: any[],
        networkId: any,
        identityId: string,
        logPrefix: string = '',
        options?: any
    ) {
        this.infoWithPrefix(logPrefix,
            `createV2NetworkAssociations: user:${identityId} infrastructures: ${JSON.stringify(infrastructures)} venues: ${JSON.stringify(venues)} networkId: ${networkId}`);

        await Promise.all([
            this.networkUtil.createInfraV2Networks(infrastructures, networkId, identityId, logPrefix, options),
            this.networkUtil.createVenueV2Networks(venues, networkId, identityId, logPrefix, options),
        ]);
    }

    /**
     * DB-only band update for v2 network attachments. Awaited inside a transaction.
     * The post-commit AP config push lives in {@link pushV2NetworkConfigs}.
     */
    async updateV2NetworkAssociations(
        infrastructures: any[],
        venues: any[],
        networkId: number,
        identityId: string,
        logPrefix: string = '',
        options?: any
    ) {
        this.infoWithPrefix(logPrefix,
            `updateV2NetworkAssociations: user:${identityId} infrastructures: ${JSON.stringify(infrastructures)} venues: ${JSON.stringify(venues)} networkId: ${networkId}`);

        await Promise.all([
            this.networkUtil.updateVenueV2NetworkBands(venues, networkId, identityId, logPrefix, options),
            this.networkUtil.updateInfraV2NetworkBands(infrastructures, networkId, identityId, logPrefix, options),
        ]);
    }

    /**
     * DB-only association removal for v2 network. Awaited inside a transaction.
     * The post-commit AP config push lives in {@link pushV2NetworkConfigs}.
     */
    async deleteV2NetworkAssociations(
        infrastructures: any[],
        venues: any[],
        networkId: number,
        identityId: string,
        logPrefix: string = '',
        options?: any
    ) {
        this.infoWithPrefix(logPrefix,
            `deleteV2NetworkAssociations: user:${identityId} infrastructures: ${JSON.stringify(infrastructures)} venues: ${JSON.stringify(venues)} networkId: ${networkId}`);

        await Promise.all([
            this.networkUtil.deleteInfraNetworks(infrastructures, networkId, identityId, logPrefix, options),
            this.networkUtil.deleteVenueNetworks(venues, networkId, identityId, logPrefix, options),
        ]);
    }

    /**
     * Post-commit AP config push for v2 network attachments. Runs after the parent
     * transaction commits because it issues Kafka messages and writes per-infra config
     * that must not be undone by a rollback.
     */
    async pushV2NetworkConfigs(
        infrastructures: any[],
        venues: any[],
        identityId: string,
        logPrefix: string = ''
    ) {
        try {
            const AP = await this.infraModelCache.getInfraTypes(CATEGORY_AP);
            const {vIds, infraIds} = this.networkUtil.getIdsFromMapping(venues, infrastructures, identityId) || {vIds: [], infraIds: []};

            const [venueInfras, infraInfras] = await Promise.all([
                vIds.length > 0 ? this.infrastructureRepository.find({where: {venueId: {inq: vIds}, isActive: true, enabled: true, customConfig: false, infraTypeId: {inq: AP}, status: {nin: [STATUS_DEMO]}}}) : Promise.resolve([]),
                infraIds.length > 0 ? this.infrastructureRepository.find({where: {infraItemId: {inq: infraIds}, enabled: true, isActive: true, customConfig: false, infraTypeId: {inq: AP}, status: {nin: [STATUS_DEMO]}}}) : Promise.resolve([]),
            ]);

            const infrasToProcess = [...venueInfras, ...infraInfras];

            this.infoWithPrefix(logPrefix, `pushV2NetworkConfigs: user:${identityId} infrastructures process: ${JSON.stringify(infrasToProcess)}`);

            this.updateInfrastructureConfiguration(infrasToProcess, OPERATION_NETWORK, CATEGORY_AP, identityId, logPrefix);
        } catch (err) {
            this.errorWithPrefix(logPrefix,
                `pushV2NetworkConfigs: user:${identityId} Error while pushing network configs :`, err
            );
        }
    }

    async updateV2NetworkProcess(
        infrastructures: any,
        venues: any,
        networkId: number,
        identityId: string,
        logPrefix: string = ''
    ) {

        try {

            this.infoWithPrefix(logPrefix, `updateV2NetworkProcess: user:${identityId} networkId: ${networkId} infrastructures: ${JSON.stringify(infrastructures)} venues: ${JSON.stringify(venues)}`)

            const AP = await this.infraModelCache.getInfraTypes(CATEGORY_AP);

            const {vIds, infraIds} = this.networkUtil.getIdsFromMapping(venues, infrastructures, identityId) || {vIds: [], infraIds: []};

            let response = await Promise.all([
                this.networkUtil.updateVenueV2NetworkBands(venues, networkId, identityId, this.toString()),
                this.networkUtil.updateInfraV2NetworkBands(infrastructures, networkId, identityId, this.toString()),
                vIds.length > 0 ? this.infrastructureRepository.find({where: {venueId: {inq: vIds}, enabled: true, customConfig: false, isActive: true, infraTypeId: {inq: AP}, status: {nin: [STATUS_DEMO]}}}) : Promise.resolve([]),
                infraIds.length > 0 ? this.infrastructureRepository.find({where: {infraItemId: {inq: infraIds}, enabled: true, customConfig: false, isActive: true, infraTypeId: {inq: AP}, status: {nin: [STATUS_DEMO]}}}) : Promise.resolve([]),
            ])

            let infrasToProcess = [...response[2], ...response[3]];

            this.infoWithPrefix(logPrefix, `updateV2NetworkProcess: user:${identityId} infrastructures process: ${JSON.stringify(infrasToProcess)}`)

            this.updateInfrastructureConfiguration(infrasToProcess, OPERATION_NETWORK, CATEGORY_AP, identityId, logPrefix);

        } catch (err) {
            this.errorWithPrefix(logPrefix,
                `updateV2NetworkProcess: user:${identityId} Error while updating network information :  ${Util.stringifyError(err)}`
            );
        }
    }

    /**
     * Built-in AP_UPLINK / FABRIC networks have no payload-level venue/infra attachments — they apply
     * site-wide. When their mgmtVlan changes, push fresh config to every vstack AP (AP_UPLINK) or
     * switch (FABRIC) under the network's site. No-op for any other network. (SW-6633)
     */
    async pushBuiltInMgmtVlanIfChanged(existingNet: any, mergedConfig: any, identityId: string, logPrefix: string = '') {
        try {
            const {builtIn, siteId, networkServiceType, networkId} = existingNet ?? {};
            const category = networkServiceType === 'FABRIC' ? CATEGORY_SWITCH
                : networkServiceType === 'AP_UPLINK' ? CATEGORY_AP
                : null;
            if (!builtIn || !siteId || !category) return;

            const oldMgmt = existingNet?.configuration?.general?.mgmtVlan ?? null;
            const newMgmt = mergedConfig?.general?.mgmtVlan ?? null;
            if (oldMgmt === newMgmt) return;

            // Both device-side mgmtVlan code paths (AP createInterfaces, switch buildInterfaces) gate on venueData.vstack
            const venues = await this.venueRepository.find({
                where: {siteId, vstack: true, isActive: true}
            });
            if (!venues.length) return;

            const typeIds = await this.infraModelCache.getInfraTypes(category);
            const infras = await this.infrastructureRepository.find({
                where: {
                    venueId: {inq: venues.map(v => v.venueId).filter(Boolean) as number[]},
                    infraTypeId: {inq: typeIds},
                    enabled: true,
                    customConfig: false,
                    isActive: true,
                    status: {nin: [STATUS_DEMO]},
                },
            });
            if (!infras.length) return;

            this.infoWithPrefix(logPrefix,
                `pushBuiltInMgmtVlanIfChanged: user:${identityId} networkId:${networkId} ${networkServiceType} mgmtVlan ${oldMgmt} -> ${newMgmt}; pushing ${infras.length} ${category} config(s)`);
            this.updateInfrastructureConfiguration(infras, OPERATION_NETWORK, category, identityId, logPrefix);
        } catch (err) {
            this.errorWithPrefix(logPrefix,
                `pushBuiltInMgmtVlanIfChanged: user:${identityId} Error: ${Util.stringifyError(err)}`);
        }
    }

    async updateNetworkProcess(
        infrastructures: any,
        venues: any,
        identityId: string,
        logPrefix: string = ''
    ) {

        try {

            this.infoWithPrefix(logPrefix, `updateNetworkProcess: user:${identityId} infrastructures: ${JSON.stringify(infrastructures)} venues: ${JSON.stringify(venues)}`)

            const AP = await this.infraModelCache.getInfraTypes(CATEGORY_AP);

            let response = await Promise.all([
                venues.length > 0 ? this.infrastructureRepository.find({where: {venueId: {inq: venues}, enabled: true, customConfig: false, isActive: true, infraTypeId: {inq: AP}, status: {nin: [STATUS_DEMO]}}}) : Promise.resolve([]),
                infrastructures.length > 0 ? this.infrastructureRepository.find({where: {infraItemId: {inq: infrastructures}, enabled: true, customConfig: false, isActive: true, infraTypeId: {inq: AP}, status: {nin: [STATUS_DEMO]}}}) : Promise.resolve([])
            ])

            let infrasToProcess = [...response[0], ...response[1]];

            this.infoWithPrefix(logPrefix, `updateNetworkProcess: user:${identityId} infrastructures process: ${JSON.stringify(infrasToProcess)}`)

            this.updateInfrastructureConfiguration(infrasToProcess, OPERATION_NETWORK, CATEGORY_AP, identityId, logPrefix);

        } catch (err) {
            this.errorWithPrefix(logPrefix,
                `updateNetworkProcess: user:${identityId} Error while updating network information :  ${Util.stringifyError(err)}`
            );
        }
    }

    async deleteNetworkProcess(
        infrastructures: any,
        venues: any,
        networkId: number,
        identityId: string,
        logPrefix: string = ''
    ) {

        try {

            this.infoWithPrefix(logPrefix, `deleteNetworkProcess: user:${identityId} infrastructures: ${JSON.stringify(infrastructures)} venues: ${JSON.stringify(venues)} networkId: ${networkId}`)

            const AP = await this.infraModelCache.getInfraTypes(CATEGORY_AP);

            let response = await Promise.all([
                this.networkUtil.deleteInfraNetworks(infrastructures, networkId, identityId, logPrefix),
                this.networkUtil.deleteVenueNetworks(venues, networkId, identityId, logPrefix),
                venues.length > 0 ? this.infrastructureRepository.find({where: {venueId: {inq: venues}, enabled: true, customConfig: false, isActive: true, infraTypeId: {inq: AP}, status: {nin: [STATUS_DEMO]}}}) : Promise.resolve([]),
                infrastructures.length > 0 ? this.infrastructureRepository.find({where: {infraItemId: {inq: infrastructures}, enabled: true, customConfig: false, isActive: true, infraTypeId: {inq: AP}, status: {nin: [STATUS_DEMO]}}}) : Promise.resolve([])
            ])

            this.infoWithPrefix(logPrefix, `deleteNetworkProcess: user:${identityId} infrastructure response: ${JSON.stringify(response[0])} venue response: ${JSON.stringify(response[1])}`)

            let infrasToProcess = [...response[2], ...response[3]];

            this.infoWithPrefix(logPrefix, `deleteNetworkProcess: user:${identityId} infrastructures process: ${JSON.stringify(infrasToProcess)}`)

            this.updateInfrastructureConfiguration(infrasToProcess, OPERATION_NETWORK, CATEGORY_AP, identityId, logPrefix);

        } catch (err) {
            this.errorWithPrefix(logPrefix,
                `deleteNetworkProcess: user:${identityId} Error while deleting network information :`, err
            );
        }
    }

    async processWiredInfrastructureConfig(wiredInfrastructure: any[], identityId: string, logPrefix: string = '') {
        try {

            if (
                !wiredInfrastructure ||
                (wiredInfrastructure && Array.isArray(wiredInfrastructure) && !wiredInfrastructure.length)
            ) {
                return null;
            }

            this.infoWithPrefix(logPrefix, `processWiredInfrastructureConfig: user:${identityId} wiredInfrastructure: ${JSON.stringify(wiredInfrastructure)}`);

            // Trigger switch configuration update
            const SWITCH = await this.infraModelCache.getInfraTypes(CATEGORY_SWITCH);
            const infraItemIds = wiredInfrastructure.map((item: any) => item.infraItemId);

            const switchInfras = await this.infrastructureRepository.find({
                where: {
                    infraItemId: {inq: infraItemIds},
                    enabled: true,
                    customConfig: false,
                    isActive: true,
                    infraTypeId: {inq: SWITCH},
                    status: {nin: [STATUS_DEMO]}
                }
            });

            this.infoWithPrefix(logPrefix, `processWiredInfrastructureConfig: user:${identityId} Updating ${switchInfras.length} switch configurations`);
            this.updateInfrastructureConfiguration(switchInfras, OPERATION_NETWORK, CATEGORY_SWITCH, identityId, logPrefix);

        } catch (err) {
            this.errorWithPrefix(logPrefix, `processWiredInfrastructureConfig: user:${identityId} Error while processing wired infrastructure configuration:`, err);
            Util.throwInternalError(err);
        }
    }

    async createWiredNetworkAssignments(
        wiredInfrastructure: any[],
        networkId: number,
        identityId: string,
        logPrefix: string = '',
        options?: any
    ) {
        try {

            if (
                !wiredInfrastructure ||
                (wiredInfrastructure && Array.isArray(wiredInfrastructure) && !wiredInfrastructure.length)
            ) {
                return null;
            }

            this.infoWithPrefix(logPrefix, `createWiredNetworkAssignments: user:${identityId} wiredInfrastructure: ${JSON.stringify(wiredInfrastructure)} networkId: ${networkId}`);

            // Build bulk insert data
            const values: string[] = [];
            const params: any[] = [];

            let idx = 1;

            for (const item of wiredInfrastructure) {
                for (const portId of item.portIds) {
                    values.push(`($${idx++}, $${idx++}, $${idx++})`);
                    params.push(item.infraItemId, portId, networkId);
                }
            }

            const sql = `
        INSERT INTO public."WiredPortNetworkMapping" (infra_item_id, port_id, network_id)
        VALUES ${values.join(', ')}
      `;

            let response = await this.wiredPortNetworkMappingRepository.execute(sql, params, options);

            this.infoWithPrefix(logPrefix, `createWiredNetworkAssignments: user:${identityId} Created ${response} wired port mappings`);

        } catch (err) {
            this.errorWithPrefix(logPrefix, `createWiredNetworkAssignments: user:${identityId} Error while creating wired network assignments:`, err);
            Util.throwInternalError(err);
        }
    }

    async deleteWiredNetworkAssignments(
        wiredInfrastructure: any[],
        networkId: number,
        identityId: string,
        logPrefix: string = '',
        options?: any
    ) {
        try {
            if (
                !wiredInfrastructure ||
                (wiredInfrastructure && Array.isArray(wiredInfrastructure) && !wiredInfrastructure.length)
            ) {
                return null;
            }

            this.infoWithPrefix(logPrefix, `deleteWiredNetworkAssignments: user:${identityId} wiredInfrastructure: ${JSON.stringify(wiredInfrastructure)} networkId: ${networkId}`);

            // Build bulk delete data
            const tuples: string[] = [];
            const params: any[] = [];
            let idx = 1;

            for (const item of wiredInfrastructure) {
                if (!item?.infraItemId || !item?.portIds?.length) continue;

                for (const portId of item.portIds) {
                    // placeholder triplet for (infra_item_id, port_id, network_id)
                    tuples.push(`($${idx++}, $${idx++}, $${idx++})`);
                    params.push(item.infraItemId, portId, networkId);
                }
            }

            if (!tuples.length) return;

            const sql = `
        DELETE FROM public."WiredPortNetworkMapping"
        WHERE (infra_item_id, port_id, network_id) IN (
          ${tuples.join(',\n    ')}
        );
      `;

            let response = await this.wiredPortNetworkMappingRepository.execute(sql, params, options);

            this.infoWithPrefix(logPrefix, `deleteWiredNetworkAssignments: user:${identityId} Deleted ${response} wired port mappings`);

        } catch (err) {
            this.errorWithPrefix(logPrefix, `deleteWiredNetworkAssignments: user:${identityId} Error while deleting wired network assignments:`, err);
            Util.throwInternalError(err);
        }
    }

    async updateWiredNetworkAssignments(
        wiredInfrastructure: any[],
        networkId: number,
        identityId: string,
        logPrefix: string = '',
        options?: any
    ) {
        try {
            if (
                !wiredInfrastructure ||
                (wiredInfrastructure && Array.isArray(wiredInfrastructure) && !wiredInfrastructure.length)
            ) {
                return null;
            }

            this.infoWithPrefix(logPrefix, `updateWiredNetworkAssignments: user:${identityId} wiredInfrastructure: ${JSON.stringify(wiredInfrastructure)} networkId: ${networkId}`);

            // Insert new port mappings for existing infrastructures
            const values: string[] = [];
            const params: any[] = [];
            let idx = 1;

            for (const item of wiredInfrastructure) {
                if (!item?.infraItemId || !item?.portIds?.length) continue;

                for (const portId of item.portIds) {
                    values.push(`($${idx++}, $${idx++}, $${idx++})`);
                    params.push(item.infraItemId, portId, networkId);
                }
            }

            if (values.length > 0) {
                const sql = `
                    INSERT INTO public."WiredPortNetworkMapping" (infra_item_id, port_id, network_id)
                    VALUES ${values.join(', ')}
                    ON CONFLICT (infra_item_id, port_id, network_id) DO NOTHING
                `;

                const response = await this.wiredPortNetworkMappingRepository.execute(sql, params, options);
                this.infoWithPrefix(logPrefix, `updateWiredNetworkAssignments: user:${identityId} Inserted ${response} new port mappings`);
            }

        } catch (err) {
            this.errorWithPrefix(logPrefix, `updateWiredNetworkAssignments: user:${identityId} Error while updating wired network assignments:`, err);
            Util.throwInternalError(err);
        }
    }

    async processWiredVenueConfig(wiredVenue: any[], identityId: string, logPrefix: string = '') {
        try {

            if (
                !wiredVenue ||
                (Array.isArray(wiredVenue) && wiredVenue.length === 0)
            ) {
                return null;
            }

            this.infoWithPrefix(logPrefix, `processWiredVenueConfig: user:${identityId} wiredVenue: ${JSON.stringify(wiredVenue)}`);

            // Trigger infrastructure configuration update for venues
            const venueIds = wiredVenue.map((item: any) => item.venueId);

            // Fetch all infra types for AP and SWITCH categories
            const [apTypes, switchTypes] = await Promise.all([
                this.infraModelCache.getInfraTypes(CATEGORY_AP),
                this.infraModelCache.getInfraTypes(CATEGORY_SWITCH)
            ]);
            // Build a map of infraTypeId to category
            const typeCategoryMap: Record<number, string> = {};
            apTypes.forEach((type: number) => {
                typeCategoryMap[type] = CATEGORY_AP;
            });
            switchTypes.forEach((type: number) => {
                typeCategoryMap[type] = CATEGORY_SWITCH;
            });

            // Collect all infraTypeIds from wiredVenue
            const infraTypeIds: number[] = [];
            for (const venue of wiredVenue) {
                if (venue?.infraTypes && Array.isArray(venue.infraTypes)) {
                    for (const infraType of venue.infraTypes) {
                        if (infraType?.infraTypeId && !infraTypeIds.includes(infraType.infraTypeId)) {
                            infraTypeIds.push(infraType.infraTypeId);
                        }
                    }
                }
            }

            // Group infraTypeIds by category for the infra types in wired venues
            const categoryMap: {[cat: string]: number[]} = {};
            for (const id of infraTypeIds) {
                const cat = typeCategoryMap[id];
                if (cat) {
                    if (!categoryMap[cat]) categoryMap[cat] = [];
                    categoryMap[cat].push(id);
                }
            }

            // For each category, find infras and update configuration
            for (const [cat, ids] of Object.entries(categoryMap)) {
                const infras = await this.infrastructureRepository.find({
                    where: {
                        venueId: {inq: venueIds},
                        enabled: true,
                        customConfig: false,
                        isActive: true,
                        infraTypeId: {inq: ids},
                        status: {nin: [STATUS_DEMO]}
                    }
                });
                this.infoWithPrefix(logPrefix, `processWiredVenueConfig: user:${identityId} Found ${infras.length} infrastructures for category ${cat} with infraTypeIds ${JSON.stringify(ids)}`);
                if (infras.length) {
                    this.infoWithPrefix(logPrefix, `processWiredVenueConfig: user:${identityId} Updating ${infras.length} ${cat} configurations`);
                    this.updateInfrastructureConfiguration(
                        infras,
                        OPERATION_NETWORK,
                        cat,
                        identityId,
                        logPrefix
                    );
                }
            }

        } catch (err) {
            this.errorWithPrefix(logPrefix, `processWiredVenueConfig: user:${identityId} Error while processing wired venue configuration:`, err);
            Util.throwInternalError(err);
        }
    }

    /**
     * Unified config push for all wired paths with built-in deduplication.
     * Handles switches from wired infra assignments and APs/switches from wired venue assignments,
     * while deduplicating against infras already handled by the wireless path.
     */
    async pushWiredInfraConfigs(params: {
        wiredInfras: any[],
        wiredVenues: any[],
        wirelessInfraIds?: number[],
        wirelessVenueIds?: number[],
        identityId: string,
        logPrefix?: string
    }) {
        try {
            const {
                wiredInfras = [],
                wiredVenues = [],
                wirelessInfraIds = [],
                wirelessVenueIds = [],
                identityId,
                logPrefix = ''
            } = params;

            this.infoWithPrefix(logPrefix, `pushWiredInfraConfigs: user:${identityId} wiredInfras: ${wiredInfras.length} wiredVenues: ${wiredVenues.length} wirelessInfraIds: ${wirelessInfraIds.length} wirelessVenueIds: ${wirelessVenueIds.length}`);

            const [AP, SWITCH] = await Promise.all([
                this.infraModelCache.getInfraTypes(CATEGORY_AP),
                this.infraModelCache.getInfraTypes(CATEGORY_SWITCH)
            ]);
            const apTypeSet = new Set(AP.map(Number));

            const baseWhere = {
                enabled: true,
                customConfig: false,
                isActive: true,
                status: {nin: [STATUS_DEMO]}
            };

            // Sets for deduplication against wireless path (no extra queries needed)
            const wirelessVenueIdSet = new Set<number>(wirelessVenueIds);
            const wirelessInfraIdSet = new Set<number>(wirelessInfraIds);

            // Step 1: Process wired infrastructure (switches by infraItemId)
            const processedInfraIds = new Set<number>();
            const wiredInfraItemIds = wiredInfras.map((i: any) => i.infraItemId).filter(Boolean);

            if (wiredInfraItemIds.length > 0) {
                const switches = await this.infrastructureRepository.find({
                    where: {...baseWhere, infraItemId: {inq: wiredInfraItemIds}, infraTypeId: {inq: SWITCH}}
                });

                for (const sw of switches) processedInfraIds.add(sw.infraItemId!);

                if (switches.length > 0) {
                    this.infoWithPrefix(logPrefix, `pushWiredInfraConfigs: user:${identityId} Updating ${switches.length} switch configs from wired infra path`);
                    this.updateInfrastructureConfiguration(switches, OPERATION_NETWORK, CATEGORY_SWITCH, identityId, logPrefix);
                }
            }

            // Step 2: Process wired venues (APs + switches), deduplicating against wireless and wired infra paths
            if (wiredVenues.length > 0) {
                const venueIds = wiredVenues.map((v: any) => v.venueId).filter(Boolean);

                // Collect infraTypeIds from venue data
                // Handles both nested format {venueId, infraTypes: [{infraTypeId}]}
                // and flat format {venueId, infraTypeId} (used by delete paths)
                const infraTypeIds: number[] = [];
                for (const venue of wiredVenues) {
                    if (venue?.infraTypes && Array.isArray(venue.infraTypes)) {
                        for (const it of venue.infraTypes) {
                            if (it?.infraTypeId && !infraTypeIds.includes(it.infraTypeId)) {
                                infraTypeIds.push(it.infraTypeId);
                            }
                        }
                    } else if (venue?.infraTypeId && !infraTypeIds.includes(venue.infraTypeId)) {
                        infraTypeIds.push(venue.infraTypeId);
                    }
                }

                if (venueIds.length > 0 && infraTypeIds.length > 0) {
                    const allInfras = await this.infrastructureRepository.find({
                        where: {...baseWhere, venueId: {inq: venueIds}, infraTypeId: {inq: infraTypeIds}}
                    });

                    // Deduplicate: skip infras handled by other paths
                    const newInfras = allInfras.filter((i: any) => {
                        // Already processed by wired infra path (step 1)
                        if (processedInfraIds.has(i.infraItemId)) return false;
                        // AP in a venue already handled by wireless venue path
                        if (apTypeSet.has(i.infraTypeId) && wirelessVenueIdSet.has(i.venueId)) return false;
                        // AP individually handled by wireless infra path
                        if (apTypeSet.has(i.infraTypeId) && wirelessInfraIdSet.has(i.infraItemId)) return false;
                        return true;
                    });

                    // Group by category and push config
                    const apInfras = newInfras.filter((i: any) => apTypeSet.has(i.infraTypeId));
                    const switchInfras = newInfras.filter((i: any) => !apTypeSet.has(i.infraTypeId));

                    if (apInfras.length > 0) {
                        this.infoWithPrefix(logPrefix, `pushWiredInfraConfigs: user:${identityId} Updating ${apInfras.length} AP configs from wired venue path`);
                        this.updateInfrastructureConfiguration(apInfras, OPERATION_NETWORK, CATEGORY_AP, identityId, logPrefix);
                    }
                    if (switchInfras.length > 0) {
                        this.infoWithPrefix(logPrefix, `pushWiredInfraConfigs: user:${identityId} Updating ${switchInfras.length} switch configs from wired venue path`);
                        this.updateInfrastructureConfiguration(switchInfras, OPERATION_NETWORK, CATEGORY_SWITCH, identityId, logPrefix);
                    }
                }
            }

            this.infoWithPrefix(logPrefix, `pushWiredInfraConfigs: user:${identityId} Config push complete`);
        } catch (err) {
            this.errorWithPrefix(params.logPrefix || '', `pushWiredInfraConfigs: user:${params.identityId} Error:`, err);
        }
    }

    async createWiredVenueNetworkAssignments(
        wiredVenues: any[],
        networkId: number,
        identityId: string,
        logPrefix: string = '',
        options?: any
    ) {
        try {
            if (
                !wiredVenues ||
                (Array.isArray(wiredVenues) && wiredVenues.length === 0)
            ) {
                return null;
            }

            this.infoWithPrefix(logPrefix, `createWiredVenueNetworkAssignments: user:${identityId} wiredVenues: ${JSON.stringify(wiredVenues)} networkId: ${networkId}`);

            // Build bulk insert data for VenueNetworkPortMapping
            const values: string[] = [];
            const params: any[] = [];
            let idx = 1;

            for (const venue of wiredVenues) {
                if (!venue?.venueId || !venue?.infraTypes?.length) continue;
                for (const infraType of venue.infraTypes) {
                    // Each infraType contains infraTypeId and portIds (array)
                    if (Array.isArray(infraType.portIds) && infraType.portIds.length > 0) {
                        for (const portId of infraType.portIds) {
                            values.push(`($${idx++}, $${idx++}, $${idx++}, $${idx++})`);
                            params.push(venue.venueId, infraType.infraTypeId, portId, networkId);
                        }
                    }
                }
            }

            if (values.length === 0) {
                this.infoWithPrefix(logPrefix, `createWiredVenueNetworkAssignments: user:${identityId} No valid mappings to insert`);
                return null;
            }

            const sql = `
                INSERT INTO public."VenueNetworkPortMapping" (venue_id, infra_type_id, port_id, network_id)
                VALUES ${values.join(', ')}
            `;

            let response = await this.venueNetworkPortMappingRepository.execute(sql, params, options);

            this.infoWithPrefix(logPrefix, `createWiredVenueNetworkAssignments: user:${identityId} Created ${response} wired venue port mappings`);

        } catch (err) {
            this.errorWithPrefix(logPrefix, `createWiredVenueNetworkAssignments: user:${identityId} Error while creating wired venue network assignments:`, err);
            Util.throwInternalError(err);
        }
    }

    async deleteWiredVenueNetworkAssignments(
        wiredVenues: any[],
        networkId: number,
        identityId: string,
        logPrefix: string = '',
        options?: any
    ) {
        try {
            if (
                !wiredVenues ||
                (Array.isArray(wiredVenues) && wiredVenues.length === 0)
            ) {
                return null;
            }

            this.infoWithPrefix(logPrefix, `deleteWiredVenueNetworkAssignments: user:${identityId} wiredVenues: ${JSON.stringify(wiredVenues)} networkId: ${networkId}`);

            // Build bulk delete data
            const tuples: string[] = [];
            const params: any[] = [];
            let idx = 1;

            for (const venue of wiredVenues) {
                if (!venue?.venueId || venue?.infraTypeId === undefined) {
                    this.infoWithPrefix(logPrefix, `deleteWiredVenueNetworkAssignments: Skipping venue without venueId or infraTypeId: ${JSON.stringify(venue)}`);
                    continue;
                }

                if (Array.isArray(venue.portIds) && venue.portIds.length > 0) {
                    for (const portId of venue.portIds) {
                        tuples.push(`($${idx++}, $${idx++}, $${idx++}, $${idx++})`);
                        params.push(venue.venueId, venue.infraTypeId, portId, networkId);
                    }
                } else {
                    this.infoWithPrefix(logPrefix, `deleteWiredVenueNetworkAssignments: venue has no portIds: ${JSON.stringify(venue)}`);
                }
            }

            this.infoWithPrefix(logPrefix, `deleteWiredVenueNetworkAssignments: Total tuples to delete: ${tuples.length}`);
            if (!tuples.length) return;

            const sql = `
                DELETE FROM public."VenueNetworkPortMapping"
                WHERE (venue_id, infra_type_id, port_id, network_id) IN (
                    ${tuples.join(',\n    ')}
                );
            `;

            let response = await this.venueNetworkPortMappingRepository.execute(sql, params, options);

            this.infoWithPrefix(logPrefix, `deleteWiredVenueNetworkAssignments: user:${identityId} Deleted wired venue port mappings, response: ${JSON.stringify(response)}`);

        } catch (err) {
            this.errorWithPrefix(logPrefix, `deleteWiredVenueNetworkAssignments: user:${identityId} Error while deleting wired venue network assignments:`, err);
            Util.throwInternalError(err);
        }
    }

    async updateWiredVenueNetworkAssignments(
        wiredVenues: any[],
        networkId: number,
        identityId: string,
        logPrefix: string = '',
        options?: any
    ) {
        try {
            if (
                !wiredVenues ||
                (Array.isArray(wiredVenues) && wiredVenues.length === 0)
            ) {
                return null;
            }

            this.infoWithPrefix(logPrefix, `updateWiredVenueNetworkAssignments: user:${identityId} wiredVenues: ${JSON.stringify(wiredVenues)} networkId: ${networkId}`);

            // Build bulk insert data for VenueNetworkPortMapping
            const values: string[] = [];
            const params: any[] = [];
            let idx = 1;

            for (const venue of wiredVenues) {
                if (!venue?.venueId || !venue?.infraTypes?.length) continue;
                for (const infraType of venue.infraTypes) {
                    // Each infraType contains infraTypeId and portIds (array)
                    if (Array.isArray(infraType.portIds) && infraType.portIds.length > 0) {
                        for (const portId of infraType.portIds) {
                            values.push(`($${idx++}, $${idx++}, $${idx++}, $${idx++})`);
                            params.push(venue.venueId, infraType.infraTypeId, portId, networkId);
                        }
                    }
                }
            }

            if (values.length > 0) {
                const sql = `
                    INSERT INTO public."VenueNetworkPortMapping" (venue_id, infra_type_id, port_id, network_id)
                    VALUES ${values.join(', ')}
                    ON CONFLICT (venue_id, infra_type_id, port_id, network_id) DO NOTHING
                `;

                const response = await this.venueNetworkPortMappingRepository.execute(sql, params, options);
                this.infoWithPrefix(logPrefix, `updateWiredVenueNetworkAssignments: user:${identityId} Inserted ${response} new venue port mappings`);
            }

        } catch (err) {
            this.errorWithPrefix(logPrefix, `updateWiredVenueNetworkAssignments: user:${identityId} Error while updating wired venue network assignments:`, err);
            Util.throwInternalError(err);
        }
    }

    async buildState(
        association: any,
        venueId: any,
        isNetwork: boolean,
        identityId: string,
        logPrefix: string = ''
    ) {

        try {

            this.infoWithPrefix(logPrefix, `buildState: user:${identityId} venueId:${venueId} isNetwork: ${isNetwork} association: ${JSON.stringify(association)}`)

            if (association.venue[venueId].inheritance) {
                return;
            }


            let allChild = true;
            let allInfra = true;
            let anyInfra = false;
            let anyChild = false;

            for (let infraIndex = 0; infraIndex < association.venue[venueId].infrastructure.length; infraIndex++) {

                let infraId = association.venue[venueId].infrastructure[infraIndex];

                if (association.venue[venueId].applied && isNetwork) {
                    if (association.infrastructure[infraId]) {
                        association.infrastructure[infraId].applied = true;
						if(association.infrastructure[infraId].appliedBands.length == 0){
							association.infrastructure[infraId].appliedBands = association.venue[venueId].appliedBands;
						}
                    }
                }

                if (association.infrastructure[infraId]?.applied) anyInfra = true;

                if (!association.infrastructure[infraId]?.applied) {
                    allInfra = false;
                }

            }

            for (let childIndex = 0; childIndex < association.venue[venueId].allChildren.length; childIndex++) {

                let childId = association.venue[venueId].allChildren[childIndex];

                await this.buildState(association, childId, isNetwork, identityId, logPrefix);

                if (association.venue[childId].inheritance) anyChild = true;

                if (!association.venue[childId].applied) {
                    allChild = false;
                }

            }

            if (association.venue[venueId].allChildren.length == 0 && association.venue[venueId].applied) {
                anyChild = true;
                allChild = true;
            }

            if (association.venue[venueId].infrastructure.length == 0 && association.venue[venueId].applied) {
                anyInfra = true;
                allInfra = true;
            }

            if (allChild && allInfra && association.venue[venueId].applied) {
                association.venue[venueId].inheritance = 2;
            }

            if ((anyChild || anyInfra) && (!association.venue[venueId].inheritance)) {
                association.venue[venueId].inheritance = 1;
            }

            this.infoWithPrefix(logPrefix, `buildState: user:${identityId} venueId:${venueId} final association : ${JSON.stringify(association)}`)

            return association;
        } catch (err) {
            this.errorWithPrefix(logPrefix,
                `buildState: user:${identityId} venueId:${venueId} Error while fetching association information :`, err
            );
        }
    }

    async buildAssociation(
        association: any,
        infraObjs: any,
        venueObjs: any,
        isNetwork: boolean,
        identityId: string,
        logPrefix: string = ''
    ) {

        try {

            this.infoWithPrefix(logPrefix, `buildAssociation: user:${identityId} infraObjs: ${JSON.stringify(infraObjs)} venueObjs: ${JSON.stringify(venueObjs)}`)

            if (infraObjs.length) {
                await PromisePool.withConcurrency(Math.min(infraObjs.length, 10))
                    .for(infraObjs)
                    .process(async (infranet: any) => {
                        try {

                            if (association.infrastructure[infranet.infraItemId]) {
                                association.infrastructure[infranet.infraItemId].applied = true;
                                association.infrastructure[infranet.infraItemId].appliedBands = infranet.bands;
                            }


                        } catch (e) {
                            this.errorWithPrefix(logPrefix,
                                `getAssociationData: [infraItemId:${infranet.infraItemId
                                }] Error while fetching network association:`, e
                            );
                            return "";
                        }
                    });
            }

            if (venueObjs.length) {
                await PromisePool.withConcurrency(Math.min(venueObjs.length, 10))
                    .for(venueObjs)
                    .process(async (venuenet: any) => {
                        try {

                            association.venue[venuenet.venueId].applied = true;
                            association.venue[venuenet.venueId].appliedBands = venuenet.bands;


                        } catch (e) {
                            this.errorWithPrefix(logPrefix,
                                `getAssociationData: [venueId:${venuenet.venueId
                                }] Error while fetching network association:`, e
                            );
                            return "";
                        }
                    });
            }

            for (let parentIndex in association.venue) {

                await this.buildState(association, parentIndex, isNetwork, identityId, logPrefix);

            }

            this.infoWithPrefix(logPrefix, `buildAssociation: user:${identityId} final association : ${JSON.stringify(association)}`)

            return association;

        } catch (err) {
            this.errorWithPrefix(logPrefix,
                `buildAssociation: user:${identityId} Error while fetching association information :`, err
            );
        }
    }

    async profileAssociation(
        association: any,
        infrastructures: any,
        venues: any,
        profileId: number,
        profileTypeId: number,
        identityId: string,
        logPrefix: string = ''
    ) {

        try {

            this.infoWithPrefix(logPrefix, `profileAssociation: user:${identityId} infrastructures: ${JSON.stringify(infrastructures)} venues: ${JSON.stringify(venues)}
      profileId: ${profileId} profileTypeId: ${profileTypeId} association: ${JSON.stringify(association)}`)

            var profileObj = {} as any;

            if (profileTypeId == 1) {

                profileObj = {
                    apProfileId: profileId
                }

            } else if (profileTypeId == 2) {

                profileObj = {
                    rfProfileId: profileId
                }

            } else if (profileTypeId == 3) {

                profileObj = {
                    switchProfileId: profileId
                }

            }

            const nets = await Promise.all([
                infrastructures?.length > 0 ? this.infrastructureRepository.find({where: {...profileObj, infraItemId: {inq: infrastructures}, isActive: true}}) : Promise.resolve([]),
                venues?.length > 0 ? this.venueRepository.find({where: {...profileObj, venueId: {inq: venues}, isActive: true}}) : Promise.resolve([])
            ])


            var response = await this.buildAssociation(association, nets[0], nets[1], false, identityId, logPrefix);


            this.infoWithPrefix(logPrefix, `profileAssociation: user:${identityId} final association for profileId ${profileId} is : ${JSON.stringify(response)}`);

            return response;

        } catch (err) {
            this.errorWithPrefix(logPrefix,
                `profileAssociation: user:${identityId} Error while fetching profile association information :`, err
            );
        }
    }

    async networkAssociation(
        association: any,
        infrastructures: any,
        venues: any,
        networkId: number,
        identityId: string,
        logPrefix: string = ''
    ) {

        try {

            this.infoWithPrefix(logPrefix, `networkAssociation: user:${identityId} infrastructures: ${JSON.stringify(infrastructures)} venues: ${JSON.stringify(venues)}
      networkId: ${networkId} association: ${JSON.stringify(association)}`)

            const nets = await Promise.all([
                infrastructures?.length > 0 ? this.infraNetworkRepository.find({where: {networkId: networkId, infraItemId: {inq: infrastructures}}}) : Promise.resolve([]),
                venues?.length > 0 ? this.attachedNetworkRepository.find({where: {networkId: networkId, venueId: {inq: venues}}}) : Promise.resolve([])
            ])

            var response = await this.buildAssociation(association, nets[0], nets[1], true, identityId, logPrefix);

            // Build wired association data
            const wiredData = await this.buildWiredAssociation(networkId, venues, infrastructures, identityId, logPrefix);
            response.wired = wiredData;

            this.infoWithPrefix(logPrefix, `profileAssociation: user:${identityId} final association for networkId ${networkId} is : ${JSON.stringify(response)}`)

            return response;

        } catch (err) {
            this.errorWithPrefix(logPrefix,
                `networkAssociation: user:${identityId} Error while fetching network association information :`, err
            );
        }
    }

    async buildWiredAssociation(
        networkId: number,
        venues: any,
        infrastructures: any,
        identityId: string,
        logPrefix: string = ''
    ) {
        try {
            this.infoWithPrefix(logPrefix, `buildWiredAssociation: user:${identityId} networkId: ${networkId} venues: ${JSON.stringify(venues)} infrastructures: ${JSON.stringify(infrastructures)}`);

            if (!infrastructures || infrastructures.length === 0) {
                this.infoWithPrefix(logPrefix, `buildWiredAssociation: user:${identityId} no infrastructures found, returning empty wired object`);
                return {};
            }

            // Query port-network mappings with JOINs to get all required data
            const query = `
        SELECT
          wpnm.infra_item_id,
          wpnm.port_id,
          wpnm.network_id,
          n.network_service_type,
          n.built_in,
          i.venue_id
        FROM public."WiredPortNetworkMapping" wpnm
        INNER JOIN public."Network" n ON wpnm.network_id = n.network_id
        INNER JOIN public."Infrastructure" i ON wpnm.infra_item_id = i.infra_item_id
        WHERE wpnm.infra_item_id = ANY($1::int[])
          AND n.is_active = true
        ORDER BY i.venue_id, wpnm.infra_item_id, wpnm.port_id
      `;

            const portMappings = await this.venueRepository.execute(query, [infrastructures]);

            this.infoWithPrefix(logPrefix, `buildWiredAssociation: user:${identityId} found ${portMappings.length} port mappings`);

            // Query venue-level port mappings from VenueNetworkPortMapping
            const venueQuery = `
                SELECT
                vnpm.venue_id,
                vnpm.infra_type_id,
                vnpm.port_id
                FROM public."VenueNetworkPortMapping" vnpm
                WHERE vnpm.venue_id = ANY($1::int[])
                AND vnpm.network_id = $2
                ORDER BY vnpm.venue_id, vnpm.infra_type_id, vnpm.port_id
            `;

            const venuePortMappings = await this.venueRepository.execute(venueQuery, [venues, networkId]);

            this.infoWithPrefix(logPrefix, `buildWiredAssociation: user:${identityId} found ${venuePortMappings.length} venue port mappings`);

            // Build nested structure: venue -> infra -> {applied, unsupportedPorts}
            // Also build venue-level infraType mapping: venue -> infraType -> ports
            const wiredMap = new Map<number, Map<number, {applied: Set<number>, unsupportedPorts: Set<number>}>>();
            const venueInfraTypeMap = new Map<number, Map<number, Set<number>>>();

            portMappings.forEach((row: any) => {
                const venueId = row.venue_id;
                const infraItemId = row.infra_item_id;
                const portId = row.port_id;
                const mappedNetworkId = row.network_id;
                const networkServiceType = row.network_service_type;
                const builtIn = row.built_in;

                // Get or create venue map
                if (!wiredMap.has(venueId)) {
                    wiredMap.set(venueId, new Map());
                }
                const infraMap = wiredMap.get(venueId)!;

                // Get or create infrastructure entry
                if (!infraMap.has(infraItemId)) {
                    infraMap.set(infraItemId, {
                        applied: new Set<number>(),
                        unsupportedPorts: new Set<number>()
                    });
                }
                const portData = infraMap.get(infraItemId)!;

                // Add port to appropriate set
                if (mappedNetworkId === networkId) {
                    // This port has the current network applied
                    portData.applied.add(portId);
                } else if (ACCESS_NETWORK_SERVICE_TYPES.includes(networkServiceType) && !builtIn) {
                    // This port has a different AP_UPLINK network (conflicting)
                    portData.unsupportedPorts.add(portId);
                }
            });

            // Process venue-level port mappings and group by infraTypeId
            venuePortMappings.forEach((row: any) => {
                const venueId = row.venue_id;
                const infraTypeId = row.infra_type_id;
                const portId = row.port_id;

                // Get or create venue infraType map
                if (!venueInfraTypeMap.has(venueId)) {
                    venueInfraTypeMap.set(venueId, new Map<number, Set<number>>());
                }
                const infraTypeMap = venueInfraTypeMap.get(venueId)!;

                // Add port to infraType mapping
                if (!infraTypeMap.has(infraTypeId)) {
                    infraTypeMap.set(infraTypeId, new Set<number>());
                }
                let ports = infraTypeMap.get(infraTypeId);

                if (!ports) {
                    ports = new Set();
                    infraTypeMap.set(infraTypeId, ports);
                }

                ports.add(portId);
            });

            // Convert maps to object structure, excluding empty arrays
            const wiredResult: any = {};

            // Collect all unique venue IDs from both wiredMap and venueInfraTypeMap
            const allVenueIds = new Set<number>();
            wiredMap.forEach((_, venueId) => allVenueIds.add(venueId));
            venueInfraTypeMap.forEach((_, venueId) => allVenueIds.add(venueId));

            allVenueIds.forEach((venueId) => {
                const venueData: any = {};
                const infraMap = wiredMap.get(venueId);

                // Process infrastructure-level mappings if they exist
                if (infraMap) {
                    infraMap.forEach((portData, infraItemId) => {
                        const appliedArray = Array.from(portData.applied);
                        const unsupportedArray = Array.from(portData.unsupportedPorts);

                        // Only include if at least one array has data
                        if (appliedArray.length > 0 || unsupportedArray.length > 0) {
                            venueData[infraItemId] = {
                                applied: appliedArray,
                                unsupportedPorts: unsupportedArray
                            };
                        }
                    });
                }

                // Convert venue-level infraType Map to object structure
                const infraTypeObj: any = {};
                const venueInfraTypes = venueInfraTypeMap.get(venueId);
                if (venueInfraTypes) {
                    venueInfraTypes.forEach((portIds, infraTypeId) => {
                        infraTypeObj[infraTypeId] = Array.from(portIds);
                    });
                }

                // Include venue if it has infrastructure data OR infraType data
                if (Object.keys(venueData).length > 0 || Object.keys(infraTypeObj).length > 0) {
                    wiredResult[venueId] = {
                        infrastructures: venueData,
                        infraType: infraTypeObj
                    };
                }
            });

            this.infoWithPrefix(logPrefix, `buildWiredAssociation: user:${identityId} final wired data: ${JSON.stringify(wiredResult)}`);

            return {venues: wiredResult};

        } catch (err) {
            this.errorWithPrefix(logPrefix,
                `buildWiredAssociation: user:${identityId} Error while building wired association :`, err
            );
            return {};
        }
    }

    async getAssociationData(
        orgId: number,
        profileId: number,
        profileTypeId: number,
        networkId: number,
        identityId: string,
        logPrefix: string = '',
        LANInfrasOnly: boolean = false
    ) {

        try {

            this.infoWithPrefix(logPrefix, `getAssociationData: user:${identityId} orgId: ${orgId} profileId: ${profileId} profileTypeId: ${profileTypeId} networkId: ${networkId} LANInfrasOnly: ${LANInfrasOnly}`)

            var res = {
                infrastructure: {},
                venue: {}
            } as any

            var infraAssoc = {} as any;
            var venueAssoc = {} as any;
            var venueParentMap = {} as any;
            var venueInfraMap = {} as any;
            var infraList = [] as any;
            var venueList = [] as any;
            const AP = await this.infraModelCache.getInfraTypes(profileTypeId == 3 ? CATEGORY_SWITCH : (profileTypeId == 0 ? CATEGORY_ALL : CATEGORY_AP));

            let infraWhere: any = {orgId: orgId, isActive: true, infraTypeId: {inq: AP}};

            // If LANInfrasOnly is true, filter to only infrastructures with wired ports
            let skipInfraQuery = false;
            if (LANInfrasOnly) {
                const infrasWithWiredPorts = await this.wiredPortsRepository.execute(
                    `SELECT DISTINCT infra_item_id FROM public."WiredPorts" WHERE infra_item_id IN (
                        SELECT infra_item_id FROM public."Infrastructure"
                        WHERE org_id = $1 AND is_active = true AND infra_type_id = ANY($2::int[])
                    )`,
                    [orgId, AP]
                );
                const infraIds = infrasWithWiredPorts.map((row: any) => row.infra_item_id);
                if (infraIds.length > 0) {
                    infraWhere.infraItemId = {inq: infraIds};
                } else {
                    skipInfraQuery = true;
                }
            }

            var orgData = await Promise.all([
                skipInfraQuery ? Promise.resolve([]) : this.infrastructureRepository.find({where: infraWhere}),
                this.venueRepository.find({where: {orgId: orgId, isActive: true}})
            ])

            if (orgData[0].length) {

                await PromisePool.withConcurrency(Math.min(orgData[0].length, 10))
                    .for(orgData[0])
                    .process(async (infra: any) => {
                        try {

                            // Fetch infrastructure type data to get supported bands
                            const infraTypeData = await this.infraModelCache.get(infra.infraTypeId);
                            const supportedBands = infraTypeData?.bands || [];

                            infraAssoc[infra.infraItemId] = {
                                supportedBands: supportedBands,
                                appliedBands: [],
                                infraTypeId: infra.infraTypeId,
                                applied: false
                            };

                            if (venueInfraMap[infra.venueId]) {
                                venueInfraMap[infra.venueId].push(infra.infraItemId);
                            } else {
                                venueInfraMap[infra.venueId] = [infra.infraItemId]
                            }

                            infraList.push(infra.infraItemId);

                        } catch (e) {
                            this.errorWithPrefix(logPrefix,
                                `getAssociationData: [macAddress:${infra.macAddress
                                }] Error while fetching association: `, e
                            );
                            return "";
                        }
                    });

            }

            if (orgData[1].length) {

                await PromisePool.withConcurrency(Math.min(orgData[1].length, 10))
                    .for(orgData[1])
                    .process(async (venue: any) => {
                        try {

                            if (venue.parentVenueId) {
                                if (venueParentMap[venue.parentVenueId]) {
                                    venueParentMap[venue.parentVenueId].push(venue.venueId);
                                } else {
                                    venueParentMap[venue.parentVenueId] = [venue.venueId];
                                }
                            }

                            venueList.push(venue.venueId);

                        } catch (e) {
                            this.errorWithPrefix(logPrefix,
                                `getAssociationData: [venueId:${venue.venueId
                                }] Error while fetching association: `, e
                            );
                            return "";
                        }
                    });


                await PromisePool.withConcurrency(Math.min(orgData[1].length, 10))
                    .for(orgData[1])
                    .process(async (venue: any) => {
                        try {

                            venueAssoc[venue.venueId] = {
                                "applied": false,
                                "inheritance": 0,
                                "allChildren": venue.children,
                                "children": venueParentMap[venue.venueId] ? venueParentMap[venue.venueId] : [],
                                "infrastructure": venueInfraMap[venue.venueId] ? venueInfraMap[venue.venueId] : [],
                                "appliedBands": []
                            }

                        } catch (e) {
                            this.errorWithPrefix(logPrefix,
                                `getAssociationData: [venueId:${venue.venueId
                                }] Error while fetching association: `, e
                            );
                            return "";
                        }
                    });

            }

            res.infrastructure = infraAssoc;
            res.venue = venueAssoc;
            res.wired = await this.buildWiredAssociation(networkId, venueList, infraList, identityId, logPrefix);

            if (networkId) {
                res = await this.networkAssociation(res, infraList, venueList, networkId, identityId, logPrefix)
            } else if (profileId) {
                res = await this.profileAssociation(res, infraList, venueList, profileId, profileTypeId, identityId, logPrefix)
            }

            this.infoWithPrefix(logPrefix, `getAssociationData: user:${identityId} orgId: ${orgId} association data: ${JSON.stringify(res)}`);

            return res;


        } catch (err) {
            this.errorWithPrefix(logPrefix,
                `getAssociationData: user:${identityId} Error while fetching association information for orgId: ${orgId} :`, err
            );
        }
    }

    /**
     * Change the InfraType (SKU) on an existing Infrastructure record. Strips
     * wired-port and port-network bindings that don't fit the new model, swaps
     * profile fields when the device category changes, then rebuilds and pushes
     * the corrected config to CGW. Clears any active model-mismatch row on
     * success.
     *
     * Behaviour notes:
     *   - The new InfraType must exist in the catalog (caller validates / the
     *     repository fetch returns 404).
     *   - Stripped bindings are not preserved — surviving wired-ports re-inherit
     *     their config from the assigned profile via the standard build path.
     *   - The audit summary lists every dropped port and network so the caller
     *     can surface the destructive impact in the response.
     */
    async changeInfraType(
        infraItemId: number,
        newInfraTypeId: number,
        identityId: string,
        logPrefix: string = '',
    ): Promise<{
        previousInfraTypeId: number;
        newInfraTypeId: number;
        categoryChanged: boolean;
        stripped: {
            wiredPorts: number[];
            portNetworkMappings: {portId: number; networkId: number}[];
        };
        added: {
            wiredPorts: number[];
        };
        profileChanges: {
            apProfileId?: number | null;
            rfProfileId?: number | null;
            switchProfileId?: number | null;
        };
    }> {
        const infra: any = await this.infrastructureRepository.findOne({
            where: {infraItemId, isActive: true},
        });
        if (!infra) {
            throw new HttpErrors.NotFound(`Infrastructure ${infraItemId} not found or inactive`);
        }
        if (infra.infraTypeId === newInfraTypeId) {
            throw new HttpErrors.BadRequest(`Infrastructure ${infraItemId} is already on InfraType ${newInfraTypeId}`);
        }

        const [currentType, newType] = await Promise.all([
            this.infraModelCache.get(infra.infraTypeId),
            this.infraModelCache.get(newInfraTypeId),
        ]);
        if (!newType) {
            throw new HttpErrors.NotFound(`InfraType ${newInfraTypeId} not found in catalog`);
        }

        const previousInfraTypeId = infra.infraTypeId;
        const previousCategory = currentType?.infraCategory;
        const newCategory = newType.infraCategory;
        const categoryChanged = previousCategory !== newCategory;

        const newPorts: any[] = newCategory === 1
            ? Array.from({length: (newType as any).downlinkPort ?? 0}, (_, i) => ({portNumber: i + 1, poeLimit: 0}))
            : portsOf(newType);
        const newPortIds = new Set(newPorts.map((p: any) => p.portNumber));

        this.infoWithPrefix(logPrefix,
            `changeInfraType: user:${identityId} infraItemId:${infraItemId} ${previousInfraTypeId} -> ${newInfraTypeId} categoryChanged:${categoryChanged} newPortIds:[${[...newPortIds].join(',')}]`,
        );

        const tx = await this.wiredPortsRepository.dataSource.beginTransaction({});
        const txOptions = {transaction: tx};

        let portsToStrip: any[] = [];
        let portsToKeep: any[] = [];
        let portsToAdd: any[] = [];
        let droppedMappings: any[] = [];
        const profileChanges: {apProfileId?: number | null; rfProfileId?: number | null; switchProfileId?: number | null} = {};
        let refreshedInfra: any;

        try {
            const existingPorts: any[] = await this.wiredPortsRepository.find({where: {infraItemId}}, txOptions);
            const existingPortIds = new Set(existingPorts.map((p: any) => p.portId));
            portsToStrip = existingPorts.filter((p: any) => !newPortIds.has(p.portId));
            portsToKeep = existingPorts.filter((p: any) => newPortIds.has(p.portId));
            portsToAdd = newPorts.filter((p: any) => !existingPortIds.has(p.portNumber));

            if (portsToStrip.length) {
                droppedMappings = await this.wiredPortNetworkMappingRepository.find({
                    where: {infraItemId, portId: {inq: portsToStrip.map(p => p.portId)} as any},
                }, txOptions);

                await this.wiredPortNetworkMappingRepository.deleteAll({
                    infraItemId,
                    portId: {inq: portsToStrip.map(p => p.portId)} as any,
                }, txOptions);

                for (const port of portsToStrip) {
                    await this.wiredPortsRepository.deleteAll({infraItemId, portId: port.portId}, txOptions);
                }
            }

            for (const port of portsToKeep) {
                await this.wiredPortsRepository.updateAll(
                    {portConfig: {}, portName: "", notes: null as any},
                    {infraItemId, portId: port.portId},
                    txOptions,
                );
            }

            for (const port of portsToAdd) {
                const portConfig = newCategory === 1
                    ? wiredAPPortConfigTemplate
                    : (port.poeLimit > 0 ? wiredSwitchPortConfigWithPOETemplate : wiredSwitchPortConfigWithoutPOETemplate);
                await this.wiredPortsRepository.create({
                    portName: "",
                    portConfig,
                    infraItemId,
                    portId: port.portNumber,
                }, txOptions);
            }

            const updateBody: any = {infraTypeId: newInfraTypeId, infraCategory: newCategory, updatedAt: new Date()};
            if (categoryChanged) {
                if (newCategory === 1) {
                    if (infra.switchProfileId) {
                        profileChanges.switchProfileId = null;
                        updateBody.switchProfileId = null;
                    }
                } else if (newCategory === 2) {
                    if (infra.apProfileId) {
                        profileChanges.apProfileId = null;
                        updateBody.apProfileId = null;
                    }
                    if (infra.rfProfileId) {
                        profileChanges.rfProfileId = null;
                        updateBody.rfProfileId = null;
                    }
                }
            }
            await this.infrastructureRepository.updateById(infraItemId, updateBody, txOptions);

            await this.inheritRepository.deleteAll({infraItemId}, txOptions);
            await this.backProcessUtil.inheritDataCreator(
                {infraItemId, infraTypeId: newInfraTypeId},
                newCategory,
                identityId,
                logPrefix,
                txOptions,
            );

            if (newCategory === 2 && portsToAdd.length > 0) {
                await this.backProcessUtil.applyDefaultNetworkMappingForInfrastructure(
                    {infraItemId, orgId: infra.orgId, venueId: infra.venueId},
                    newCategory,
                    identityId,
                    logPrefix,
                    txOptions,
                    portsToAdd.map((p: any) => p.portNumber),
                );
            }

            refreshedInfra = await this.infrastructureRepository.findOne({
                where: {infraItemId, isActive: true},
            }, txOptions);

            await tx.commit();
        } catch (e) {
            await tx.rollback();
            this.errorWithPrefix(logPrefix, `changeInfraType: rollback for infraItemId:${infraItemId} Error: `, e);
            throw e;
        }

        const category = newCategory === 2 ? CATEGORY_SWITCH : CATEGORY_AP;
        await this.updateInfrastructureConfiguration([refreshedInfra], 'INFRA_TYPE_CHANGE', category, identityId, logPrefix);

        await this.modelMismatchUtil.clear(infraItemId, refreshedInfra, identityId);

        return {
            previousInfraTypeId,
            newInfraTypeId,
            categoryChanged,
            stripped: {
                wiredPorts: portsToStrip.map(p => p.portId),
                portNetworkMappings: droppedMappings.map((m: any) => ({portId: m.portId, networkId: m.networkId})),
            },
            added: {
                wiredPorts: portsToAdd.map((p: any) => p.portNumber),
            },
            profileChanges,
        };
    }
}
