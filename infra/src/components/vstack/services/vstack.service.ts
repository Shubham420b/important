import {BindingScope, ContextTags, inject, injectable} from "@loopback/core";
import {repository} from "@loopback/repository";
import PromisePool from "@supercharge/promise-pool/dist";
import _ from "lodash";
import {BaseLogger} from '../../../logging';
import {InfrastructureRepository, OrganizationRepository, VenueRepository, VStackRepository, WiredPortsRepository} from '../../../repositories';
import {InheritRepository} from '../../../repositories/inherit.repository';
import {ProfileRepository} from '../../../repositories/profile.repository';
import {InfraNetworkRepository} from '../../../repositories/infra-network.repository';
import {TipBindings, TipRestAPI} from '../../tip';
import {CacheBindings, InfraModelCache} from '../../cache';
import {vStackBindings} from '../keys';
import {UtilBindings, SwitchConfigUtil, APConfigUtil, ProfileUtil} from '../..';
import {ConfigUtil} from '../../util/sevices/config-util.service';
import {CATEGORY_AP, CATEGORY_SWITCH, STATUS_DEMO} from '../../../constants/string';

@injectable({tags: {[ContextTags.KEY]: vStackBindings.VSTACK_SERVICE}, scope: BindingScope.SINGLETON})
export class vStackService extends BaseLogger {
    constructor(
        @repository(InfrastructureRepository)
        public infrastructureRepository: InfrastructureRepository,
        @repository(InheritRepository)
        public inheritRepository: InheritRepository,
        @repository(VenueRepository)
        public venueRepository: VenueRepository,
        @repository(ProfileRepository)
        public profileRepository: ProfileRepository,
        @repository(InfraNetworkRepository)
        public infraNetworkRepository: InfraNetworkRepository,
        @repository(VStackRepository)
        public vStackRepository: VStackRepository,
        @repository(WiredPortsRepository)
        public wiredPortsRepository: WiredPortsRepository,
        @repository(OrganizationRepository)
        public organizationRepository: OrganizationRepository,
        @inject(TipBindings.REST_API) public tipService: TipRestAPI,
        @inject(UtilBindings.SWITCHCONFIG_UTIL) private switchConfigUtil: SwitchConfigUtil,
        @inject(UtilBindings.CONFIG_UTIL) private configUtil: ConfigUtil,
        @inject(UtilBindings.APCONFIG_UTIL) private apConfigUtil: APConfigUtil,
        @inject(UtilBindings.PROFILE_UTIL) private profileUtil: ProfileUtil,
        @inject(CacheBindings.INFRA_MODEL_CACHE) private infraModelCache: InfraModelCache,

    ) {
        super({identifier: "vStackService"});
    }

    async validateVstackManagementPermissions(
            orgId: number,
            currentUser: any,
            prevConfig: any,
            nextConfig: any
            ): Promise<void> {

            if (currentUser.isShastaAdmin) return;

            const isMSPAdmin = currentUser.isMSPAdmin;

            const prevSwitchMgmt = prevConfig?.switchConfig?.management ?? {};
            const nextSwitchMgmt = nextConfig?.switchConfig?.management ?? {};

            const prevApMgmt = prevConfig?.apConfig?.management ?? {};
            const nextApMgmt = nextConfig?.apConfig?.management ?? {};

            const switchSSHChanged = prevSwitchMgmt?.ssh !== nextSwitchMgmt?.ssh;
            const apSSHChanged = prevApMgmt?.ssh !== nextApMgmt?.ssh;

            const sshChanged = switchSSHChanged || apSSHChanged;

            const prevSwitchWithoutSSH = _.omit(prevSwitchMgmt, ['ssh']);
            const nextSwitchWithoutSSH = _.omit(nextSwitchMgmt, ['ssh']);

            const prevApWithoutSSH = _.omit(prevApMgmt, ['ssh']);
            const nextApWithoutSSH = _.omit(nextApMgmt, ['ssh']);

            const otherMgmtChanged =
                !_.isEqual(prevSwitchWithoutSSH, nextSwitchWithoutSSH) ||
                !_.isEqual(prevApWithoutSSH, nextApWithoutSSH);

            // Non MSP admins cannot modify management
            if (!isMSPAdmin && (sshChanged || otherMgmtChanged)) {
                Util.throwCustomError(
                403,
                ErrorMessage.INSUFFICIENT_SCOPE,
                ErrorCode.INSUFFICIENT_SCOPE
                );
            }

            if (isMSPAdmin) {

                // MSPAdmin cannot modify anything except SSH
                if (otherMgmtChanged) {
                    Util.throwCustomError(
                    403,
                    ErrorMessage.INSUFFICIENT_SCOPE,
                    ErrorCode.INSUFFICIENT_SCOPE
                );
                }

                if (sshChanged) {

                const targetOrg = await this.organizationRepository.findOne({
                    where: { orgId },
                    fields: { parentPath: true }
                });

                const parentIds = targetOrg?.parentPath ?? [];

                const orgs = await this.organizationRepository.find({
                    where: { orgId: { inq: [...parentIds, orgId] } },
                    fields: { orgId: true, orgTypeId: true, capabilities: true }
                });

                const orgMap = new Map(orgs.map(o => [o.orgId, o]));

                let nearestMSPIndex = -1;

                for (let i = parentIds.length - 1; i >= 0; i--) {
                    const org = orgMap.get(parentIds[i]);
                    if (org?.orgTypeId === CONSTANT.LEVEL_TYPE.MSP.ID) {
                    nearestMSPIndex = i;
                    break;
                    }
                }

                const relevantOrgIds =
                    nearestMSPIndex >= 0
                    ? [...parentIds.slice(nearestMSPIndex), orgId]
                    : [orgId];

                const relevantOrgs = relevantOrgIds
                    .map(id => orgMap.get(id))
                    .filter(Boolean);

                const effectiveAP = relevantOrgs.some(
                    o => o?.capabilities?.ssh?.ap === true
                );

                const effectiveSwitch = relevantOrgs.some(
                    o => o?.capabilities?.ssh?.switch === true
                );

                if (switchSSHChanged && !effectiveSwitch) {
                    Util.throwCustomError(
                    403,
                    ErrorMessage.INSUFFICIENT_SCOPE,
                    ErrorCode.INSUFFICIENT_SCOPE
                    );
                }

                if (apSSHChanged && !effectiveAP) {
                    Util.throwCustomError(
                    403,
                    ErrorMessage.INSUFFICIENT_SCOPE,
                    ErrorCode.INSUFFICIENT_SCOPE
                    );
                }
            }
        }
    }

    async addInfraInVstackOrder(venue: any, infraItemId: any, infraType: any, identityId: any, txOptions?: any): Promise<any | void> {
        try {

            this.info(`addInfraInVstackOrder: user: ${identityId} Attempting to add infraItemId ${infraItemId} to vStack order in site venue ${venue?.siteId}`);

            if (infraType.infraCategory == 2 && venue?.vstack) {
                const siteVenueId = venue?.siteId;
                if (siteVenueId) {

                    this.debug(`createInfra: Added infraItemId ${infraItemId} to vStack for siteVenueId ${siteVenueId}`);
                    const updateStackOrderQuery = `UPDATE "vstack" SET stack_order = array_append(stack_order, $1), updated_at = $2 WHERE venue_id = $3`

                    const updateStackOrderParams = [infraItemId, new Date(), siteVenueId];

                    this.debug(`addInfraInVstackOrder: user: ${identityId} updateStackOrderQuery : ${updateStackOrderQuery}`);
                    this.debug(`addInfraInVstackOrder: user: ${identityId} updateStackOrderParams : ${JSON.stringify(updateStackOrderParams)}`);

                    await this.vStackRepository.execute(updateStackOrderQuery, updateStackOrderParams, txOptions);

                    this.info(`addInfraInVstackOrder: user: ${identityId} updated stack order`);
                }
            }
        } catch (vStackErr) {
            this.error(`addInfraInVstackOrder: Failed updating vStack order for infraItemId ${infraItemId}: `, vStackErr);
            throw vStackErr;
        }
    }

    async deleteInfrastructuresFromVstackOrder(
        venue: any,
        infraItemIds: any,            // can be single id or array of ids
        identityId: any,
        txOptions?: any,
    ): Promise<any | void> {
        try {
            // normalize to array
            const infraIdsArray = Array.isArray(infraItemIds) ? infraItemIds : [infraItemIds];
            if (!infraIdsArray.length) return;

            this.info(
                `deleteInfraFromVstackOrder: user: ${identityId} Attempting to remove infraItemIds ${JSON.stringify(
                    infraIdsArray,
                )} from vStack order in site venue ${venue?.siteId}`,
            );

            // only proceed for infraCategory == 2 and venue.vstack exists
            if (venue?.vstack) {
                const siteVenueId = venue?.siteId;
                if (!siteVenueId) return;

                // Convert to strings for text[] cast; change if your stack_order is uuid[] or int[]
                const infraIdsAsStrings = infraIdsArray.map((id: any) => String(id));
                const now = new Date();

                const updateStackOrderQuery = `
                    UPDATE "vstack"
                    SET stack_order = (
                    SELECT COALESCE(array_agg(elem), '{}')
                    FROM unnest(stack_order) AS elem
                    WHERE NOT (elem = ANY($1::text[]))
                    ), updated_at = $2
                    WHERE venue_id = $3
                `;

                const updateStackOrderParams = [infraIdsAsStrings, now, siteVenueId];

                this.debug(
                    `deleteInfraFromVstackOrder: user: ${identityId} updateStackOrderQuery : ${updateStackOrderQuery}`,
                );
                this.debug(
                    `deleteInfraFromVstackOrder: user: ${identityId} updateStackOrderParams : ${JSON.stringify(
                        updateStackOrderParams,
                    )}`,
                );

                await this.vStackRepository.execute(updateStackOrderQuery, updateStackOrderParams, txOptions);

                this.info(
                    `deleteInfraFromVstackOrder: user: ${identityId} removed infraItemIds ${JSON.stringify(
                        infraIdsArray,
                    )} from vStack for siteVenueId ${siteVenueId}`,
                );
            }
        } catch (vStackErr) {
            this.error(
                `deleteInfraFromVstackOrder: Failed updating vStack order for infraItemIds ${JSON.stringify(
                    infraItemIds,
                )}: `,
                vStackErr,
            );
            throw vStackErr;
        }
    }

    async deleteInfraFromVstackOrder(venue: any, infraItemId: any, infraType: any, identityId: any, txOptions?: any): Promise<any | void> {
        try {

            this.info(`deleteInfraFromVstackOrder: user: ${identityId} Attempting to remove infraItemId ${infraItemId} from vStack order in site venue ${venue?.siteId}`);

            if (infraType.infraCategory == 2 && venue?.vstack) {
                const siteVenueId = venue?.siteId;
                if (siteVenueId) {

                    this.debug(`deleteInfraFromVstackOrder: Removed infraItemId ${infraItemId} from vStack for siteVenueId ${siteVenueId}`);
                    const updateStackOrderQuery = `UPDATE "vstack" SET stack_order = array_remove(stack_order, $1), updated_at = $2 WHERE venue_id = $3`

                    const updateStackOrderParams = [infraItemId, new Date(), siteVenueId];

                    this.debug(`deleteInfraFromVstackOrder: user: ${identityId} updateStackOrderQuery : ${updateStackOrderQuery}`);
                    this.debug(`deleteInfraFromVstackOrder: user: ${identityId} updateStackOrderParams : ${JSON.stringify(updateStackOrderParams)}`);

                    await this.vStackRepository.execute(updateStackOrderQuery, updateStackOrderParams, txOptions);

                    this.info(`deleteInfraFromVstackOrder: user: ${identityId} updated stack order`);

                }
            }
        } catch (vStackErr) {
            this.error(`deleteInfraFromVstackOrder: Failed updating vStack order for infraItemId ${infraItemId}: `, vStackErr);
            throw vStackErr;
        }
    }

    async updateVstackOrder(sourceVenue: any, targetVenue: any, infraItemId: any, infraType: any, identityId: any, txOptions?: any): Promise<any | void> {
        try {
            this.info(`updateVstackOrder: user: ${identityId} Moving infraItemId ${infraItemId} from venue:${sourceVenue?.venueId} source site ${sourceVenue?.siteId} to target venue:${targetVenue?.venueId} site ${targetVenue?.siteId}`);

            // Only act for switches
            if (infraType?.infraCategory !== 2) {
                this.debug(`updateVstackOrder: Skipping as infraCategory is not SWITCH`);
                return;
            }

            // No-op if same venue/site
            if ((sourceVenue?.siteId ?? sourceVenue?.venueId) === (targetVenue?.siteId ?? targetVenue?.venueId)) {
                this.debug(`updateVstackOrder: Source and target are same; no-op`);
                return;
            }

            // Remove from source, then add to target, within same transaction options
            await this.deleteInfraFromVstackOrder(sourceVenue, infraItemId, infraType, identityId, txOptions);
            await this.addInfraInVstackOrder(targetVenue, infraItemId, infraType, identityId, txOptions);

            this.info(`updateVstackOrder: Moved infraItemId ${infraItemId} successfully`);
        } catch (err) {
            this.error(`updateVstackOrder: Failed moving infraItemId ${infraItemId}: `, err);
            throw err;
        }
    }

    async updateVstackConfig(venue: any, vstackConfig: any, vStackReqConfig: any, identityId: any, currentUser: any, orgId: number,txOptions?: any) {

        try {
            this.info(`applyVStackConfigPatch: user: ${identityId} updating vStack config for site venue ${venue?.siteId}`);
            const mergedConfig = this.configUtil.applyConfigPatch(identityId, vstackConfig, vStackReqConfig);
            await this.validateVstackManagementPermissions(
                orgId,
                currentUser,
                vstackConfig,
                mergedConfig
                );
            await this.vStackRepository.updateAll(
                {vStackConfig: mergedConfig, updatedAt: new Date()},
                {venueId: venue.venueId},
                txOptions
            );

            return mergedConfig;

        } catch (err) {
            this.error(`updateVstackConfig: user${identityId} Failed to apply partial config update: `, err);
            throw err;
        }
    }

    async validateVstackConfig(venue: any, vstackConfig: any, identityId: any): Promise<any> {
        try {
            this.info(`validateVstackConfig: user:${identityId} validating vStack config for venue ${venue?.venueId}`);

            const siteVenueId = venue.siteId;
            const venueIdsForValidation: number[] = [siteVenueId, ...((venue?.children as number[] || []))];

            const infraItems = await this.infrastructureRepository.find({
                where: {isActive: true, venueId: {inq: venueIdsForValidation}, infraCategory: 2},
                fields: ['infraItemId', 'infraDisplayName']
            });
            const validInfraIds = new Set((infraItems || []).map((i: any) => Number(i.infraItemId)));
            const infraNamesById: Record<number, string> = {};
            (infraItems || []).forEach((i: any) => {
                const idNum = Number(i.infraItemId);
                if (!Number.isNaN(idNum)) infraNamesById[idNum] = i.infraDisplayName;
            });

            const failures: any = [];

            // portGroups.lag[].infraItemId
            const lag = vstackConfig?.switchConfig?.portGroups?.lag;
            if (Array.isArray(lag)) {
                vstackConfig.switchConfig.portGroups.lag = lag.filter((item: any, idx: number) => {
                    if (item && item.infraItemId !== undefined) {
                        const idNum = Number(item.infraItemId);
                        const ok = validInfraIds.has(idNum);
                        if (!ok) {
                            this.warn(`Pruned ${`portGroups.lag[${idx}].infraItemId`}=${item.infraItemId}`);
                            let err: dynamicErrorBody = {
                                statusCode: 404,
                                message: ErrorMessage.INVALID_INFRASTRUCTURE_IN_LAG,
                                infraItemId: idNum,
                                code: ErrorCode.INVALID_INFRASTRUCTURE_IN_LAG,
                                details: {path: `portGroups.lag[${idx}].infraItemId`}
                            }
                            failures.push(err);
                        }
                        return ok;
                    }
                    return true;
                });
            }

            // portGroups.mlag[].infrastructures[].infraItemId
            const mlag = vstackConfig?.switchConfig?.portGroups?.mlag;
            if (Array.isArray(mlag)) {
                vstackConfig.switchConfig.portGroups.mlag = mlag.map((grp: any, i: number) => {
                    const infraList = grp?.infrastructures;
                    if (Array.isArray(infraList)) {
                        const filtered = infraList.filter((infra: any, j: number) => {
                            if (infra && infra.infraItemId !== undefined) {
                                const idNum = Number(infra.infraItemId);
                                const ok = validInfraIds.has(idNum);
                                if (!ok) {
                                    this.warn(`Pruned ${`portGroups.mlag[${i}].infrastructures[${j}].infraItemId`}=${infra.infraItemId}`);
                                    let err: dynamicErrorBody = {
                                        statusCode: 404,
                                        message: ErrorMessage.INVALID_INFRASTRUCTURE_IN_MLAG,
                                        infraItemId: idNum,
                                        code: ErrorCode.INVALID_INFRASTRUCTURE_IN_MLAG,
                                        details: {path: `portGroups.mlag[${i}].infrastructures[${j}].infraItemId`}
                                    }
                                    failures.push(err);
                                }
                                return ok;
                            }
                            return true;
                        });
                        return {...grp, infrastructures: filtered};
                    }
                    return grp;
                }).filter((grp: any) => Array.isArray(grp?.infrastructures) ? grp.infrastructures.length > 0 : true);
            }

            // portGroups.portMirror[].infraItemId
            const mirror = vstackConfig?.switchConfig?.portGroups?.portMirror;
            if (Array.isArray(mirror)) {
                vstackConfig.switchConfig.portGroups.portMirror = mirror.filter((pm: any, k: number) => {
                    if (pm && pm.infraItemId !== undefined) {
                        const idNum = Number(pm.infraItemId);
                        const ok = validInfraIds.has(idNum);
                        if (!ok) {
                            this.warn(`Pruned ${`portGroups.portMirror[${k}].infraItemId`}=${pm.infraItemId}`);
                            let err: dynamicErrorBody = {
                                statusCode: 404,
                                message: ErrorMessage.INVALID_INFRASTRUCTURE_IN_PORTMIRROR,
                                infraItemId: idNum,
                                code: ErrorCode.INVALID_INFRASTRUCTURE_IN_PORTMIRROR,
                                details: {path: `portGroups.portMirror[${k}].infraItemId`}
                            };
                            failures.push(err);
                        }
                        return ok;
                    }
                    return true;
                });
            }

            if (failures.length > 0) {
                return failures;
            }

            // Return empty array when no failures to avoid length access errors
            return [];
        } catch (err) {
            this.error(`validateVstackConfig: user:${identityId} validation failed: `, err);
            throw err;
        }
    }

    /**
     * Migrates switch infrastructures to virtual warehouse vStack by appending them to existing stack order.
     * Only processes if both source and target venues have vStack enabled.
     *
     * @param sourceVenue - The venue being deleted
     * @param targetVenue - The virtual warehouse venue
     * @param infras - Array of switch infrastructures to migrate
     * @param identityId - User identity for logging
     * @param txOptions - Transaction options
     * @param logPrefix - Logging prefix
     */
    async migrateInfrastructuresToVirtualWarehouseVstack(
        sourceVenue: any,
        targetVenue: any,
        infras: any[],
        identityId: string,
        txOptions?: any,
        logPrefix: string = ''
    ): Promise<void> {
        try {
            this.infoWithPrefix(logPrefix, `migrateInfrastructuresToVirtualWarehouseVstack: user: ${identityId} Migrating ${infras.length} switch infrastructures from venue ${sourceVenue?.venueId} to virtual warehouse ${targetVenue?.venueId}`);

            // Validate both venues have vStack enabled
            if (!sourceVenue?.vstack && !targetVenue?.vstack) {
                this.infoWithPrefix(logPrefix, `migrateInfrastructuresToVirtualWarehouseVstack: Skipping vStack migration - source vstack: ${!!sourceVenue?.vstack}, target vstack: ${!!targetVenue?.vstack}`);
                return;
            }

            if (!infras || (Array.isArray(infras) && !infras.length)) {
                this.infoWithPrefix(logPrefix, `migrateInfrastructuresToVirtualWarehouseVstack: No switch infrastructures to migrate`);
                return;
            }

            const sourceSiteId = sourceVenue?.siteId ?? sourceVenue?.venueId;
            const targetSiteId = targetVenue?.siteId ?? targetVenue?.venueId;
            // Filter switch infras that exist in source stack order
            const infraIdsToMigrate = infras
                .filter((infra: any) => infra.infraCategory === 2)
                .map((infra: any) => infra.infraItemId);
            if (sourceVenue?.vstack) {
                // Get current stack order from source venue
                const sourceVstack = await this.vStackRepository.findOne({
                    where: {venueId: sourceSiteId, isActive: true},
                    fields: ['stackOrder']
                }, txOptions);

                const sourceStackOrder = sourceVstack?.stackOrder ?? [];
                this.infoWithPrefix(logPrefix, `migrateInfrastructuresToVirtualWarehouseVstack: Source venue stack order: ${JSON.stringify(sourceStackOrder)}`);



                if (infraIdsToMigrate?.length > 0) {
                    // Preserve the order from source venue
                    const orderedInfraIds = sourceStackOrder.filter((id: number) =>
                        !infraIdsToMigrate.includes(id)
                    );
                    const updateStackOrderQuery = `UPDATE "vstack" SET stack_order = $1, updated_at = $2 WHERE venue_id = $3`
                    await this.vStackRepository.execute(updateStackOrderQuery, [orderedInfraIds, new Date(), sourceSiteId]);
                    this.infoWithPrefix(logPrefix, `migrateInfrastructuresToVirtualWarehouseVstack: Updated source venue stack order: ${JSON.stringify(orderedInfraIds)}`);
                }



            }


            this.infoWithPrefix(logPrefix, `migrateInfrastructuresToVirtualWarehouseVstack: Migrating ${infraIdsToMigrate.length} switches to virtual warehouse vStack: ${JSON.stringify(infraIdsToMigrate)}`);

            if (targetVenue?.vstack && infraIdsToMigrate?.length > 0) {
                // Get current target vStack order
                const targetVstack = await this.vStackRepository.findOne({
                    where: {venueId: targetSiteId, isActive: true},
                    fields: ['stackOrder']
                }, txOptions);

                const currentTargetOrder = targetVstack?.stackOrder ?? [];

                // Append ordered infras to target stack order (preserve source order)
                const updatedTargetOrder = [...currentTargetOrder, ...infraIdsToMigrate];

                this.infoWithPrefix(logPrefix, `migrateInfrastructuresToVirtualWarehouseVstack: Updated target stack order: ${JSON.stringify(updatedTargetOrder)}`);

                // Update target vStack with new order
                const updateQuery = `UPDATE "vstack" SET stack_order = $1, updated_at = $2 WHERE venue_id = $3 AND is_active = true`;
                const updateParams = [updatedTargetOrder, new Date(), targetSiteId];

                await this.vStackRepository.execute(updateQuery, updateParams, txOptions);

                this.infoWithPrefix(logPrefix, `migrateInfrastructuresToVirtualWarehouseVstack: Successfully migrated switch infrastructures to virtual warehouse vStack`);
            }
        } catch (err) {
            this.errorWithPrefix(logPrefix, `migrateInfrastructuresToVirtualWarehouseVstack: Failed migrating infrastructures to virtual warehouse vStack: `, err);
            throw err;
        }
    }

    async buildAndPushApConfigs(
        venue: any,
        identityId: string,
        logPrefix: string = ''
    ): Promise<void> {
        try {
            this.infoWithPrefix(
                logPrefix,
                `buildAndPushApConfigs: user:${identityId} Building and pushing AP configs for venueId ${venue.venueId}`
            );

            const AP = await this.infraModelCache.getInfraTypes(CATEGORY_AP);

            const venueIds = [venue.venueId, ...((venue?.children as number[] || []))];

            const allApInfras = await this.infrastructureRepository.find({
                where: {
                    venueId: {inq: venueIds},
                    infraCategory: 1,
                    isActive: true,
                    enabled: true,
                    customConfig: false,
                    infraTypeId: {inq: AP},
                    status: {nin: [STATUS_DEMO]}
                }
            });

            if (!allApInfras || allApInfras.length === 0) {
                this.infoWithPrefix(
                    logPrefix,
                    `buildAndPushApConfigs: No AP infrastructures found for venue ${venue.venueId}`
                );
                return;
            }

            this.infoWithPrefix(
                logPrefix,
                `buildAndPushApConfigs: Processing ${allApInfras.length} APs in parallel`
            );

            // Batch-load RF profiles for all AP infrastructures to avoid N+1 queries.
            const rfProfileIds = _.uniq(
                allApInfras
                    .map((infra: any) => infra.rfProfileId)
                    .filter((id: any) => id !== undefined && id !== null)
            );

            const rfProfiles = rfProfileIds.length
                ? await this.profileRepository.find({
                    where: {profileId: {inq: rfProfileIds}, isActive: true}
                })
                : [];

            const rfProfileById = new Map<any, any>();
            for (const profile of rfProfiles) {
                rfProfileById.set((profile as any).profileId, profile);
            }

            await PromisePool.withConcurrency(Math.min(allApInfras.length, 10))
                .for(allApInfras)
                .process(async (infra: any) => {
                    try {
                        this.infoWithPrefix(
                            logPrefix,
                            `buildAndPushApConfigs: Processing infraItemId ${infra.infraItemId}`
                        );

                        const rfProfile = rfProfileById.get(infra.rfProfileId);

                        const rfProfileConfig = (rfProfile?.profileConfiguration as any)?.rfProfile;

                        if (!rfProfileConfig) {
                            this.warnWithPrefix(
                                logPrefix,
                                `buildAndPushApConfigs: No active RF profile found for infraItemId ${infra.infraItemId} (rfProfileId=${infra.rfProfileId}), skipping config build`
                            );
                            return;
                        }

                        const rfProfileData = await this.profileUtil.buildRfConfig(
                            infra,
                            rfProfileConfig,
                            {logPrefix}
                        );

                        const config = await this.apConfigUtil.apInfraConfigBuilder(
                            infra,
                            rfProfileData,
                            identityId,
                            logPrefix
                        );

                        if (!config) {
                            this.warnWithPrefix(
                                logPrefix,
                                `buildAndPushApConfigs: No configuration generated for infraItemId ${infra.infraItemId}`
                            );
                            return;
                        }

                        infra.configuration = config;

                        await this.configUtil.pushInfraConfiguration(
                            infra,
                            {
                                identityId: identityId,
                                logPrefix: logPrefix,
                                venue: venue
                            }
                        );

                        this.infoWithPrefix(
                            logPrefix,
                            `buildAndPushApConfigs: Successfully pushed config for infraItemId ${infra.infraItemId}`
                        );

                    } catch (infraErr) {
                        this.errorWithPrefix(
                            logPrefix,
                            `buildAndPushApConfigs: Failed to process infraItemId ${infra.infraItemId}:`,
                            infraErr
                        );
                    }
                });

            this.infoWithPrefix(
                logPrefix,
                `buildAndPushApConfigs: Completed building and pushing AP configs for venue ${venue.venueId}`
            );

        } catch (err) {
            this.errorWithPrefix(
                logPrefix,
                `buildAndPushApConfigs: user:${identityId} Failed to build and push AP configs:`,
                err
            );
            throw err;
        }
    }

    async buildAndPushVStackConfigs(
        venue: any,
        stackOrder: any,
        identityId: string,
        logPrefix: string = ''
    ): Promise<void> {
        try {
            this.infoWithPrefix(
                logPrefix,
                `buildAndPushVStackConfigs: user:${identityId} Building and pushing switch configs for venueId ${venue.venueId} with order: ${JSON.stringify(stackOrder)}`
            );

            if (!stackOrder || stackOrder.length === 0) {
                this.infoWithPrefix(
                    logPrefix,
                    `buildAndPushVStackConfigs: No stack order provided`
                );
                return;
            }

            // Get switch category infra types
            const SWITCH = await this.infraModelCache.getInfraTypes(CATEGORY_SWITCH);

            // Fetch all switch infrastructures for this venue
            const allSwitchInfras = await this.infrastructureRepository.find({
                where: {
                    infraItemId: {inq: stackOrder},
                    infraCategory: 2,
                    isActive: true,
                    enabled: true,
                    customConfig: false,
                    infraTypeId: {inq: SWITCH},
                    status: {nin: [STATUS_DEMO]}
                }
            });

            if (!allSwitchInfras || allSwitchInfras.length === 0) {
                this.infoWithPrefix(
                    logPrefix,
                    `buildAndPushVStackConfigs: No switch infrastructures found for venue ${venue.venueId}`
                );
                return;
            }

            this.infoWithPrefix(
                logPrefix,
                `buildAndPushVStackConfigs: Processing ${allSwitchInfras.length} switches in parallel and order is : ${JSON.stringify(stackOrder)}`
            );

            const vstackSnapshot = await this.vStackRepository.findOne({
                where: {venueId: venue.venueId, isActive: true},
                fields: ['vStackConfig']
            });
            const vStackConfigSnapshot = vstackSnapshot?.vStackConfig ?? {};

            this.infoWithPrefix(
                logPrefix,
                `buildAndPushVStackConfigs: Captured vStack config snapshot for venueId ${venue.venueId}`
            );

            // Build and push configurations in parallel using pre-fetched infra data (no per-switch DB re-fetch)
            await PromisePool.withConcurrency(Math.min(allSwitchInfras.length, 10))
                .for(allSwitchInfras)
                .process(async (infra: any) => {
                    try {
                        this.infoWithPrefix(
                            logPrefix,
                            `buildAndPushVStackConfigs: Processing infraItemId ${infra.infraItemId}`
                        );

                        // Build configuration using vStack config snapshot to ensure all switches use the same config version
                        const config = await this.switchConfigUtil.switchInfraConfigBuilder(
                            infra,
                            identityId,
                            logPrefix,
                            vStackConfigSnapshot
                        );

                        if (!config) {
                            this.warnWithPrefix(
                                logPrefix,
                                `buildAndPushVStackConfigs: No configuration generated for infraItemId ${infra.infraItemId}`
                            );
                            return;
                        }

                        this.infoWithPrefix(
                            logPrefix,
                            `buildAndPushVStackConfigs: Configuration built for infraItemId ${infra.infraItemId}`
                        );

                        // Prepare infrastructure object with configuration
                        infra.configuration = config;

                        // Push configuration using common push function
                        await this.configUtil.pushInfraConfiguration(
                            infra,
                            {
                                identityId: identityId,
                                logPrefix: logPrefix,
                                venue: venue
                            }
                        );

                        this.infoWithPrefix(
                            logPrefix,
                            `buildAndPushVStackConfigs: Successfully pushed config for infraItemId ${infra.infraItemId}`
                        );

                    } catch (infraErr) {
                        this.errorWithPrefix(
                            logPrefix,
                            `buildAndPushVStackConfigs: Failed to process infraItemId ${infra.infraItemId}:`,
                            infraErr
                        );
                    }
                });

            this.infoWithPrefix(
                logPrefix,
                `buildAndPushVStackConfigs: Completed building and pushing configs for venue ${venue.venueId}`
            );

        } catch (err) {
            this.errorWithPrefix(
                logPrefix,
                `buildAndPushVStackConfigs: user:${identityId} Failed to build and push vStack configs:`,
                err
            );
            throw err;
        }
    }
}
