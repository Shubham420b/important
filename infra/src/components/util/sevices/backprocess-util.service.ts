import {BindingScope, ContextTags, inject, injectable} from "@loopback/core";
import {repository} from "@loopback/repository";
import PromisePool from "@supercharge/promise-pool/dist";
import _, {update} from "lodash";
import {BaseLogger} from '../../../logging';
import {InfrastructureRepository, VenueRepository, VStackRepository, WiredPortsRepository, NetworkRepository, WiredPortNetworkMappingRepository} from '../../../repositories';
import {InheritRepository} from '../../../repositories/inherit.repository';
import {ProfileRepository} from '../../../repositories/profile.repository';
import {InfraNetworkRepository} from '../../../repositories/infra-network.repository';
import {TipBindings, TipRestAPI} from '../../tip';
import {ConfigUtil} from './config-util.service';
import {ProfileUtil} from './profile-util.service';
import {APConfigUtil} from './apconfig-util.service';
import {SwitchConfigUtil} from './switchconfig-util.service';
import {UtilBindings} from '../keys';
import {CacheBindings, InfraModelCache, VenueCache} from '../../cache';
import {CloudEventUtil} from './cloudevent-util.service';
import {NUMBER_OF_SSID, OPERATION_GOLDEN, VSTACK_CONFIG_TEMPLATE, wiredAPPortConfigTemplate, wiredSwitchPortConfigWithPOETemplate, wiredSwitchPortConfigWithoutPOETemplate} from '../../../constants';
import {DbDataSource} from '../../../datasources';
import {NetworkUtil} from './network-util.service';
import {portsOf, deriveInterfaceName, deriveApInterfaceName} from '../../../models';

@injectable({tags: {[ContextTags.KEY]: UtilBindings.BACKPROCESS_UTIL}, scope: BindingScope.SINGLETON})
export class BackProcessUtil extends BaseLogger {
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
        @repository(WiredPortsRepository)
        public wiredPortsRepository: WiredPortsRepository,
        @repository(VStackRepository)
        public vStackRepository: VStackRepository,
        @repository(NetworkRepository)
        public networkRepository: NetworkRepository,
        @repository(WiredPortNetworkMappingRepository)
        public wiredPortNetworkMappingRepository: WiredPortNetworkMappingRepository,
        @inject(CacheBindings.VENUE_CACHE) private venueCache: VenueCache,
        @inject(TipBindings.REST_API) public tipService: TipRestAPI,
        @inject(UtilBindings.CLOUD_EVENT_UTIL) private cloudEventUtil: CloudEventUtil,
        @inject(UtilBindings.SWITCHCONFIG_UTIL) private switchConfigUtil: SwitchConfigUtil,
        @inject(UtilBindings.NETWORK_UTIL) private networkUtil: NetworkUtil,
        @inject(UtilBindings.APCONFIG_UTIL) public apConfigUtil: APConfigUtil,
        @inject(UtilBindings.PROFILE_UTIL) private profileUtil: ProfileUtil,
        @inject(UtilBindings.CONFIG_UTIL) private configUtil: ConfigUtil,
        @inject(CacheBindings.INFRA_MODEL_CACHE) private infraModelCache: InfraModelCache,
        @inject('datasources.db') private dataSource: DbDataSource,

    ) {
        super({identifier: "BackProcessUtil"});
    }

    async createVstackForVenue(venue: any, data: any, identityId: any, logPrefix: string = "", options?: any): Promise<any | void> {
        try {
            this.infoWithPrefix(logPrefix,
                `createVstackForVenue: [${identityId}] venueId: ${venue.venueId} venueData: ${JSON.stringify(venue)}`
            );

            if (venue.vstack) {
                //  await this.venueRepository.updateById(venue.venueId, {switchProfileId: 0}, options);

                if (venue.siteId == venue.venueId && venue.venueType == 1) {
                    const duplicateOptions = data?.duplicateOptions;
                    const isVenueDuplicate = data?.duplicateOptions && data?.duplicateOptions?.jobId;
                    const mode = duplicateOptions?.infrastructureShells;
                    const sourceSiteId: number = duplicateOptions?.sourceSiteId;
                    let vstackConfig = JSON.parse(JSON.stringify(VSTACK_CONFIG_TEMPLATE));
                    if (isVenueDuplicate) {
                        const oldVstackInfo = await this.vStackRepository.findOne({where: {venueId: sourceSiteId}});
                        if (oldVstackInfo) {
                            vstackConfig = oldVstackInfo.vStackConfig;
                            if (mode != 'duplicate') {
                                vstackConfig.switchConfig.portGroups = {
                                    lag: [],
                                    mlag: [],
                                    portMirror: []
                                }
                            }
                        }
                    }

                    let vstackData = {
                        venueId: venue.venueId,
                        vStackConfig: vstackConfig
                    }

                    const vstackRes = await this.vStackRepository.create(vstackData, options);
                    this.infoWithPrefix(logPrefix,
                        `createVstackForVenue: [${identityId}] venueId: ${venue.venueId} vStack created with ID: ${vstackRes.id} Res: ${JSON.stringify(vstackRes)}`
                    );

                    // Create venue-specific built-in networks for vstack venues
                    await this.networkUtil.createBuiltInNetworks(venue.siteId, venue.orgId, identityId, this.toString(), options);
                    this.infoWithPrefix(logPrefix, `createVstackForVenue: [${identityId}] created venue-level built-in networks for venue ${venue.venueId}`);

                    return vstackConfig;
                }
            }



        } catch (err) {
            this.errorWithPrefix(logPrefix,
                `createVstackForVenue: [${identityId}] venueId: ${venue.venueId} error:`, err
            );
            throw err;
        }
    }

    async assignParentNetworks(venueId: any, parentIdArray: any, identityId: any, logPrefix: string = "", options?: any): Promise<any | void> {
        try {
            this.infoWithPrefix(logPrefix,
                `assignParentNetworks: [${identityId}] venueId: ${venueId} parentIdArray: ${JSON.stringify(parentIdArray)}`
            );

            if (!parentIdArray || (Array.isArray(parentIdArray) && !parentIdArray.length)) {
                // No parent IDs to process, exit early.
                this.infoWithPrefix(logPrefix, `assignParentNetworks: [${identityId}] venueId: ${venueId} no parent IDs provided.`);
                return;
            }

            // 1. Retrieve Parent Networks using parameterization
            // Note: Using the array directly in the IN clause requires specific driver support (e.g., node-postgres)
            // or dynamic query construction for safer array handling. Assuming driver can handle array for IN clause.
            const getNetworksSql = `
            SELECT
                t1.network_id AS networkid
            FROM
                public."Network" t1
            INNER JOIN
                public."AttachedNetwork" t2 ON t1.network_id = t2.networkid
            WHERE
                t2.venueid = ANY($1::int[])
                AND t1.is_active = TRUE
            ORDER BY
                t1.created_at ASC
            LIMIT
                $2;
        `;

            const networksResult: any = await this.infrastructureRepository.execute(getNetworksSql, [parentIdArray, NUMBER_OF_SSID]);

            this.infoWithPrefix(logPrefix,
                `assignParentNetworks: [${identityId}] venueId: ${venueId} parent network list: ${JSON.stringify(networksResult)}`
            );

            if (!networksResult || networksResult.length === 0) {
                this.infoWithPrefix(logPrefix,
                    `assignParentNetworks: [${identityId}] venueId: ${venueId} parent network list is empty`
                );
                return;
            }

            // 2. Prepare Data for Insertion
            // Map, de-duplicate, and filter network IDs.
            const networkIds = networksResult.map((net: any) => net.networkid);
            const uniqueNetworkIds = Array.from(new Set(networkIds));

            // 3. Construct and Execute Insertion Query
            // Safely construct the multi-value insertion query using parameterization.
            // We dynamically build the VALUES placeholders to match the number of unique network IDs.
            const values: number[] = [];
            const placeholders: string[] = [];
            let paramCounter = 1;

            uniqueNetworkIds.forEach((networkId: any) => {
                // Push (networkId, venueId) for each network
                placeholders.push(`($${paramCounter++}, $${paramCounter++})`);
                values.push(networkId);
                values.push(venueId);
            });

            const insertSql = `
            INSERT INTO public."AttachedNetwork" (networkid, venueid)
            VALUES ${placeholders.join(', ')}
            ON CONFLICT (networkid, venueid) DO NOTHING;
        `;

            const res = await this.venueRepository.execute(insertSql, values, options);

            this.infoWithPrefix(logPrefix,
                `assignParentNetworks: [${identityId}] venueId: ${venueId} parent network response: ${JSON.stringify(res)}`
            );

            return res;

        } catch (err) {
            this.errorWithPrefix(logPrefix,
                `assignParentNetworks: [${identityId}] venueId: ${venueId} error:`, err
            );
            throw err;
        }
    }

    async getProfileForVenue(profileTypeIds: number[], options: {orgId: number, fields?: string[], identityId?: string, logPrefix?: string, knownProfileIds?: number[]}) {
        const {orgId, fields = ['profile_id', 'profile_type_id'], identityId = "", logPrefix = "", knownProfileIds = undefined} = options;
        try {

            const query = `WITH RankedProfiles AS (

                        SELECT
                            ${fields.join(',')},

                            ROW_NUMBER() OVER (
                                PARTITION BY profile_type_id
                                ORDER BY
                                    ${knownProfileIds?.length ? `CASE WHEN profile_id = any($3) THEN 0 ELSE 1 END,` : ""}
                                    apply_to_org DESC,
                                    default_profile DESC
                            ) as rn
                        FROM
                            "Profile"
                        WHERE
                            org_id = $1
                            AND is_active = true
                            AND profile_type_id = any($2)
                            AND (
                                ${knownProfileIds?.length ? `profile_id = any($3) or` : ""}
                                apply_to_org = true
                                OR default_profile = true
                            )
                    )
                    SELECT
                        ${fields.join(',')}
                    FROM
                        RankedProfiles
                    WHERE
                    rn = 1;`;

            const params = [orgId, profileTypeIds];
            if (knownProfileIds?.length) {
                params.push(knownProfileIds);
            }
            this.infoWithPrefix(logPrefix, `getProfileForVenue: [${identityId}] orgId : ${orgId} profileTypeIds: ${profileTypeIds} params: ${JSON.stringify(params)}`);
            const profs: any = await this.profileRepository.execute(query, params);
            console.log("profs", JSON.stringify(profs));
            if (!profs.length) {
                this.errorWithPrefix(logPrefix,
                    `getProfileForVenue: [${identityId}] orgId : ${orgId} profileTypeIds: ${profileTypeIds} No profile found`
                );
                throw new Error("No profile found");
            }
            if (profs.length < profileTypeIds.length) {
                this.errorWithPrefix(logPrefix,
                    `getProfileForVenue: [${identityId}] orgId : ${orgId} profileTypeIds: ${profileTypeIds} Not all profile found, profiles: ${JSON.stringify(profs)}`
                );
                throw new Error("No profile found");
            }

            return profs.reduce((acc: any, prof: any) => {
                const data = Util.convertToCamelCase(prof, this.profileRepository.entityClass.definition);
                console.log("data", data);
                console.log("prof", prof);
                if (prof.profile_type_id == 1) {
                    acc['apProfileId'] = data.profileId;
                    acc['apProfileData'] = data;;
                } else if (prof.profile_type_id == 2) {
                    acc['rfProfileId'] = data.profileId;
                    acc['rfProfileData'] = data;
                } else {
                    acc['switchProfileId'] = data.profileId;
                    acc['switchProfileData'] = data;
                }
                return acc;
            }, {});

        } catch (err) {
            this.errorWithPrefix(logPrefix,
                `getProfileForVenue: [${identityId}] orgId : ${orgId} error:`, err
            );
            throw err;
        }
    }

    async getParentVenueProfilesIds(parentVenueId: any, orgId: any, vstack: boolean, identityId: any = '', logPrefix: string = "") {
        let profiles: any = {
            apProfileId: 0,
            rfProfileId: 0,
            switchProfileId: 0
        }
        try {
            this.infoWithPrefix(logPrefix,
                `getParentVenueProfilesIds: [${identityId}] parentVenueId : ${parentVenueId} orgId: ${orgId}`
            );



            if (parentVenueId) {

                const parentVenue = await this.venueRepository.findOne({
                    where: {venueId: parentVenueId, isActive: true, orgId: orgId},
                    fields: ['apProfileId', 'rfProfileId', 'switchProfileId']
                }
                )
                if (!parentVenue) {
                    this.errorWithPrefix(logPrefix,
                        `getParentVenueProfilesIds: [${identityId}] parentVenueId : ${parentVenueId} No parent venue found, fallback to default profile`
                    );

                }

                const missingProfileTypeIds = [];
                this.infoWithPrefix(logPrefix,
                    `getParentVenueProfilesIds: [${identityId}] parentVenueId : ${parentVenueId} venueData: ${JSON.stringify(parentVenue)}`
                );

                if (!vstack) {
                    if (parentVenue?.apProfileId) {
                        profiles.apProfileId = parentVenue.apProfileId
                    } else {
                        missingProfileTypeIds.push(1);
                    }
                }

                if (parentVenue?.rfProfileId) {
                    profiles.rfProfileId = parentVenue.rfProfileId
                } else {
                    missingProfileTypeIds.push(2);
                }

                if (!vstack) {
                    if (parentVenue?.switchProfileId) {
                        profiles.switchProfileId = parentVenue.switchProfileId
                    } else {
                        missingProfileTypeIds.push(3);
                    }
                }
                if (missingProfileTypeIds.length) {
                    const profs = await this.getProfileForVenue(missingProfileTypeIds, {orgId, identityId, logPrefix});
                    if (!vstack && profs['apProfileId']) {
                        profiles.apProfileId = profs['apProfileId'];
                    }
                    if (profs['rfProfileId']) {
                        profiles.rfProfileId = profs['rfProfileId'];
                    }
                    if (!vstack && profs['switchProfileId']) {
                        profiles.switchProfileId = profs['switchProfileId'];
                    }
                }


            } else {

                const profileTypeIds = vstack ? [2] : [1, 2, 3];
                const profs = await this.getProfileForVenue(profileTypeIds, {orgId, identityId, logPrefix});
                profiles.rfProfileId = profs['rfProfileId'];
                if (!vstack) {
                    profiles.apProfileId = profs['apProfileId'];
                    profiles.switchProfileId = profs['switchProfileId'];
                }

            }

            return profiles;

        } catch (err) {
            this.errorWithPrefix(logPrefix,
                `getParentVenueProfilesIds: [${identityId}] parentVenueId : ${parentVenueId} error:`, err
            );
            return profiles;
        }
    }

    async inheritDataCreator(infraData: any, infraCategory: any, identityId: any, logPrefix: string = "", txOptions?: any) {
        try {
            this.infoWithPrefix(logPrefix,
                `inheritDataCreator: [${identityId}] infraData : ${JSON.stringify(infraData)}`
            );

            const typeData: any = await this.infraModelCache.get(
                infraData.infraTypeId
            );

            this.infoWithPrefix(logPrefix,
                `inheritDataCreator: [${identityId}] Type Data : ${JSON.stringify(typeData)}`
            );

            var inheritCreateData = {
                infraItemId: infraData.infraItemId,
                inheritConfiguration: {}
            }

            if (infraCategory == 1) {

                let ports = [] as any;

                for (var i = 0; i < typeData.downlinkPort; i++) {

                    let local = {
                        name: deriveApInterfaceName(i + 1, typeData.downlinkPort),
                        duplex: "inherit",
                        status: "inherit",
                        speed: "inherit",
                        vlan: "inherit"

                    };

                    ports.push(local);
                }

                inheritCreateData.inheritConfiguration = {
                    leds: "inherit",
                    Ports: ports
                };

            } else {

                const localConfig: any = {};
                for (const port of portsOf(typeData)) {
                    localConfig[deriveInterfaceName(port.portNumber)] = {
                        name: "",
                        duplex: "inherit",
                        enabled: "inherit",
                        speed: "inherit",
                        vlan: "inherit",
                        lldp: {
                            "enabled": "inherit",
                            "8023TLV": "inherit",
                            "8021TLV": "inherit",
                            "MEDTLV": "inherit",
                        },
                        voiceVlan: {
                            "voiceDetection": "inherit",
                            "nonVoiceTraffic": "inherit"
                        },
                        ...(port.poeLimit > 0 && {
                            poe: {
                                "admin-mode": "inherit",
                                detection: "inherit",
                                "power-limit": "inherit",
                                priority: "inherit",
                            }
                        }),
                        bpduGuard: "inherit",
                        stormControl: "inherit",
                        isTrusted: "inherit"
                    };
                }

                inheritCreateData.inheritConfiguration = {
                    portsConfiguration: localConfig,
                    vlans: {},
                };

            }

            this.infoWithPrefix(logPrefix,
                `inheritDataCreator: [${identityId}] Inherit Configuration : ${JSON.stringify(inheritCreateData)}`
            );

            const inheritRes = await this.inheritRepository.create(
                inheritCreateData,
                txOptions
            );

            this.infoWithPrefix(logPrefix,
                `inheritDataCreator: [${identityId}] Response Inherit of Configuration : ${JSON.stringify(inheritRes)}`
            );

        } catch (err) {
            this.errorWithPrefix(logPrefix,
                `inheritDataCreator: [${identityId}] InfraItemId : ${infraData.infraItemId} error :`, err
            );
            throw err;
        }
    }


    async getWiredPortsForInfrastructure(infraData: any, infraCategory: any) {
        let portsList = [] as any;
        const typeData: any = await this.infraModelCache.get(
            infraData.infraTypeId
        );
        if (infraCategory == 1) {

            // TODO: Need to handle LEDS in inherit table or in some other way

            for (var i = 0; i < typeData.downlinkPort; i++) {

                portsList.push({
                    portName: deriveApInterfaceName(i + 1, typeData.downlinkPort),
                    portConfig: wiredAPPortConfigTemplate,
                    infraItemId: infraData.infraItemId,
                    portId: i + 1
                });
            }

        } else {

            for (const port of portsOf(typeData)) {
                portsList.push({
                    portName: deriveInterfaceName(port.portNumber),
                    portConfig: port.poeLimit > 0 ? wiredSwitchPortConfigWithPOETemplate : wiredSwitchPortConfigWithoutPOETemplate,
                    infraItemId: infraData.infraItemId,
                    portId: port.portNumber
                });
            }

        }

        return portsList;
    }
    async initializeWiredPortsForInfrastructure(infraData: any, infraCategory: any, identityId: any, logPrefix: string = "", txOptions?: any) {
        try {
            this.infoWithPrefix(logPrefix,
                `initializeWiredPortsForInfrastructure: [${identityId}] infraData : ${JSON.stringify(infraData)}`
            );

            const typeData: any = await this.infraModelCache.get(
                infraData.infraTypeId
            );

            this.infoWithPrefix(logPrefix,
                `initializeWiredPortsForInfrastructure: [${identityId}] Type Data : ${JSON.stringify(typeData)}`
            );



            if (infraCategory == 1) {

                // TODO: Need to handle LEDS in inherit table or in some other way

                for (var i = 0; i < typeData.downlinkPort; i++) {

                    const portData = {
                        portName:  "",
                        portConfig: wiredAPPortConfigTemplate,
                        infraItemId: infraData.infraItemId,
                        portId: i + 1
                    };


                    const portRes = await this.wiredPortsRepository.create(portData, txOptions);

                    this.infoWithPrefix(logPrefix, `initializeWiredPortsForInfrastructure: [${identityId}] Port${i + 1} Response Data : ${JSON.stringify(portRes)}`);

                }

            } else {

                for (const port of portsOf(typeData)) {
                    const portData = {
                        portName: "",
                        portConfig: port.poeLimit > 0 ? wiredSwitchPortConfigWithPOETemplate : wiredSwitchPortConfigWithoutPOETemplate,
                        infraItemId: infraData.infraItemId,
                        portId: port.portNumber
                    };

                    const portRes = await this.wiredPortsRepository.create(portData, txOptions);

                    this.infoWithPrefix(logPrefix, `initializeWiredPortsForInfrastructure: [${identityId}] ${port.interfaceRole} Port${port.portNumber} Response Data : ${JSON.stringify(portRes)}`);
                }

            }

        } catch (err) {
            this.errorWithPrefix(logPrefix,
                `initializeWiredPortsForInfrastructure: [${identityId}] InfraItemId : ${infraData.infraItemId} error :`, err
            );
        }
    }

    async applyDefaultNetworkMappingForInfrastructure(infraData: any, infraCategory: any, identityId: any, logPrefix: string = "", txOptions?: any, portIds?: number[]) {
        try {
            this.infoWithPrefix(logPrefix,
                `applyDefaultNetworkMappingForInfrastructure: [${identityId}] infraData: ${JSON.stringify(infraData)}`
            );

            // Only apply default network mapping for switches
            if (infraCategory !== 2) {
                this.infoWithPrefix(logPrefix,
                    `applyDefaultNetworkMappingForInfrastructure: [${identityId}] Skipping - not a switch infrastructure`
                );
                return;
            }

            const venueData: any = await this.venueCache.get(infraData?.venueId!);

            // Find the Fabric network for this organization
            const fabricNetworkQuery = `
                SELECT network_id
                FROM public."Network"
                WHERE org_id = $1
                  AND is_active = true
                  AND network_service_type = 'FABRIC'
                  AND site_id = $2
                LIMIT 1
            `;

            const fabricNetworkResult = await this.wiredPortsRepository.execute(
                fabricNetworkQuery,
                [infraData.orgId, venueData?.siteId],
                txOptions
            );

            if (!fabricNetworkResult || fabricNetworkResult.length === 0) {
                this.warnWithPrefix(logPrefix,
                    `applyDefaultNetworkMappingForInfrastructure: [${identityId}] No Fabric network found for orgId: ${infraData.orgId} and siteId: ${venueData?.siteId}`
                );
                return;
            }

            const fabricNetworkId = fabricNetworkResult[0].network_id;

            this.infoWithPrefix(logPrefix,
                `applyDefaultNetworkMappingForInfrastructure: [${identityId}] Found Fabric network: ${fabricNetworkId}`
            );

            // Get wired ports for this infrastructure (scoped to `portIds` when provided)
            const scoped = Array.isArray(portIds) && portIds.length > 0;
            const portsQuery = scoped
                ? `
                SELECT port_id
                FROM public."WiredPorts"
                WHERE infra_item_id = $1 AND port_id = ANY($2::int[])
                ORDER BY port_id
            `
                : `
                SELECT port_id
                FROM public."WiredPorts"
                WHERE infra_item_id = $1
                ORDER BY port_id
            `;

            const portsResult = await this.wiredPortsRepository.execute(
                portsQuery,
                scoped ? [infraData.infraItemId, portIds] : [infraData.infraItemId],
                txOptions
            );

            if (!portsResult || portsResult.length === 0) {
                this.warnWithPrefix(logPrefix,
                    `applyDefaultNetworkMappingForInfrastructure: [${identityId}] No ports found for infraItemId: ${infraData.infraItemId}`
                );
                return;
            }

            this.infoWithPrefix(logPrefix,
                `applyDefaultNetworkMappingForInfrastructure: [${identityId}] Found ${portsResult.length} ports`
            );

            // Create bulk insert for all ports mapped to Fabric network
            const values: string[] = [];
            const params: any[] = [];
            let idx = 1;

            portsResult.forEach((port: any) => {
                values.push(`($${idx++}, $${idx++}, $${idx++})`);
                params.push(infraData.infraItemId, port.port_id, fabricNetworkId);
            });

            const insertQuery = `
                INSERT INTO public."WiredPortNetworkMapping" (infra_item_id, port_id, network_id)
                VALUES ${values.join(', ')}
                ON CONFLICT (infra_item_id, port_id, network_id) DO NOTHING
            `;

            await this.wiredPortsRepository.execute(insertQuery, params, txOptions);

            this.infoWithPrefix(logPrefix,
                `applyDefaultNetworkMappingForInfrastructure: [${identityId}] Successfully mapped ${portsResult.length} ports to Fabric network ${fabricNetworkId}`
            );

        } catch (err) {
            this.errorWithPrefix(logPrefix,
                `applyDefaultNetworkMappingForInfrastructure: [${identityId}] InfraItemId: ${infraData.infraItemId} error:`, err
            );
            throw err;
        }
    }

    async reassignBuiltInNetworkMappings(infraData: any, oldSiteId: number, newSiteId: number, identityId: string, logPrefix: string = "") {
        try {
            if (oldSiteId === newSiteId) {
                this.infoWithPrefix(logPrefix,
                    `reassignBuiltInNetworkMappings: [${identityId}] Same site (${oldSiteId}), skipping for infraItemId: ${infraData.infraItemId}`
                );
                return;
            }

            this.infoWithPrefix(logPrefix,
                `reassignBuiltInNetworkMappings: [${identityId}] infraItemId: ${infraData.infraItemId}, oldSiteId: ${oldSiteId}, newSiteId: ${newSiteId}`
            );

            // Find old built-in networks (FABRIC + AP_UPLINK) for the old site
            const oldBuiltInNetworks = await this.wiredPortsRepository.execute(
                `SELECT network_id, network_service_type FROM public."Network"
                 WHERE org_id = $1 AND site_id = $2
                   AND is_active = true AND built_in = true
                   AND network_service_type IN ('FABRIC', 'AP_UPLINK')`,
                [infraData.orgId, oldSiteId]
            );

            // Find new built-in networks for the new site
            const newBuiltInNetworks = await this.wiredPortsRepository.execute(
                `SELECT network_id, network_service_type FROM public."Network"
                 WHERE org_id = $1 AND site_id = $2
                   AND is_active = true AND built_in = true
                   AND network_service_type IN ('FABRIC', 'AP_UPLINK')`,
                [infraData.orgId, newSiteId]
            );

            const oldNetworkMap = new Map<string, number>();
            for (const n of (oldBuiltInNetworks as any[]) ?? []) {
                oldNetworkMap.set(n.network_service_type, n.network_id);
            }

            const newNetworkMap = new Map<string, number>();
            for (const n of (newBuiltInNetworks as any[]) ?? []) {
                newNetworkMap.set(n.network_service_type, n.network_id);
            }

            // Reassign each built-in network type
            for (const serviceType of ['FABRIC', 'AP_UPLINK']) {
                const oldNetworkId = oldNetworkMap.get(serviceType);
                const newNetworkId = newNetworkMap.get(serviceType);

                if (!oldNetworkId && !newNetworkId) {
                    this.infoWithPrefix(logPrefix,
                        `reassignBuiltInNetworkMappings: [${identityId}] No ${serviceType} network found for old site (${oldSiteId}) or new site (${newSiteId}), skipping`
                    );
                    continue;
                }

                // Get ports currently mapped to the old network for this infra
                let oldPortIds: number[] = [];
                if (oldNetworkId) {
                    const oldPorts = await this.wiredPortsRepository.execute(
                        `SELECT port_id FROM public."WiredPortNetworkMapping"
                         WHERE infra_item_id = $1 AND network_id = $2`,
                        [infraData.infraItemId, oldNetworkId]
                    );
                    oldPortIds = (oldPorts ?? []).map((p: any) => p.port_id);

                    // Remove old mappings
                    await this.wiredPortsRepository.execute(
                        `DELETE FROM public."WiredPortNetworkMapping"
                         WHERE infra_item_id = $1 AND network_id = $2`,
                        [infraData.infraItemId, oldNetworkId]
                    );
                    this.infoWithPrefix(logPrefix,
                        `reassignBuiltInNetworkMappings: [${identityId}] Removed old ${serviceType} mapping (networkId: ${oldNetworkId}, ports: ${oldPortIds.length}) for infraItemId: ${infraData.infraItemId}`
                    );
                }

                if (!newNetworkId) {
                    this.warnWithPrefix(logPrefix,
                        `reassignBuiltInNetworkMappings: [${identityId}] No ${serviceType} network found for new site (${newSiteId}), cannot reassign for infraItemId: ${infraData.infraItemId}`
                    );
                    continue;
                }

                if (oldPortIds.length > 0) {
                    // preserve the exact port assignments from the old site
                    const values: string[] = [];
                    const params: any[] = [];
                    let idx = 1;
                    for (const portId of oldPortIds) {
                        values.push(`($${idx++}, $${idx++}, $${idx++})`);
                        params.push(infraData.infraItemId, portId, newNetworkId);
                    }
                    await this.wiredPortsRepository.execute(
                        `INSERT INTO public."WiredPortNetworkMapping" (infra_item_id, port_id, network_id)
                         VALUES ${values.join(', ')}
                         ON CONFLICT (infra_item_id, port_id, network_id) DO NOTHING`,
                        params
                    );
                    this.infoWithPrefix(logPrefix,
                        `reassignBuiltInNetworkMappings: [${identityId}] Reassigned ${oldPortIds.length} ports to new ${serviceType} (networkId: ${newNetworkId}) for infraItemId: ${infraData.infraItemId}`
                    );
                }
            }

        } catch (err) {
            // Log but do not throw — built-in network reassignment is secondary to the move operation.
            // A stale/missing mapping is recoverable; failing the primary operation is not.
            this.errorWithPrefix(logPrefix,
                `reassignBuiltInNetworkMappings: [${identityId}] infraItemId: ${infraData.infraItemId} error:`, err
            );
        }
    }

    async clearNetworkMappingsForInfrastructure(infraItemId: number, identityId: string, logPrefix: string = "") {
        try {
            this.infoWithPrefix(logPrefix,
                `clearNetworkMappingsForInfrastructure: [${identityId}] Clearing all network mappings for infraItemId: ${infraItemId}`
            );
            await this.wiredPortsRepository.execute(
                `DELETE FROM public."WiredPortNetworkMapping" WHERE infra_item_id = $1`,
                [infraItemId]
            );
            this.infoWithPrefix(logPrefix,
                `clearNetworkMappingsForInfrastructure: [${identityId}] Successfully cleared network mappings for infraItemId: ${infraItemId}`
            );
        } catch (err) {
            // Log but do not throw — network mapping cleanup is secondary to the move operation.
            this.errorWithPrefix(logPrefix,
                `clearNetworkMappingsForInfrastructure: [${identityId}] infraItemId: ${infraItemId} error:`, err
            );
        }
    }

    async buildSwitchConfig(
        infraObjs: any,
        options: {
            venue: any,
            identityId?: string,
            pushVenueConfig?: boolean,
            logPrefix?: string,
            uptoDateConfig?: boolean,
            profiles?: any,
            publishOnKafka?: boolean,
            updateOnDB?: boolean
        }
    ) {
        const {venue, identityId = '', pushVenueConfig = true, logPrefix = '', uptoDateConfig = false, publishOnKafka = true, updateOnDB = true, profiles} = options;

        try {
            this.infoWithPrefix(logPrefix, `buildSwitchConfig: [${identityId}] [venueId : ${venue.venueId}] [pushVenueConfig:${pushVenueConfig}] infraItemIds : ${infraObjs.map((infra: any) => infra.infraItemId).join(",")}, venueData : ${JSON.stringify(venue)}`);
            const batchProcessInfras = uptoDateConfig ? infraObjs : await this.getSwitchConfig(infraObjs, {venue, identityId, pushVenueConfig, logPrefix, profiles, publishOnKafka, updateOnDB});

            await this.configUtil.batchPushInfraConfiguration(
                batchProcessInfras,
                identityId,
                new Date(),
                logPrefix
            );
        } catch (err) {
            this.errorWithPrefix(logPrefix,
                `buildSwitchConfig: [${identityId}] venueId : ${venue.venueId
                } error :`, err
            );
        }
    }

    async getSwitchConfig(
        infraObjs: any,
        options: {
            venue: any,
            identityId?: string,
            pushVenueConfig?: boolean,
            logPrefix?: string,
            profiles?: any,
            publishOnKafka?: boolean,
            updateOnDB?: boolean
        }
    ) {
        const {venue, identityId = '', pushVenueConfig = true, logPrefix = '', publishOnKafka = true, updateOnDB = true} = options;

        try {
            const infraProfiles = options?.profiles ?? await this.getSwitchProfiles(infraObjs, {venue, identityId, pushVenueConfig, logPrefix});

            var batchProcessInfras = [] as any;

            await PromisePool.withConcurrency(Math.min(infraObjs.length, 10))
                .for(infraObjs)
                .process(async (infraItem: any) => {
                    try {

                        const infraProfile = infraProfiles.find((infraProfile: any) => infraProfile.infraItemId === infraItem.infraItemId);
                        if (!infraProfile) {
                            this.errorWithPrefix(logPrefix,
                                `getSwitchConfig: [${identityId}] [infraItemId:${infraItem.infraItemId
                                }] No profile found`
                            );
                            return;
                        }
                        infraItem.venueId = infraProfile.venueId;
                        let switchProfileData = infraProfile.switchProfileData;
                        let switchProfileId = infraProfile.switchProfileId;

                        infraItem.switchProfileId = switchProfileId;


                        var switchConfig: any;
                        if (venue?.vstack) {
                            // For vstack venues, use switchInfraConfigBuilder directly
                            switchConfig = await this.switchConfigUtil.switchInfraConfigBuilder(infraItem, identityId, logPrefix);
                        } else {
                            // For non-vstack venues, extract profile configuration and use inheritBuilder
                            const typeData = await this.infraModelCache.get(
                                infraItem.infraTypeId
                            );
                            var prfConf = switchProfileData.profileConfiguration.switchProfile.switchModels[
                                infraItem.infraTypeId
                            ];
                            prfConf["services"] = switchProfileData.profileConfiguration.switchProfile.services;
                            switchConfig = await this.switchConfigUtil.inheritBuilder(
                                infraItem,
                                prfConf,
                                typeData,
                                identityId,
                                logPrefix
                            );
                        }
                        let infras = JSON.parse(JSON.stringify(infraItem));
                        infras.operation = OPERATION_GOLDEN;
                        infras.configuration = switchConfig;
                        infras.venueId = venue.venueId;

                        batchProcessInfras.push(infras);

                        if (updateOnDB) {
                            await this.infrastructureRepository.updateById(
                                infraItem.infraItemId,
                                {
                                    venueId: venue.venueId,
                                    configuration: switchConfig,
                                    switchProfileId: venue?.vstack ? 0 : switchProfileData.profileId
                                }
                            );
                        }

                        if (publishOnKafka) {
                            var profileObj = {
                                switchProfileId: venue?.vstack ? 0 : switchProfileData.profileId,
                                switchProfile: venue?.vstack ? "" : switchProfileData.profileName,
                                infraItemIds: [infraItem.infraItemId],
                            }

                            let kafkaKey: string = infraItem?.macAddress ?? infraItem.infraItemId + '';

                            this.cloudEventUtil.profileChange(profileObj, identityId, kafkaKey);
                        }
                    } catch (e) {
                        this.errorWithPrefix(logPrefix,
                            `getSwitchConfig: [${identityId}] [macAddress:${infraItem.macAddress
                            }] Error while pushing the configuration :`, e
                        );
                        return "";
                    }
                });
            batchProcessInfras.sort((a: any, b: any) => b.infraItemId - a.infraItemId);
            return batchProcessInfras;

        } catch (err) {
            this.errorWithPrefix(logPrefix,
                `getSwitchConfig: [${identityId}] venueId : ${venue.venueId
                } error :`, err
            );
        }
    }

    async getSwitchProfiles(
        infraObjs: any,
        options: {
            venue: any,
            identityId?: string,
            pushVenueConfig?: boolean,
            logPrefix?: string
        }
    ) {
        const {venue, identityId = '', pushVenueConfig = true, logPrefix = ''} = options;
        try {
            if (infraObjs?.length === 0) {
                return [];
            }
            this.infoWithPrefix(logPrefix, `getSwitchProfiles: [${identityId}] [venueId : ${venue.venueId}] [pushVenueConfig:${pushVenueConfig}] infraItemIds : ${infraObjs.map((infra: any) => infra.infraItemId).join(",")}, venueData : ${JSON.stringify(venue)}`);

            var profilesInfo = [] as any;

            const knownProfileIds = [];
            if (venue?.switchProfileId) {
                knownProfileIds.push(venue.switchProfileId);
            }
            const venueProfiles = venue?.vstack ? {} : await this.getProfileForVenue([3], {orgId: venue.orgId, identityId, logPrefix, fields: ['*'], knownProfileIds});

            this.infoWithPrefix(logPrefix,
                `getSwitchProfiles: [${identityId}] Profiles on venueId : ${venue.venueId} are : ${Util.stringifyError(venueProfiles)}`
            );
            await PromisePool.withConcurrency(Math.min(infraObjs.length, 10))
                .for(infraObjs)
                .process(async (infraItem: any) => {
                    try {
                        infraItem.venueId = venue.venueId;
                        this.infoWithPrefix(logPrefix, `getSwitchProfiles: [${identityId}] Processing infraItemId : ${infraItem.infraItemId} and switchProfileId : ${infraItem?.switchProfileId} and venue switchProfileId : ${venueProfiles?.switchProfileId}`);
                        let switchProfileData = venueProfiles?.switchProfileData;
                        let switchProfileId = venueProfiles?.switchProfileId;
                        if (!pushVenueConfig) {
                            if (infraItem?.switchProfileId && infraItem.switchProfileId !== venueProfiles?.switchProfileId) {
                                const switchProfile = await this.profileRepository.findOne({
                                    where: {
                                        orgId: venue.orgId,
                                        isActive: true,
                                        profileId: infraItem.switchProfileId,
                                    },
                                });
                                if (switchProfile) {
                                    switchProfileData = switchProfile;
                                    switchProfileId = switchProfile.profileId;
                                }
                            }
                        }



                        profilesInfo.push({
                            infraItemId: infraItem.infraItemId,
                            switchProfileId: venue?.vstack ? 0 : switchProfileId,
                            switchProfile: venue?.vstack ? "" : switchProfileData.profileName,
                            switchProfileData: venue?.vstack ? {} : switchProfileData,
                            venueId: venue.venueId,
                        })
                    } catch (e) {
                        this.errorWithPrefix(logPrefix,
                            `getSwitchProfiles: [${identityId}] [macAddress:${infraItem.macAddress
                            }] Error while getting profile :`, e
                        );
                        return "";
                    }
                });


            return profilesInfo;
        } catch (err) {
            this.errorWithPrefix(logPrefix,
                `getSwitchProfiles: [${identityId}] venueId : ${venue.venueId
                } error :`, err
            );
            throw err;
        }
    }


    /**
     * Processes shell infrastructure mapping by cloning configuration from mapped infrastructure
     * @param shellInfrastructure - The shell infrastructure data
     * @param mapping - The mapping object containing clone information
     * @param identityId - The identity ID for logging
     * @returns Promise<void>
     */
    async processShellInfrastructureMapping(
        shellInfrastructure: any,
        mapping: any,
        identityId: string = "unknown",
        logPrefix: string = ""
    ): Promise<any> {
        let result: any = {};
        try {
            this.infoWithPrefix(logPrefix,
                `processShellInfrastructureMapping: [${identityId}] Processing shell mapping for infraItemId: ${shellInfrastructure.infraItemId}, mapping: ${JSON.stringify(mapping)}`
            );

            if (mapping.action !== "clone") {
                this.warnWithPrefix(logPrefix,
                    `processShellInfrastructureMapping: [${identityId}] Unsupported mapping action: ${mapping.action}`
                );
                return result;
            }

            // Find the source infrastructure to clone from
            const sourceInfrastructure = await this.infrastructureRepository.findOne({
                where: {
                    infraItemId: mapping.infraItemId,
                    macAddress: mapping.macAddress,
                    venueId: mapping.venueId,
                    orgId: mapping.orgId,
                    infraTypeId: mapping.infraTypeId,
                    isActive: true,
                },
            });

            if (!sourceInfrastructure) {
                this.errorWithPrefix(logPrefix,
                    `processShellInfrastructureMapping: [${identityId}] Source infrastructure not found for mapping: ${JSON.stringify(mapping)}`
                );
                return result;
            }

            this.infoWithPrefix(logPrefix,
                `processShellInfrastructureMapping: [${identityId}] Found source infrastructure: ${JSON.stringify(sourceInfrastructure)}`
            );

            // Clone inherit data
            const inheritData = await this.inheritRepository.findOne({
                where: {
                    infraItemId: mapping.infraItemId
                }

            });

            if (inheritData) {
                result.inheritData = {
                    infraItemId: shellInfrastructure.infraItemId,
                    inheritConfiguration: inheritData.inheritConfiguration,
                };
                this.infoWithPrefix(logPrefix, `processShellInfrastructureMapping: [${identityId}] Found inherit records ${JSON.stringify(inheritData.inheritConfiguration)}`);
            } else {
                this.infoWithPrefix(logPrefix, `processShellInfrastructureMapping: [${identityId}] No inherit records found for infraItemId: ${mapping.infraItemId}`);
            }

            const wiredPortData = await this.wiredPortsRepository.find({
                where: {
                    infraItemId: mapping.infraItemId,
                },
                order: ["portId ASC"],
            });
            if (!wiredPortData || wiredPortData.length === 0) {
                this.infoWithPrefix(logPrefix, `processShellInfrastructureMapping: [${identityId}] No wired port data found for infraItemId: ${mapping.infraItemId}`);
            } else {
                result.wiredPortData = wiredPortData.map(port => ({
                    ...port,
                    infraItemId: shellInfrastructure.infraItemId
                }));
            }

            // Clone network data
            const networkData = await this.infraNetworkRepository.find({
                where: {
                    infraItemId: mapping.infraItemId
                },
                fields: ['networkId']
            });

            if (networkData && networkData.length > 0) {
                result.networkData = networkData.map(network => ({
                    networkId: network.networkId,
                    infraItemId: shellInfrastructure.infraItemId,
                    attachDate: new Date(),
                    bands: network.bands ? [...network.bands] : [], // Initialize with existing bands or empty array
                }));

                this.infoWithPrefix(logPrefix,
                    `processShellInfrastructureMapping: [${identityId}] Found ${result.networkData.length} network records`
                );
            } else {
                this.infoWithPrefix(logPrefix, `processShellInfrastructureMapping: [${identityId}] No network records found for infraItemId: ${mapping.infraItemId}`);
            }

            // Clone configuration if available
            if (sourceInfrastructure.configuration) {
                result.infra = {
                    configuration: sourceInfrastructure.configuration,
                    apProfileId: sourceInfrastructure.apProfileId,
                    rfProfileId: sourceInfrastructure.rfProfileId,
                    switchProfileId: sourceInfrastructure.switchProfileId
                };
                this.infoWithPrefix(logPrefix,
                    `processShellInfrastructureMapping: [${identityId}] Found configuration for infraItemId: ${mapping.infraItemId}`
                );
            } else {
                this.infoWithPrefix(logPrefix, `processShellInfrastructureMapping: [${identityId}] No configuration found for infraItemId: ${mapping.infraItemId}`);
            }

            return result;
        } catch (e) {
            this.errorWithPrefix(logPrefix,
                `processShellInfrastructureMapping: [${identityId}] Error processing shell mapping:`, e
            );
            throw e;
        }
    }

    async buildInfraConfig(
        infraObjs: any,
        options: {
            venue: any,
            identityId?: string,
            pushVenueConfig?: boolean,
            logPrefix?: string,
            uptoDateConfig?: boolean,
            profiles?: any,
            publishOnKafka?: boolean,
            updateOnDB?: boolean
        }
    ) {
        const {venue, identityId = '', pushVenueConfig = true, logPrefix = '', uptoDateConfig = false, publishOnKafka = true, updateOnDB = true, profiles} = options;
        try {
            this.infoWithPrefix(logPrefix, `buildInfraConfig: [${identityId}] [venueId : ${venue.venueId}] [pushVenueConfig:${pushVenueConfig}] infraItemIds : ${infraObjs.map((infra: any) => infra.infraItemId).join(",")}, venueData : ${JSON.stringify(venue)}`);
            const batchProcessInfras = uptoDateConfig ? infraObjs : await this.getInfraConfig(infraObjs, {venue, identityId, pushVenueConfig, logPrefix, profiles, publishOnKafka, updateOnDB});

            await this.configUtil.batchPushInfraConfiguration(
                batchProcessInfras,
                identityId,
                new Date(),
                logPrefix
            );
        } catch (err) {
            this.errorWithPrefix(logPrefix,
                `buildInfraConfig: [${identityId}] venueId : ${venue.venueId
                } error :`, err
            );
        }
    }

    async getInfraProfiles(
        infraObjs: any,
        options: {
            venue: any,
            identityId?: string,
            pushVenueConfig?: boolean,
            logPrefix?: string
        }
    ) {
        const {venue, identityId = '', pushVenueConfig = true, logPrefix = ''} = options;
        try {
            if (infraObjs?.length === 0) {
                return [];
            }
            this.infoWithPrefix(logPrefix, `getInfraProfiles: [${identityId}] [venueId : ${venue.venueId}] [pushVenueConfig:${pushVenueConfig}] infraItemIds : ${infraObjs.map((infra: any) => infra.infraItemId).join(",")}, venueData : ${JSON.stringify(venue)}`);

            var profilesInfo = [] as any;

            const knownProfileIds = [];
            if (venue?.rfProfileId) {
                knownProfileIds.push(venue.rfProfileId);
            }
            if (venue?.apProfileId) {
                knownProfileIds.push(venue.apProfileId);
            }
            const venueProfiles = await this.getProfileForVenue([1, 2], {orgId: venue.orgId, identityId, logPrefix, fields: ['*'], knownProfileIds});

            this.infoWithPrefix(logPrefix,
                `getInfraProfiles: [${identityId}] Profiles on venueId : ${venue.venueId} are : ${Util.stringifyError(venueProfiles)}`
            );
            await PromisePool.withConcurrency(Math.min(infraObjs.length, 10))
                .for(infraObjs)
                .process(async (infraItem: any) => {
                    try {
                        infraItem.venueId = venue.venueId;
                        this.infoWithPrefix(logPrefix,
                            `getInfraProfiles: [${identityId}] Processing infraItemId : ${infraItem.infraItemId}
              and apProfileId : ${infraItem?.apProfileId} and rfProfileId : ${infraItem?.rfProfileId}
              and venue apProfileId : ${venueProfiles?.apProfileId} and venue rfProfileId : ${venueProfiles?.rfProfileId}`
                        );
                        let apProfileData = venueProfiles?.apProfileData;
                        let apProfileId = venueProfiles?.apProfileId;
                        let rfProfileData = venueProfiles?.rfProfileData;
                        let rfProfileId = venueProfiles?.rfProfileId;
                        if (!pushVenueConfig) {
                            if (infraItem?.apProfileId && infraItem.apProfileId !== venueProfiles?.apProfileId) {
                                const apProfile = await this.profileRepository.findOne({
                                    where: {
                                        orgId: venue.orgId,
                                        isActive: true,
                                        profileId: infraItem.apProfileId,
                                    },
                                });
                                if (apProfile) {
                                    apProfileData = apProfile;
                                    apProfileId = apProfile.profileId;
                                }
                            }
                            if (infraItem?.rfProfileId && infraItem.rfProfileId !== venueProfiles?.rfProfileId) {
                                const rfProfile = await this.profileRepository.findOne({
                                    where: {
                                        orgId: venue.orgId,
                                        isActive: true,
                                        profileId: infraItem.rfProfileId,
                                    },
                                });
                                if (rfProfile) {
                                    rfProfileData = rfProfile;
                                    rfProfileId = rfProfile.profileId;
                                }
                            }
                        }



                        profilesInfo.push({
                            infraItemId: infraItem.infraItemId,
                            apProfileId: venue?.vstack ? 0 : apProfileId,
                            apProfile: venue?.vstack ? "" : apProfileData.profileName,
                            rfProfileId,
                            rfProfile: rfProfileData.profileName,
                            apProfileData: venue?.vstack ? {} : apProfileData,
                            rfProfileData,
                            venueId: venue.venueId,
                        })
                    } catch (e) {
                        this.errorWithPrefix(logPrefix,
                            `getInfraProfiles: [${identityId}] [macAddress:${infraItem.macAddress
                            }] Error while getting profile :`, e
                        );
                        return "";
                    }
                });


            return profilesInfo;
        } catch (err) {
            this.errorWithPrefix(logPrefix,
                `getInfraProfiles: [${identityId}] venueId : ${venue.venueId
                } error :`, err
            );
            throw err;
        }
    }

    async getInfraConfig(
        infraObjs: any,
        options: {
            venue: any,
            identityId?: string,
            pushVenueConfig?: boolean,
            logPrefix?: string,
            profiles?: any,
            publishOnKafka?: boolean,
            updateOnDB?: boolean
        }
    ) {
        const {venue, identityId = '', pushVenueConfig = true, logPrefix = '', publishOnKafka = true, updateOnDB = true} = options;
        try {
            if (infraObjs?.length === 0) {
                return [];
            }
            const infraProfiles = options?.profiles ?? await this.getInfraProfiles(infraObjs, {venue, identityId, pushVenueConfig, logPrefix});

            var batchProcessInfras = [] as any;

            await PromisePool.withConcurrency(Math.min(infraObjs.length, 10))
                .for(infraObjs)
                .process(async (infraItem: any) => {
                    try {
                        const infraProfile = infraProfiles.find((infraProfile: any) => infraProfile.infraItemId === infraItem.infraItemId);
                        if (!infraProfile) {
                            this.errorWithPrefix(logPrefix,
                                `getInfraConfig: [${identityId}] [infraItemId:${infraItem.infraItemId
                                }] No profile found`
                            );
                            return;
                        }
                        infraItem.venueId = infraProfile.venueId;
                        let apProfileData = infraProfile.apProfileData;
                        let apProfileId = infraProfile.apProfileId;
                        let rfProfileData = infraProfile.rfProfileData;
                        let rfProfileId = infraProfile.rfProfileId;

                        const oldData = await this.createRFAPData(
                            infraItem,
                            rfProfileData,
                            apProfileData,
                            venue,
                            identityId,
                            logPrefix
                        );
                        infraItem.apProfileId = apProfileId;
                        infraItem.rfProfileId = rfProfileId;

                        let apConfig: any;
                        if (venue?.vstack) {
                            // For vstack venues, use apInfraConfigBuilder directly
                            apConfig = await this.apConfigUtil.apInfraConfigBuilder(infraItem, oldData?.rfProfileData, identityId, logPrefix);
                        } else {
                            apConfig = await this.apConfigUtil.infraConfigBuilder(infraItem, oldData?.apProfileData, oldData?.rfProfileData, {identityId, logPrefix});
                        }
                        let infras = _.cloneDeep(infraItem);
                        infras.operation = OPERATION_GOLDEN;
                        infras.configuration = apConfig;
                        infras.venueId = venue.venueId;

                        batchProcessInfras.push(infras);

                        if (updateOnDB) {
                            await this.infrastructureRepository.updateById(
                                infraItem.infraItemId,
                                {
                                    venueId: venue.venueId,
                                    configuration: apConfig,
                                    apProfileId: apProfileId,
                                    rfProfileId: rfProfileId,
                                }
                            );
                        }

                        if (publishOnKafka) {
                            var profileObj = {
                                apProfileId: apProfileId,
                                apProfile: apProfileData.profileName,
                                rfProfileId: rfProfileId,
                                rfProfile: rfProfileData.profileName,
                                infraItemIds: [infraItem.infraItemId],
                                ban: []
                            }

                            let kafkaKey: string = infraItem?.macAddress ?? infraItem.infraItemId + '';

                            this.cloudEventUtil.profileChange(profileObj, identityId, kafkaKey);
                        }
                    } catch (e) {
                        this.errorWithPrefix(logPrefix,
                            `buildInfraConfig: [${identityId}] [macAddress:${infraItem.macAddress
                            }] Error while pushing the configuration :`, e
                        );
                        return "";
                    }
                });

            batchProcessInfras.sort((a: any, b: any) => b.infraItemId - a.infraItemId);

            return batchProcessInfras;
        } catch (err) {
            this.errorWithPrefix(logPrefix,
                `buildInfraConfig: [${identityId}] venueId : ${venue.venueId
                } error :`, err
            );
            throw err;
        }
    }
    async createRFAPData(infraData: any, rfProfile: any, apProfile: any, venue: any, identityId: string, logPrefix: string = "") {
        try {
            var rfProfileData;
            var apProfileData;

            var rfProfileCopy = _.cloneDeep(rfProfile?.profileConfiguration?.rfProfile);
            var apProfileCopy = _.cloneDeep(apProfile?.profileConfiguration?.apProfile);

            rfProfileData = await this.profileUtil.buildRfConfig(
                infraData,
                rfProfileCopy,
                {venue, logPrefix}
            );

            this.infoWithPrefix(logPrefix,
                `createRFAPData: [${identityId}] infraItemId:${infraData.infraItemId} Attached RF Profile Data [ ${JSON.stringify(rfProfileData)} ]`
            );

            if (apProfileCopy) {
                apProfileData = await this.profileUtil.buildApConfig(
                    infraData,
                    apProfileCopy,
                    logPrefix
                );

                this.infoWithPrefix(logPrefix,
                    `createRFAPData: [${identityId}] infraItemId:${infraData.infraItemId} Attached AP Profile Data [ ${JSON.stringify(apProfileData)} ]`
                );
            } else {
                this.infoWithPrefix(logPrefix,
                    `createRFAPData: [${identityId}] infraItemId:${infraData.infraItemId} No apProfile found, skipping buildApConfig`
                );
            }


            return {
                apProfileData: apProfileData,
                rfProfileData: rfProfileData
            };
        } catch (err) {
            this.errorWithPrefix(logPrefix,
                `createRFAPData: [${identityId}] infraItemId:${infraData.infraItemId} error :`, err
            );
        }
    }

    async getProfiles(venueData: any, identityId: string, logPrefix: string = "") {
        try {
            var rfProfileData;
            var rfId;
            var apProfileData;
            var apId;

            if (venueData?.rfProfileId) {
                const rf: any = await this.profileRepository.findOne({
                    where: {
                        orgId: venueData?.orgId,
                        isActive: true,
                        profileId: venueData.rfProfileId,
                    },
                });

                if (rf) {
                    rfProfileData = rf;
                    rfId = rf.profileId;

                    this.infoWithPrefix(logPrefix,
                        `getProfiles: [${identityId}] venueId:${venueData.venueId} Attached RF Profile [ ${rfId} ]`
                    );
                } else {
                    const def: any = await this.profileRepository.findOne({
                        where: {
                            orgId: venueData.orgId,
                            defaultProfile: true,
                            isActive: true,
                            profileTypeId: 2,
                        },
                    });

                    rfProfileData = def;
                    rfId = def?.profileId;

                    this.infoWithPrefix(logPrefix,
                        `getProfiles: [${identityId}] venueId:${venueData.venueId} Default RF Profile Applied [ ${rfId} ]`
                    );
                }
            } else {
                const def: any = await this.profileRepository.findOne({
                    where: {
                        orgId: venueData.orgId,
                        defaultProfile: true,
                        isActive: true,
                        profileTypeId: 2,
                    },
                });

                rfProfileData = def;
                rfId = def?.profileId;

                this.infoWithPrefix(logPrefix,
                    `getProfiles: [${identityId}] venueId:${venueData.venueId} Default RF Profile Applied [ ${rfId} ]`
                );
            }

            if (venueData?.apProfileId) {
                const ap: any = await this.profileRepository.findOne({
                    where: {
                        orgId: venueData.orgId,
                        isActive: true,
                        profileId: venueData.apProfileId,
                    },
                });

                if (ap) {
                    apProfileData = ap;
                    apId = ap.profileId;

                    this.infoWithPrefix(logPrefix,
                        `getProfiles: [${identityId}] venueId:${venueData.venueId} Attached AP Profile [ ${apId} ]`
                    );
                } else {
                    const def: any = await this.profileRepository.findOne({
                        where: {
                            orgId: venueData.orgId,
                            defaultProfile: true,
                            isActive: true,
                            profileTypeId: 1,
                        },
                    });

                    apProfileData = def;
                    apId = def?.profileId;

                    this.infoWithPrefix(logPrefix,
                        `getProfiles: [${identityId}] venueId:${venueData.venueId} Default AP Profile Applied [ ${apId} ]`
                    );
                }
            } else {
                const def: any = await this.profileRepository.findOne({
                    where: {
                        orgId: venueData.orgId,
                        defaultProfile: true,
                        isActive: true,
                        profileTypeId: 1,
                    },
                });

                apProfileData = def;
                apId = def?.profileId;

                this.infoWithPrefix(logPrefix,
                    `getProfiles: [${identityId}] venueId:${venueData.venueId} Default AP Profile Applied [ ${apId} ]`
                );
            }


            return {
                apProfileData: apProfileData,
                rfProfileData: rfProfileData,
                rfProfileId: rfId,
                apProfileId: apId,
            };
        } catch (err) {
            this.errorWithPrefix(logPrefix,
                `getProfiles: [${identityId}] error for venueId:${venueData.venueId} :`, err
            );
        }
    }

    async handleInfraShellDuplication(duplicateOptions: any, infraData: any) {
        this.info(`handling infra shell duplication for infraItemId: ${infraData?.infraItemId}`);

        // Helper: insert infra networks
        const insertInfraNetworks = async (networks: {network_id: number, infra_item_id: number, bands?: string[]}[]) => {
            if (!networks.length) return;

            const placeholders: string[] = [];
            const values: any[] = [];
            let p = 1;

            for (const net of networks) {
                placeholders.push(`($${p++}, $${p++}, $${p++}::text[])`);
                values.push(net.network_id, net.infra_item_id, net.bands ?? []);
            }

            const sql = `INSERT INTO public."InfraNetwork" (network_id, infra_item_id, bands)
                VALUES ${placeholders.join(", ")} ON CONFLICT (network_id, infra_item_id) DO NOTHING;`;

            await this.dataSource.execute(sql, values);
        };

        if (duplicateOptions?.infraNetworks?.length) {
            this.info(`handleInfraShellDuplication: venueId ${infraData?.venueId} inherited networks for duplicated shells: ${JSON.stringify(duplicateOptions?.infraNetworks)}`);

            const uniqueNetworks: any = [...new Map(duplicateOptions?.infraNetworks.map((n: any) => [n.network_id, n])).values()];

            await insertInfraNetworks(uniqueNetworks);
            this.info(`handleInfraShellDuplication: venueId ${infraData?.venueId} updated infras with inherited networks`);
        }
    }
}
