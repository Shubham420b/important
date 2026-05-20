import {authenticate, AuthenticationBindings} from "@loopback/authentication";
import {inject} from "@loopback/core";
import {repository} from "@loopback/repository";
import {
    del,
    get,
    HttpErrors,
    oas,
    param,
    patch,
    post,
    put,
    requestBody,
    response,
    Response,
    RestBindings,
    SchemaObject,
    tags
} from "@loopback/rest";
import Ajv from "ajv";
import {CATEGORY_AP, CATEGORY_SWITCH, compareSpeedDuplex, INHERIT, NUMBER_OF_SSID, OPERATION_CUSTOM_CONFIG, OPERATION_RESYNC, OPERATION_VXLAN, STATUS_DEMO} from "../constants";
import {BaseLogger} from "../logging";
import {customConfigQueryProperty, reSyncQueryProperty, infraItemIdPathProperty, orgIdQueryProperty, portIdQueryProperty, wiredAPPortProperty, wiredSwitchPortProperty, downlinkPortsOf, uplinkPortsOf, findPortByNumber} from "../models";
import {
    vxLanConfigurationProperty,
    vxLanProperty,
} from "../models/approfile";
import {

    InfrastructureRepository,
    InfraTypeRepository,

    OrganizationRepository,
    VenueRepository,
    VStackRepository,
    WiredPortsRepository,
} from "../repositories";
import {OrgUtility} from "../services";
import path from 'path';
import {NetworkRepository} from '../repositories/network.repository';
import {AttachedNetworkRepository} from '../repositories/attached-network.repository';
import {InfraNetworkRepository} from '../repositories/infra-network.repository';
import {ProfileRepository} from '../repositories/profile.repository';
import {InheritRepository} from '../repositories/inherit.repository';
import {InfraPasswordRepository} from '../repositories/infra-password.repository';
import {ConfigUtil} from '../components/util/sevices/config-util.service';
import {deleteNetworkProperty, networkIDPathProperty} from '../models/network';
import {APIClientBindings, APIClientReq, APIClient} from '../components/api-client';
import {CacheBindings, InfraModelCache, VenueCache} from '../components/cache';
import {TipBindings, TipRestAPI} from '../components/tip';
import {UtilBindings, NetworkUtil, InfraProcessUtil, SwitchConfigUtil, ProfileUtil, BackProcessUtil} from '../components/util';
var excel = require("excel4node");
const fs = require("fs");
const ajv = new Ajv();

function getWANStats(object: any, key: any) {
    // Convert target key to lower case for comparison
    const normalizedKey = key.toLowerCase();

    // Iterate over the object keys and compare them with the normalized key
    for (let originalKey in object) {
        if (originalKey.toLowerCase() === normalizedKey) {
            return object[originalKey];  // Return the value corresponding to the original key
        }
    }

    // If the key does not exist, return undefined or a default value
    return undefined;
}

export class InfraConfigController extends BaseLogger {
    constructor(
        @repository(InfrastructureRepository)
        public infrastructureRepository: InfrastructureRepository,
        @repository(OrganizationRepository)
        public organizationRepository: OrganizationRepository,
        @repository(NetworkRepository)
        public networkRepository: NetworkRepository,
        @repository(AttachedNetworkRepository)
        public attachedNetworkRepository: AttachedNetworkRepository,
        @repository(InfraNetworkRepository)
        public infraNetworkRepository: InfraNetworkRepository,
        @repository(ProfileRepository)
        public profileRepository: ProfileRepository,
        @repository(InheritRepository)
        public inheritRepository: InheritRepository,
        @repository(InfraTypeRepository)
        public infraTypeRepository: InfraTypeRepository,
        @repository(InfraPasswordRepository)
        public infraPasswordRepository: InfraPasswordRepository,
        @repository(WiredPortsRepository)
        public wiredPortsRepository: WiredPortsRepository,
        @repository(VenueRepository)
        public venueRepository: VenueRepository,
        @inject(UtilBindings.BACKPROCESS_UTIL) private backProcessUtil: BackProcessUtil,
        @inject(CacheBindings.VENUE_CACHE) private venueCache: VenueCache,
        @inject(UtilBindings.PROFILE_UTIL) private profileUtil: ProfileUtil,
        @inject(TipBindings.REST_API) public tipService: TipRestAPI,
        @inject("services.org-service") private orgUtil: OrgUtility,
        @inject(APIClientBindings.CLIENT_REQ) private apiClientReq: APIClientReq,
        @inject(UtilBindings.NETWORK_UTIL) private networkUtil: NetworkUtil,
        @inject(UtilBindings.INFRA_PROCESS_UTIL) private infraProcessUtil: InfraProcessUtil,
        @inject(UtilBindings.CONFIG_UTIL) private configUtil: ConfigUtil,
        @inject(RestBindings.Http.RESPONSE) protected response: Response,
        @inject(APIClientBindings.CLIENT) private apiClient: APIClient,
        @inject(UtilBindings.SWITCHCONFIG_UTIL) private switchConfigUtil: SwitchConfigUtil,
        @repository(VStackRepository) public vStackRepository: VStackRepository,
        @inject(CacheBindings.INFRA_MODEL_CACHE) private infraModelCache: InfraModelCache,
        @inject(AuthenticationBindings.CURRENT_USER, {optional: true})
        private currentUser: IdentityContext = {} as IdentityContext
    ) {
        super({
            method: currentUser.method,
            identifier: `${currentUser?.tokenType} user:${currentUser?.identityId || "unknown"}`,
            url: currentUser.url,
            os: currentUser.os,
            browser: currentUser.browser,
        });
    }

    private normalizeAPPorts(apResponse: any) {
        const EthernetStatus: Record<string, any> = {};
        const devices: Record<string, any[]> = {};

        const wanLLDP = apResponse.lldpWanInfo || {};
        const lanLLDP = apResponse.lldpLanInfo || {};

        // Helper to extract system name from description
        const extractSystemName = (desc: string): string => {
          if (!desc) return "";
          const match = desc.match(/Name:\s*([^,]+)/i);
          return match ? match[1].trim() : "";
        };


        // Downlink (LAN)
        if (apResponse.downlinkPort) {
          for (const [key, port] of Object.entries<any>(apResponse.downlinkPort)) {
            EthernetStatus[key] = {
              portNumber: `${port.name ?? key}`,
              status: port.status,
              speed: port.speed,
              nativeVLAN: port.nativeVLAN,
              notes:port?.notes ?? "-",
              trunkVLAN: port.trunkVLAN,
              connectedTo: port?.connectedTo ?? "",
              txTraffic: port.txTraffic,
              rxTraffic: port.rxTraffic,
              txDropped: port.txDropped,
              rxDropped: port.rxDropped,
              txPackets: port.txPackets,
              rxPackets: port.rxPackets,
              txRate: port.txRate,
              rxRate: port.rxRate,
              txError: port.errors?.slice(-1)[0]?.tx_error ?? 0,
              rxError: port.errors?.slice(-1)[0]?.rx_error ?? 0
            };

            // LLDP (LAN)
            devices[key] = (lanLLDP[key] || []).map((d: any) => ({
               system_name: extractSystemName(d.system_description),
               system_description: d.system_description,
               chassis_id: d.chassis_id,
               management_ips: (d.management_ips || []).filter(Boolean),
               port_id_description: d.port_id_description
            }));
          }
        }
 // Uplink (WAN)
 if (apResponse.uplinkPort) {
    for (const [key, port] of Object.entries<any>(apResponse.uplinkPort)) {
      EthernetStatus[key] = {
        portNumber: `WAN`,
        status: port.status,
        speed: port.speed,
        nativeVLAN: port.nativeVLAN,
        notes:port?.notes ?? "-",
        connectedTo: port?.connectedTo ?? "",
        trunkVLAN: port.trunkVLAN,
        txTraffic: port.txTraffic,
        rxTraffic: port.rxTraffic,
        txDropped: port.txDropped,
        rxDropped: port.rxDropped,
        txPackets: port.txPackets,
        rxPackets: port.rxPackets,
        txRate: port.txRate,
        rxRate: port.rxRate,
        txError: port.errors?.slice(-1)[0]?.tx_error ?? 0,
        rxError: port.errors?.slice(-1)[0]?.rx_error ?? 0
      };

      // LLDP (WAN)
      devices[key] = (wanLLDP[key] || []).map((d: any) => ({
        system_name: extractSystemName(d.system_description),
        system_description: d.system_description,
        chassis_id: d.chassis_id,
        management_ips: (d.management_ips || []).filter(Boolean),
        port_id_description: d.port_id_description
      }));
    }
  }

    return { EthernetStatus, devices };
}


    @get("/v1/infrastructure/ap/{id}/portconfig", {
        responses: {
            '200': {
                description: "Get wired port configuration for an AP Infrastructure",
                content: {
                    "application/json": {
                        schema: {
                            title: "APPortConfigResponse",
                            type: "object",
                            properties: {
                                infraItemId: {type: "number"},
                                ports: {type: "array", items: wiredAPPortProperty}
                            }
                        },
                    },
                },
            },
        },
        summary: "Get wired port configuration for an access point",
        description: `Retrieves the wired ethernet port configuration for an access point infrastructure item. Returns port details including network mappings, VLAN settings, and port capabilities.

**Key Validations:**
- Infrastructure existence and active status
- Infrastructure must be an access point (AP category)
- Organization validity and venue-level permissions

**Path Parameters:**
- \`id\`: Infrastructure item ID (must be an access point)

**Response:**
- Returns object with:
  - \`infraItemId\`: Infrastructure item identifier
  - \`ports\`: Array of port configuration objects containing:
    - \`portId\`: Port identifier
    - \`portName\`: Port name/label
    - \`role\`: Port role (e.g., 'upstream', 'downstream')
    - \`networks\`: Array of network mappings
    - VLAN and network configuration details
- HTTP Status 200 on success

**Error Responses:**
- \`403\`: Invalid organization or insufficient permissions
- \`404\`: Infrastructure not found or not an access point
- \`500\`: Internal server error`,
    })
    @tags("APIs")
    @authenticate({
        strategy: "auth0-jwt",
        options: {scopes: [PERMISSION.INFRA.VIEW], checkForVenue: true},
    })
    async getApPortConfig(
        @param(infraItemIdPathProperty) id: number,
        @param(orgIdQueryProperty) orgId: number,
        @param(portIdQueryProperty) portId?: number
    ): Promise<any> {
        const identId = this.currentUser?.identityId;

        try {
            this.info(`Params => infrastructure id: ${id}, orgId: ${orgId}, portId: ${portId}`);

            const infra = await this.infrastructureRepository.findOne({
                where: {infraItemId: id, isActive: true, enabled: true, orgId: orgId, status: {nin: ["demo"]}}
            });
            if (!infra) {
                this.error(`Error: No Infra ${id} found`);
                Util.throwCustomError(
                    404,
                    ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
                    ErrorCode.INFRASTRUCTURE_NOT_FOUND
                );
            }

            const validateOrg = await this.orgUtil.verifyParent(orgId);
            if (!validateOrg) {
                this.error(`Error: ${ErrorMessage.INVALID_ORGANIZATION}`);
                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_ORGANIZATION,
                    ErrorCode.INVALID_ORGANIZATION
                );
            }

            this.orgUtil.verifyVenueLevel({
                venueId: infra?.venueId,
                sessionId: orgId,
            });

            const venueData: any = await this.venueCache.get(infra?.venueId!);

            if (venueData?.vstack) {
                const mapInheritValue = (obj: any) => {
                    let inheritValue = {} as any;
                    for (const key in obj) {
                        inheritValue[key + 'InheritValue'] = obj[key];
                    }
                    return inheritValue;
                }

                const wiredPortList = await this.wiredPortsRepository.execute(`
                    with res as (
                        select wp.*,
                            coalesce(wpn.network_id, vpn.network_id) as network_id
                        from "WiredPorts" wp
                        left join "WiredPortNetworkMapping" wpn on (wp.infra_item_id = wpn.infra_item_id and wp.port_id = wpn.port_id)
                        left join lateral (select network_id from "VenueNetworkPortMapping" where venue_id = $2 and infra_type_id = $3 and port_id = wp.port_id limit 1) vpn on (wpn.network_id is null)
                        where wp.infra_item_id = $1
                    )
                    select res.infra_item_id as "infraItemId", res.port_id as "portId", res.port_config as "portConfig", res.port_name as "portName", res.notes as "notes",
                    net.network_service_type as "networkServiceType",
                    coalesce(configuration -> 'wired' -> 'settings' -> 'link', '{}'::json) as link,
                    coalesce(configuration -> 'general' -> 'taggedVlan', '[]'::json) as "taggedVlan",
                    coalesce(configuration -> 'general' -> 'untaggedVlan', null) as vlan
                    from res
                    left join "Network" net on (res.network_id is not null and res.network_id = net.network_id)
                    order by port_id asc`, [id, infra!.venueId, infra!.infraTypeId]);

                const builtInTypesPresent = new Set<string>();
                for (const p of (wiredPortList as any[])) {
                    if ((p.networkServiceType === 'FABRIC' || p.networkServiceType === 'AP_UPLINK')
                        && Array.isArray(p.taggedVlan) && p.taggedVlan.length === 0) {
                        builtInTypesPresent.add(p.networkServiceType);
                    }
                }
                const autoVlanByType = new Map<string, Array<{start: number, end: number}>>();
                for (const t of builtInTypesPresent) {
                    autoVlanByType.set(t, await this.networkUtil.generateAutoVlanForBuiltIn(orgId, t, identId, this.toString()));
                }

                let ports = wiredPortList.map((p: any) => {
                    const isBuiltIn = p.networkServiceType === 'FABRIC' || p.networkServiceType === 'AP_UPLINK';
                    const useAutoVlan = isBuiltIn && Array.isArray(p.taggedVlan) && p.taggedVlan.length === 0;
                    const taggedVlan = useAutoVlan ? (autoVlanByType.get(p.networkServiceType) ?? p.taggedVlan) : p.taggedVlan;
                    let portConfig = {
                        ...p.portConfig,
                        ...mapInheritValue({
                            speed: p.link?.speed,
                            duplex: p.link?.duplex,
                            status: p.link?.enabled,
                            vlan: p.vlan,
                            taggedVlans: taggedVlan,
                        })
                    };
                    return {
                        portId: p.portId,
                        portName: p.portName,
                        portConfig,
                        notes: p.notes ?? null
                    };
                });

                // Filter by portId if provided
                if (portId) {
                    const filteredPorts = ports.filter((p: any) => p.portId === portId);
                    if (filteredPorts.length === 0) {
                        this.error(`Error: Port ${portId} not found for infrastructure ${id}`);
                        Util.throwCustomError(
                            404,
                            ErrorMessage.WIRED_PORT_NOT_FOUND,
                            ErrorCode.WIRED_PORT_NOT_FOUND
                        );
                    }
                    ports = filteredPorts;
                }

                let vstackData: any = await this.vStackRepository.findOne({where: {venueId: venueData.siteId, isActive: true}});
                if (!vstackData) {
                    this.error(`Error: No VStack found for venueId ${venueData.siteId}`);
                    Util.throwCustomError(
                        404,
                        ErrorMessage.VSTACK_NOT_FOUND,
                        ErrorCode.VSTACK_NOT_FOUND
                    );
                }

                let response: any = {
                    infraItemId: id,
                    ports
                }

                if (this.currentUser.isMSPAdmin || this.currentUser.isShastaAdmin) {
                    response.ssh = vstackData?.vStackConfig?.apConfig?.management?.ssh;
                    response.randomPassword = vstackData?.vStackConfig?.apConfig?.management?.randomPassword;
                }

                return response;
            } else {
                const apProfileData: any = await this.profileRepository.findOne({where: {profileId: infra?.apProfileId, isActive: true, orgId: orgId}});
                if (!apProfileData) {
                    this.error(`profileId: ${infra?.apProfileId} Error: No Profile ${infra?.apProfileId} found`);
                    Util.throwCustomError(
                        404,
                        ErrorMessage.PROFILE_NOT_FOUND,
                        ErrorCode.PROFILE_NOT_FOUND
                    );
                }

                const wiredPortList = await this.wiredPortsRepository.find({
                    where: {infraItemId: id},
                    order: ["portId ASC"],
                });
                let tempInheritConfiguration = {} as any;
                const {mapNametoId, mapIdtoName, mapIdtoModifiedName} = this.configUtil.getPortMapping(wiredPortList, infra?.infraCategory!);

                if (wiredPortList.length > 0) {
                    tempInheritConfiguration.Ports = wiredPortList.map((p: any) => {
                        return {
                            name: mapIdtoName[p.portId],
                            ...p.portConfig,
                        };
                    });
                }

                const portNotesMap: Record<number, string> = {};
                wiredPortList.forEach((p: any) => {
                    if (p.notes) portNotesMap[p.portId] = p.notes;
                });

                const mergedConfig = await this.profileUtil.mergeAPProfile(tempInheritConfiguration, apProfileData.profileConfiguration.apProfile.InfraModels[infra?.infraTypeId!], 'InheritValue', this.toString())

                let updatedWiredPortList = mergedConfig?.Ports?.map((p: any) => {
                    const portId = mapNametoId[p.name];
                    return {
                        portId,
                        portName: mapIdtoModifiedName[portId],
                        portConfig: Util._objectWithoutProperties(p, ['name']),
                        notes: portNotesMap[portId] ?? null
                    };
                });

                // Filter by portId if provided
                if (portId) {
                    const filteredPorts = updatedWiredPortList?.filter((p: any) => p.portId === portId);
                    if (!filteredPorts || filteredPorts.length === 0) {
                        this.error(`Error: Port ${portId} not found for infrastructure ${id}`);
                        Util.throwCustomError(
                            404,
                            ErrorMessage.WIRED_PORT_NOT_FOUND,
                            ErrorCode.WIRED_PORT_NOT_FOUND
                        );
                    }
                    updatedWiredPortList = filteredPorts;
                }

                return {
                    infraItemId: id,
                    ports: updatedWiredPortList
                };
            }
        } catch (e) {
            this.error(`Error: ${Util.stringifyError(e)}`);
            Util.throwInternalError(e);
        }
    }

    @patch("/v1/infrastructure/ap/{id}/portconfig", {
        responses: {
            '200': {
                description: "Patch wired port configuration for an Access point Infrastructure",
                content: {
                    "application/json": {
                        schema: {
                            title: "ApPortConfigPatchResponse",
                            type: "object",
                            properties: {
                                infraItemId: {type: "number"},
                                ports: {type: "array", items: wiredAPPortProperty},
                            },
                        },
                    },
                },
            },
        },
        summary: "Update wired port configuration for an access point",
        description: `Partially updates the wired ethernet port configuration for an access point. Allows modifying network assignments, VLAN settings, and port roles without replacing the entire configuration.

**Key Validations:**
- Infrastructure existence and active status
- Infrastructure must be an access point (AP category)
- Organization validity and venue-level permissions
- Port configuration validation

**Path Parameters:**
- \`id\`: Infrastructure item ID (must be an access point)

**Required Fields:**
- \`ports\`: Array of port configurations to update (at least one port required)

**Behavior:**
- Merges provided port configurations with existing settings
- Validates port IDs exist on the device
- Triggers asynchronous configuration push to the device
- Updates database with new port settings

**Response:**
- Returns updated port configuration with:
  - \`infraItemId\`: Infrastructure item identifier
  - \`ports\`: Array of updated port configurations
- HTTP Status 200 on success

**Error Responses:**
- \`400\`: Invalid port configuration or validation failure
- \`403\`: Invalid organization or insufficient permissions
- \`404\`: Infrastructure not found or not an access point
- \`500\`: Internal server error`,
    })
    @tags("APIs")
    @authenticate({
        strategy: "auth0-jwt",
        options: {scopes: [PERMISSION.INFRA.MANAGE], checkForVenue: true},
    })
    async patchAPPortConfig(
        @param(infraItemIdPathProperty) id: number,
        @param(orgIdQueryProperty) orgId: number,
        @requestBody({
            description: "Partial port configuration updates",
            content: {
                "application/json": {
                    schema: {
                        type: "object",
                        required: ["ports"],
                        additionalProperties: false,
                        properties: {
                            ports: {
                                type: "array",
                                minItems: 1,
                                items: wiredAPPortProperty
                            },
                        },
                    },
                },
            },
        })
        body: {ports: Array<{portId: number; portName?: string; portConfig: any}>}
    ): Promise<any> {
        const identId = this.currentUser?.identityId;

        try {
            this.info(`Params => infrastructure id: ${id}, orgId: ${orgId} body: ${JSON.stringify(body)}`);

            const infra = await this.infrastructureRepository.findOne({
                where: {infraItemId: id, isActive: true, enabled: true, orgId: orgId, status: {nin: ["demo"]}}
            });
            if (!infra) {
                this.error(`Error: No Infra ${id} found`);
                Util.throwCustomError(
                    404,
                    ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
                    ErrorCode.INFRASTRUCTURE_NOT_FOUND
                );
            }

            const validateOrg = await this.orgUtil.verifyParent(orgId);
            if (!validateOrg) {
                this.error(`Error: ${ErrorMessage.INVALID_ORGANIZATION}`);
                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_ORGANIZATION,
                    ErrorCode.INVALID_ORGANIZATION
                );
            }

            this.orgUtil.verifyVenueLevel({
                venueId: infra?.venueId,
                sessionId: orgId,
            });

            if (!body || !body?.ports || !Array.isArray(body.ports) || body.ports.length === 0) {
                this.error("Error: Body not sent");
                Util.throwCustomError(
                    400,
                    ErrorMessage.BODY_NOT_SENT,
                    ErrorCode.BODY_NOT_SENT
                );
            }

            const venue = await this.venueRepository.findOne({where: {venueId: infra?.venueId, isActive: true}});
            if(!venue) {
                this.error(`Error: No Venue ${infra?.venueId} found`);
                Util.throwCustomError(
                    404,
                    ErrorMessage.VENUE_NOT_FOUND,
                    ErrorCode.VENUE_NOT_FOUND
                );
            }

            // Pre-validation: feature support and port existence; drop non-existent ports
            const {failures, filteredPorts} = await this.configUtil.validateSwitchPortPatch(identId, infra, body.ports, '');

            let failedPorts = await this.infraProcessUtil.buildWiredPortConfigFromPatch(identId!, id, filteredPorts);

            const updated = await this.wiredPortsRepository.find({
                where: {infraItemId: id},
                order: ["portId ASC"],
            });

            const result = (updated || []).map((p: any) => ({
                portId: p.portId,
                portName: p.portName,
                portConfig: p.portConfig,
                notes: p.notes
            }));

            let response: any = {
                infraItemId: id,
                ports: result,
            }

            const hasValidationFailures = Array.isArray(failures) && failures.length > 0;
            if (hasValidationFailures || failedPorts) {
                let errors = [];
                if (hasValidationFailures) errors.push(...failures);
                if (failedPorts) errors.push(failedPorts);

                response.error = errors;
            }

            this.backProcessUtil.buildInfraConfig([infra], {venue, identityId: identId, pushVenueConfig: false, logPrefix: `patchApPortConfig id:${id}`})

            return response;
        } catch (e) {
            this.error(`Error: ${Util.stringifyError(e)}`);
            Util.throwInternalError(e);
        }
    }


    @get("/v1/infrastructure/switch/{id}/portconfig", {
        responses: {
            '200': {
                description: "Get wired port configuration for a Switch Infrastructure",
                content: {
                    "application/json": {
                        schema: {
                            title: "SwitchPortConfigResponse",
                            type: "object",
                            properties: {
                                infraItemId: {type: "number"},
                                ports: {type: "array", items: wiredSwitchPortProperty}
                            }
                        },
                    },
                },
            },
        },
        summary: "Get wired port configuration for a switch",
        description: `Retrieves the complete wired port configuration for a switch infrastructure item. Returns detailed port settings including network mappings, VLAN configuration, PoE settings, and port capabilities.

**Key Validations:**
- Infrastructure existence and active status
- Infrastructure must be a switch (Switch category)
- Organization validity and venue-level permissions

**Path Parameters:**
- \`id\`: Infrastructure item ID (must be a switch)

**Response:**
- Returns object with:
  - \`infraItemId\`: Infrastructure item identifier
  - \`ports\`: Array of detailed port configuration objects containing:
    - \`portId\`: Port identifier
    - \`portName\`: Port name/label
    - \`role\`: Port role (e.g., 'access', 'trunk', 'uplink')
    - \`networks\`: Array of assigned network IDs
    - \`nativeVlan\`: Native/untagged VLAN ID
    - \`trunkVlans\`: Array of tagged/trunk VLANs
    - PoE settings and status
    - Port capabilities and link status
- HTTP Status 200 on success

**Error Responses:**
- \`403\`: Invalid organization or insufficient permissions
- \`404\`: Infrastructure not found or not a switch
- \`500\`: Internal server error`,
    })
    @tags("APIs")
    @authenticate({
        strategy: "auth0-jwt",
        options: {scopes: [PERMISSION.INFRA.VIEW], checkForVenue: true},
    })
    async getSwitchPortConfig(
        @param(infraItemIdPathProperty) id: number,
        @param(orgIdQueryProperty) orgId: number,
        @param(portIdQueryProperty) portId?: number
    ): Promise<any> {
        const identId = this.currentUser?.identityId;

        try {
            this.info(`Params => infrastructure id: ${id}, orgId: ${orgId}, portId: ${portId}`);

            const infra = await this.infrastructureRepository.findOne({
                where: {infraItemId: id, isActive: true, enabled: true, orgId: orgId, status: {nin: ["demo"]}}
            });
            if (!infra) {
                this.error(`Error: No Infra ${id} found`);
                Util.throwCustomError(
                    404,
                    ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
                    ErrorCode.INFRASTRUCTURE_NOT_FOUND
                );
            }

            const validateOrg = await this.orgUtil.verifyParent(orgId);
            if (!validateOrg) {
                this.error(`Error: ${ErrorMessage.INVALID_ORGANIZATION}`);
                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_ORGANIZATION,
                    ErrorCode.INVALID_ORGANIZATION
                );
            }

            this.orgUtil.verifyVenueLevel({
                venueId: infra?.venueId,
                sessionId: orgId,
            });


            const venueData: any = await this.venueCache.get(infra?.venueId!);

            if (venueData.vstack) {
                const mapInheritValue = (link: any) => {
                    let inheritValue = {} as any;
                    for(const key in link) {
                        inheritValue[key+'InheritValue'] = link[key];
                    }
                    return inheritValue;
                }
                const wiredPortList = await this.wiredPortsRepository.execute(`with res as(select wp.*,wpn.network_id from "WiredPorts" wp
                    left join "WiredPortNetworkMapping" wpn on (wp.infra_item_id = wpn.infra_item_id and wp.port_id = wpn.port_id)
                    where wp.infra_item_id = $1)
                    select res.infra_item_id as "infraItemId", res.port_id as "portId", res.port_config as "portConfig", res.port_name as "portName", res.notes as "notes",
                    net.network_service_type as "networkServiceType",
                    coalesce(configuration -> 'wired' -> 'settings' -> 'link','{}'::json) as link,
					coalesce(configuration -> 'wired' -> 'settings' -> 'poe','{}'::json) as poe,
					coalesce(configuration -> 'wired' -> 'settings' -> 'lldp','{}'::json) as lldp,
					coalesce(vs.vstack_config -> 'switchConfig' -> 'voiceVlan','{}'::jsonb) as "voiceVlan",
					coalesce((configuration -> 'wired' -> 'securitySettings' ->> 'trustedPort')::boolean,false) as "trustedPort",
					coalesce(configuration -> 'wired' -> 'securitySettings' -> 'bpduGuard','{}'::json) as "bpduGuard",
			        coalesce(configuration -> 'wired' -> 'securitySettings' -> 'stormControl','{}'::json) as "stormControl",
					coalesce((configuration -> 'wired' -> 'securitySettings' ->> 'dhcpSnooping')::boolean,false) as "dhcpSnooping",
                    coalesce((configuration -> 'wired' -> 'securitySettings' ->> 'edgePort')::boolean,false) as "edgePort",
					coalesce((configuration -> 'wired' -> 'securitySettings' ->> 'ipSrcGuard')::boolean,false) as "ipSrcGuard",
					coalesce(configuration -> 'general' -> 'taggedVlan','[]'::json) as "taggedVlan",
			        coalesce(configuration -> 'general' -> 'untaggedVlan',null) as vlan

                    from res
                    left join "Network" net on (res.network_id is not null and res.network_id = net.network_id)
                    left join "vstack" vs on (vs.venue_id = $2 and vs.is_active = true)
                    order by port_id asc`, [id, venueData.siteId]);

                const builtInTypesPresent = new Set<string>();
                for (const p of (wiredPortList as any[])) {
                    if ((p.networkServiceType === 'FABRIC' || p.networkServiceType === 'AP_UPLINK')
                        && Array.isArray(p.taggedVlan) && p.taggedVlan.length === 0) {
                        builtInTypesPresent.add(p.networkServiceType);
                    }
                }
                const autoVlanByType = new Map<string, Array<{start: number, end: number}>>();
                for (const t of builtInTypesPresent) {
                    autoVlanByType.set(t, await this.networkUtil.generateAutoVlanForBuiltIn(orgId, t, identId, this.toString()));
                }

                const typeData: any = await this.infraModelCache.get(infra?.infraTypeId!);
                let ports = wiredPortList.map((p: any) => {
                        const isBuiltIn = p.networkServiceType === 'FABRIC' || p.networkServiceType === 'AP_UPLINK';
                        const useAutoVlan = isBuiltIn && Array.isArray(p.taggedVlan) && p.taggedVlan.length === 0;
                        const taggedVlan = useAutoVlan ? (autoVlanByType.get(p.networkServiceType) ?? p.taggedVlan) : p.taggedVlan;
                        let portConfig = {...p.portConfig, ...mapInheritValue({...p.link, poe:p.poe, lldp:p.lldp, voiceVlan:p.voiceVlan, trustedPort:p.trustedPort, bpduGuard:p.bpduGuard, stormControl:p.stormControl, edgePort:p.edgePort, ipSrcGuard:p.ipSrcGuard, taggedVlan, vlan:p.vlan})};
                        if (portConfig.poe && typeof portConfig.poe === 'object' && portConfig?.poe?.["power-limit"] === INHERIT) {
                            const maxPoeLimit = findPortByNumber(typeData, p.portId)?.poeLimit ?? 0;
                            if (maxPoeLimit > 0 && portConfig.poeInheritValue?.["powerLimitMWatt"] > maxPoeLimit) {
                                portConfig.poeInheritValue["powerLimitMWatt"] = maxPoeLimit;
                            }
                        }

                        if(p.dhcpSnooping === false && portConfig.ipSrcGuard == true){
                            portConfig.warnings =   portConfig.warnings || [];
                            portConfig.warnings.push({
                                field: "ipSrcGuard",
                                message: "Traffic blocked. DHCP  Snooping not enabled on this port.",
                            });
                        }

                        return {
                            portId: p.portId,
                            portName: p.portName,
                            portConfig,
                            notes: p.notes ?? null
                        }
                });

                // Filter by portId if provided
                if (portId) {
                    const filteredPorts = ports.filter((p: any) => p.portId === portId);
                    if (filteredPorts.length === 0) {
                        this.error(`Error: Port ${portId} not found for infrastructure ${id}`);
                        Util.throwCustomError(
                            404,
                            ErrorMessage.WIRED_PORT_NOT_FOUND,
                            ErrorCode.WIRED_PORT_NOT_FOUND
                        );
                    }
                    ports = filteredPorts;
                }

                let vstackData:any = await this.vStackRepository.findOne({where: {venueId: venueData.siteId, isActive: true}});

                if(!vstackData) {
                    this.error(`Error: No VStack found for venueId ${venueData.siteId}`);
                    Util.throwCustomError(
                        404,
                        ErrorMessage.VSTACK_NOT_FOUND,
                        ErrorCode.VSTACK_NOT_FOUND
                    );
                }
                let response: any = {
                    infraItemId: id,
                    ports
                }

                if (this.currentUser.isMSPAdmin || this.currentUser.isShastaAdmin) {
                    response.ssh = vstackData?.vStackConfig?.switchConfig?.management?.ssh;
                    response.randomPassword = vstackData?.vStackConfig?.switchConfig?.management?.randomPassword;
                }

                return response
            } else {
                const wiredPortList = await this.wiredPortsRepository.find({
                    where: {infraItemId: id},
                    order: ["portId ASC"],
                });

                const portNotesMap: Record<number, string> = {};
                wiredPortList.forEach((p: any) => {
                    if (p.notes) portNotesMap[p.portId] = p.notes;
                });

                const {mapNametoId, mapIdtoName, mapIdtoModifiedName} = this.configUtil.getPortMapping(wiredPortList, infra?.infraCategory!);

                let tempInheritConfiguration = {} as any;
                if (wiredPortList.length > 0) {
                    tempInheritConfiguration.portsConfiguration = wiredPortList.reduce((acc: any, p: any) => {
                        acc[mapIdtoName[p.portId]] = p.portConfig;
                        acc[mapIdtoName[p.portId]].name = "";
                        return acc;
                    }, {});
                }
                const profileData: any = await this.profileRepository.findOne({
                    where: {
                        profileId: infra?.switchProfileId,
                        isActive: true,
                    },
                });
                if (!profileData) {
                    this.error(`profileId: ${infra?.switchProfileId} Error: No Profile ${infra?.switchProfileId} found`);
                    Util.throwCustomError(
                        404,
                        ErrorMessage.PROFILE_NOT_FOUND,
                        ErrorCode.PROFILE_NOT_FOUND
                    );
                }

                const prfConfig =
                    profileData?.profileConfiguration.switchProfile.switchModels[infra?.infraTypeId!];
                const mergedConfig = await this.switchConfigUtil.mergeConfiguration(
                    tempInheritConfiguration,
                    prfConfig,
                    "InheritValue",
                    identId,
                    this.toString()
                );
                if (Object.keys(mergedConfig?.portsConfiguration || {}).length > 0) {
                    const portConfig = mergedConfig?.portsConfiguration || {};
                    let result = Object.keys(portConfig).map((p: any) => {
                        const portId = mapNametoId[p];
                        return {
                            portId,
                            portName: mapIdtoModifiedName[portId],
                            portConfig: this.switchConfigUtil.flattenVlanConfig(Util._objectWithoutProperties(portConfig[p], ['name'])),
                            notes: portNotesMap[portId] ?? null
                        };
                    });

                    // Filter by portId if provided
                    if (portId) {
                        const filteredPorts = result.filter((p: any) => p.portId === portId);
                        if (filteredPorts.length === 0) {
                            this.error(`Error: Port ${portId} not found for infrastructure ${id}`);
                            Util.throwCustomError(
                                404,
                                ErrorMessage.WIRED_PORT_NOT_FOUND,
                                ErrorCode.WIRED_PORT_NOT_FOUND
                            );
                        }
                        result = filteredPorts;
                    }

                    let response:any = {
                        infraItemId: id,
                        ports: result,
                        switchProfileId: infra?.switchProfileId,
                        profileName: profileData?.profileName,
                    }

                    if (this.currentUser.isMSPAdmin || this.currentUser.isShastaAdmin) {
                        response.ssh = profileData?.profileConfiguration?.switchProfile?.services?.ssh;
                        response.randomPassword = profileData?.profileConfiguration?.switchProfile?.services?.["random-password"]?.enable;
                    }

                    return response;
                }
            }



            return {infraItemId: id, ports: []};
        } catch (e) {
            this.error(`Error: `, e);
            Util.throwInternalError(e);
        }
    }

    @patch("/v1/infrastructure/switch/{id}/portconfig", {
        responses: {
            '200': {
                description: "Patch wired port configuration for a Switch Infrastructure",
                content: {
                    "application/json": {
                        schema: {
                            title: "SwitchPortConfigPatchResponse",
                            type: "object",
                            properties: {
                                infraItemId: {type: "number"},
                                ports: {type: "array", items: wiredSwitchPortProperty},
                            },
                        },
                    },
                },
            },
        },
        summary: "Update wired port configuration for a switch",
        description: `Partially updates the wired port configuration for a switch infrastructure item. Allows modifying network assignments, VLAN settings, port roles, PoE settings, and other port-specific configurations.

**Key Validations:**
- Infrastructure existence and active status
- Infrastructure must be a switch (Switch category)
- Organization validity and venue-level permissions
- Port configuration validation
- Network assignment validation
- VLAN configuration validation

**Path Parameters:**
- \`id\`: Infrastructure item ID (must be a switch)

**Required Fields:**
- \`ports\`: Array of port configurations to update (at least one port required)

**Behavior:**
- Merges provided port configurations with existing settings
- Validates port IDs exist on the device
- Validates network assignments and VLAN configurations
- Updates \`WiredPorts\` and \`WiredPortNetworkMapping\` database tables
- Triggers asynchronous configuration push to the switch
- May trigger cascading updates to connected infrastructure

**Response:**
- Returns updated port configuration with:
  - \`infraItemId\`: Infrastructure item identifier
  - \`ports\`: Array of updated port configurations
- HTTP Status 200 on success

**Error Responses:**
- \`400\`: Invalid port configuration, VLAN conflict, or validation failure
- \`403\`: Invalid organization or insufficient permissions
- \`404\`: Infrastructure not found or not a switch
- \`500\`: Internal server error`,
    })
    @tags("APIs")
    @authenticate({
        strategy: "auth0-jwt",
        options: {scopes: [PERMISSION.INFRA.MANAGE], checkForVenue: true},
    })
    async patchSwitchPortConfig(
        @param(infraItemIdPathProperty) id: number,
        @param(orgIdQueryProperty) orgId: number,
        @requestBody({
            description: "Partial port configuration updates",
            content: {
                "application/json": {
                    schema: {
                        type: "object",
                        required: ["ports"],
                        additionalProperties: false,
                        properties: {
                            ports: {
                                type: "array",
                                minItems: 1,
                                items: wiredSwitchPortProperty
                            },
                        },
                    },
                },
            },
        })
        body: {ports: Array<{portId: number; portName?: string; portConfig: any}>}
    ): Promise<any> {
        const identId = this.currentUser?.identityId;

        try {
            this.info(`Params => infrastructure id: ${id}, orgId: ${orgId} body: ${JSON.stringify(body)}`);

            const infra = await this.infrastructureRepository.findOne({
                where: {infraItemId: id, isActive: true, enabled: true, orgId: orgId, status: {nin: ["demo"]}}
            });
            if (!infra) {
                this.error(`Error: No Infra ${id} found`);
                Util.throwCustomError(
                    404,
                    ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
                    ErrorCode.INFRASTRUCTURE_NOT_FOUND
                );
            }

            const validateOrg = await this.orgUtil.verifyParent(orgId);
            if (!validateOrg) {
                this.error(`Error: ${ErrorMessage.INVALID_ORGANIZATION}`);
                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_ORGANIZATION,
                    ErrorCode.INVALID_ORGANIZATION
                );
            }

            this.orgUtil.verifyVenueLevel({
                venueId: infra?.venueId,
                sessionId: orgId,
            });

            if (!body || !body?.ports || !Array.isArray(body.ports) || body.ports.length === 0) {
                this.error("Error: Body not sent");
                Util.throwCustomError(
                    400,
                    ErrorMessage.BODY_NOT_SENT,
                    ErrorCode.BODY_NOT_SENT
                );
            }

            const venue = await this.venueRepository.findOne({where: {venueId: infra?.venueId, isActive: true}});
            if(!venue) {
                this.error(`Error: No Venue ${infra?.venueId} found`);
                Util.throwCustomError(
                    404,
                    ErrorMessage.VENUE_NOT_FOUND,
                    ErrorCode.VENUE_NOT_FOUND
                );
            }

            // Pre-validation: feature support and port existence; drop non-existent ports
            const {failures, filteredPorts} = await this.configUtil.validateSwitchPortPatch(identId, infra, body.ports, '');

            let failedPorts = await this.infraProcessUtil.buildWiredPortConfigFromPatch(identId!, id, filteredPorts);

            const updated = await this.wiredPortsRepository.find({
                where: {infraItemId: id},
                order: ["portId ASC"],
            });

            const result = (updated || []).map((p: any) => ({
                portId: p.portId,
                portName: p.portName,
                portConfig: p.portConfig,
                notes: p.notes
            }));

            let response: any = {
                infraItemId: id,
                ports: result,
            }

            const hasValidationFailures = Array.isArray(failures) && failures.length > 0;
            if (hasValidationFailures || failedPorts) {
                let errors = [];
                if (hasValidationFailures) errors.push(...failures);
                if (failedPorts) errors.push(failedPorts);

                response.error = errors;
            }

            this.backProcessUtil.buildSwitchConfig([infra], {venue, identityId: identId, pushVenueConfig: false,  logPrefix: `patchSwitchPortConfig id:${id}`})

            return response;
        } catch (e) {
            this.error(`Error: ${Util.stringifyError(e)}`);
            Util.throwInternalError(e);
        }
    }

    async createWorkSheetData(
        file: any,
        sheetName: string,
        headers: string[],
        data: any,
        style: any
    ) {
        var sheet = file.addWorksheet(sheetName);

        const wrapStyle = file.createStyle({
            alignment: {
                wrapText: true,
            },
        });

        const boldStyle = file.createStyle({
            font: {
                bold: true,
            },
        });

        headers.forEach((header: any, index: number) => {
            sheet
                .cell(1, index + 1)
                .string(header)
                .style(style)
                .style(boldStyle);
            if (header == "Description") {
                sheet.column(index + 1).setWidth(130);
            } else if (header == "Tasks" || header == "Pending Task") {
                sheet.column(index + 1).setWidth(60);
            } else if (header == "Operations") {
                sheet.column(index + 1).setWidth(40);
            } else if (header == "Infrastructure") {
                sheet.column(index + 1).setWidth(50);
            } else if (header == "Alarms") {
                sheet.column(index + 1).setWidth(60);
            } else if (header == "VenueAddress") {
                sheet.column(index + 1).setWidth(150);
            } else if (header == "Hierarchical" || header == "Speedtest") {
                sheet.column(index + 1).setWidth(80);
            } else if (header == "Venue" || header == "Venues") {
                sheet.column(index + 1).setWidth(60);
            } else if (header == "Radio 2G") {
                sheet.column(index + 1).setWidth(40);
            } else if (header == "Radio 5G") {
                sheet.column(index + 1).setWidth(40);
            } else if (header == "Radio 6G") {
                sheet.column(index + 1).setWidth(40);
            } else if (header == "Actual Timestamp") {
                sheet.column(index + 1).setWidth(60);
            } else if (header == "LLDP System Name") {
                sheet.column(index + 1).setWidth(50);
            } else if (header == "LLDP System Description") {
                sheet.column(index + 1).setWidth(50);
            } else if (header == "LLDP Chassis ID") {
                sheet.column(index + 1).setWidth(50);
            } else if (header == "LLDP Management IP") {
                sheet.column(index + 1).setWidth(50);
            } else if (header == "LLDP Port ID/Description") {
                sheet.column(index + 1).setWidth(50);
            }  else {
                sheet.column(index + 1).setWidth(20);
            }
        });

        const getColumnIndex = (header: string) => {
            return headers.indexOf(header) + 1;
        };

        var rowIndex = 2;
        for (let i = 0; i < data?.length; i++) {
            for (let j = 0; j < headers?.length; j++) {
                const columnIndex = getColumnIndex(headers[j]);
                const value = data[i][headers[j]];
                if (typeof value === "string") {
                    sheet.cell(rowIndex, columnIndex).string(value).style(style);
                    if (data[i]["Column Name"] == "InfraTypeId") {
                        sheet.cell(rowIndex, columnIndex).string(value).style(wrapStyle);
                    }
                } else if (typeof value === "number") {
                    sheet.cell(rowIndex, columnIndex).number(value).style(style);
                }
            }
            rowIndex = rowIndex + 1;
        }
    }

    private validateFileName(fileName: string) {
        const resolved = path.resolve(process.cwd(), fileName);
        if (resolved.startsWith(process.cwd())) return resolved;
        throw new HttpErrors.BadRequest(`Invalid file name: ${fileName}`);
    }
    formatSpeed(rawSpeed: number | null | undefined): string {
        if (!rawSpeed || typeof rawSpeed !== "number") return "";
        if (rawSpeed >= 1000) {
            return `${(rawSpeed / 1000).toFixed(1).replace(/\.0$/, "")} Gbps`;
        } else {
            return `${rawSpeed} Mbps`;
        }
    }

    formatBytes(bytes: number): string {
        if (bytes === 0 || bytes == null) return "";

        const k = 1024; // use 1000 if you want decimal MB
        const sizes = ["B", "KB", "MB", "GB", "TB"];
        const i = Math.floor(Math.log(bytes) / Math.log(k));
        const value = bytes / Math.pow(k, i);

        return `${value.toFixed(1)} ${sizes[i]}`;
    }

    formatRate(rateBps: number) {
        if (!rateBps) return "";

        const units = ["bps", "Kbps", "Mbps", "Gbps"];
        let unitIndex = 0;

        while (rateBps >= 1024 && unitIndex < units.length - 1) {
            rateBps /= 1024;
            unitIndex++;
        }

        return `${rateBps.toFixed(1)} ${units[unitIndex]}`;
    }

    /**
     * Validates SSH access for Switch infrastructure
     * Checks VStack configuration first, then falls back to profile configuration
     */
    private async validateSwitchSSHAccess(venue: any, profile: any): Promise<void> {
        if (venue?.vstack) {
            const vstackData: any = await this.vStackRepository.findOne({
                where: {venueId: venue?.siteId, isActive: true}
            });

            if (vstackData?.vStackConfig?.switchConfig?.management?.ssh === false) {
                Util.throwCustomError(
                    403,
                    ErrorMessage.INSUFFICIENT_SCOPE,
                    ErrorCode.INSUFFICIENT_SCOPE
                );
            }
        } else {
            if (profile?.profileConfiguration?.switchProfile?.services?.ssh === false) {
                Util.throwCustomError(
                    403,
                    ErrorMessage.INSUFFICIENT_SCOPE,
                    ErrorCode.INSUFFICIENT_SCOPE
                );
            }
        }
    }

    /**
     * Validates SSH access for AP infrastructure
     * Checks if SSH services array is empty
     */
    private validateAPSSHAccess(profile: any): void {
        if (profile?.profileConfiguration?.apProfile?.services?.ssh?.length === 0) {
            Util.throwCustomError(
                403,
                ErrorMessage.INSUFFICIENT_SCOPE,
                ErrorCode.INSUFFICIENT_SCOPE
            );
        }
    }


    async createLegendSheetForInfraList(
        file: any,
        columnArray: string[],
        style: any,
        orgId: Number
    ) {
        var columnInfoArr = ["Column Name", "Description"];
        var columnData = [] as any;

        for (let i = 0; i < columnArray?.length; i++) {
            var obj = {} as any;
            if (columnArray[i] == "Port") {
                obj["Column Name"] = "Port";
                obj["Description"] =
                    "Identifier of the physical switch port (e.g Ethernet1- 1).";
            }
            if (columnArray[i] == "Status") {
                obj["Column Name"] = "Status";
                obj["Description"] =
                    "The current status of the switch port (1.Connected, 2.Disconnected, 3.Warning).";
            }
            if (columnArray[i] == "Speed") {
                obj["Column Name"] = "Speed";
                obj["Description"] = "Current link speed of the port (e.g. 1 Gbps, 2.5 Gbps).";
            }
            if (columnArray[i] == "PoE") {
                obj["Column Name"] = "PoE";
                obj["Description"] = "Power over Ethernet usage — min (actual) and max (limit) power in watts."
            }
            if (columnArray[i] == "Native VLAN") {
                obj["Column Name"] = "Native VLAN";
                obj["Description"] =
                    "Default VLAN used for untagged traffic on a Trunk port.";
            }
            if (columnArray[i] == "Trunk VLAN") {
                obj["Column Name"] = "Trunk VLAN";
                obj["Description"] =
                    "Allowed VLANs on Trunk ports, shown as comma-separated VLAN IDs.";
            }
            if (columnArray[i] === "LLDP System Name") {
                obj["Column Name"] = "LLDP System Name";
                obj["Description"] = "System name advertised by the connected device via LLDP";

            } else if (columnArray[i] === "LLDP System Description") {
                obj["Column Name"] = "LLDP System Description";
                obj["Description"] = "System description information received via LLDP";

            } else if (columnArray[i] === "LLDP Chassis ID") {
                obj["Column Name"] = "LLDP Chassis ID";
                obj["Description"] = "Unique chassis identifier of the connected device obtained via LLDP";

            } else if (columnArray[i] === "LLDP Management IP") {
                obj["Column Name"] = "LLDP Management IP";
                obj["Description"] = "Management IP address of the connected device learned via LLDP";

            } else if (columnArray[i] === "LLDP Port ID/Description") {
                obj["Column Name"] = "LLDP Port ID/Description";
                obj["Description"] = "Port identifier or description of the connected device via LLDP";
            }

            if (columnArray[i] == "Rate Tx") {
                obj["Column Name"] = "Rate Tx";
                obj["Description"] =
                    "Real-time transmitted traffic rate on the port.";
            }
            if (columnArray[i] == "Rate Rx") {
                obj["Column Name"] = "Rate Rx";
                obj["Description"] =
                    "Real-time received traffic rate on the switch port (in Mbps or bps).";
            }
            if (columnArray[i] == "Packets Tx") {
                obj["Column Name"] = "Packets Tx";
                obj["Description"] =
                    "Total number of packets transmitted on the port.";
            }
            if (columnArray[i] == "Packets Rx") {
                obj["Column Name"] = "Packets Rx";
                obj["Description"] =
                    "Total number of packets received on the port.";
            }
            if (columnArray[i] == "Traffic Tx") {
                obj["Column Name"] = "Traffic Tx";
                obj["Description"] =
                    "Total amount of data transmitted from the port.";
            }
            if (columnArray[i] == "Traffic Rx") {
                obj["Column Name"] = "Traffic Rx";
                obj["Description"] =
                    "Total amount of data received by the port.";
            }
            if (columnArray[i] == "Drops Tx") {
                obj["Column Name"] = "Drops Tx";
                obj["Description"] =
                    "Packets dropped during transmission due to congestion or errors";
            }
            if (columnArray[i] == "Drops Rx") {
                obj["Column Name"] = "Drops Rx";
                obj["Description"] =
                    "Packets dropped during reception due to congestion or errors";
            }
            if (columnArray[i] == "Error Tx") {
                obj["Column Name"] = "Error Tx";
                obj["Description"] =
                    "Transmission errors detected while sending packets.";
            }
            if (columnArray[i] == "Error Rx") {
                obj["Column Name"] = "Error Rx";
                obj["Description"] =
                    "Reception errors detected while receiving packets.";
            }
            if (columnArray[i] == "STP State") {
                obj["Column Name"] = "STP State";
                obj["Description"] =
                    "Current Spanning Tree Protocol status of the port (e.g., Forwarding, Discarding).";
            }
            if (columnArray[i] == "Role") {
                obj["Column Name"] = "Role";
                obj["Description"] =
                    "STP-assigned function of the port within the network topology (e.g., Root, Designated, Alternate, Disabled).";
            }
            if (columnArray[i] == "Connected To") {
                obj["Column Name"] = "Connected To";
                obj["Description"] =
                    "Type of device connected to the port (e.g., Access Point, Switch, Router, Server) based on LLDP or CDP information.";
            }
            if (columnArray[i] == "Notes") {
                obj["Column Name"] = "Notes";
                obj["Description"] =
                    "Additional observations or comments about the port status or performance.";
            }

            columnData.push(obj);
        }

        await this.createWorkSheetData(
            file,
            `Column Info`,
            columnInfoArr,
            columnData,
            style
        );
    }


    @get("/v1/infrastructure/{id}/vxlan", {
        responses: {
            '200': {
                description: "VxLAN configuration for an Infrastructure",
                content: {
                    "application/json": {
                        schema: {
                            type: "object",
                            properties: Util._objectWithoutProperties(
                                vxLanConfigurationProperty,
                                []
                            ),
                        },
                    },
                },
            },
        },
        summary: "Get VxLAN configuration for infrastructure",
        description: `Retrieves the VxLAN (Virtual Extensible LAN) configuration for an infrastructure item. VxLAN enables Layer 2 network segments to be extended across Layer 3 networks.

**Key Validations:**
- Infrastructure existence and active status
- Organization validity and venue-level permissions

**Path Parameters:**
- \`id\`: Infrastructure item ID

**Response:**
- Returns VxLAN configuration object with tunnel and overlay network settings
- HTTP Status 200 on success

**Error Responses:**
- \`403\`: Invalid organization or insufficient permissions
- \`404\`: Infrastructure not found
- \`500\`: Internal server error`,
    })
    @tags("APIs")
    @authenticate({
        strategy: "auth0-jwt",
        options: {scopes: [PERMISSION.INFRA.VIEW], checkForVenue: true},
    })
    async getInfraVxLAN(
        @param(infraItemIdPathProperty) id: number
    ): Promise<any> {
        const identId = this.currentUser?.identityId;

        try {
            this.info(`Params => infrastructure id: ${id}`);

            const infra = await this.infrastructureRepository.findOne({
                where: {infraItemId: id, isActive: true, status: {nin: ["demo"]}, enabled: true},
            });
            if (!infra) {
                this.error(`Error: No Infra ${id} found`);

                Util.throwCustomError(
                    404,
                    ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
                    ErrorCode.INFRASTRUCTURE_NOT_FOUND
                );
            }
            const events = await this.orgUtil.verifyParent(infra?.orgId!);

            this.debug(`ValidateOrg result: ${events}`);

            if (!events) {
                this.error(`Error: ${ErrorMessage.INVALID_ORGANIZATION}`);

                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_ORGANIZATION,
                    ErrorCode.INVALID_ORGANIZATION
                );
            }

            const orgData: any = await this.organizationRepository.findOne({
                where: {orgId: infra?.orgId, isActive: true},
                fields: {capabilities: true}
            });
            if (!orgData?.capabilities?.vxlan.ok) {
                this.error(`Error: ${ErrorMessage.NOT_AUTHORIZED}`);

                Util.throwCustomError(
                    403,
                    ErrorMessage.NOT_AUTHORIZED,
                    ErrorCode.NOT_AUTHORIZED
                );
            }

            this.orgUtil.verifyVenueLevel({
                venueId: infra?.venueId,
                sessionId: infra?.orgId,
            });

            return infra?.vxLanConfiguration ? infra.vxLanConfiguration : null;
        } catch (e) {
            this.error(`Error: ${Util.stringifyError(e)}`);
            Util.throwInternalError(e);
        }
    }

    @get("/v1/infrastructure/{id}/radios", {
        responses: {
            '200': {
                description: "Radio capabilities for an Infrastructure",
                content: {
                    "application/json": {
                        schema: {
                            type: "object",
                            properties: {
                                "2G": {type: "boolean"},
                                "5G": {type: "boolean"},
                                "6G": {type: "boolean"},
                            },
                        },
                    },
                },
            },
        },
        summary: "Get radio band capabilities for infrastructure",
        description: `Retrieves the available radio band capabilities for an infrastructure item. Indicates which WiFi bands (2.4GHz, 5GHz, 6GHz) are supported by the device hardware.

**Key Validations:**
- Infrastructure existence and active status
- Organization validity and venue-level permissions

**Path Parameters:**
- \`id\`: Infrastructure item ID

**Response:**
- Returns object with boolean flags for each band:
  - \`2G\`: True if 2.4GHz band is supported
  - \`5G\`: True if 5GHz band is supported
  - \`6G\`: True if 6GHz band is supported (WiFi 6E)
- Derived from infrastructure type capabilities and RF profile configuration
- HTTP Status 200 on success

**Error Responses:**
- \`403\`: Invalid organization or insufficient permissions
- \`404\`: Infrastructure not found
- \`500\`: Internal server error`,
    })
    @tags("APIs")
    @authenticate({
        strategy: "auth0-jwt",
        options: {scopes: [PERMISSION.INFRA.VIEW], checkForVenue: true},
    })
    async infraRadios(@param(infraItemIdPathProperty) id: number): Promise<any> {
        const identId = this.currentUser?.identityId;

        try {
            this.info(`Params => infrastructure id: ${id}`);

            const infra = await this.infrastructureRepository.findOne({
                where: {infraItemId: id, isActive: true, status: {nin: ["demo"]}, enabled: true},
            });
            if (!infra) {
                this.error(`Error: No Infra ${id} found`);

                Util.throwCustomError(
                    404,
                    ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
                    ErrorCode.INFRASTRUCTURE_NOT_FOUND
                );
            }
            const events = await this.orgUtil.verifyParent(infra?.orgId!);

            this.debug(`ValidateOrg result: ${events}`);

            if (!events) {
                this.error(`Error: ${ErrorMessage.INVALID_ORGANIZATION}`);

                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_ORGANIZATION,
                    ErrorCode.INVALID_ORGANIZATION
                );
            }
            this.orgUtil.verifyVenueLevel({
                venueId: infra?.venueId,
                sessionId: infra?.orgId,
            });

            const profileData: any = await this.profileRepository.findOne({
                where: {profileId: infra?.rfProfileId, isActive: true},
            });

            const responseObj = {} as any;
            let finalRespones = {} as any;

            profileData?.profileConfiguration.rfProfile.radios.map((radio: any) => {
                responseObj[radio.band] = radio.enable;
            });
            const sortedKeys = Object.keys(responseObj).sort();
            for (const key of sortedKeys) {
                finalRespones[key] = responseObj[key]
            }

            return finalRespones;
        } catch (e) {
            this.error(`Error: ${Util.stringifyError(e)}`);
            Util.throwInternalError(e);
        }
    }

    @put("/v1/infrastructure/{id}/vxlan", {
        responses: {
            '204': {
                description: "VxLAN Updated for an Infrastructure",
                content: {
                    "application/json": {
                        schema: {
                            type: "object",
                            properties: Util._objectWithoutProperties(
                                vxLanConfigurationProperty,
                                []
                            ),
                        },
                    },
                },
            },
        },
        summary: "Update VxLAN configuration for infrastructure",
        description: `Updates the VxLAN (Virtual Extensible LAN) configuration for an infrastructure item. Configures tunnel endpoints and overlay network settings.

**Key Validations:**
- Infrastructure existence and active status
- Organization validity and venue-level permissions
- VxLAN configuration schema validation

**Path Parameters:**
- \`id\`: Infrastructure item ID

**Required Fields:**
- VxLAN configuration object with tunnel and overlay network settings

**Behavior:**
- Completely replaces existing VxLAN configuration
- Triggers async configuration push to the device
- Updates routing and tunnel configurations

**Response:**
- HTTP Status 204 (No Content) on success

**Error Responses:**
- \`400\`: Invalid VxLAN configuration
- \`403\`: Invalid organization or insufficient permissions
- \`404\`: Infrastructure not found
- \`500\`: Internal server error`,
    })
    @tags("APIs")
    @authenticate({
        strategy: "auth0-jwt",
        options: {scopes: [PERMISSION.INFRA.MANAGE], checkForVenue: true},
    })
    async updateAPofInfra(
        @param(infraItemIdPathProperty) id: number,
        @requestBody({
            description: "VxLAN for an Infrastructure",
            content: {
                "application/json": {
                    schema: {
                        type: "object",
                        additionalProperties: false,
                        required: ["reset"],
                        properties: Util._objectWithProperties(vxLanConfigurationProperty, [
                            "vxlan_evpn",
                            "reset",
                        ]) as SchemaObject,
                    },
                },
            },
        })
        vxLAN: any
    ): Promise<any> {
        const identId = this.currentUser?.identityId;

        try {
            this.info(`Params => infrastructure id: ${id}`);

            const AP = await this.infraModelCache.getInfraTypes(CATEGORY_AP);

            const infra = await this.infrastructureRepository.findOne({
                where: {
                    infraItemId: id,
                    isActive: true,
                    infraTypeId: {inq: AP},
                    status: {nin: [STATUS_DEMO]},
                    enabled: true
                },
            });
            if (!infra) {
                this.error(`Error: No Infra ${id} found`);

                Util.throwCustomError(
                    404,
                    ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
                    ErrorCode.INFRASTRUCTURE_NOT_FOUND
                );
            } else {
                const events = await this.orgUtil.verifyParent(infra?.orgId!, true);

                this.debug(`ValidateOrg result: ${events}`);

                if (!events) {
                    this.error(`Error: ${ErrorMessage.INVALID_ORGANIZATION}`);

                    Util.throwCustomError(
                        403,
                        ErrorMessage.INVALID_ORGANIZATION,
                        ErrorCode.INVALID_ORGANIZATION
                    );
                }

                const orgData: any = await this.organizationRepository.findOne({
                    where: {orgId: infra?.orgId, isActive: true},
                    fields: {capabilities: true}
                });

                if (!orgData?.capabilities?.vxlan.ok) {
                    this.error(`Error: ${ErrorMessage.NOT_AUTHORIZED}`);

                    Util.throwCustomError(
                        403,
                        ErrorMessage.NOT_AUTHORIZED,
                        ErrorCode.NOT_AUTHORIZED
                    );
                }

                this.orgUtil.verifyVenueLevel({
                    venueId: infra.venueId,
                    sessionId: infra.orgId,
                });

                if (vxLAN.reset) {
                    vxLAN = null;
                } else {
                    delete vxLAN.reset;
                    const validateVxLANService = ajv.compile(vxLanProperty);
                    const validService = validateVxLANService(vxLAN.vxlan_evpn);

                    if (!validService) {
                        Util.throwCustomError(
                            422,
                            ErrorMessage.INVALID_VXLAN_BODY,
                            ErrorCode.INVALID_VXLAN_BODY
                        );
                    }
                }


                infra.vxLanConfiguration = vxLAN;
                await this.infrastructureRepository.updateById(infra?.infraItemId, {
                    vxLanConfiguration: vxLAN,
                });

                this.infraProcessUtil.updateInfrastructureConfiguration([infra], OPERATION_VXLAN, CATEGORY_AP, identId, this.toString());
                return vxLAN;
            }
        } catch (e) {
            this.error(`Error: ${Util.stringifyError(e)}`);
            Util.throwInternalError(e);
        }
    }

    @get("/v1/infrastructure/{id}/switchstatistics", {
        responses: {
            '200': {
                description: "Get TIP Statistics of Switch Infrastructure",
                content: {
                    "application/json": {
                        schema: {
                            title: "SwitchDetails",
                            description: "Switch Infrastructure Details",
                            type: "object",
                            properties: {
                                publicIp: {
                                    type: "string",
                                },
                                EthernetStatus: {
                                    type: "object",
                                },
                                devices: {
                                    type: "object",
                                },
                            },
                        },
                    },
                },
            },
        },
        summary: "Get switch port statistics and status",
        description: `Retrieves comprehensive port statistics and status information for a switch infrastructure item. Returns real-time metrics including traffic counters, error rates, PoE status, VLAN configuration, and connected devices.

**Key Validations:**
- Infrastructure existence and active status
- Infrastructure must be a switch
- Organization validity and venue-level permissions

**Path Parameters:**
- \`id\`: Infrastructure item ID (must be a switch)

**Query Parameters:**
- \`columns\`: Comma-separated list of columns to include (e.g., 'Status,Traffic,Errors,Speed,PoE,Native VLAN,Trunk VLAN,TxPackets,RxPackets,TxTraffic,RxTraffic,TxDrops,RxDrops,TxError,RxError,TxRate,RxRate')
- \`interval\`: Time interval in minutes for metrics (5, 30, 60, or 1440; default: 5)
- \`filter\`: Filter by port status ('All', 'Connected', 'POE', 'Errors'; default: 'All')
- \`search\`: Search by port name (partial match)
- \`order\`: Sort order ('ASC' or 'DESC')
- \`orderBy\`: Field to sort by (e.g., 'Port', 'Status', 'Speed', 'Native VLAN', 'Trunk VLAN', 'PoE', etc.)
- \`getCount\`: Boolean flag to get filter counts only (default: false)

**Behavior:**
- Queries TIP (TelecomInfraProject) REST API for real-time switch statistics
- Aggregates metrics over specified time interval
- Applies filtering and sorting to port data
- Returns calculated rates (Tx/Rx Rate) based on interval

**Response:**
- Returns object with:
  - \`publicIp\`: Switch public IP address
  - \`EthernetStatus\`: Port-by-port statistics and status
  - \`devices\`: Connected device information
  - Per-port metrics: packets, traffic, drops, errors, rates, PoE status, VLANs
- HTTP Status 200 on success

**Error Responses:**
- \`403\`: Invalid organization or insufficient permissions
- \`404\`: Infrastructure not found or not a switch
- \`500\`: Internal server error or TIP API unreachable`,
    })
    @tags("APIs")
    @authenticate({
        strategy: "auth0-jwt",
        options: {scopes: [PERMISSION.INFRA.VIEW], checkForVenue: true},
    })
    async getInfrastructureSwitchStatistics(
        @param(infraItemIdPathProperty) id: number,
        @param({
            name: 'columns',
            in: 'query',
            description: 'List of columns with comma seperated [Status, Traffic, Errors, Speed, LoopDetection, Native VLAN, Trunk VLAN, PoE, TxPackets, RxPackets, TxTraffic, RxTraffic, TxDrops, RxDrops, TxError, RxError, TxRate, RxRate ]',
            schema: {type: 'string'},
        })
        columns: string,
        @param({
            name: 'interval',
            in: 'query',
            description: 'Time interval in minutes [5,30,60,1440]',
            schema: {type: 'number', enum: [5, 30, 60, 1440], default: 5},
        })
        interval: number,
        @param({
            name: 'filter',
            in: 'query',
            description: 'filter',
            schema: {type: 'string', enum: ['All', 'Connected', 'POE', 'Errors'], default: 'All'},
        })
        filter: string,
        @param({
            name: 'search',
            in: 'query',
            description: 'Search by port name',
            schema: {type: 'string'},
        })
        search: string,
        @param({
            name: 'order',
            in: 'query',
            description: 'Sorting order',
            schema: {type: 'string', enum: ['DESC', 'ASC']},
        })
        order: string,
        @param({
            name: 'orderBy',
            in: 'query',
            description: 'Sorting key',
            schema: {type: 'string', enum: ['Port', 'Status', 'Speed', 'Native VLAN', 'Trunk VLAN', 'PoE', 'TxPackets', 'RxPackets', 'TxTraffic', 'RxTraffic', 'TxDrops', 'RxDrops', 'TxError', 'RxError', 'TxRate', 'RxRate']},
        })
        orderBy: string,
        @param({
            name: 'getCount',
            in: 'query',
            description: 'Get filter count',
            schema: {type: 'boolean', default: false},
        })
        getCount: boolean
    ): Promise<Object | undefined> {

        const identId = this.currentUser?.identityId;

        try {
            // interval = interval ? interval : 5;
            columns = columns ? columns : 'Port,Status';
            filter = filter ? filter : 'All';
            search = search ? search.trim().toLowerCase() : search
            orderBy = orderBy ? orderBy : 'Port';
            order = order ? order : 'ASC';
            getCount = getCount ? getCount : false;

            this.info(`Params => id: ${id}`);

            const response = await this.infrastructureRepository.findOne({
                where: {infraItemId: id, isActive: true, enabled: true},
            });
            this.debug(`infraRepo findOne response: ${JSON.stringify(response)}`);

            if (!response) {
                this.error(`Error: ${ErrorMessage.INFRASTRUCTURE_NOT_FOUND}`);

                Util.throwCustomError(
                    404,
                    ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
                    ErrorCode.INFRASTRUCTURE_NOT_FOUND
                );
            }

            if (!response?.macAddress) {
                this.error(`Error: Shell Infrastructure ${id} found`);

                Util.throwCustomError(
                    404,
                    ErrorMessage.SHELL_STATISTICS,
                    ErrorCode.SHELL_STATISTICS
                );
            }

            const switchTypes = await this.infraModelCache.getInfraTypes(
                CATEGORY_SWITCH
            );

            if (!switchTypes.includes(response?.infraTypeId!)) {
                this.error(
                    `infraItemId: ${id} Error: ${ErrorMessage.SWITCH_OPERATION}`
                );

                Util.throwCustomError(
                    403,
                    ErrorMessage.SWITCH_OPERATION,
                    ErrorCode.SWITCH_OPERATION
                );
            }

            const validateOrg = await this.orgUtil.verifyParent(
                response?.orgId ? response?.orgId : -1
            );
            this.orgUtil.verifyVenueLevel({
                venueId: response?.venueId,
                sessionId: response?.orgId,
            });
            this.debug(`ValidateOrg result: ${validateOrg}`);
            if (!validateOrg) {
                this.error(`Error: ${ErrorMessage.INVALID_ORGANIZATION}`);

                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_ORGANIZATION,
                    ErrorCode.INVALID_ORGANIZATION
                );
            }

            const inheritRes = await this.inheritRepository.findOne({where: {infraItemId: id}});

            const profileRes: any = await this.profileRepository.findById(response?.switchProfileId);


            var queryparams = `?orgId=${response?.orgId}&columns=${columns}`
            if (interval) {
                queryparams += `&interval=${interval}`
            }
            console.log("queryparams", queryparams)

            // for switch overview page
            if (!interval) {
                columns = `Port, Status, Speed, Native VLAN, Trunk VLAN,Traffic,Errors,PoE`
                //   queryparams = `?orgId=${response?.orgId}&columns=${columns}`
            }

            const portStats = await this.apiClient.interMicroServiceCall({method: 'GET', url: `${process.env.TELEMETRY_URL}/infrastructure/${response?.macAddress}/port-statistics` + queryparams})

            if (portStats.error) {
                this.error(`Error: `, portStats.error);
            } else {
                this.info(`Port statistics response for switch: ${JSON.stringify(portStats.data)}`);
            }

            if (inheritRes != null && profileRes != null) {
                const typeId = response?.infraTypeId as any;
                const prfConfig =
                    profileRes?.profileConfiguration.switchProfile.switchModels[typeId];

                var buildConf = await this.switchConfigUtil.mergeConfiguration(
                    inheritRes?.inheritConfiguration,
                    prfConfig,
                    "InheritValue",
                    identId,
                    this.toString()
                );

                this.info(`Port statistics config response for switch: ${JSON.stringify(buildConf)}`);

                var portsConfig = buildConf?.portsConfiguration;
            }

            let infraTypeRes: any = await this.infraTypeRepository.findById(response?.infraTypeId);
            let uplinkPorts = [] as any;
            uplinkPortsOf(infraTypeRes).forEach((port: any) => {
                uplinkPorts.push(port.portNumber);
            });

            var data = {} as any;
            var tipResponse = portStats.data;
            var finalResponse = {
                EthernetStatus: {},
                devices: {},
                downstream: {}
            } as any;
            var lldp = {} as any;
            var load = {} as any;

            if (!portStats.error) {
                if (tipResponse["linkState"]) {
                    if (tipResponse["linkState"].upstream) {
                        for (let key in tipResponse["linkState"].upstream) {

                            data[key] = {} as any;
                            data[key]['key'] = key;

                            let connectedStatus =
                                tipResponse["linkState"].upstream[key].carrier;

                            if (connectedStatus) {

                                //if (columns?.includes('Status') || filter == 'Connected') {
                                data[key]['status'] = "Connected"
                                //}

                                //if (columns?.includes('Speed')) {
                                data[key]['speed'] = tipResponse["linkState"].upstream[key].speed,
                                    data[key]['duplex'] = tipResponse["linkState"].upstream[key].duplex
                                //}
                            } else {
                                //if (columns?.includes('Status') || filter == 'Connected') {
                                data[key]['status'] = "Disconnected"
                                //}
                                //if (columns?.includes('Speed')) {
                                data[key]['speed'] = null;
                                data[key]['duplex'] = null;
                                //}
                            }

                            if (tipResponse["linkState"].upstream[key]["transceiver-info"]) {
                                let sfpData = tipResponse["linkState"].upstream[key]["transceiver-info"];
                                if (sfpData != undefined) {
                                    data[key]['vendorName'] = sfpData["vendor-name"] || '';
                                    data[key]['partNumber'] = sfpData["part-number"] || 0;
                                    data[key]['temperature'] = sfpData["temperature"] ? parseFloat(parseFloat(sfpData["temperature"]).toFixed(2)) : 0;
                                    data[key]['rxPower'] = sfpData["rx-optical-power"] ? parseFloat(parseFloat(sfpData["rx-optical-power"]).toFixed(2)) : 0;
                                    data[key]['txPower'] = sfpData["tx-optical-power"] ? parseFloat(parseFloat(sfpData["tx-optical-power"]).toFixed(2)) : 0;
                                }
                            }

                            const portConfigData = portsConfig[key];
                            data[key]['name'] = portConfigData?.name || null;
                            data[key]['portNumber'] = parseInt(key.split('Ethernet')[1]) + 1;

                            if (columns?.includes('Native VLAN')) {
                                data[key]['nativeVLAN'] = null;
                                if (portConfigData.vlan == undefined || portConfigData.vlan['inherit'] == true) {
                                    if (portConfigData.vlanProfileValue) {
                                        data[key]['nativeVLAN'] = portConfigData.vlanProfileValue['untaggedVlan'] || null;
                                    }
                                } else if (portConfigData.vlan['inherit'] == undefined || portConfigData.vlan['inherit'] == false) {
                                    data[key]['nativeVLAN'] = portConfigData.vlan['untaggedVlan'] || null;
                                }
                            }

                            if (columns?.includes('Trunk VLAN')) {
                                data[key]['trunkVLAN'] = null;
                                if (portConfigData.vlan == undefined || portConfigData.vlan['inherit'] == true) {
                                    if (portConfigData.vlanProfileValue && portConfigData.vlanProfileValue['mode'] == 'Trunk') {
                                        data[key]['trunkVLAN'] = portConfigData.vlanProfileValue['taggedVlans'] || null;
                                    }
                                } else if (portConfigData.vlan['inherit'] == undefined || portConfigData.vlan['inherit'] == false) {
                                    if (portConfigData.vlan['mode'] == 'Trunk') {
                                        data[key]['trunkVLAN'] = portConfigData.vlan['taggedVlans'] || null;
                                    }
                                }
                            }

                            const portData = portStats?.data?.portsData?.find((item: any) => item.port === key.toLowerCase())
                            // console.log("portData", portData)
                            data[key]['isUplinkPort'] = portData?.isUplinkPort || false;

                            if (columns?.includes('PoE') || filter == 'POE') {data[key]['poe'] = portData?.PoE != undefined ? parseFloat(parseFloat(portData?.PoE).toFixed(2)) : null}
                            if (columns?.includes('TxTraffic')) {data[key]['txTraffic'] = portData?.txTraffic != undefined ? parseInt(portData?.txTraffic) : null}
                            if (columns?.includes('RxTraffic')) {data[key]['rxTraffic'] = portData?.rxTraffic != undefined ? parseInt(portData?.rxTraffic) : null}
                            if (columns?.includes('TxDrops') || filter == 'Errors') {data[key]['txDropped'] = portData?.txDropped != undefined ? parseInt(portData?.txDropped) : null}
                            if (columns?.includes('RxDrops') || filter == 'Errors') {data[key]['rxDropped'] = portData?.rxDropped != undefined ? parseInt(portData?.rxDropped) : null}
                            if (columns?.includes('TxError') || filter == 'Errors') {data[key]['txError'] = portData?.txError != undefined ? parseInt(portData?.txError) : null}
                            if (columns?.includes('RxError') || filter == 'Errors') {data[key]['rxError'] = portData?.rxError != undefined ? parseInt(portData?.rxError) : null}
                            if (columns?.includes('TxPackets')) {data[key]['txPackets'] = portData?.txPackets != undefined ? parseInt(portData?.txPackets) : null}
                            if (columns?.includes('RxPackets')) {data[key]['rxPackets'] = portData?.rxPackets != undefined ? parseInt(portData?.rxPackets) : null}
                            if (columns?.includes('TxRate')) {data[key]['txRate'] = portData?.txRate != undefined ? portData?.txRate : null}
                            if (columns?.includes('RxRate')) {data[key]['rxRate'] = portData?.rxRate != undefined ? portData?.rxRate : null}
                            if (columns?.includes('Traffic')) {data[key]['traffic'] = portData?.traffic != undefined ? portData?.traffic : null}
                            if (columns?.includes('Errors')) {data[key]['errors'] = portData?.errors != undefined ? portData?.errors : null}
                            if (columns?.includes('LoopDetection')) {data[key]['loopDetection'] = portData?.loopDetection != undefined ? portData?.loopDetection : null}
                        }
                    }
                }

                if (tipResponse["lldpPeers"]) {
                    if (tipResponse["lldpPeers"].upstream) {
                        for (let key in tipResponse["lldpPeers"].upstream) {
                            load[key] = tipResponse["lldpPeers"].upstream[key];
                        }
                    }
                }

                if (tipResponse["lldpPeers"]) {
                    if (tipResponse["lldpPeers"].downstream) {
                        for (let key in tipResponse["lldpPeers"].downstream) {
                            lldp[key] = tipResponse["lldpPeers"].downstream[key];
                        }
                    }
                }

                if (tipResponse["publicIp"]) {
                    finalResponse.publicIp = tipResponse["publicIp"];
                } else {
                    finalResponse.publicIp = "Unavailable";
                }

                // Inline helper to reset port stats
                const resetPortStats = (data: any, key: string, columns: string[]) => {
                    columns = columns.map(col => col.trim());
                    if (columns?.includes('TxPackets')) {data[key]['txPackets'] = 0}
                    if (columns?.includes('RxPackets')) {data[key]['rxPackets'] = 0}
                    if (columns?.includes('TxRate')) {data[key]['txRate'] = 0}
                    if (columns?.includes('RxRate')) {data[key]['rxRate'] = 0}
                    if (columns?.includes('TxTraffic')) {data[key]['txTraffic'] = 0}
                    if (columns?.includes('RxTraffic')) {data[key]['rxTraffic'] = 0}
                    if (columns?.includes('TxDrops')) {data[key]['txDropped'] = 0}
                    if (columns?.includes('RxDrops')) {data[key]['rxDropped'] = 0}
                    if (columns?.includes('TxError')) {data[key]['txError'] = 0}
                    if (columns?.includes('RxError')) {data[key]['rxError'] = 0}
                    if (columns?.includes('PoE')) {data[key]['poe'] = 0}
                    if (columns?.includes('Traffic')) {data[key]['traffic'] = []}
                    if (columns?.includes('Errors')) {data[key]['errors'] = []}
                    if (columns?.includes('LoopDetection')) {data[key]['loopDetection'] = {}}
                };

                let conf: any = response?.configuration;

                if (conf?.ethernet) {
                    conf.ethernet.map((eth: any) => {
                        let obj = {
                            name: eth["select-ports"][0],
                            status: eth.enabled,
                            speed: eth.speed ? eth.speed : "Auto",
                            duplex: eth.duplex ? eth.duplex : "Auto",
                        };

                        for (let key in data) {
                            if (obj.name == key) {
                                if (obj.status == false) {
                                    data[key].status = "Blocked";
                                    resetPortStats(data, key, columns.split(','));
                                } else if (data[key].status == "Disconnected") {
                                    data[key].status = "Disconnected";
                                    resetPortStats(data, key, columns.split(','));
                                } else if (obj.speed == "Auto") {
                                    if (
                                        data[key].status == "Connected" &&
                                        (data[key].speed < compareSpeedDuplex.speed ||
                                            data[key].duplex != compareSpeedDuplex.duplex)
                                        && !uplinkPorts?.includes(data[key].portNumber)
                                    ) {
                                        data[key].status = "Warning";
                                        let speedValue = `${compareSpeedDuplex.speed / 1000} Gbps`
                                        if (compareSpeedDuplex.speed < 1000) {
                                            speedValue = `${compareSpeedDuplex.speed} Mbps`
                                        }
                                        if (data[key].speed < compareSpeedDuplex.speed && data[key].duplex != compareSpeedDuplex.duplex) {
                                            data[key]['warningReason'] = `Operational speed is less than ${speedValue} and duplex is not ${compareSpeedDuplex.duplex}`
                                        } else if (data[key].speed < compareSpeedDuplex.speed) {
                                            data[key]['warningReason'] = `Operational speed is less than ${speedValue}`
                                        } else if (data[key].duplex != compareSpeedDuplex.duplex) {
                                            data[key]['warningReason'] = `Operational duplex is not ${compareSpeedDuplex.duplex}`
                                        }
                                    } else {
                                        data[key].status = "Connected";
                                    }
                                } else if (
                                    data[key].status == "Connected" &&
                                    (data[key].speed < obj.speed ||
                                        data[key].duplex != obj.duplex)
                                    && !uplinkPorts?.includes(data[key].portNumber)
                                ) {
                                    data[key].status = "Warning";
                                    let speedValue = `${obj.speed / 1000} Gbps`
                                    if (obj.speed < 1000) {
                                        speedValue = `${obj.speed} Mbps`
                                    }
                                    if (data[key].speed < obj.speed && data[key].duplex != obj.duplex) {
                                        data[key]['warningReason'] = `Operational speed is less than ${speedValue} and duplex is not ${obj.duplex}`
                                    } else if (data[key].speed < obj.speed) {
                                        data[key]['warningReason'] = `Operational speed is less than ${speedValue}`
                                    } else if (data[key].duplex != obj.duplex) {
                                        data[key]['warningReason'] = `Operational duplex is not ${obj.duplex}`
                                    }
                                } else {
                                    data[key].status = "Connected";
                                }

                                if (!interval && data[key].status == "Disconnected") {
                                    data[key].poe = 0;
                                }
                            }
                        }
                    });
                }

                finalResponse.EthernetStatus = data;
                finalResponse.devices = load;
                finalResponse.downstream = lldp;

                if (filter != 'All') {
                    finalResponse.EthernetStatus = Object.fromEntries(
                        Object.entries(finalResponse.EthernetStatus).filter(([key, value]) => {
                            const port = value as any;
                            if (filter == 'Connected') return port.status === "Connected"
                            if (filter == 'POE') return port.poe > 0
                            if (filter == 'Errors') return (port.txError > 0 || port.rxError > 0 || port.txDropped > 0 || port.rxDropped > 0)
                        }
                        )
                    );
                }

                if (search) {
                    const isNumericSearch = /^\d+$/.test(search);
                    const searchNumber = parseInt(search, 10);

                    const sortedEntries = Object.entries(finalResponse.EthernetStatus).sort(([keyA, valueA], [keyB, valueB]) => {
                        const numA = (valueA as any).portNumber;
                        const numB = (valueB as any).portNumber;
                        return numA - numB;
                    });

                    let foundNext = false;
                    finalResponse.EthernetStatus = Object.fromEntries(
                        sortedEntries.filter(([key, value]) => {
                            const portName = (value as any).name?.toLowerCase();
                            const portNumber = (value as any).portNumber;

                            if (isNumericSearch) {
                                if (portName && portName.includes(search)) {
                                    return true;
                                }

                                if (portNumber !== null) {
                                    if (portNumber === searchNumber || (!foundNext && portNumber > searchNumber)) {
                                        foundNext = true;
                                        return true;
                                    }
                                }

                                return false;
                            } else {
                                return portName?.includes(search.toLowerCase());
                            }
                        })
                    );
                }

                finalResponse.EthernetStatus = this.switchConfigUtil.sortEthernetStatus(orderBy, order, finalResponse.EthernetStatus);

                let index = 0;
                Object.entries(finalResponse.EthernetStatus).forEach(([key, value]) => {
                    (value as any)['index'] = index;
                    index++;
                });

                if (getCount == true) {
                    var count = {
                        "All": Object.keys(data)?.length ? Object.keys(data)?.length : 0,
                        "Connected": 0,
                        "POE": 0,
                        "Errors": 0
                    }

                    Object.entries(data).forEach(([key, value]) => {
                        const port = value as any;
                        if (port.status === "Connected") count.Connected++;
                        if (port.poe > 0) count.POE++;
                        if (port.txError > 0 || port.rxError > 0 || port.txDropped > 0 || port.rxDropped > 0) count.Errors++;
                    });

                    finalResponse.count = count;
                }
            }
            return finalResponse;
        } catch (e) {
            this.error(`Error: ${Util.stringifyError(e)}`);
            Util.throwInternalError(e);
        }
    }

    @get("/v1/infrastructure/{id}/ports", {
        responses: {
            '200': {
                description: "Port status and LLDP information for AP",
                content: {
                    "application/json": {
                        schema: {
                            type: "object",
                            properties: {
                                uplinkPort: {type: "object"},
                                downlinkPort: {type: "object"},
                                lldpInformation: {type: "object"},
                                lldpWanInfo: {type: "object"},
                                lldpLanInfo: {type: "object"},
                            },
                        },
                    },
                },
            },
        },
        summary: "Get port status and LLDP info for access point",
        description: `Retrieves detailed port status, link state, and LLDP (Link Layer Discovery Protocol) information for an access point's wired ethernet ports. Provides visibility into uplink/downlink connectivity and neighboring devices.

**Key Validations:**
- Infrastructure existence and active status
- Infrastructure must be an access point
- Organization validity and venue-level permissions

**Path Parameters:**
- \`id\`: Infrastructure item ID (must be an access point)

**Behavior:**
- Queries TIP REST API for real-time link state and LLDP peer information
- Parses ethernet configuration from infrastructure settings
- Identifies uplink and downlink ports based on configuration
- Aggregates LLDP neighbor discovery data

**Response:**
- Returns object with:
  - \`uplinkPort\`: Uplink port status, link state, and configuration
  - \`downlinkPort\`: Downlink port status, link state, and configuration
  - \`lldpInformation\`: General LLDP discovery data
  - \`lldpWanInfo\`: LLDP information for WAN-side connections
  - \`lldpLanInfo\`: LLDP information for LAN-side connections
- Each port object includes link state, speed, duplex, and LLDP peer details
- HTTP Status 200 on success

**Error Responses:**
- \`403\`: Invalid organization or insufficient permissions
- \`404\`: Infrastructure not found or not an access point
- \`500\`: Internal server error or TIP API unreachable`,
    })
    @tags("APIs")
    @authenticate({
        strategy: "auth0-jwt",
        options: {scopes: [PERMISSION.INFRA.VIEW], checkForVenue: true},
    })
    async portStatusOfAP(
        @param(infraItemIdPathProperty) id: number
    ): Promise<any> {
        const identId = this.currentUser?.identityId;

        try {
            this.info(`Params => infrastructure id: ${id}`);

            const AP = await this.infraModelCache.getInfraTypes(CATEGORY_AP);

            const infra = await this.infrastructureRepository.findOne({
                where: {
                    infraItemId: id,
                    isActive: true,
                    enabled: true
                },
            });
            if (!infra) {
                this.error(`Error: No Infra ${id} found`);

                Util.throwCustomError(
                    404,
                    ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
                    ErrorCode.INFRASTRUCTURE_NOT_FOUND
                );
            }

            if (!infra?.macAddress) {
                this.error(`Error: Shell Infrastructure ${id} found`);

                Util.throwCustomError(
                    404,
                    ErrorMessage.SHELL_STATISTICS,
                    ErrorCode.SHELL_STATISTICS
                );
            }

            if (!AP.includes(infra?.infraTypeId!)) {
                this.error(
                    `infraItemId: ${id} Error: ${ErrorMessage.AP_OPERATION}`
                );

                Util.throwCustomError(
                    403,
                    ErrorMessage.AP_OPERATION,
                    ErrorCode.AP_OPERATION
                );
            }

            const events: any = await Promise.all([
                this.infraModelCache.get(infra?.infraTypeId || 0),
                this.orgUtil.verifyParent(infra?.orgId!),
            ]);

            this.debug(`ValidateOrg result: ${events[1]}`);

            if (!events[1]) {
                this.error(`Error: ${ErrorMessage.INVALID_ORGANIZATION}`);

                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_ORGANIZATION,
                    ErrorCode.INVALID_ORGANIZATION
                );
            }

            if (!events[0]) {
                this.error(`Error: ${ErrorMessage.INFRATYPE_NOT_FOUND}`);

                Util.throwCustomError(
                    404,
                    ErrorMessage.INFRATYPE_NOT_FOUND,
                    ErrorCode.INFRATYPE_NOT_FOUND
                );
            }

            this.orgUtil.verifyVenueLevel({
                venueId: infra?.venueId,
                sessionId: infra?.orgId,
            });

            var queryparams = `?orgId=${infra?.orgId}`

            const stats = await this.apiClient.interMicroServiceCall({method: 'GET', url: `${process.env.TELEMETRY_URL}/infrastructure/${infra?.macAddress}/port-statistics` + queryparams})

            this.info(`Response of Telemetry => ${JSON.stringify(stats)}`);

            var tipResponse = stats.data;
            var uplinkPort = {} as any;

            var downlinkPort = {} as any;
            var lldpInformation = {} as any;
            var lldpWanInfo = [] as any;
            var lldpLanInfo = {} as any;


            const downlinkSpecs = downlinkPortsOf(events[0]);
            const uplinkSpecs   = uplinkPortsOf(events[0]);
            const maxSpeed        = downlinkSpecs[0]?.speed ?? 0;
            const upLinkMaxSpeed  = uplinkSpecs[0]?.speed ?? 0;

            if (tipResponse["linkState"]) {
                if (
                    tipResponse["linkState"].upstream &&
                    uplinkSpecs.length > 0
                ) {
                    let i = 1;
                    for (let key in tipResponse["linkState"].upstream) {
                        let connectedStatus =
                            tipResponse["linkState"].upstream[key].carrier;

                        if (connectedStatus) {
                            uplinkPort[`WAN${i}`] = {
                                status: "Connected",
                                speed: tipResponse["linkState"].upstream[key].speed,
                                duplex: tipResponse["linkState"].upstream[key].duplex,
                            };
                        } else {
                            uplinkPort[`WAN${i}`] = {
                                status: "Disconnected",
                            };
                        }

                        i++;
                    }
                }

                if (
                    tipResponse["linkState"].downstream &&
                    downlinkSpecs.length > 0
                ) {
                    let i = 1;
                    for (let key in tipResponse["linkState"].downstream) {
                        let connectedStatus =
                            tipResponse["linkState"].downstream[key].carrier;

                        if (connectedStatus) {
                            downlinkPort[`LAN${i}`] = {
                                status: "Connected",
                                speed: tipResponse["linkState"].downstream[key].speed,
                                duplex: tipResponse["linkState"].downstream[key].duplex,
                            };
                        } else {
                            downlinkPort[`LAN${i}`] = {
                                status: "Disconnected",
                            };
                        }

                        i++;
                    }
                }
            }

            let conf: any = infra?.configuration;
            var ports = [] as any;

            if (Object.keys(downlinkPort).length == 1) {
                downlinkPort["LAN"] = downlinkPort["LAN1"];
                delete downlinkPort["LAN1"];
            }

            if (conf?.ethernet) {
                conf.ethernet.map((eth: any) => {
                    let obj = {
                        name: eth["select-ports"][0],
                        status: eth.enabled,
                        speed: eth.speed ? eth.speed : "Auto",
                        duplex: eth.duplex ? eth.duplex : "Auto",
                    };

                    for (let key in downlinkPort) {
                        if (obj.name == key || (obj.name == "LAN1" && key == "LAN")) {
                            if (obj.status == false) {
                                downlinkPort[key].status = "Blocked";
                            } else if (downlinkPort[key].status == "Disconnected") {
                                downlinkPort[key].status = "Disconnected";
                            } else if (obj.speed == "Auto") {
                                if (
                                    downlinkPort[key].status == "Connected" &&
                                    (downlinkPort[key].speed < compareSpeedDuplex.speed ||
                                        downlinkPort[key].duplex != compareSpeedDuplex.duplex)
                                ) {
                                    downlinkPort[key].status = "Warning";
                                } else {
                                    downlinkPort[key].status = "Connected";
                                }
                            } else if (
                                downlinkPort[key].status == "Connected" &&
                                (downlinkPort[key].speed < obj.speed ||
                                    downlinkPort[key].duplex != obj.duplex)
                            ) {
                                downlinkPort[key].status = "Warning";
                            } else {
                                downlinkPort[key].status = "Connected";
                            }
                        }
                    }
                });
            }

            if (conf.services.lldp) {
                lldpInformation = conf.services.lldp;
            }

            for (let key in uplinkPort) {
                if (
                    uplinkPort[key].status == "Connected" &&
                    (uplinkPort[key].speed < compareSpeedDuplex.speed ||
                        uplinkPort[key].duplex != compareSpeedDuplex.duplex)
                ) {
                    uplinkPort[key].status = "Warning";
                }
            }

            if (tipResponse["lldpPeers"]) {
                if (tipResponse["lldpPeers"].upstream) {

                    lldpWanInfo = getWANStats(tipResponse["lldpPeers"].upstream, "WAN");
                }
            }

            if (tipResponse["lldpPeers"]) {
                if (tipResponse["lldpPeers"]?.downstream) {
                    for (let key in tipResponse["lldpPeers"]?.downstream) {
                        lldpLanInfo[key] = tipResponse["lldpPeers"]?.downstream[key];
                    }
                }
            }

            return {uplinkPort, downlinkPort, lldpInformation, lldpWanInfo, lldpLanInfo};
        } catch (e) {
            this.error(`Error: ${Util.stringifyError(e)}`);
            Util.throwInternalError(e);
        }
    }

    @put("/v1/infrastructure/{id}/network/{networkId}", {
        responses: {
            '204': {
                description: "Add Network to an Infrastructure",
            },
        },
        summary: "Attach a network to an infrastructure item",
        description: `Attaches a wireless network to a specific infrastructure item (access point). Validates SSID limits and creates the network-infrastructure association.

**Key Validations:**
- Infrastructure existence, active status, and enabled state
- Network existence and active status
- Organization matching between infrastructure and network
- Organization validity and venue-level permissions
- Network not already attached to the venue
- Network not already attached to the infrastructure
- SSID limit validation (max ${NUMBER_OF_SSID} per infrastructure)

**Path Parameters:**
- \`id\`: Infrastructure item ID
- \`networkId\`: Network ID to attach

**Query Parameters:**
- \`orgId\`: Organization ID (**required**)

**Behavior:**
- Unassigns any conflicting same-name networks before attaching
- Creates \`InfraNetwork\` association record
- Triggers asynchronous configuration push to the infrastructure
- Does not affect venue-level network attachments

**Response:**
- HTTP Status 204 (No Content) on success

**Error Responses:**
- \`403\`: Invalid organization or insufficient permissions
- \`404\`: Infrastructure or network not found
- \`405\`: Maximum SSID limit exceeded
- \`409\`: Network already attached to venue or infrastructure
- \`500\`: Internal server error`,
    })
    @tags("APIs")
    @authenticate({
        strategy: "auth0-jwt",
        options: {scopes: [PERMISSION.NETWORK.MANAGE], checkForVenue: true},
    })
    async addNetworkToInfra(
        @param(infraItemIdPathProperty) id: number,
        @param(networkIDPathProperty) networkId: number,
        @param(orgIdQueryProperty) orgId: number
    ): Promise<any> {
        const identId = this.currentUser?.identityId;

        try {
            this.info(`Request Body InfraItemId : ${id} NetworkId : ${networkId} orgId: ${orgId}`);

            var presentCheck = await Promise.all([
                this.infrastructureRepository.findOne({
                    where: {infraItemId: id, isActive: true, orgId: orgId, enabled: true},
                }),
                this.networkRepository.findOne({
                    where: {networkId: networkId, isActive: true, orgId: orgId},
                }),
            ]);

            if (!presentCheck[0]) {
                this.error(`Error: Infrastructure is not present in the system`);

                Util.throwCustomError(
                    404,
                    ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
                    ErrorCode.INFRASTRUCTURE_NOT_FOUND
                );
            }

            if (!presentCheck[1]) {
                this.error(`Error:  Network is not present in the system`);

                Util.throwCustomError(
                    404,
                    ErrorMessage.NETWORK_NOT_FOUND,
                    ErrorCode.NETWORK_NOT_FOUND
                );
            }

            const networkAttached = await Promise.all([
                this.attachedNetworkRepository.findOne({
                    where: {networkId: networkId, venueId: presentCheck[0]?.venueId},
                }),
                this.attachedNetworkRepository.find({
                    where: {venueId: presentCheck[0]?.venueId},
                }),
                this.infraNetworkRepository.findOne({
                    where: {infraItemId: id, networkId: networkId}
                }),
                this.infraNetworkRepository.find({
                    where: {infraItemId: id}
                })
            ]);

            if (networkAttached[0]) {
                this.error(
                    `Venue ${presentCheck[0]?.venueId} already attached to network`
                );

                Util.throwCustomError(
                    409,
                    ErrorMessage.VENUE_ATTACH_NETWORK,
                    ErrorCode.VENUE_ATTACH_NETWORK
                );
            }

            if (networkAttached[2]) {
                this.error(
                    `Infra ${id} already attached to network`
                );

                Util.throwCustomError(
                    409,
                    ErrorMessage.INFRA_ATTACH_NETWORK,
                    ErrorCode.INFRA_ATTACH_NETWORK
                );
            }

            if ((networkAttached[1].length + networkAttached[3].length + 1) > NUMBER_OF_SSID) {

                Util.throwCustomError(
                    405,
                    ErrorMessage.MAXIMUM_NETWORK_ATTACHED_AP + (presentCheck[0]?.infraDisplayName),
                    ErrorCode.MAXIMUM_NETWORK_ATTACHED_AP
                );
            }

            const validateOrg = await this.orgUtil.verifyParent(orgId, true);

            this.orgUtil.verifyVenueLevel({
                venueId: presentCheck[0]?.venueId,
                sessionId: orgId,
            });

            if (!validateOrg) {
                this.error(`Org Validate : ${ErrorMessage.INVALID_ORGANIZATION}`);

                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_ORGANIZATION,
                    ErrorCode.INVALID_ORGANIZATION
                );
            }

            await this.networkUtil.unassignSameNetwork([], orgId, presentCheck[1]?.networkName, networkId, [id], identId, this.toString());

            this.infraProcessUtil.createNetworkProcess([id], [], networkId, identId, this.toString());
        } catch (e) {
            this.error(`Error: ${Util.stringifyError(e)}`);
            Util.throwInternalError(e);
        }
    }

    @del("/v1/infrastructure/{id}/network/{networkId}", {
        responses: {
            '201': {
                description: "Remove Network from an Infrastructure",
            },
        },
        summary: "Detach a network from an infrastructure item",
        description: `Detaches a wireless network from a specific infrastructure item. Optionally deletes the network entirely from the organization.

**Key Validations:**
- Infrastructure existence, active status, and enabled state
- Network existence and active status
- Organization matching between infrastructure and network
- Organization validity and venue-level permissions
- Network must be currently attached to the infrastructure

**Path Parameters:**
- \`id\`: Infrastructure item ID
- \`networkId\`: Network ID to detach

**Query Parameters:**
- \`orgId\`: Organization ID (**required**)
- \`deleteNetwork\`: Boolean flag to delete the network entirely (default: false)

**Behavior:**
- Removes \`InfraNetwork\` association record
- Triggers asynchronous configuration push to remove network from infrastructure
- If \`deleteNetwork=true\`, soft deletes the network (sets \`isActive=false\`)
- Emits venue events if network is deleted

**Response:**
- HTTP Status 201 on success (note: should be 204)

**Error Responses:**
- \`400\`: Network not attached to infrastructure
- \`403\`: Invalid organization or insufficient permissions
- \`404\`: Infrastructure or network not found
- \`500\`: Internal server error`,
    })
    @tags("APIs")
    @authenticate({
        strategy: "auth0-jwt",
        options: {scopes: [PERMISSION.NETWORK.MANAGE], checkForVenue: true},
    })
    async deleteNetworkFromInfra(
        @param(infraItemIdPathProperty) id: number,
        @param(networkIDPathProperty) networkId: number,
        @param(orgIdQueryProperty) orgId: number,
        @param(deleteNetworkProperty) deleteNetwork: boolean,
    ): Promise<any> {
        const identId = this.currentUser?.identityId;

        try {
            this.info(`Request Body InfraItemId : ${id} NetworkId : ${networkId} orgId: ${orgId}`);

            deleteNetwork = deleteNetwork ? deleteNetwork : deleteNetworkProperty.schema.default;

            var presentCheck = await Promise.all([
                this.infrastructureRepository.findOne({
                    where: {infraItemId: id, isActive: true, orgId: orgId, enabled: true},
                }),
                this.networkRepository.findOne({
                    where: {networkId: networkId, isActive: true, orgId: orgId},
                }),
            ]);

            if (!presentCheck[0]) {
                this.error(`Error: Infrastructure is not present in the system`);

                Util.throwCustomError(
                    404,
                    ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
                    ErrorCode.INFRASTRUCTURE_NOT_FOUND
                );
            }

            if (!presentCheck[1]) {
                this.error(`Error:  Network is not present in the system`);

                Util.throwCustomError(
                    404,
                    ErrorMessage.NETWORK_NOT_FOUND,
                    ErrorCode.NETWORK_NOT_FOUND
                );
            }

            const networkAttached = await this.infraNetworkRepository.findOne({where: {infraItemId: id, networkId: networkId}});

            if (!networkAttached) {
                this.error(
                    `Infra ${id} already dettached from network`
                );

                Util.throwCustomError(
                    409,
                    ErrorMessage.INFRA_REMOVE_NETWORK,
                    ErrorCode.INFRA_REMOVE_NETWORK
                );
            }

            const validateOrg = await this.orgUtil.verifyParent(
                orgId, true
            );
            this.orgUtil.verifyVenueLevel({
                venueId: presentCheck[0]?.venueId,
                sessionId: orgId,
            });

            if (!validateOrg) {
                this.error(`Org Validate : ${ErrorMessage.INVALID_ORGANIZATION}`);

                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_ORGANIZATION,
                    ErrorCode.INVALID_ORGANIZATION
                );
            }

            this.infraProcessUtil.deleteNetworkProcess([id], [], networkId, identId, this.toString());

            if (deleteNetwork) {
                await this.networkRepository.updateById(networkId, {isActive: false});
            }

        } catch (e) {
            this.error(`Error: ${Util.stringifyError(e)}`);
            Util.throwInternalError(e);
        }
    }

    @put("/v1/infrastructure/{id}/networkvalidation", {
        responses: {
            '204': {
                description: "Add Validation Network to an Infrastructure",
                content: {
                    "application/json": {
                        schema: {
                            title: "ValidationResponse",
                            description: "Validation Response",
                            type: "object",
                            additionalProperties: false,
                            properties: {
                                networkId: {type: "integer"}
                            },
                        },
                    },
                },
            },
        },
        summary: "Create and attach a validation test network",
        description: `Creates a temporary validation network and attaches it to an infrastructure item for testing purposes. Used during device validation flows to verify connectivity and configuration.

**Key Validations:**
- Infrastructure existence, active status, and enabled state
- Infrastructure cannot be in \`DEMO\` status
- Infrastructure must not be a shell device (must have \`macAddress\`)
- Organization validity and venue-level permissions
- SSID limit validation (max ${NUMBER_OF_SSID} per infrastructure)

**Path Parameters:**
- \`id\`: Infrastructure item ID

**Query Parameters:**
- \`orgId\`: Organization ID (**required**)

**Auto-populated Fields:**
- \`networkName\`: Generated as \`ValidationNet-{macAddress}\`
- \`configuration\`: Pre-configured WPA2-PSK network with:
  - Password: \`abcd1234\`
  - SSIDhidden: false
  - WiFi bands: 2.4GHz and 5GHz
  - IEEE 802.11k neighbor reports enabled
  - Sticky steering enabled
- \`networkTypeId\`: Set to 1 (PSK)
- \`description\`: "Test Network For Validation Flow"

**Behavior:**
- Creates a new network with validation-specific configuration
- Unassigns any conflicting same-name networks
- Attempts to create validation network on infrastructure
- If validation fails, rolls back: deletes network and removes associations
- Returns \`networkId: 0\` if validation failed, otherwise returns created network ID

**Response:**
- Returns object with:
  - \`networkId\`: Created network ID, or 0 if validation failed
- HTTP Status 204 on success (note: returns body despite 204)

**Error Responses:**
- \`400\`: Shell device operation not allowed
- \`403\`: Invalid organization or insufficient permissions
- \`404\`: Infrastructure not found
- \`405\`: Maximum SSID limit exceeded
- \`500\`: Internal server error`,
    })
    @tags("APIs")
    @authenticate({
        strategy: "auth0-jwt",
        options: {scopes: [PERMISSION.NETWORK.MANAGE], checkForVenue: true},
    })
    async ValidationInfraAdd(
        @param(infraItemIdPathProperty) id: number,
        @param(orgIdQueryProperty) orgId: number
    ): Promise<any> {
        const identId = this.currentUser?.identityId;

        try {
            this.info(`Request Body InfraItemId : ${id} orgId: ${orgId}`);

            var infraData = await this.infrastructureRepository.findOne(
                {
                    where: {infraItemId: id, isActive: true, orgId: orgId, status: {nin: [STATUS_DEMO]}, enabled: true}
                }
            )

            if (!infraData) {
                this.error(`Error: Infrastructure is not present in the system`);

                Util.throwCustomError(
                    404,
                    ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
                    ErrorCode.INFRASTRUCTURE_NOT_FOUND
                );
            }

            if (!infraData?.macAddress) {
                this.error(`Error: Shell Infrastructure ${id} found`);

                Util.throwCustomError(
                    404,
                    ErrorMessage.INVALID_SHELL_OPERATION,
                    ErrorCode.INVALID_SHELL_OPERATION
                );
            }

            const networkAttached = await Promise.all([
                this.attachedNetworkRepository.find({
                    where: {venueId: infraData?.venueId},
                }),
                this.infraNetworkRepository.find({
                    where: {infraItemId: id}
                })
            ]);

            if ((networkAttached[0].length + networkAttached[1].length + 1) > NUMBER_OF_SSID) {

                Util.throwCustomError(
                    405,
                    ErrorMessage.MAXIMUM_NETWORK_ATTACHED_AP + (infraData?.infraDisplayName),
                    ErrorCode.MAXIMUM_NETWORK_ATTACHED_AP
                );
            }

            const validateOrg = await this.orgUtil.verifyParent(orgId, true);

            this.orgUtil.verifyVenueLevel({
                venueId: infraData?.venueId,
                sessionId: orgId,
            });

            if (!validateOrg) {
                this.error(`Org Validate : ${ErrorMessage.INVALID_ORGANIZATION}`);

                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_ORGANIZATION,
                    ErrorCode.INVALID_ORGANIZATION
                );
            }

            let networkObj = {
                networkName: `ValidationNet-${infraData?.macAddress}`,
                configuration: {
                    "name": `ValidationNet-${infraData?.macAddress}`,
                    "clientIsolation": "OFF",
                    "description": "Test Network For Validation Flow",
                    "hidden": false,
                    "password": "abcd1234",
                    "securityType": "WPA2",
                    "networkTypeId": 1,
                    "wifiBands": [
                        "2G",
                        "5G"
                    ],
                    "stickySteer": true,
                    "ieee80211k": {
                        "neighbor-reports": {
                            "enable": true,
                            "band-config": {
                                "2G": {
                                    "max-neighbors": 21,
                                    "include-self": true,
                                    "include-bands": {
                                        "0": "5G",
                                        "1": "2G"
                                    }
                                },
                                "5G": {
                                    "max-neighbors": 21,
                                    "include-self": true,
                                    "include-bands": {
                                        "0": "5G",
                                        "1": "6G"
                                    }
                                },
                                "6G": {
                                    "max-neighbors": 21,
                                    "include-self": true,
                                    "include-bands": {
                                        "0": "6G",
                                        "1": "5G"
                                    }
                                }
                            }
                        }
                    }
                },
                networkTypeId: 1,
                orgId: orgId,
                description: "Test Network For Validation Flow",
            };

            const networkData = await this.networkRepository.create(networkObj);

            await this.networkUtil.unassignSameNetwork([], orgId, networkData.networkName, networkData.networkId, [id], identId, this.toString());

            const networkValidationResult = await this.infraProcessUtil.createValidationNetwork(infraData, networkData.networkId, identId, this.toString());

            let response = {
                networkId: networkData.networkId,
            }

            if (!networkValidationResult) {
                response.networkId = 0;
                await Promise.all([
                    this.networkRepository.updateById(networkData.networkId, {isActive: false}),
                    this.infraNetworkRepository.deleteAll({networkId: networkData.networkId})
                ])
            }

            return response;

        } catch (e) {
            this.error(`Error: ${Util.stringifyError(e)}`);
            Util.throwInternalError(e);
        }
    }

    @get("/v1/infrastructure/{id}/maverickpassword", {
        responses: {
            '200': {
                description: "Get Maverick Password for an Infrastructure",
                content: {
                    "application/json": {
                        schema: {
                            type: "object",
                            properties: {
                                password: {type: "string"},
                            },
                        },
                    },
                },
            },
        },
        summary: "Get Maverick admin UI WiFi password",
        description: `Retrieves the Maverick admin UI WiFi password (\`wifi-key\`) for an infrastructure item. The Maverick SSID provides management access to the device's admin interface.

**Key Validations:**
- Infrastructure existence, active status, and enabled state
- Organization validity and venue-level permissions
- Maverick SSID configuration must exist

**Path Parameters:**
- \`id\`: Infrastructure item ID

**Behavior:**
- Extracts password from \`configuration.services.admin-ui.wifi-key\`
- Returns plaintext password for Maverick management SSID

**Response:**
- Returns object with:
  - \`password\`: Maverick WiFi password string
- HTTP Status 200 on success

**Error Responses:**
- \`403\`: Invalid organization or insufficient permissions
- \`404\`: Infrastructure not found or Maverick SSID not configured
- \`500\`: Internal server error`,
    })
    @tags("APIs")
    @authenticate({
        strategy: "auth0-jwt",
        options: {scopes: [PERMISSION.INFRA.VIEW], checkForVenue: true},
    })
    async getMaverickPassword(
        @param(infraItemIdPathProperty) id: number
    ): Promise<any> {
        const identId = this.currentUser?.identityId;

        try {
            this.info(`Params => infrastructure id: ${id}`);

            const infra = await this.infrastructureRepository.findOne({
                where: {infraItemId: id, isActive: true, enabled: true},
            });
            if (!infra) {
                this.error(`Error: No Infra ${id} found`);

                Util.throwCustomError(
                    404,
                    ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
                    ErrorCode.INFRASTRUCTURE_NOT_FOUND
                );
            }

            const events = await this.orgUtil.verifyParent(infra?.orgId!);

            this.debug(`ValidateOrg result: ${events}`);

            if (!events) {
                this.error(`Error: ${ErrorMessage.INVALID_ORGANIZATION}`);

                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_ORGANIZATION,
                    ErrorCode.INVALID_ORGANIZATION
                );
            }

            this.orgUtil.verifyVenueLevel({
                venueId: infra?.venueId,
                sessionId: infra?.orgId,
            });

            const configuration = infra?.configuration as any;
            const password = configuration?.services?.["admin-ui"]?.["wifi-key"];

            if (!password) {
                this.error(`Error: Maverick password not found for infrastructure ${id}`);

                Util.throwCustomError(
                    404,
                    ErrorMessage.NO_MAVERICK_SSID_FOUND,
                    ErrorCode.NO_MAVERICK_SSID_FOUND
                );
            }

            return {password};
        } catch (e) {
            this.error(`Error: ${Util.stringifyError(e)}`);
            Util.throwInternalError(e);
        }
    }

    @get("/v1/infrastructure/{id}/configuration", {
        responses: {
            '200': {
                description: "Get Configuration for an Infrastructure",
                content: {
                    "application/json": {
                        schema: {
                            type: "object",
                            properties: {
                                configuration: {type: "object"},
                                customConfig: {type: "boolean"},
                            },
                        },
                    },
                },
            },
        },
        summary: "Get infrastructure configuration",
        description: `Retrieves the complete configuration object for an infrastructure item. Returns both the configuration JSON and the custom config mode flag.

**Key Validations:**
- Infrastructure existence, active status, and enabled state
- Organization validity and venue-level permissions
- Configuration must exist

**Path Parameters:**
- \`id\`: Infrastructure item ID

**Response:**
- Returns object with:
  - \`configuration\`: Complete infrastructure configuration object (varies by device type)
  - \`customConfig\`: Boolean flag indicating if custom configuration mode is enabled
- HTTP Status 200 on success

**Error Responses:**
- \`403\`: Invalid organization or insufficient permissions
- \`404\`: Infrastructure not found or configuration not found
- \`500\`: Internal server error`,
    })
    @tags("APIs")
    @authenticate({
        strategy: "auth0-jwt",
        options: {scopes: [PERMISSION.TROUBLESHOOT.MANAGE], checkForVenue: true},
    })
    async getInfrastructureConfiguration(
        @param(infraItemIdPathProperty) id: number
    ): Promise<any> {
        const identId = this.currentUser?.identityId;

        try {
            this.info(`Params => infrastructure id: ${id}`);

            const infra = await this.infrastructureRepository.findOne({
                where: {infraItemId: id, isActive: true, enabled: true},
            });
            if (!infra) {
                this.error(`Error: No Infra ${id} found`);

                Util.throwCustomError(
                    404,
                    ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
                    ErrorCode.INFRASTRUCTURE_NOT_FOUND
                );
            }

            const events = await this.orgUtil.verifyParent(infra?.orgId!);

            this.debug(`ValidateOrg result: ${events}`);

            if (!events) {
                this.error(`Error: ${ErrorMessage.INVALID_ORGANIZATION}`);

                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_ORGANIZATION,
                    ErrorCode.INVALID_ORGANIZATION
                );
            }

            this.orgUtil.verifyVenueLevel({
                venueId: infra?.venueId,
                sessionId: infra?.orgId,
            });

            if (!infra?.configuration) {
                this.error(`Error: Configuration not found for infrastructure ${id}`);

                Util.throwCustomError(
                    404,
                    ErrorMessage.INFRA_CONFIGURATION_NOT_FOUND,
                    ErrorCode.INFRA_CONFIGURATION_NOT_FOUND
                );
            }

            return {configuration: infra?.configuration, customConfig: infra?.customConfig};
        } catch (e) {
            this.error(`Error: ${Util.stringifyError(e)}`);
            Util.throwInternalError(e);
        }
    }

    @put("/v1/infrastructure/{id}/configuration", {
        responses: {
            '200': {
                description: "Configuration updated or re-synced successfully",
                content: {
                    "application/json": {
                        schema: {
                            type: "object",
                            properties: {
                                success: {
                                    type: "boolean",
                                },
                            },
                        },
                    },
                },
            },
        },
        summary: "Update or re-sync infrastructure configuration",
        description: `Updates the configuration for an infrastructure item. Supports both custom configuration mode (user-provided JSON) and cloud-generated configuration mode (system-built from profiles). Also supports re-syncing to re-apply the last known configuration without modification.

**Key Validations:**
- Infrastructure existence, active status, and enabled state
- Organization validity and venue-level permissions
- Level 1 (Shasta Admin) required for non-reSync operations
- Configuration body required when custom config mode is active (unless reSync)
- Configuration must exist when re-syncing in custom mode

**Path Parameters:**
- \`id\`: Infrastructure item ID

**Query Parameters:**
- \`customConfig\`: Boolean flag to set configuration mode (optional)
  - \`true\`: Apply custom config from request body; updates stored mode
  - \`false\`: Apply cloud-generated config; updates stored mode
  - *(omitted)*: Retain infrastructure's existing mode
- \`reSync\`: Boolean flag to re-apply last known configuration without modifying it (default: false)
  - When \`true\`, request body is ignored and last stored config is pushed

**Request Body:**
- \`configuration\`: Infrastructure configuration object (required when \`customConfig=true\` or when infrastructure is already in custom mode; ignored if \`reSync=true\`)

**Behavior:**
- **Custom Config Mode** (\`customConfig=true\`):
  - Accepts user-provided configuration JSON from request body
  - Stores configuration in database
  - Pushes configuration to device via Kafka
  - Bypasses profile-based config generation
- **Cloud-Generated Mode** (\`customConfig=false\`):
  - Rebuilds configuration from profiles (AP/Switch/RF profiles)
  - Triggers full configuration regeneration
  - Pushes generated config to device
- **Re-Sync** (\`reSync=true\`):
  - Re-applies last known configuration without modification
  - For custom mode: pushes stored \`configuration\` field
  - For cloud mode: rebuilds from profiles and pushes
  - Does not accept request body
- Updates \`customConfig\` flag if explicitly provided in query
- Generates new UUID timestamp for configuration versioning
- Triggers asynchronous configuration push to infrastructure

**Response:**
- Returns object with:
  - \`success\`: Boolean indicating operation success
- HTTP Status 200 on success

**Error Responses:**
- \`400\`: Configuration body not allowed during reSync, or custom config required but not provided
- \`403\`: Invalid organization, insufficient permissions (non-Level 1 for non-reSync), or insufficient scope
- \`404\`: Infrastructure not found, or configuration not found during reSync
- \`500\`: Internal server error`,
    })
    @tags("APIs")
    @authenticate({
        strategy: "auth0-jwt",
        options: {scopes: [PERMISSION.TROUBLESHOOT.MANAGE], checkForVenue: true},
    })
    async updateInfrastructureConfiguration(
        @param(infraItemIdPathProperty) id: number,
        @param(customConfigQueryProperty) customConfig?: boolean,
        @param(reSyncQueryProperty) reSync: boolean = false,
        @requestBody({
            description: "Configuration for an Infrastructure",
            content: {
                "application/json": {
                    schema: {
                        type: "object",
                        properties: {
                            configuration: {type: "object"},
                        },
                    },
                },
            },
        })
        requestBody?: {
            configuration?: object;
        }
    ): Promise<any> {
        const identId = this.currentUser?.identityId;
        const logPrefix = `updateInfrastructureConfiguration: user:${identId} [infraId:${id}]`;

        try {
            this.info(`${logPrefix} customConfig:${customConfig} reSync:${reSync} requestBody:${JSON.stringify(requestBody)}`);

            if (!reSync && this.currentUser.level != 1) {
                this.error(`${logPrefix} insufficient scope, level:${this.currentUser.level}`);
                Util.throwCustomError(
                    403,
                    ErrorMessage.INSUFFICIENT_SCOPE,
                    ErrorCode.INSUFFICIENT_SCOPE
                );
            }

            const infra = await this.infrastructureRepository.findOne({
                where: {infraItemId: id, isActive: true, enabled: true},
            });
            if (!infra) {
                this.error(`${logPrefix} infrastructure not found`);

                Util.throwCustomError(
                    404,
                    ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
                    ErrorCode.INFRASTRUCTURE_NOT_FOUND
                );
            }

            this.info(`${logPrefix} macAddress:${infra?.macAddress} venueId:${infra?.venueId} orgId:${infra?.orgId} dbCustomConfig:${infra?.customConfig}`);

            const events = await this.orgUtil.verifyParent(infra?.orgId!);
            this.debug(`${logPrefix} verifyParent result: ${events}`);

            if (!events) {
                this.error(`${logPrefix} ${ErrorMessage.INVALID_ORGANIZATION}`);

                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_ORGANIZATION,
                    ErrorCode.INVALID_ORGANIZATION
                );
            }

            this.orgUtil.verifyVenueLevel({
                venueId: infra?.venueId,
                sessionId: infra?.orgId,
            });

            const category:any = await this.infraModelCache.getCategory(infra?.infraTypeId!);

            const hasRequestConfig = requestBody?.configuration && Object.keys(requestBody.configuration).length > 0;
            const isCustomConfig = customConfig !== undefined ? customConfig : infra?.customConfig;

            this.info(`${logPrefix} resolved effectiveCustomConfig:${isCustomConfig} hasRequestConfig:${hasRequestConfig}`);

            // Prevent config body during reSync
            if (reSync && hasRequestConfig) {
                this.error(`${logPrefix} configuration body not allowed during reSync`);
                Util.throwCustomError(
                    400,
                    "Configuration body not allowed during reSync",
                    ErrorCode.INVALID_INFRASTRUCTURE_OPERATION
                );
            }

            // Prevent reSync when no stored config exists (for custom)
            if (reSync && isCustomConfig && !infra?.configuration) {
                this.error(`${logPrefix} reSync requested but no stored configuration found`);
                Util.throwCustomError(
                    400,
                    ErrorMessage.INFRA_CONFIGURATION_NOT_FOUND,
                    ErrorCode.INFRA_CONFIGURATION_NOT_FOUND
                );
            }

            if (isCustomConfig && !hasRequestConfig && !reSync) {
                this.error(`${logPrefix} customConfig enabled but no configuration provided in request body`);

                Util.throwCustomError(
                    400,
                    ErrorMessage.CUSTOM_CONFIGURATION_REQUIRED,
                    ErrorCode.CUSTOM_CONFIGURATION_REQUIRED
                );
            }

            if (customConfig !== undefined) {
                this.info(`${logPrefix} updating customConfig flag: ${infra?.customConfig} → ${isCustomConfig}`);
                await this.infrastructureRepository.updateById(id, {
                    customConfig: isCustomConfig
                });
            }

            if (reSync) {
                if (isCustomConfig) {
                    let inf = JSON.parse(JSON.stringify(infra));
                    inf.configuration.uuid = Math.floor(Date.now() / 1000);
                    inf.customConfig = true;

                    this.info(`${logPrefix} executing RESYNC with stored custom config`);

                    this.configUtil.batchPushInfraConfiguration(
                        [inf],
                        identId,
                        new Date(),
                        this.toString()
                    );
                } else {
                    this.info(`${logPrefix} executing RESYNC with cloud-generated config`);
                    this.infraProcessUtil.updateInfrastructureConfiguration([infra], OPERATION_RESYNC, category, identId, this.toString());
                }
            } else {
                if (isCustomConfig) {
                    let inf = JSON.parse(JSON.stringify(infra));
                    inf.configuration = requestBody?.configuration;
                    inf.configuration.uuid = Math.floor(Date.now() / 1000);
                    inf.customConfig = isCustomConfig;

                    this.info(`${logPrefix} pushing custom config from request body`);

                    this.configUtil.batchPushInfraConfiguration([inf], identId, new Date(), this.toString());
                } else {
                    this.info(`${logPrefix} rebuilding and pushing cloud-generated config`);
                    this.infraProcessUtil.updateInfrastructureConfiguration(
                        [infra],
                        OPERATION_CUSTOM_CONFIG,
                        category,
                        identId,
                        this.toString()
                    );
                }
            }

            this.info(`${logPrefix} completed successfully`);
            return {success: true};
        } catch (e) {
            this.error(`${logPrefix} ${Util.stringifyError(e)}`);
            Util.throwInternalError(e);
        }
    }

    @post("/v1/infrastructure/{id}/randompassword", {
        responses: {
            '200': {
                description: "Generate and store random password for Infrastructure",
                content: {
                    "application/json": {
                        schema: {
                            type: "object",
                            properties: {
                                password: {type: "string"},
                                passwordId: {type: "integer"},
                            },
                        },
                    },
                },
            },
        },
        summary: "Set SSH/CLI password (generate or user-provided)",
        description: `Sets the SSH/CLI password for an infrastructure item. If no body is provided, generates a cryptographically secure random password (existing behavior). If a body with a \`password\` field is provided, validates it against the complexity policy below and uses the user-supplied value.

**Key Validations:**
- Infrastructure existence, active status, and enabled state
- Organization validity and venue-level permissions
- Profile-level SSH permission validation (MSP Admin only)
- Level 1 (Shasta Admin) bypass for all validations

**Path Parameters:**
- \`id\`: Infrastructure item ID

**Query Parameters:**
- \`orgId\`: Organization ID (**required**)

**Request Body (optional):**
- \`password\` (string, optional): User-provided password. Omit to generate a random password. Must satisfy the complexity policy below.

**Password complexity policy (applies to user-provided values):**
- Minimum length: 8 characters
- Maximum length: 64 characters
- Must contain at least one character from each of the four classes:
  - Lowercase letter (a-z)
  - Uppercase letter (A-Z)
  - Digit (0-9)
  - Special character from the permitted set
- Permitted special characters: \`! @ # $ % ^ & * ( ) _ + - = [ ] { } ; : , . < > / ?\`
- Forbidden characters (must not appear anywhere): single quote (\`'\`), double quote (\`"\`), backslash (\`\\\`), space
- Must not match any previously used password for this infrastructure (applies to user-provided values only)

This policy is the unified superset required by Edgecore and Celestica switches so a single rule set applies across all device types. The server is the authoritative validator; the WebUI can mirror these rules for inline UX.

**Auto-populated Fields:**
- \`passwordId\`: Database record identifier for the password
- \`passwordTypeId\`: Set to 1 (SSH/CLI password type)
- \`isActive\`: New password marked as active, previous passwords marked inactive

**Behavior:**
- Deactivates all previous passwords for this infrastructure (sets \`isActive=false\`)
- For generate flow: produces a random compliant password via \`Util.getRandomString\`
- For user-provided flow: validates the password and uses it as-is on success
- Stores encrypted password in \`InfraPassword\` table (user-provided values rotate into the same 5-slot history as generated ones)
- Decrypts password for response only
- Triggers async infrastructure configuration update to apply new password
- For MSP Admins: validates that SSH service is enabled in AP/Switch profile

**Response (200):**
- \`password\`: Plaintext password (generated or user-provided)
- \`passwordId\`: Database record ID

**Error Responses:**
- \`400\`: User-provided password failed complexity validation. Body shape: \`{ statusCode: 400, message, code }\`. Validation is fail-fast — the first violated rule is reported. Possible \`code\` values: \`LOCAL_PASSWORD_MIN_LENGTH\` (1813), \`LOCAL_PASSWORD_MAX_LENGTH\` (1814), \`LOCAL_PASSWORD_MISSING_LOWERCASE\` (1815), \`LOCAL_PASSWORD_MISSING_UPPERCASE\` (1816), \`LOCAL_PASSWORD_MISSING_DIGIT\` (1817), \`LOCAL_PASSWORD_MISSING_SPECIAL\` (1818), \`LOCAL_PASSWORD_FORBIDDEN_CHAR\` (1819), \`LOCAL_PASSWORD_INVALID_CHAR\` (1820), \`LOCAL_PASSWORD_DUPLICATE\` (1821).
- \`403\`: Invalid organization, insufficient permissions, or SSH not enabled in profile
- \`404\`: Infrastructure not found
- \`500\`: Internal server error`,
    })
    @tags("APIs")
    @authenticate({
        strategy: "auth0-jwt",
        options: {scopes: [PERMISSION.TROUBLESHOOT.MANAGE], checkForVenue: true},
    })
    async generateRandomPassword(
        @param(infraItemIdPathProperty) id: number,
        @param(orgIdQueryProperty) orgId: number,
        @requestBody({
            description: "Optional user-provided password. If omitted, a random password is generated.",
            required: false,
            content: {
                "application/json": {
                    schema: {
                        type: "object",
                        properties: {
                            password: {
                                type: "string",
                                description: "User-provided password. Must satisfy the complexity policy described in the endpoint summary. Length and character validation are performed in the handler so all failures share the LOCAL_PASSWORD_* error codes.",
                            },
                        },
                    },
                },
            },
        })
        body?: {password?: string}
    ): Promise<any> {
        const identId = this.currentUser?.identityId;

        try {
            this.info(`Params => infrastructure id: ${id}, orgId: ${orgId}`);

            // Check if infrastructure exists
            const infra = await this.infrastructureRepository.findOne({
                where: {infraItemId: id, isActive: true, enabled: true},
            });

            if (!infra) {
                this.error(`Error: No Infra ${id} found`);

                Util.throwCustomError(
                    404,
                    ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
                    ErrorCode.INFRASTRUCTURE_NOT_FOUND
                );
            }

            // Verify organization
            const validateOrg = await this.orgUtil.verifyParent(orgId);
            if (!validateOrg) {
                this.error(`Error: ${ErrorMessage.INVALID_ORGANIZATION}`);

                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_ORGANIZATION,
                    ErrorCode.INVALID_ORGANIZATION
                );
            }

            // Verify venue level access
            this.orgUtil.verifyVenueLevel({
                venueId: infra?.venueId,
                sessionId: orgId,
            });

            const category:any = await this.infraModelCache.getCategory(infra?.infraTypeId!);
            const venue = await this.venueRepository.findOne({where: {venueId: infra?.venueId, isActive: true}});

            // Determine profile ID based on category
            const profileId = category == CATEGORY_SWITCH ? infra?.switchProfileId : infra?.apProfileId;
            const profile: any = await this.profileRepository.findOne({where: {profileId: profileId, isActive: true}});

            // Permission validation
            if (this.currentUser.level != 1) {
                if (!this.currentUser.isMSPAdmin) {
                    Util.throwCustomError(
                        403,
                        ErrorMessage.INSUFFICIENT_SCOPE,
                        ErrorCode.INSUFFICIENT_SCOPE
                    );
                }

                // MSP Admin permission validation
                if (category == CATEGORY_SWITCH) {
                    await this.validateSwitchSSHAccess(venue, profile);
                } else {
                    this.validateAPSSHAccess(profile);
                }
            }

            // Validate user-provided password (if any) before mutating state
            const userProvidedPassword = body?.password;
            if (userProvidedPassword !== undefined) {
                Util.validateLocalPassword(userProvidedPassword);

                // Reject if the password matches any previously used password for this infra
                const encryptedCandidate = this.configUtil.encryptRandomPassword(userProvidedPassword, this.toString());
                const existingMatch = await this.infraPasswordRepository.findOne({
                    where: {infraItemId: id, passwordTypeId: 1, password: encryptedCandidate},
                });
                if (existingMatch) {
                    Util.throwCustomError(400, ErrorMessage.LOCAL_PASSWORD_DUPLICATE, ErrorCode.LOCAL_PASSWORD_DUPLICATE);
                }
            }

            await this.infraPasswordRepository.updateAll({isActive: false}, {infraItemId: id, passwordTypeId: 1});

            // Generate random password (or use user-provided value)
            var res: any = await this.configUtil.createRandomPassword(id, 1, this.toString(), userProvidedPassword);
            res.password = this.configUtil.decryptRandomPassword(res.password, this.toString());

            this.infraProcessUtil.updateInfrastructureConfiguration([infra], OPERATION_CUSTOM_CONFIG, category, identId, this.toString());

            return res;
        } catch (e) {
            this.error(`Error: ${Util.stringifyError(e)}`);
            Util.throwInternalError(e);
        }
    }


    @get("/v1/infrastructure/{id}/randompassword", {
        responses: {
            '200': {
                description: "Get random passwords for Infrastructure",
                content: {
                    "application/json": {
                        schema: {
                            type: "array",
                            items: {
                                type: "object",
                                properties: {
                                    passwordId: {type: "integer"},
                                    password: {type: "string"},
                                    createdAt: {type: "string"},
                                    isActive: {type: "boolean"},
                                },
                            },
                        },
                    },
                },
            },
        },
        summary: "Get last 5 random SSH/CLI passwords",
        description: `Retrieves the last 5 generated random passwords for an infrastructure item. Returns passwords in descending order by creation time (newest first).

**Key Validations:**
- Infrastructure existence, active status, and enabled state
- Organization validity and venue-level permissions
- Profile-level SSH permission validation (MSP Admin and non-Level 1 users)

**Path Parameters:**
- \`id\`: Infrastructure item ID

**Query Parameters:**
- \`orgId\`: Organization ID (**required**)

**Behavior:**
- Fetches last 5 passwords from \`InfraPassword\` table for \`passwordTypeId=1\` (SSH/CLI)
- Orders by \`passwordId\` descending (newest first)
- Decrypts each password before returning
- For MSP Admins: validates SSH service is enabled in AP profile
- For non-Level 1 users: validates SSH service configuration

**Response:**
- Returns array of password objects with:
  - \`passwordId\`: Database record identifier
  - \`password\`: Decrypted password string
  - \`createdAt\`: Timestamp when password was created
  - \`isActive\`: Boolean indicating if this is the currently active password
- Up to 5 most recent passwords returned
- HTTP Status 200 on success

**Error Responses:**
- \`403\`: Invalid organization, insufficient permissions, or SSH not enabled in profile
- \`404\`: Infrastructure not found
- \`500\`: Internal server error`,
    })
    @tags("APIs")
    @authenticate({
        strategy: "auth0-jwt",
        options: {scopes: [PERMISSION.TROUBLESHOOT.MANAGE], checkForVenue: true},
    })
    async getRandomPassword(
        @param(infraItemIdPathProperty) id: number,
        @param(orgIdQueryProperty) orgId: number
    ): Promise<any> {
        const identId = this.currentUser?.identityId;

        try {
            this.info(`Params => infrastructure id: ${id}, orgId: ${orgId}`);

            // Check if infrastructure exists
            const infra = await this.infrastructureRepository.findOne({
                where: {infraItemId: id, isActive: true, enabled: true},
            });

            if (!infra) {
                this.error(`Error: No Infra ${id} found`);

                Util.throwCustomError(
                    404,
                    ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
                    ErrorCode.INFRASTRUCTURE_NOT_FOUND
                );
            }

            // Verify organization
            const validateOrg = await this.orgUtil.verifyParent(orgId);
            if (!validateOrg) {
                this.error(`Error: ${ErrorMessage.INVALID_ORGANIZATION}`);

                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_ORGANIZATION,
                    ErrorCode.INVALID_ORGANIZATION
                );
            }

            // Verify venue level access
            this.orgUtil.verifyVenueLevel({
                venueId: infra?.venueId,
                sessionId: orgId,
            });

            const profile: any = await this.profileRepository.findOne({where: {profileId: infra?.apProfileId, isActive: true}});

            if (this.currentUser.isMSPAdmin) {
                if (profile?.profileConfiguration?.apProfile?.services?.ssh && profile?.profileConfiguration?.apProfile?.services?.ssh.length == 0) {

                    Util.throwCustomError(
                        403,
                        ErrorMessage.INSUFFICIENT_SCOPE,
                        ErrorCode.INSUFFICIENT_SCOPE
                    );
                }
            }
            else if (this.currentUser.level != 1) {

                Util.throwCustomError(
                    403,
                    ErrorMessage.INSUFFICIENT_SCOPE,
                    ErrorCode.INSUFFICIENT_SCOPE
                );
            }

            let lastUsedPasswords = await this.infraPasswordRepository.find({
                where: {infraItemId: id, passwordTypeId: 1},
                order: ["passwordId DESC"],
                limit: 5
            });

            lastUsedPasswords.map((password: any) => {
                password.password = this.configUtil.decryptRandomPassword(password.password, this.toString());
            })

            return lastUsedPasswords;
        } catch (e) {
            this.error(`Error: ${Util.stringifyError(e)}`);
            Util.throwInternalError(e);
        }
    }

    @get("/v1/infrastructure/{id}/export-port-statistics", {
        responses: {
            '200': {
                description: "Excel file with port statistics",
                content: {
                    "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet": {
                        schema: {
                            type: "string",
                            format: "binary",
                        },
                    },
                },
            },
        },
        summary: "Export switch port statistics to Excel",
        description: `Exports comprehensive switch port statistics to an Excel (.xlsx) file. Includes all requested columns with real-time metrics, LLDP data, STP status, and port configuration.

**Key Validations:**
- Infrastructure existence and active status
- Infrastructure must be a switch
- Organization validity and venue-level permissions

**Path Parameters:**
- \`id\`: Infrastructure item ID (must be a switch)

**Query Parameters:**
- \`orgId\`: Organization ID (**required**)
- \`columns\`: Comma-separated list of columns (e.g., 'Status,Traffic,Errors,Speed,PoE,Native VLAN,Trunk VLAN,LoopDetection,LLDP,TxRate,RxRate,TxPackets,RxPackets,TxTraffic,RxTraffic,TxDrops,RxDrops,TxError,RxError,STP State,Role,Connected To,Notes')
- \`interval\`: Time interval in minutes for metrics (5, 30, 60, or 1440; default: 5)
- \`filter\`: Filter by port status ('All', 'Connected', 'POE', 'Errors'; default: 'All')
- \`search\`: Search by port name (partial match)
- \`order\`: Sort order ('ASC' or 'DESC')
- \`orderBy\`: Field to sort by (e.g., 'Port', 'Status', 'Speed', etc.)
- \`getCount\`: Get filter count (default: false)

**Behavior:**
- Calls \`getInfrastructureSwitchStatistics\` to fetch port data
- Auto-removes columns: 'Traffic', 'Errors', 'LoopDetection' (aggregate categories)
- If STP columns requested, adds \`includeSTP=true\` to query
- If LLDP column requested, adds \`includeLLDP=true\` to query
- Removes 'STP State' and 'Role' from column list (handled separately)
- Generates Excel workbook with formatted cells
- Sets response headers for file download
- Filename pattern: \`Port_Statistics_{infraDisplayName}_{timestamp}.xlsx\`

**Response:**
- Returns binary Excel file (.xlsx format)
- File contains one row per port with selected columns
- Columns auto-sized for readability
- Text wrapping enabled for long values
- Content-Type: \`application/vnd.openxmlformats-officedocument.spreadsheetml.sheet\`
- HTTP Status 200 on success

**Error Responses:**
- \`403\`: Invalid organization or insufficient permissions
- \`404\`: Infrastructure not found or not a switch
- \`500\`: Internal server error or TIP API unreachable`,
    })
    @tags("APIs")
    @authenticate({
        strategy: "auth0-jwt",
        options: {scopes: [PERMISSION.INFRA.VIEW], checkForVenue: true},
    })
    @oas.response.file()
    async exportPortStats(
        @param(infraItemIdPathProperty) id: number,
        @param(orgIdQueryProperty) orgId: number,
        @param({
            name: 'columns',
            in: 'query',
            description: 'List of columns with comma seperated [Status, Traffic, Errors, Speed, PoE, Native VLAN, Trunk VLAN, LoopDetection, LLDP, TxRate, RxRate, TxPackets, RxPackets, TxTraffic, RxTraffic, TxDrops, RxDrops, TxError, RxError, STP State, Role, Connected To, Notes]',
            schema: {type: 'string'},
        })
        columns: string,
        @param({
            name: 'interval',
            in: 'query',
            description: 'Time interval in minutes [5,30,60,1440]',
            schema: {type: 'number', enum: [5, 30, 60, 1440], default: 5},
        })
        interval: number,
        @param({
            name: 'filter',
            in: 'query',
            description: 'filter',
            schema: {type: 'string', enum: ['All', 'Connected', 'POE', 'Errors'], default: 'All'},
        })
        filter: string,
        @param({
            name: 'search',
            in: 'query',
            description: 'Search by port name',
            schema: {type: 'string'},
        })
        search: string,
        @param({
            name: 'order',
            in: 'query',
            description: 'Sorting order',
            schema: {type: 'string', enum: ['DESC', 'ASC']},
        })
        order: string,
        @param({
            name: 'orderBy',
            in: 'query',
            description: 'Sorting key',
            schema: {type: 'string', enum: ['Port', 'Status', 'Speed', 'Native VLAN', 'Trunk VLAN', 'PoE', 'TxPackets', 'RxPackets', 'TxTraffic', 'RxTraffic', 'TxDrops', 'RxDrops', 'TxError', 'RxError', 'TxRate', 'RxRate']},
        })
        orderBy: string,
        @param({
            name: 'getCount',
            in: 'query',
            description: 'Get filter count',
            schema: {type: 'boolean', default: false},
        })
        getCount: boolean,
        @inject(RestBindings.Http.RESPONSE) res: Response
    ): Promise<any | null> {
        try {
            var file = new excel.Workbook();
            const style = file.createStyle({
                alignment: {
                    vertical: "top",
                    horizontal: "left",
                    wrapText: true
                },
            });
            var colArr = Util.toArray(columns, false);
            const columnsToRemove = ["Traffic", "Errors", "LoopDetection"];
            colArr = colArr.filter(
                (column: string) => !columnsToRemove.includes(column)
            );

            // Detect if STP columns are requested
            const wantsSTPState = colArr.includes("STP State");
            const wantsSTPRole = colArr.includes("Role");
            if (wantsSTPState || wantsSTPRole) {
                if (!colArr.includes("LoopDetection")) {
                    colArr.push("LoopDetection");
                }
            }
            const wantsLLDP = colArr.includes("LLDP");
            if (wantsLLDP) {
              colArr = colArr.filter((c: string) => c !== "LLDP");
            }
            colArr = colArr.filter((c: string) => c !== "STP State" && c !== "Role");




            const processedColumns = colArr
                .map((column: string) => column.trim())
                .join(",");

            const queryParams = `?getCount=${getCount}${search ? `&search=${search}` : ""
                }${order ? `&order=${order}` : ""}${orderBy ? `&orderBy=${orderBy}` : ""
                }${processedColumns ? `&columns=${encodeURIComponent(processedColumns)}` : ""}${filter ? `&filter=${filter}` : ""
                }${interval ? `&interval=${interval}` : ""}`;
            const infra = await this.infrastructureRepository.findById(id);
            const isAP = infra.infraCategory === 1;

            const infraURL = isAP ? (`${process.env.ACCESS_URL}/infrastructure/${id}/ports` + queryParams) : (`${process.env.ACCESS_URL}/infrastructure/${id}/switchstatistics` + queryParams);
            const maxPoeURL = `http://localhost:${process.env.PORT}/api/v1/inherit/switch/${id}?orgId=${orgId}`;
            let [infraRes, maxRes] = await Promise.all([
                this.apiClientReq.interMicroServiceCallUsingReq({method: 'GET', url: infraURL}),
                this.apiClientReq.interMicroServiceCallUsingReq({method: 'GET', url: maxPoeURL})
            ])
            const infraList = isAP ? this.normalizeAPPorts(infraRes.data) : infraRes.data ?? {};

            const poeList = maxRes?.data ? maxRes?.data : {};
            const fileName = `Infra-Port-Statistics-${id}.xlsx`;
            const sheetName = `Infra-Port-Statistics-${id}`;
            var data = [] as any;

            let columnArray = Util.toArray(processedColumns, false);
            columnArray.unshift("Port");
            if (wantsSTPState) columnArray.push("STP State");
            if (wantsSTPRole) columnArray.push("Role");
            if (wantsLLDP) {
              columnArray.push(
                "LLDP System Name",
                "LLDP System Description",
                "LLDP Chassis ID",
                "LLDP Management IP",
                "LLDP Port ID/Description"
              );
            }
            columnArray = columnArray.filter((c: string) => c != "LoopDetection");
            const renameMap: Record<string, string> = {
                "TxRate": "Rate Tx",
                "RxRate": "Rate Rx",
                "TxPackets": "Packets Tx",
                "RxPackets": "Packets Rx",
                "TxTraffic": "Traffic Tx",
                "RxTraffic": "Traffic Rx",
                "TxDrops": "Drops Tx",
                "RxDrops": "Drops Rx",
                "TxError": "Error Tx",
                "RxError": "Error Rx",

            };
            columnArray = columnArray.map((c: string) => renameMap[c] || c);

            if (infraList && typeof infraList === 'object' && infraList.EthernetStatus && Object.keys(infraList.EthernetStatus).length > 0) {
                const {EthernetStatus, devices} = infraList;

                const portKeys = Object.keys(EthernetStatus);

                for (const key of portKeys) {
                    const portData = EthernetStatus[key];
                    var obj: any = {};

                    if (columnArray.includes("Port"))
                        obj["Port"] = portData.portNumber;

                    if (columnArray.includes("Status")) {
                        obj["Status"] = portData.status ?? "";
                    }
                    if (columnArray?.includes("Connected To")) {
                        const c = portData?.connectedTo;

                        // Extract port number and increment
                        let portValue = "";
                        if (c?.port) {
                           const match = c.port.match(/\d+/); // extract number
                           if (match) {
                               portValue = `Port ${parseInt(match[0], 10) + 1}`;
                            }
                       }

                       const objData = {
                           infraName: c?.infra_name,
                           model: c?.model,
                           type: c?.type,
                           status: c?.status,
                           infraCategory: c?.infra_category == 1 ? "AP" : (c?.infra_category == 2 ? "Switch" : ""),
                           port: portValue || undefined,
                       };

                       const filtered = Object.fromEntries(
                       Object.entries(objData).filter(([_, v]) => v)
                       );

                    obj["Connected To"] = Object.keys(filtered).length? JSON.stringify(filtered) : "";
                    }
                    if (columnArray.includes("Notes")) {
                        obj["Notes"] = portData.notes ?? "";
                    }
                    if (columnArray.includes("Speed")) {
                        const rawSpeed = portData.speed != null ? portData.speed : null;
                        obj["Speed"] = this.formatSpeed(rawSpeed);
                    }
                    if (columnArray.includes("PoE")) {
                        const poeMin = portData.poe ?? "";
                        const poeMaxMilliwatts = poeList?.configuration?.portsConfiguration?.[key]?.poeProfileValue?.["power-limit"];
                        const poeMax = poeMaxMilliwatts ? poeMaxMilliwatts / 1000 : null; // Convert to watts

                        if (poeMax !== null) {
                            obj["PoE"] = `${poeMin} W/${poeMax} W`;
                        } else {
                            obj["PoE"] = "";
                        }
                    }
                    if (columnArray.includes("Native VLAN")) {
                        obj["Native VLAN"] = portData.nativeVLAN ?? "";
                    }
                    if (columnArray.includes("Trunk VLAN")) {
                        obj["Trunk VLAN"] = Array.isArray(portData.trunkVLAN)
                            ? portData.trunkVLAN.join(", ")
                            : portData.trunkVLAN ?? "";
                    }
                    if (columnArray.includes("Rate Tx")) {
                        obj["Rate Tx"] = this.formatRate(portData.txRate);
                    }
                    if (columnArray.includes("Rate Rx")) {
                        obj["Rate Rx"] = this.formatRate(portData.rxRate);
                    }
                    if (columnArray.includes("Packets Tx")) {
                        obj["Packets Tx"] = (portData.txPackets == 0) ? "" : portData.txPackets?.toLocaleString("en-US");
                    }
                    if (columnArray.includes("Packets Rx")) {
                        obj["Packets Rx"] = (portData.rxPackets == 0) ? "" : portData.rxPackets?.toLocaleString("en-US");
                    }
                    if (wantsLLDP) {
                      const lldpDevices = devices?.[key] || [];
                      const join = (arr: any[]) => arr.filter(Boolean).join("\n");

                      obj["LLDP System Name"] = join(lldpDevices.map((d: {system_name: any;}) => d.system_name));
                      obj["LLDP System Description"] = join(lldpDevices.map((d: {system_description: any;}) => d.system_description));
                      obj["LLDP Chassis ID"] = join(lldpDevices.map((d: {chassis_id: any;}) => d.chassis_id));
                      obj["LLDP Management IP"] = join(
                        lldpDevices.flatMap((d: {management_ips: any;}) => d.management_ips || [])
                      );
                      obj["LLDP Port ID/Description"] = join(lldpDevices.map((d: {port_id_description: any;}) => d.port_id_description));
                    }
                    if (columnArray.includes("Traffic Tx")) {
                        obj["Traffic Tx"] = this.formatBytes(portData.txTraffic ?? 0);

                    } if (columnArray.includes("Traffic Rx")) {
                        obj["Traffic Rx"] = this.formatBytes(portData.rxTraffic ?? 0);

                    } if (columnArray.includes("Drops Tx")) {
                        obj["Drops Tx"] = (portData.txDropped == 0) ? "" : portData.txDropped;
                    } if (columnArray.includes("Drops Rx")) {
                        obj["Drops Rx"] = (portData.rxDropped == 0) ? "" : portData.rxDropped;
                    } if (columnArray.includes("Error Tx")) {
                        obj["Error Tx"] = (portData.txError == 0) ? "" : portData.txError;
                    } if (columnArray.includes("Error Rx")) {
                        obj["Error Rx"] = (portData.rxError == 0) ? "" : portData.rxError;
                    }
                    if (columnArray.includes("STP State")) {
                        obj["STP State"] = portData?.loopDetection?.state ?? "";
                    }
                    if (columnArray.includes("Role")) {
                        obj["Role"] = portData?.loopDetection?.role ?? "";
                    }

                    data.push(obj);
                }
            }



            await this.createWorkSheetData(file, sheetName, columnArray, data, style);
            await this.createLegendSheetForInfraList(file, columnArray, style, id);
            file.write(fileName, (err: any, done: any) => {
                if (err) {
                    this.error(
                        `exportInfrasCsv: infraId: ${id} ${err.statusCode || err.status || 500
                        } Error: ${JSON.stringify(err)}`
                    );
                } else {
                    const file = this.validateFileName(fileName);

                    res.contentType(
                        "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
                    );
                    res.setHeader(
                        "Content-disposition",
                        "attachment;filename=" + fileName
                    );
                    res.setHeader("Access-Control-Expose-Headers", "Content-Disposition");
                    res.download(file, fileName);
                    setTimeout(
                        () =>
                            fs.unlink(file, (err: any) => {
                                if (err) {
                                    console.log(err);
                                } else {
                                    console.log("File deleted successfully");
                                }
                            }),
                        30000
                    );
                }
            });

            return res;
        } catch (error: any) {
            this.error(`exportInfrasCsv: Error: `, error);
            Util.throwInternalError(error);
        }
    }


}
