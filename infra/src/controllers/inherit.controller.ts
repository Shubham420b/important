import {AuthenticationBindings, authenticate} from "@loopback/authentication";
import {inject} from "@loopback/core";
import {repository} from "@loopback/repository";
import {
    Response,
    RestBindings,
    SchemaObject,
    get,
    param,
    patch,
    put,
    requestBody,
    response,
    tags,
} from "@loopback/rest";
import _ from 'lodash';
import {CATEGORY_AP, CATEGORY_SWITCH, OPERATION_SWITCHPROFILE} from "../constants";
import {BaseLogger} from "../logging";
import {
    infraItemIdPathProperty,
    orgIdQueryProperty,
    uplinkPortsOf,
} from "../models";
import {inheritConfiguration} from '../models/approfile';
import { switchInheritProperty, validateInheritEthernetProperty, validateSwitchInheritUplinkProperty} from '../models/switch-config';
import {
    InfrastructureRepository,
    VStackRepository,
    WiredPortsRepository,
} from "../repositories";
import {InheritRepository} from '../repositories/inherit.repository';
import {ProfileRepository} from '../repositories/profile.repository';
import {ConfigUtil} from '../components/util/sevices/config-util.service';
import {OrgUtility} from '../services/validateorg.service';
import {CacheBindings, InfraModelCache, VenueCache} from '../components/cache';
import {TipBindings, TipRestAPI} from '../components/tip';
import {UtilBindings, SwitchConfigUtil, InfraProcessUtil, ProfileUtil, BackProcessUtil} from '../components/util';

export class InheritController extends BaseLogger {
    constructor(
        @repository(InheritRepository)
        public inheritRepository: InheritRepository,
        @repository(InfrastructureRepository)
        public infrastructureRepository: InfrastructureRepository,
        @repository(ProfileRepository)
        public profileRepository: ProfileRepository,
        @repository(WiredPortsRepository)
        public wiredPortsRepository: WiredPortsRepository,
        @repository(VStackRepository)
        public vStackRepository: VStackRepository,
        @inject(CacheBindings.VENUE_CACHE) private venueCache: VenueCache,
        @inject(UtilBindings.SWITCHCONFIG_UTIL) private switchConfigUtil: SwitchConfigUtil,
        @inject(UtilBindings.INFRA_PROCESS_UTIL) private infraProcessUtil: InfraProcessUtil,
        @inject(UtilBindings.CONFIG_UTIL) private configUtil: ConfigUtil,
        @inject("services.org-service") private orgUtil: OrgUtility,
        @inject(RestBindings.Http.RESPONSE) protected response: Response,
        @inject(TipBindings.REST_API) public tipService: TipRestAPI,
        @inject(UtilBindings.PROFILE_UTIL) private profileUtil: ProfileUtil,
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

    @put("/v1/inherit/switch/{id}", {
        responses: {
            '204': {
                description: "Inherit switch configuration updated successfully",
            },
            '404': {
                description: "Infrastructure or inherit record not found",
            },
            '403': {
                description: "Invalid organization, not a switch, or validation failed",
            },
        },
        summary: "Update inherit switch configuration (delegates to PATCH)",
        description: `Updates the inherit configuration for a switch infrastructure item. This endpoint delegates to the PATCH endpoint for actual processing.

**Key Validations:**
- Infrastructure must exist, be active, enabled, and match the organization
- Inherit record must exist for the infrastructure
- Organization must be valid and accessible
- Infrastructure type must be a switch category
- Port configuration count must match device capabilities (downlink + uplink ports)
- Uplink ports validated against database
- Port configuration normalized and verified against schema

**Required Fields:**
- \`configuration\`: Port configuration object with \`portsConfiguration\` mapping port names to settings
- \`orgId\`: Organization ID owning the infrastructure

**Path Parameters:**
- \`id\`: Infrastructure item ID (\`infraItemId\`)

**Behavior:**
- Delegates all processing to the PATCH \`/v1/inherit/switch/{id}\` endpoint
- Merges incoming configuration with existing inherit configuration
- Updates both \`Inherit\` and \`WiredPorts\` tables in a transaction
- Rebuilds final configuration by merging inherit with switch profile
- Automatically pushes configuration to device if \`customConfig\` is \`false\`

**Error Responses:**
- **404**: Infrastructure not found, inherit missing, or profile not found
- **403**: Invalid organization, not a switch operation, port mismatch, or validation failure`,
    })
    @tags("APIs")
    @authenticate({
        strategy: "auth0-jwt",
        options: {scopes: [PERMISSION.INFRA.MANAGE], checkForVenue: true},
    })
    async create(
        @param(infraItemIdPathProperty) id: number,
        @requestBody({
            description: "Inherit Switch Configuration",
            content: {
                "application/json": {
                    schema: {
                        title: "InheritSwitchConfiguration",
                        description: "Inherit Switch Configuration",
                        type: "object",
                        additionalProperties: false,
                        required: ["configuration", "orgId"],
                        properties: Util._objectWithProperties(switchInheritProperty, [
                            "configuration",
                            "orgId"
                        ]) as SchemaObject,
                    },
                },
            },
        })
        config: any
    ): Promise<any> {
        return this.updateById(id, config);
        //const identId = this.currentUser?.identityId;
        // try {
        //     this.info(
        //         `Request Body switch config: ${JSON.stringify(
        //             config
        //         )} and infraItemId : ${id}`
        //     );

        //     const data = await Promise.all([
        //         this.infrastructureRepository.findOne({
        //             where: {infraItemId: id, isActive: true, orgId: config.orgId, enabled: true},
        //         }),
        //         this.inheritRepository.findOne({
        //             where: {infraItemId: id},
        //         })
        //     ])

        //     if (!data[0]) {
        //         this.error(
        //             `infraItemId: ${id} Error: ${ErrorMessage.INFRASTRUCTURE_NOT_FOUND}`
        //         );
        //         Util.throwCustomError(
        //             404,
        //             ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
        //             ErrorCode.INFRASTRUCTURE_NOT_FOUND
        //         );
        //     }

        //     if (!data[1]) {
        //         this.error(
        //             `infraItemId: ${id} Error: ${ErrorMessage.INHERIT_MISSING}`
        //         );
        //         Util.throwCustomError(
        //             404,
        //             ErrorMessage.INHERIT_MISSING,
        //             ErrorCode.INHERIT_MISSING
        //         );
        //     }

        //     const validateOrg = await this.orgUtil.verifyParent(
        //         config.orgId, true
        //     );
        //     this.orgUtil.verifyVenueLevel({
        //         venueId: data[0]?.venueId,
        //         sessionId: config.orgId,
        //     });
        //     this.debug(`ValidateOrg result: ${validateOrg}`);
        //     if (!validateOrg) {
        //         this.error(`Error: ${ErrorMessage.INVALID_ORGANIZATION}`);
        //         Util.throwCustomError(
        //             403,
        //             ErrorMessage.INVALID_ORGANIZATION,
        //             ErrorCode.INVALID_ORGANIZATION
        //         );
        //     }


        //     const switchTypes = await this.infraModelCache.getInfraTypes(
        //         CATEGORY_SWITCH
        //     );

        //     if (!switchTypes.includes(data[0]?.infraTypeId!)) {
        //         this.error(
        //             `infraItemId: ${id} Error: ${ErrorMessage.SWITCH_OPERATION}`
        //         );
        //         Util.throwCustomError(
        //             403,
        //             ErrorMessage.SWITCH_OPERATION,
        //             ErrorCode.SWITCH_OPERATION
        //         );
        //     }

        //     const typeData: any = await this.infraModelCache.get(
        //         data[0]?.infraTypeId!
        //     );
        //     if (!typeData) {
        //         this.error(
        //             `infraItemId: ${id} Error: ${ErrorMessage.INFRATYPE_NOT_FOUND}`
        //         );
        //         Util.throwCustomError(
        //             404,
        //             ErrorMessage.INFRATYPE_NOT_FOUND,
        //             ErrorCode.INFRATYPE_NOT_FOUND
        //         );
        //     }
        //     if (
        //         Object.keys(config.configuration.portsConfiguration).length !=
        //         typeData?.downlinkPort! + typeData?.uplinkPort!
        //     ) {
        //         this.error(
        //             `infraItemId: ${id} Error: ${ErrorMessage.SWITCH_PORT_MISMATCH}`
        //         );
        //         Util.throwCustomError(
        //             403,
        //             ErrorMessage.SWITCH_PORT_MISMATCH,
        //             ErrorCode.SWITCH_PORT_MISMATCH
        //         );
        //     }

        //     await this.switchConfigUtil.validateUplinkPorts(data[0]?.macAddress, data[0]?.orgId, config.configuration.portsConfiguration, identId, this.toString());

        //     await this.profileUtil.normalizePortConfig(config.configuration.portsConfiguration, true, this.toString());

        //     const verify = await this.switchConfigUtil.verifyConfiguration(
        //         config.configuration.portsConfiguration,
        //         typeData?.downlinkPort,
        //         (typeData?.ports || []).filter((p: any) => p.interfaceRole === "Uplink"),
        //         identId,
        //         data[0]?.macAddress,
        //         inheritEthernetProperty,
        //         switchInheritUplinkProperty
        //     );

        //     if (!verify) {
        //         this.error(
        //             `infraItemId: ${id} Error: ${ErrorMessage.SWITCH_VALIDATION}`
        //         );
        //         Util.throwCustomError(
        //             403,
        //             ErrorMessage.SWITCH_VALIDATION,
        //             ErrorCode.SWITCH_VALIDATION
        //         );
        //     }


        //     await this.inheritRepository.updateById(
        //         data[1]?.inheritId,
        //         {inheritConfiguration: config.configuration}
        //     );

        //     const profileData: any = await this.profileRepository.findOne({
        //         where: {
        //             profileId: data[0]?.switchProfileId,
        //             isActive: true,
        //         },
        //     });

        //     if (!profileData) {
        //         this.error(`profileId: ${data[0]?.switchProfileId} Error: No Profile ${data[0]?.switchProfileId} found`);
        //         Util.throwCustomError(
        //             404,
        //             ErrorMessage.PROFILE_NOT_FOUND,
        //             ErrorCode.PROFILE_NOT_FOUND
        //         );
        //     }

        //     const prfConfig =
        //         profileData?.profileConfiguration.switchProfile.switchModels[
        //         typeData.infraTypeId
        //         ];

        //     prfConfig["services"] =
        //         profileData?.profileConfiguration.switchProfile.services;

        //     const res = await this.switchConfigUtil.inheritBuilder(
        //         data[0],
        //         prfConfig,
        //         typeData,
        //         identId,
        //         this.toString()
        //     );

        //     var infra = JSON.parse(JSON.stringify(data[0]));
        //     infra.operation = OPERATION_SWITCHPROFILE;
        //     infra.configuration = res;

        //     if (infra?.customConfig == false) {
        //         this.configUtil.batchPushInfraConfiguration(
        //             [infra],
        //             identId,
        //             '',
        //             this.toString()
        //         );
        //     }
        // } catch (e) {
        //     this.error(`Error: ${Util.stringifyError(e)}`);
        //     Util.throwInternalError(e);
        // }
    }

    @patch("/v1/inherit/switch/{id}", {
        responses: {
            '204': {
                description: "Inherit switch configuration updated successfully",
            },
            '404': {
                description: "Infrastructure, inherit record, or profile not found",
            },
            '403': {
                description: "Invalid organization, not a switch, port mismatch, or validation failed",
            },
        },
        summary: "Partially update inherit switch configuration",
        description: `Partially updates the inherit configuration for a switch by merging the provided configuration with existing settings. Supports updating specific port configurations without replacing the entire configuration.

**Key Validations:**
- Infrastructure must exist, be active, enabled, and belong to the specified organization
- Inherit record must exist for the infrastructure item
- Organization must be valid parent and accessible at venue level
- Infrastructure type must be a switch category (verified against \`CATEGORY_SWITCH\`)
- Merged port configuration count must match device capabilities (\`downlinkPort + uplinkPort\`)
- Uplink ports validated against database and organization constraints
- Port configuration normalized and verified against schema (\`validateInheritEthernetProperty\`, \`validateSwitchInheritUplinkProperty\`)

**Required Fields:**
- \`configuration\`: Object with \`portsConfiguration\` mapping port names to configuration objects
  - Port names: \`ethernet1\`, \`ethernet2\`, etc.
  - Each port config may include: \`vlan\`, \`taggedVlans\`, \`isTrusted\`, \`speed\`, \`duplex\`, \`status\`, etc.
- \`orgId\`: Organization ID for validation and access control

**Path Parameters:**
- \`id\`: Infrastructure item ID (\`infraItemId\`)

**Behavior:**
- Retrieves current inherit configuration from \`WiredPorts\` table
- Converts port configuration from flattened to nested VLAN format for processing
- Performs deep merge of existing configuration with incoming partial update (preserves unspecified fields)
- Updates both \`Inherit\` and \`WiredPorts\` tables in a single database transaction
- Converts \`isTrusted\` to \`trustedPort\` and flattens VLAN config for storage
- Builds final device configuration by merging inherit with assigned switch profile
- Automatically pushes configuration to device via Kafka if \`customConfig\` is \`false\`

**Error Responses:**
- **404**: Infrastructure not found, no inherit record exists, or assigned switch profile missing
- **403**: Organization validation failed, infrastructure is not a switch, port count mismatch, or configuration validation failed`,
    })
    @tags("APIs")
    @authenticate({
        strategy: "auth0-jwt",
        options: {scopes: [PERMISSION.INFRA.MANAGE], checkForVenue: true},
    })
    async updateById(
        @param(infraItemIdPathProperty) id: number,
        @requestBody({
            description: "Inherit Switch Configuration",
            content: {
                "application/json": {
                    schema: {
                        title: "InheritSwitchConfiguration",
                        description: "Inherit Switch Configuration",
                        type: "object",
                        additionalProperties: false,
                        required: ["configuration", "orgId"],
                        properties: Util._objectWithProperties(switchInheritProperty, [
                            "configuration",
                            "orgId"
                        ]) as SchemaObject,
                    },
                },
            },
        })
        config: any
    ): Promise<any> {
        const identId = this.currentUser?.identityId;
        try {
            this.info(
                `Request Body switch config: ${JSON.stringify(
                    config
                )} and infraItemId : ${id}`
            );

            const data = await Promise.all([
                this.infrastructureRepository.findOne({
                    where: {infraItemId: id, isActive: true, orgId: config.orgId, enabled: true},
                }),
                this.inheritRepository.findOne({
                    where: {infraItemId: id},
                }),
                this.wiredPortsRepository.find({
                    where: {infraItemId: id},
                    order: ["portId ASC"],
                })
            ])

            if (!data[0]) {
                this.error(
                    `infraItemId: ${id} Error: ${ErrorMessage.INFRASTRUCTURE_NOT_FOUND}`
                );
                Util.throwCustomError(
                    404,
                    ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
                    ErrorCode.INFRASTRUCTURE_NOT_FOUND
                );
            }

            if (!data[1]) {
                this.error(
                    `infraItemId: ${id} Error: ${ErrorMessage.INHERIT_MISSING}`
                );
                Util.throwCustomError(
                    404,
                    ErrorMessage.INHERIT_MISSING,
                    ErrorCode.INHERIT_MISSING
                );
            }

            const validateOrg = await this.orgUtil.verifyParent(
                config.orgId, true
            );
            this.orgUtil.verifyVenueLevel({
                venueId: data[0]?.venueId,
                sessionId: config.orgId,
            });
            this.debug(`ValidateOrg result: ${validateOrg}`);
            if (!validateOrg) {
                this.error(`Error: ${ErrorMessage.INVALID_ORGANIZATION}`);
                this.response.status(403);
                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_ORGANIZATION,
                    ErrorCode.INVALID_ORGANIZATION
                );
            }


            const switchTypes: number[] = await this.infraModelCache.getInfraTypes(
                CATEGORY_SWITCH
            );

            if (!switchTypes.includes(data[0]?.infraTypeId!)) {
                this.error(
                    `infraItemId: ${id} Error: ${ErrorMessage.SWITCH_OPERATION}`
                );
                Util.throwCustomError(
                    403,
                    ErrorMessage.SWITCH_OPERATION,
                    ErrorCode.SWITCH_OPERATION
                );
            }


            const typeData: any = await this.infraModelCache.get(
                data[0]?.infraTypeId!
            );
            const wiredPortList = data[2] ?? [];
            const {mapNametoId, mapIdtoName, mapIdtoModifiedName} = this.configUtil.getPortMapping(wiredPortList, data[0]?.infraCategory!);
            let tempInheritConfiguration = data[1]?.inheritConfiguration as any;
            if (wiredPortList.length > 0) {
                tempInheritConfiguration.portsConfiguration = wiredPortList.reduce((acc: any, p: any) => {

                    acc[mapIdtoName[p.portId]] = this.switchConfigUtil.nestVlanConfig(p.portConfig);
                    acc[mapIdtoName[p.portId]].name = "";
                    return acc;
                }, {});
            }
            let deepInheritConfig: any = _.cloneDeep(tempInheritConfiguration);

            let mergedConfig: any = this.infraProcessUtil.mergeDeep(deepInheritConfig, config.configuration, identId);

            const mergedPorts = mergedConfig?.portsConfiguration || {};
            for (const portName of Object.keys(mergedPorts)) {
                if (this.switchConfigUtil.isInvalidPortVlanPayload(mergedPorts[portName])) {
                    this.error(`infraItemId: ${id} port ${portName} Error: ${ErrorMessage.INVALID_VLAN_CONFIGURATION}`);
                    Util.throwCustomError(
                        400,
                        ErrorMessage.INVALID_VLAN_CONFIGURATION,
                        ErrorCode.INVALID_VLAN_CONFIGURATION
                    );
                }
            }

            if (
                Object.keys(mergedConfig.portsConfiguration).length !=
                typeData?.downlinkPort + typeData?.uplinkPort
            ) {
                this.error(
                    `infraItemId: ${id} Error: ${ErrorMessage.SWITCH_PORT_MISMATCH}`
                );
                Util.throwCustomError(
                    403,
                    ErrorMessage.SWITCH_PORT_MISMATCH,
                    ErrorCode.SWITCH_PORT_MISMATCH
                );
            }

            await this.switchConfigUtil.validateUplinkPorts(data[0]?.macAddress, data[0]?.orgId, mergedConfig.portsConfiguration, identId, this.toString());

            await this.profileUtil.normalizePortConfig(mergedConfig.portsConfiguration, true, this.toString());

            const verify = await this.switchConfigUtil.verifyConfiguration(
                mergedConfig.portsConfiguration,
                typeData?.downlinkPort,
                uplinkPortsOf(typeData),
                identId,
                data[0]?.macAddress,
                validateInheritEthernetProperty,
                validateSwitchInheritUplinkProperty,
                this.toString()
            );

            if (!verify) {
                this.error(
                    `infraItemId: ${id} Error: ${ErrorMessage.SWITCH_VALIDATION}`
                );
                Util.throwCustomError(
                    403,
                    ErrorMessage.SWITCH_VALIDATION,
                    ErrorCode.SWITCH_VALIDATION
                );
            }


            const tx = await this.wiredPortsRepository.dataSource.beginTransaction({});
            const txOptions = {transaction: tx};

            try {
                await this.inheritRepository.updateById(data[1]?.inheritId, {inheritConfiguration: mergedConfig}, txOptions);

                if (Object.keys(config.configuration?.portsConfiguration || {}).length > 0) {
                    const portConfig = mergedConfig?.portsConfiguration || {};
                    const updatedWiredPortList = Object.keys(portConfig).map((p: any) => {

                        let _portConfig = Util._objectWithoutProperties(portConfig[p], ['name']);
                        if (_portConfig?.isTrusted != undefined) {
                            _portConfig = {..._portConfig, trustedPort: _portConfig.isTrusted};
                            delete _portConfig.isTrusted;
                        }
                        _portConfig = this.switchConfigUtil.flattenVlanConfig(_portConfig);

                        return {
                            portId: mapNametoId[p],
                            portName: mapIdtoModifiedName[mapNametoId[p]],
                            portConfig: _portConfig,
                        };
                    });
                    for (const port of updatedWiredPortList) {
                        await this.wiredPortsRepository.updateAll(port, {infraItemId: id, portId: port.portId}, txOptions)
                    }
                }
                await tx.commit();
            } catch (e) {
                await tx.rollback();
                this.error(`Error: `, e);
                throw e;
            }

            const profileData: any = await this.profileRepository.findOne({
                where: {
                    profileId: data[0]?.switchProfileId,
                    isActive: true,
                },
            });

            if (!profileData) {
                this.error(`profileId: ${data[0]?.switchProfileId} Error: No Profile ${data[0]?.switchProfileId} found`);
                Util.throwCustomError(
                    404,
                    ErrorMessage.PROFILE_NOT_FOUND,
                    ErrorCode.PROFILE_NOT_FOUND
                );
            }

            const prfConfig =
                profileData?.profileConfiguration.switchProfile.switchModels[
                typeData.infraTypeId
                ];

            prfConfig["services"] =
                profileData?.profileConfiguration.switchProfile.services;

            const res = await this.switchConfigUtil.inheritBuilder(
                data[0],
                prfConfig,
                typeData,
                identId,
                this.toString()
            );

            var infra = JSON.parse(JSON.stringify(data[0]));
            infra.operation = OPERATION_SWITCHPROFILE;
            infra.configuration = res;

            if (infra?.customConfig == false) {
                this.configUtil.batchPushInfraConfiguration(
                    [infra],
                    identId,
                    '',
                    this.toString()
                );
            }
        } catch (e) {
            this.error(`Error: `, e);
            Util.throwInternalError(e);
        }
    }

    @get("/v1/inherit/switch/{id}", {
        responses: {
            '200': {
                description: "Switch inherit configuration retrieved successfully",
                content: {
                    "application/json": {
                        schema: {
                            title: "InheritSwitchConfiguration",
                            description: "Inherit Switch Configuration with Profile Merge",
                            type: "object",
                            additionalProperties: false,
                            required: ["configuration"],
                            properties: {
                                ...Util._objectWithProperties(switchInheritProperty, [
                                    "configuration",
                                ]),
                                switchProfileId: {type: "number"},
                                profileName: {type: "string"},
                            } as SchemaObject,
                        },
                    },
                },
            },
            '404': {
                description: "Infrastructure, inherit record, or profile not found",
            },
            '403': {
                description: "Invalid organization or not a switch",
            },
        },
        summary: "Get switch inherit configuration with profile merge",
        description: `Retrieves the inherit configuration for a switch, merged with the assigned switch profile to show the effective configuration. Displays which settings are inherited from the profile versus device-specific overrides.

**Key Validations:**
- Inherit record must exist for the infrastructure
- Infrastructure must exist, be active, and belong to the specified organization
- Organization must be valid and accessible at venue level
- Infrastructure type must be a switch category (verified against \`CATEGORY_SWITCH\`)
- Switch profile (\`switchProfileId\`) must exist and be active

**Query Parameters:**
- \`orgId\`: Organization ID for validation and access control

**Path Parameters:**
- \`id\`: Infrastructure item ID (\`infraItemId\`)

**Response:**
Returns an object containing:
- \`configuration\`: Merged configuration object with:
  - \`portsConfiguration\`: Port-by-port configuration showing inherit values and profile defaults
  - Fields marked as \`"ProfileValue"\` indicate values inherited from the switch profile
  - Device-specific overrides show actual configured values
- \`switchProfileId\`: ID of the assigned switch profile
- \`profileName\`: Name of the assigned switch profile
- \`ssh\`: SSH configuration object (only visible to MSP/Shasta administrators)
- \`randomPassword\`: Random password enabled status (only visible to MSP/Shasta administrators)

**Behavior:**
- Loads inherit configuration from \`WiredPorts\` table if available
- Converts port configuration from flattened to nested VLAN format (\`nestVlanConfig\`)
- Merges inherit configuration with switch profile model configuration
- Profile values displayed with \`"ProfileValue"\` placeholder to indicate inheritance
- Port names mapped from internal IDs (\`portId\`) to display names (\`ethernet1\`, \`uplink1\`, etc.)
- Admin users (\`isMSPAdmin\` or \`isShastaAdmin\`) receive additional security-related fields

**Error Responses:**
- **404**: Inherit record missing, infrastructure not found, or switch profile not found
- **403**: Organization validation failed or infrastructure is not a switch device`,
    })
    @tags("APIs")
    @authenticate({
        strategy: "auth0-jwt",
        options: {scopes: [PERMISSION.INFRA.VIEW], checkForVenue: true},
    })
    async getSwitchConfig(
        @param(infraItemIdPathProperty) id: number,
        @param(orgIdQueryProperty) orgId: number
    ): Promise<any> {
        const identId = this.currentUser?.identityId;
        try {
            this.info(`Params => infraItemId : ${id} orgId: ${orgId}`);

            const data = await Promise.all([
                this.infrastructureRepository.findOne({
                    where: {infraItemId: id, isActive: true, orgId: orgId},
                }),
                this.inheritRepository.findOne({
                    where: {infraItemId: id},
                }),
                this.wiredPortsRepository.find({
                    where: {infraItemId: id},
                    order: ["portId ASC"],
                })
            ])

            if (!data[1]) {
                this.error(`infraItemId: ${id} Error: ${ErrorMessage.INHERIT_MISSING}`);
                Util.throwCustomError(
                    404,
                    ErrorMessage.INHERIT_MISSING,
                    ErrorCode.INHERIT_MISSING
                );
            }

            if (!data[0]) {
                this.error(
                    `infraItemId: ${id} Error: ${ErrorMessage.INFRASTRUCTURE_NOT_FOUND}`
                );
                Util.throwCustomError(
                    404,
                    ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
                    ErrorCode.INFRASTRUCTURE_NOT_FOUND
                );
            }
            const validateOrg = await this.orgUtil.verifyParent(
                orgId
            );
            this.orgUtil.verifyVenueLevel({
                venueId: data[0]?.venueId,
                sessionId: orgId,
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
            const switchTypes: any = await this.infraModelCache.getInfraTypes(
                CATEGORY_SWITCH
            );

            if (!switchTypes.includes(data[0]?.infraTypeId)) {
                this.error(
                    `infraItemId: ${id} Error: ${ErrorMessage.SWITCH_OPERATION}`
                );
                Util.throwCustomError(
                    403,
                    ErrorMessage.SWITCH_OPERATION,
                    ErrorCode.SWITCH_OPERATION
                );
            }

            const profileData: any = await this.profileRepository.findOne({
                where: {
                    profileId: data[0]?.switchProfileId,
                    isActive: true,
                },
            });

            if (!profileData) {
                this.error(`profileId: ${data[0]?.switchProfileId} Error: No Profile ${data[0]?.switchProfileId} found`);
                Util.throwCustomError(
                    404,
                    ErrorMessage.PROFILE_NOT_FOUND,
                    ErrorCode.PROFILE_NOT_FOUND
                );
            }

            let typeId: any = data[0]?.infraTypeId;

            const prfConfig =
                profileData?.profileConfiguration.switchProfile.switchModels[typeId];

            const randomPassword =
                profileData?.profileConfiguration.switchProfile.services[
                    "random-password"
                ]?.password;
            const wiredPortList = data[2] ?? [];

            const {mapNametoId, mapIdtoName, mapIdtoModifiedName} = this.configUtil.getPortMapping(wiredPortList, data[0]?.infraCategory!);
            let tempInheritConfiguration = data[1]?.inheritConfiguration as any;
            if (wiredPortList.length > 0) {
                tempInheritConfiguration.portsConfiguration = wiredPortList.reduce((acc: any, p: any) => {

                    acc[mapIdtoName[p.portId]] = this.switchConfigUtil.nestVlanConfig(p.portConfig);
                    acc[mapIdtoName[p.portId]].name = "";
                    return acc;
                }, {});
            }
            var buildConf = await this.switchConfigUtil.mergeConfiguration(
                tempInheritConfiguration,
                prfConfig,
                "ProfileValue",
                identId,
                this.toString()
            );

            var response: any = {
                configuration: buildConf,
                switchProfileId: profileData?.profileId,
                profileName: profileData?.profileName,
            };

            if (this.currentUser.isMSPAdmin || this.currentUser.isShastaAdmin) {
                response.ssh = profileData?.profileConfiguration?.switchProfile?.services?.ssh;
                response.randomPassword = profileData?.profileConfiguration?.switchProfile?.services?.["random-password"]?.enable;
            }

            return response;
        } catch (e) {
            this.error(`Error: ${Util.stringifyError(e)}`);
            Util.throwInternalError(e);
        }
    }

    @get("/v1/inherit/ap/{id}", {
        responses: {
            '200': {
                description: "Access point inherit configuration retrieved successfully",
                content: {
                    "application/json": {
                        schema: {
                            type: "object",
                            title: "APInheritConfiguration",
                            description: "Inherit Configuration for an Access Point",
                            properties: {
                                inheritConfiguration,
                                rfProfileId: {type: "integer"},
                                apProfileId: {type: "integer"},
                                rfProfileName: {type: "string"},
                                apProfileName: {type: "string"},
                                downlinkPort: {type: "integer"},
                            },
                        },
                    },
                },
            },
            '404': {
                description: "Infrastructure, inherit record, profile, infratype, or vStack not found",
            },
            '403': {
                description: "Invalid organization or not an access point",
            },
        },
        summary: "Get access point inherit configuration",
        description: `Retrieves the inherit configuration for an access point with support for both vStack-managed and traditional profile-based configurations. Response format varies based on venue type.

**Key Validations:**
- Infrastructure must exist, be active, and belong to the specified organization
- Inherit record must exist for the infrastructure item
- Infrastructure type must be an access point (verified against \`CATEGORY_AP\`)
- Organization must be valid and accessible at venue level
- Infrastructure type data must be available in cache (\`infraModelCache\`)
- RF profile (\`rfProfileId\`) must exist and be active in the organization
- AP profile (\`apProfileId\`) must exist and be active (non-vStack venues only)
- VStack configuration must exist if venue has \`vstack\` enabled

**Query Parameters:**
- \`orgId\`: Organization ID for validation and access control

**Path Parameters:**
- \`id\`: Infrastructure item ID (\`infraItemId\`)

**Response:**

*For vStack-enabled venues:*
- \`infraItemId\`: Infrastructure item ID
- \`ports\`: Array of port configurations with network-inherited values
  - Each port includes: \`portId\`, \`portName\`, \`portConfig\`, \`notes\`
  - Port config contains inherit values: \`speedInheritValue\`, \`duplexInheritValue\`, \`statusInheritValue\`, \`vlanInheritValue\`, \`taggedVlansInheritValue\`
  - Values derived from \`WiredPortNetworkMapping\` or \`VenueNetworkPortMapping\`
- \`rfProfileId\`: Radio frequency profile ID
- \`rfProfileName\`: RF profile name
- \`downlinkPort\`: Number of downlink ports on the device
- \`ssh\`: SSH configuration from vStack config (MSP/Shasta admins only)
- \`randomPassword\`: Random password setting from vStack (MSP/Shasta admins only)

*For non-vStack (traditional) venues:*
- \`inheritConfiguration\`: Merged AP configuration showing inherit values and profile defaults
  - \`Ports\`: Array of port configurations with \`name\` and port settings
  - Profile values indicated with \`"ProfileValue"\` placeholder
- \`rfProfileId\`: Radio frequency profile ID
- \`apProfileId\`: Access point profile ID
- \`rfProfileName\`: RF profile name
- \`apProfileName\`: AP profile name
- \`downlinkPort\`: Number of downlink ports available
- \`ssh\`: SSH enabled status from AP profile services (MSP/Shasta admins only)
- \`randomPassword\`: Random password setting from AP profile (MSP/Shasta admins only)

**Behavior:**
- Determines venue type (vStack vs traditional) from \`venueCache\`
- **vStack flow**: Queries network mappings with SQL, builds port list with inherited VLAN/link settings from networks
- **Traditional flow**: Merges inherit configuration from \`WiredPorts\` with AP profile \`InfraModels\` settings
- Port configurations mapped from internal \`portId\` to display names
- Admin users (\`isMSPAdmin\` or \`isShastaAdmin\`) receive additional management and security fields

**Error Responses:**
- **404**: Infrastructure not found, inherit missing, RF/AP profile not found, infrastructure type not found, or vStack configuration not found for vStack venues
- **403**: Organization validation failed or infrastructure is not an access point`,
    })
    @tags("APIs")
    @authenticate({
        strategy: "auth0-jwt",
        options: {scopes: [PERMISSION.INFRA.VIEW], checkForVenue: true},
    })
    async findAPofInfra(
        @param(infraItemIdPathProperty) id: number,
        @param(orgIdQueryProperty) orgId: number
    ): Promise<any> {
        const identId = this.currentUser?.identityId;

        try {
            this.info(`Params => infrastructure id: ${id} orgId: ${orgId}`);

            const AP = await this.infraModelCache.getInfraTypes(CATEGORY_AP);

            const data = await Promise.all([
                this.infrastructureRepository.findOne({
                    where: {
                        infraItemId: id,
                        isActive: true,
                        orgId: orgId
                    },
                }),
                this.inheritRepository.findOne({
                    where: {infraItemId: id},
                })
            ]);

            if (!data[0]) {
                this.error(`Error: No Infra ${id} found`);
                Util.throwCustomError(
                    404,
                    ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
                    ErrorCode.INFRASTRUCTURE_NOT_FOUND
                );
            }

            if (!data[1]) {
                this.error(
                    `infraItemId: ${id} Error: ${ErrorMessage.INHERIT_MISSING}`
                );
                Util.throwCustomError(
                    404,
                    ErrorMessage.INHERIT_MISSING,
                    ErrorCode.INHERIT_MISSING
                );
            }

            if (!AP.includes(data[0]?.infraTypeId!)) {
                this.error(
                    `infraItemId: ${id} Error: ${ErrorMessage.AP_OPERATION}`
                );
                this.response.status(404);
                Util.throwCustomError(
                    403,
                    ErrorMessage.AP_OPERATION,
                    ErrorCode.AP_OPERATION
                );
            }

            const [infraTypeData, isValidOrg] = await Promise.all([
                this.infraModelCache.get(data[0]?.infraTypeId!),
                this.orgUtil.verifyParent(orgId),
            ]);

            this.debug(`ValidateOrg result: ${isValidOrg}`);

            if (!isValidOrg) {
                this.error(`Error: ${ErrorMessage.INVALID_ORGANIZATION}`);
                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_ORGANIZATION,
                    ErrorCode.INVALID_ORGANIZATION
                );
            }

            if (!infraTypeData) {
                this.error(`Error: ${ErrorMessage.INFRATYPE_NOT_FOUND}`);
                Util.throwCustomError(
                    404,
                    ErrorMessage.INFRATYPE_NOT_FOUND,
                    ErrorCode.INFRATYPE_NOT_FOUND
                );
            }

            this.orgUtil.verifyVenueLevel({
                venueId: data[0]?.venueId,
                sessionId: orgId,
            });

            const venueData: any = await this.venueCache.get(data[0]?.venueId!);

            if (venueData?.vstack) {
                const mapInheritValue = (obj: any) => {
                    let inheritValue = {} as any;
                    for (const key in obj) {
                        inheritValue[key + 'InheritValue'] = obj[key];
                    }
                    return inheritValue;
                };

                const [rfProfileData, wiredPortList] = await Promise.all([
                    this.profileRepository.findOne({where: {profileId: data[0]?.rfProfileId, isActive: true, orgId: orgId}}),
                    this.wiredPortsRepository.execute(`
                        with res as (
                            select wp.*,
                                coalesce(wpn.network_id, vpn.network_id) as network_id
                            from "WiredPorts" wp
                            left join "WiredPortNetworkMapping" wpn on (wp.infra_item_id = wpn.infra_item_id and wp.port_id = wpn.port_id)
                            left join "VenueNetworkPortMapping" vpn on (wpn.network_id is null and vpn.venue_id = $2 and vpn.infra_type_id = $3 and vpn.port_id = wp.port_id)
                            where wp.infra_item_id = $1
                        )
                        select res.infra_item_id as "infraItemId", res.port_id as "portId", res.port_config as "portConfig", res.port_name as "portName", res.notes as "notes",
                        coalesce(configuration -> 'wired' -> 'settings' -> 'link', '{}'::json) as link,
                        coalesce(configuration -> 'general' -> 'taggedVlan', '[]'::json) as "taggedVlan",
                        coalesce(configuration -> 'general' -> 'untaggedVlan', null) as vlan
                        from res
                        left join "Network" net on (res.network_id is not null and res.network_id = net.network_id)
                        order by port_id asc`, [id, data[0]!.venueId, data[0]!.infraTypeId])
                ]);

                if (!rfProfileData) {
                    this.error(`profileId: ${data[0]?.rfProfileId} Error: No Profile ${data[0]?.rfProfileId} found`);
                    Util.throwCustomError(
                        404,
                        ErrorMessage.PROFILE_NOT_FOUND,
                        ErrorCode.PROFILE_NOT_FOUND
                    );
                }

                const ports = wiredPortList.map((p: any) => {
                    let portConfig = {
                        ...p.portConfig,
                        ...mapInheritValue({
                            speed: p.link?.speed,
                            duplex: p.link?.duplex,
                            status: p.link?.enabled,
                            vlan: p.vlan,
                            taggedVlans: p.taggedVlan,
                        })
                    };
                    return {portId: p.portId, portName: p.portName, portConfig, notes: p.notes ?? null};
                });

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
                    ports,
                    rfProfileId: data[0]?.rfProfileId,
                    rfProfileName: rfProfileData?.profileName,
                    downlinkPort: infraTypeData?.downlinkPort,
                };

                if (this.currentUser.isMSPAdmin || this.currentUser.isShastaAdmin) {
                    response.ssh = vstackData?.vStackConfig?.apConfig?.management?.ssh;
                    response.randomPassword = vstackData?.vStackConfig?.apConfig?.management?.randomPassword;
                }

                return response;
            } else {
                const [apProfileData, rfProfileData, wiredPortList] = await Promise.all([
                    this.profileRepository.findOne({where: {profileId: data[0]?.apProfileId, isActive: true, orgId: orgId}}),
                    this.profileRepository.findOne({where: {profileId: data[0]?.rfProfileId, isActive: true, orgId: orgId}}),
                    this.wiredPortsRepository.find({
                        where: {infraItemId: id},
                        order: ["portId ASC"],
                    })
                ]);

                if (!apProfileData) {
                    this.error(`profileId: ${data[0]?.apProfileId} Error: No Profile ${data[0]?.apProfileId} found`);
                    Util.throwCustomError(
                        404,
                        ErrorMessage.PROFILE_NOT_FOUND,
                        ErrorCode.PROFILE_NOT_FOUND
                    );
                }

                if (!rfProfileData) {
                    this.error(`profileId: ${data[0]?.rfProfileId} Error: No Profile ${data[0]?.rfProfileId} found`);
                    Util.throwCustomError(
                        404,
                        ErrorMessage.PROFILE_NOT_FOUND,
                        ErrorCode.PROFILE_NOT_FOUND
                    );
                }

                const infraProfileType: any = data[0]?.infraTypeId;

                const {mapIdtoName} = this.configUtil.getPortMapping(wiredPortList, data[0]?.infraCategory!);
                let tempInheritConfiguration = data[1]?.inheritConfiguration as any;
                if (wiredPortList.length > 0) {
                    tempInheritConfiguration.Ports = wiredPortList.map((p: any) => {
                        return {
                            name: mapIdtoName[p.portId],
                            ...p.portConfig,
                        };
                    });
                }
                const apProfile = (apProfileData as any).profileConfiguration.apProfile;
                const mergedConfig = await this.profileUtil.mergeAPProfile(tempInheritConfiguration, apProfile.InfraModels[infraProfileType], 'ProfileValue', this.toString());

                let response = JSON.parse(JSON.stringify(data[1]));
                response.inheritConfiguration = mergedConfig;
                response.rfProfileId = data[0]?.rfProfileId;
                response.apProfileId = data[0]?.apProfileId;
                response.apProfileName = apProfileData?.profileName;
                response.rfProfileName = rfProfileData?.profileName;
                response.downlinkPort = infraTypeData?.downlinkPort;

                if (this.currentUser.isMSPAdmin || this.currentUser.isShastaAdmin) {
                    response.ssh = Object.keys(apProfile?.services?.ssh || {}).length > 0;
                    response.randomPassword = apProfile?.services?.["random-password"];
                }

                return response;
            }
        } catch (e) {
            this.error(`Error: ${Util.stringifyError(e)}`);
            Util.throwInternalError(e);
        }
    }

    @put("/v1/inherit/ap/{id}", {
        responses: {
            '200': {
                description: "Access point inherit configuration updated successfully",
                content: {
                    "application/json": {
                        schema: {
                            type: "object",
                            description: "Merged inherit configuration",
                        },
                    },
                },
            },
            '404': {
                description: "Infrastructure or inherit record not found",
            },
            '403': {
                description: "Invalid organization, not an AP, or validation failed",
            },
        },
        summary: "Update AP inherit configuration (delegates to PATCH)",
        description: `Updates the inherit configuration for an access point. This endpoint delegates to the PATCH endpoint for actual processing.

**Key Validations:**
- Infrastructure must exist, be active, enabled, not demo status, and belong to organization
- Inherit record must exist for the infrastructure
- Organization must be valid parent
- Infrastructure type must be an access point (verified against \`CATEGORY_AP\`)
- Venue level access verified
- Port count must not exceed device \`downlinkPort\` capability (if \`Ports\` array provided)
- Port configuration validated against infrastructure model (if \`Ports\` array provided)
- VLAN configuration validated against supported ranges

**Required Fields:**
- \`configuration\`: Inherit configuration object (may include \`Ports\` array)
  - \`Ports\`: Array of port configurations (optional)
    - Each port: \`name\`, \`vlan\`, \`taggedVlans\`, \`speed\`, \`duplex\`, \`status\`, etc.
- \`orgId\`: Organization ID for validation

**Path Parameters:**
- \`id\`: Infrastructure item ID (\`infraItemId\`)

**Behavior:**
- Delegates all processing to the PATCH \`/v1/inherit/ap/{id}\` endpoint
- Merges incoming configuration with existing inherit settings via deep merge
- Updates \`Inherit\` and \`WiredPorts\` tables in a database transaction
- Triggers profile assignment to rebuild device config if \`customConfig\` is \`false\`
- Returns the fully merged configuration

**Error Responses:**
- **404**: Infrastructure not found or inherit record missing
- **403**: Invalid organization, not an AP, port count exceeded, port config invalid, or VLAN validation failed`,
    })
    @tags("APIs")
    @authenticate({
        strategy: "auth0-jwt",
        options: {scopes: [PERMISSION.PROFILE.MANAGE], checkForVenue: true},
    })
    async updateAPofInfra(
        @param(infraItemIdPathProperty) id: number,
        @requestBody({
            description: "Inherit for an Access Point",
            content: {
                "application/json": {
                    schema: {
                        title: "APInheritConfiguration",
                        description: "Inherit for an Access Point",
                        type: "object",
                        additionalProperties: false,
                        required: ["configuration", "orgId"],
                        properties: {
                            orgId: {type: "integer", minimum: 1},
                            configuration: inheritConfiguration,
                        },
                    },
                },
            },
        })
        apProfile: any
    ): Promise<any> {
        return this.updatePartialAP(id, apProfile);
        //     const identId = this.currentUser?.identityId;

        //     try {
        //         this.info(`Params => infrastructure id: ${id} Request Body : ${JSON.stringify(apProfile)}`);

        //         const AP = await this.infraModelCache.getInfraTypes(CATEGORY_AP);

        //         const data = await Promise.all([
        //             this.infrastructureRepository.findOne({
        //                 where: {
        //                     infraItemId: id,
        //                     isActive: true,
        //                     status: {nin: ["demo"]},
        //                     orgId: apProfile.orgId,
        //                     enabled: true
        //                 },
        //             }),
        //             this.inheritRepository.findOne({
        //                 where: {infraItemId: id},
        //             })
        //         ]);

        //         if (!data[0]) {
        //             this.error(`Error: No Infra ${id} found`);
        //             Util.throwCustomError(
        //                 404,
        //                 ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
        //                 ErrorCode.INFRASTRUCTURE_NOT_FOUND
        //             );
        //         }

        //         if (!data[1]) {
        //             this.error(
        //                 `infraItemId: ${id} Error: ${ErrorMessage.INHERIT_MISSING}`
        //             );
        //             Util.throwCustomError(
        //                 404,
        //                 ErrorMessage.INHERIT_MISSING,
        //                 ErrorCode.INHERIT_MISSING
        //             );
        //         }

        //         if (!AP.includes(data[0]?.infraTypeId!)) {
        //             this.error(
        //                 `infraItemId: ${id} Error: ${ErrorMessage.AP_OPERATION}`
        //             );
        //             Util.throwCustomError(
        //                 403,
        //                 ErrorMessage.AP_OPERATION,
        //                 ErrorCode.AP_OPERATION
        //             );
        //         }


        //         const validateOrg = await this.orgUtil.verifyParent(apProfile.orgId, true)

        //         this.debug(`ValidateOrg result: ${validateOrg}`);

        //         if (!validateOrg) {
        //             this.error(`Error: ${ErrorMessage.INVALID_ORGANIZATION}`);
        //             Util.throwCustomError(
        //                 403,
        //                 ErrorMessage.INVALID_ORGANIZATION,
        //                 ErrorCode.INVALID_ORGANIZATION
        //             );
        //         }

        //         this.orgUtil.verifyVenueLevel({
        //             venueId: data[0]?.venueId,
        //             sessionId: data[0]?.orgId,
        //         });

        //         // Validate port configuration
        //         const typeData = await this.infraModelCache.get(data[0]?.infraTypeId!);
        //         let verification = await this.profileUtil.verifyPortConfig(apProfile.configuration?.Ports, typeData);

        //         if (!verification) {
        //             this.error(`Error: ${ErrorMessage.INVALID_PORT_CONFIG}`);
        //             Util.throwCustomError(
        //                 403,
        //                 ErrorMessage.INVALID_PORT_CONFIG,
        //                 ErrorCode.INVALID_PORT_CONFIG
        //             );
        //         }

        //         this.profileUtil.validateModelVlanConfig(apProfile.configuration, data[0]?.infraTypeId, this.toString());

        //         await this.inheritRepository.updateById(data[1]?.inheritId, {inheritConfiguration: apProfile.configuration});


        //         var infraList: any = [data[0]?.infraItemId];


        //         if (data[0]?.customConfig == false) {
        //             this.infraProcessUtil.assignProfile(
        //                 infraList,
        //                 [],
        //                 data[0]?.orgId,
        //                 false,
        //                 data[0]?.apProfileId,
        //                 1,
        //                 AP,
        //                 identId,
        //                 this.toString()
        //             );
        //         }

        //         return;

        //     } catch (e) {
        //         this.error(`Error: ${Util.stringifyError(e)}`);
        //         Util.throwInternalError(e);
        //     }
    }

    @patch("/v1/inherit/ap/{id}", {
        responses: {
            '200': {
                description: "Access point inherit configuration updated successfully",
                content: {
                    "application/json": {
                        schema: {
                            type: "object",
                            description: "Merged inherit configuration after partial update",
                        },
                    },
                },
            },
            '404': {
                description: "Infrastructure or inherit record not found",
            },
            '403': {
                description: "Invalid organization, not an AP, port count exceeded, or validation failed",
            },
        },
        summary: "Partially update AP inherit configuration",
        description: `Partially updates the inherit configuration for an access point by merging provided values with existing configuration. Only updates specified fields while preserving others.

**Key Validations:**
- Infrastructure must exist, be active, enabled, not demo status (\`status\` not in \`["demo"]\`), and belong to organization
- Inherit record must exist for the infrastructure item
- Organization must be valid parent and accessible at venue level
- Infrastructure type must be an access point (verified against \`CATEGORY_AP\`)
- Port count must not exceed device \`downlinkPort\` capability (if \`Ports\` array provided)
- Port configuration validated using \`verifyPortConfig\` (if \`Ports\` array provided)
- VLAN configuration validated against infrastructure model using \`validateModelVlanConfig\`

**Required Fields:**
- \`configuration\`: Object containing partial inherit configuration
  - \`Ports\`: Array of port configurations (optional, can be partial list)
    - Each port must include \`name\` field
    - Optional fields: \`vlan\`, \`taggedVlans\`, \`speed\`, \`duplex\`, \`status\`, etc.
- \`orgId\`: Organization ID for validation and access control

**Path Parameters:**
- \`id\`: Infrastructure item ID (\`infraItemId\`)

**Behavior:**
- Retrieves existing inherit configuration from \`WiredPorts\` table
- Maps port names from internal IDs (\`portId\`) using \`getPortMapping\` for consistency
- Performs deep merge of existing and incoming configurations (\`mergeDeep\`)
  - Preserves all existing fields not specified in the update
  - Only updates/adds fields explicitly provided
- Validates merged configuration against infrastructure model and VLAN ranges
- Updates both \`Inherit\` and \`WiredPorts\` tables in a single database transaction
- Converts port configurations between display format (with \`name\`) and storage format (with \`portId\`, \`portName\`)
- Triggers AP profile assignment via \`assignProfile\` to rebuild device config if \`customConfig\` is \`false\`
- Returns the fully merged configuration object

**Error Responses:**
- **404**: Infrastructure not found or inherit record missing
- **403**: Organization invalid, not an access point, port count exceeds \`downlinkPort\`, port configuration invalid (\`INVALID_PORT_CONFIG\`), or VLAN validation failed (\`REQUIRED_PARAMETERS\`)`,
    })
    @tags("APIs")
    @authenticate({
        strategy: "auth0-jwt",
        options: {scopes: [PERMISSION.PROFILE.MANAGE], checkForVenue: true},
    })
    async updatePartialAP(
        @param(infraItemIdPathProperty) id: number,
        @requestBody({
            description: "Inherit for an Access Point",
            content: {
                "application/json": {
                    schema: {
                        title: "APInheritConfiguration",
                        description: "Inherit for an Access Point",
                        type: "object",
                        additionalProperties: false,
                        required: ["configuration", "orgId"],
                        properties: {
                            orgId: {type: "integer", minimum: 1},
                            configuration: inheritConfiguration
                        },
                    },
                },
            },
        })
        apProfile: any
    ): Promise<any> {
        const identId = this.currentUser?.identityId;

        try {
            this.info(`Params => infrastructure id: ${id} Request Body : ${JSON.stringify(apProfile)}`);

            const AP = await this.infraModelCache.getInfraTypes(CATEGORY_AP);

            const data = await Promise.all([
                this.infrastructureRepository.findOne({
                    where: {
                        infraItemId: id,
                        isActive: true,
                        status: {nin: ["demo"]},
                        orgId: apProfile.orgId,
                        enabled: true
                    },
                }),
                this.inheritRepository.findOne({
                    where: {infraItemId: id},
                }),
                this.wiredPortsRepository.find({
                    where: {infraItemId: id},
                    order: ["portId ASC"],
                })
            ]);

            if (!data[0]) {
                this.error(`Error: No Infra ${id} found`);
                Util.throwCustomError(
                    404,
                    ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
                    ErrorCode.INFRASTRUCTURE_NOT_FOUND
                );
            }

            if (!data[1]) {
                this.error(
                    `infraItemId: ${id} Error: ${ErrorMessage.INHERIT_MISSING}`
                );
                Util.throwCustomError(
                    404,
                    ErrorMessage.INHERIT_MISSING,
                    ErrorCode.INHERIT_MISSING
                );
            }

            if (!AP.includes(data[0]?.infraTypeId!)) {
                this.error(
                    `infraItemId: ${id} Error: ${ErrorMessage.AP_OPERATION}`
                );
                Util.throwCustomError(
                    403,
                    ErrorMessage.AP_OPERATION,
                    ErrorCode.AP_OPERATION
                );
            }


            const validateOrg = await this.orgUtil.verifyParent(apProfile.orgId, true)

            this.debug(`ValidateOrg result: ${validateOrg}`);

            if (!validateOrg) {
                this.error(`Error: ${ErrorMessage.INVALID_ORGANIZATION}`);
                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_ORGANIZATION,
                    ErrorCode.INVALID_ORGANIZATION
                );
            }

            this.orgUtil.verifyVenueLevel({
                venueId: data[0]?.venueId,
                sessionId: data[0]?.orgId,
            });

            const typeData: any = await this.infraModelCache.get(
                data[0]?.infraTypeId!
            );

            if (apProfile.configuration?.Ports?.length > 0) {
                if (typeData.downlinkPort < apProfile.configuration?.Ports.length) {
                    this.error(`Error: ${ErrorMessage.REQUIRED_PARAMETERS}`);
                    Util.throwCustomError(
                        403,
                        ErrorMessage.REQUIRED_PARAMETERS,
                        ErrorCode.REQUIRED_PARAMETERS
                    );
                }

                let verification = await this.profileUtil.verifyPortConfig(apProfile.configuration?.Ports, typeData);

                if (!verification) {
                    this.error(`Error: ${ErrorMessage.INVALID_PORT_CONFIG}`);
                    Util.throwCustomError(
                        403,
                        ErrorMessage.INVALID_PORT_CONFIG,
                        ErrorCode.INVALID_PORT_CONFIG
                    );
                }

            }


            const wiredPortList = data[2] ?? [];
            const {mapNametoId, mapIdtoName, mapIdtoModifiedName} = this.configUtil.getPortMapping(wiredPortList, data[0]?.infraCategory!);
            let tempInheritConfiguration = data[1]?.inheritConfiguration as any;
            if (wiredPortList.length > 0) {
                tempInheritConfiguration.Ports = wiredPortList.map((p: any) => {
                    return {
                        name: mapIdtoName[p.portId],
                        ...p.portConfig,
                    };
                });
            }

            let deepInheritConfig = _.cloneDeep(tempInheritConfiguration);

            let mergedConfig = this.infraProcessUtil.mergeDeep(deepInheritConfig, apProfile.configuration, identId, this.toString());

            for (const port of (mergedConfig?.Ports || [])) {
                if (this.switchConfigUtil.isInvalidPortVlanPayload(port)) {
                    this.error(`infraItemId: ${id} port ${port?.name} Error: ${ErrorMessage.INVALID_VLAN_CONFIGURATION}`);
                    Util.throwCustomError(
                        400,
                        ErrorMessage.INVALID_VLAN_CONFIGURATION,
                        ErrorCode.INVALID_VLAN_CONFIGURATION
                    );
                }
            }

            this.profileUtil.validateModelVlanConfig(mergedConfig, data[0]?.infraTypeId, this.toString());
            const tx = await this.wiredPortsRepository.dataSource.beginTransaction({});
            const txOptions = {transaction: tx};

            try {
                await this.inheritRepository.updateById(data[1]?.inheritId, {inheritConfiguration: mergedConfig}, txOptions);

                if (apProfile.configuration?.Ports?.length > 0) {
                    const updatedWiredPortList = mergedConfig?.Ports?.map((p: any) => {
                        return {
                            portId: mapNametoId[p.name],
                            portName: mapIdtoModifiedName[mapNametoId[p.name]],
                            portConfig: Util._objectWithoutProperties(p, ['name']),
                        };
                    });
                    for (const port of updatedWiredPortList) {
                        await this.wiredPortsRepository.updateAll(port, {infraItemId: id, portId: port.portId}, txOptions)
                    }
                }
                await tx.commit();
            } catch (e) {
                await tx.rollback();
                this.error(`Error: `, e);
                throw e;
            }

            var infraList: any = [data[0]?.infraItemId];


            if (data[0]?.customConfig == false) {
                this.infraProcessUtil.assignProfile(
                    infraList,
                    [],
                    data[0]?.orgId,
                    false,
                    data[0]?.apProfileId,
                    1,
                    AP,
                    identId,
                    this.toString()
                );
            }

            return mergedConfig;

        } catch (e) {
            this.error(`Error: ${Util.stringifyError(e)}`);
            Util.throwInternalError(e);
        }
    }
}
