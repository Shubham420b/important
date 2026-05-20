import {authenticate, AuthenticationBindings} from "@loopback/authentication";
import {inject} from "@loopback/core";
import {repository} from "@loopback/repository";
import {
    del,
    get, HttpErrors, oas,
    param,
    post,
    put,
    requestBody,
    Response,
    response,
    RestBindings,
    SchemaObject
} from "@loopback/rest";

import {CATEGORY_SWITCH} from '../constants/string';
import {BaseLogger} from '../logging';
import {
    infraItemIdPathProperty,
    infraProperty,
    Infrastructure,
    InfraType,
    infratypeProperty,
    InfraTypeRelations,
    isAdminQueryProperty,
    venueIdPathProperty,
} from "../models";
import {
    InfrastructureRepository,
    InfraTypeRepository,
    OrganizationRepository,
    VenueRepository,
    VStackRepository
} from "../repositories";
import {BatchFaultHandler} from '../services/faulthandling.service';
import {CacheBindings, InfraModelCache, VenueCache} from '../components/cache';
import {ReaderDbDataSource} from '../datasources';
import {ProfileRepository} from '../repositories/profile.repository';
const uuid = require('uuid')
const {PromisePool} = require("@supercharge/promise-pool");
var path = require("path");
var xl = require("excel4node");
const DIRECTORY = path.resolve(__dirname, "../../");
const fileName = "infrastructureImportTemplate.csv";



export class InternalController extends BaseLogger {
    constructor(
        @repository(InfrastructureRepository)
        public infrastructureRepository: InfrastructureRepository,
        @repository(VenueRepository)
        public venueRepository: VenueRepository,
        @repository(OrganizationRepository)
        public organizationRepository: OrganizationRepository,
        @repository(InfraTypeRepository)
        public infraTypeRepository: InfraTypeRepository,
        @repository(ProfileRepository)
        public profileRepository: ProfileRepository,
        @repository(VStackRepository)
        public vStackRepository: VStackRepository,
        @inject(CacheBindings.VENUE_CACHE) private venueCache: VenueCache,
        @inject('datasources.reader_db') private readerDataSource: ReaderDbDataSource,
        @inject(RestBindings.Http.RESPONSE) protected response: Response,
        @inject(CacheBindings.INFRA_MODEL_CACHE) private infraModelCache: InfraModelCache,
        @inject(AuthenticationBindings.CURRENT_USER, {optional: true}) private currentUser: IdentityContext = {} as IdentityContext,
    ) {
        super({
            method: currentUser.method,
            identifier: `${currentUser.tokenType} user:${currentUser?.identityId || 'unknown'}`,
            url: currentUser.url,
            os: currentUser.os,
            browser: currentUser.browser
        })

        this.batchTipHandler = new BatchFaultHandler()
    }
    batchTipHandler: BatchFaultHandler


    @authenticate({strategy: "custom-auth", options: {scopes: ["discrepancies"]}})
    @get("/v1/infrastructure/{id}/details", {
        responses: {
            '200': {
                description: "Infrastructure details retrieved successfully",
                content: {
                    "application/json": {
                        schema: {
                            title: "InfrastructureResponse",
                            description: "Infrastructure detailed response with admin fields",
                            type: "object",
                            properties: {
                                ...Util._objectWithoutProperties(infraProperty, [
                                    "venue",
                                    "ipAddress"
                                ]),
                                status: {type: "string"},
                                alarm: {type: "boolean"},
                                infraCategory: {type: "integer"},
                                infraItemId: {type: "integer"},
                                orgDisplayName: {type: "string"},
                                suggestedInfraTypeId: {type: "integer", nullable: true},
                                reportedModel: {type: "string", nullable: true},
                                bands: {
                                    type: "array", items: {
                                        type: "string",
                                        enum: ["6G", "5G", "2G"]
                                    }
                                }
                            },
                        },
                    },
                },
            },
            '404': {
                description: "Infrastructure not found",
            },
            '403': {
                description: "OLS access not enabled for switch",
            },
        },
        summary: "Get infrastructure details with admin management info",
        description: `Retrieves comprehensive infrastructure details including status, configuration, and profile information. Admin users receive additional SSH and random password settings from vStack or profile configurations.

**Key Validations:**
- Infrastructure must exist and have \`isActive\` set to \`true\`
- For switches (\`infraCategory\` = \`2\`): Organization must have OLS (OpenLineSwitch) enabled (\`capabilities.ols.ok\` = \`true\`)

**Query Parameters:**
- \`isAdmin\`: Boolean flag to include admin-only fields (\`ssh\`, \`randomPassword\`) in response

**Path Parameters:**
- \`id\`: Infrastructure item ID (\`infraItemId\`)

**Response:**
Returns an infrastructure object containing:
- **Core fields**: \`infraItemId\`, \`macAddress\`, \`infraDisplayName\`, \`description\`, \`serialNumber\`, \`assetTag\`, \`enabled\`
- **Type information**: \`infraTypeId\`, \`infraCategory\`, \`type\`, \`bands\` (e.g., \`["6G", "5G", "2G"]\`)
- **Profile references**: \`apProfileId\`, \`rfProfileId\`, \`switchProfileId\`
- **Organization/Venue**: \`orgId\`, \`venueId\`, \`venueName\`
- **Status fields**: \`status\`, \`alarm\` (always set to \`false\`), \`provisioned\`, \`realInfra\`
- **Source**: \`sourceId\`
- **Installation**: \`installationImage\`
- **Admin-only fields** (when \`isAdmin\` = \`true\`):
  - \`ssh\`: SSH configuration object or enabled status
  - \`randomPassword\`: Random password setting or enabled status

**Behavior:**
- Queries from read-only replica database (\`readerDataSource\`) for performance
- Automatically clears \`alarm\` flag in response (set to \`false\`)
- Fetches infrastructure type metadata (\`type\`, \`bands\`) from \`infraModelCache\`
- **For admin users (\`isAdmin\` = \`true\`):**
  - **Access Points** (\`infraCategory\` = \`1\`):
    - vStack venues: Retrieves SSH and random password from \`vStackConfig.apConfig.management\`
    - Traditional venues: Retrieves SSH (checks if \`services.ssh\` object exists) and random password from AP profile configuration
  - **Switches** (\`infraCategory\` = \`2\`):
    - vStack venues: Retrieves SSH and random password from \`vStackConfig.switchConfig.management\`
    - Traditional venues: Retrieves SSH and random password \`enable\` status from switch profile \`services\`
- Determines venue type (vStack vs traditional) via \`venueCache\`

**Error Responses:**
- **404**: Infrastructure item not found or \`isActive\` is \`false\` (\`INFRASTRUCTURE_NOT_FOUND\`)
- **403**: OLS not enabled for switch infrastructure (\`INVALID_OLS_ACCESS\`) - returned when \`infraCategory\` is \`2\` and organization's \`capabilities.ols.ok\` is not \`true\``,
    })
    async findByIdInternal(
        @param(infraItemIdPathProperty) id: number,
        @param(isAdminQueryProperty) isAdmin: boolean
    ): Promise<Infrastructure | any | null> {
        try {
            this.info(
                `Params=> id: ${id}`
            );

            const response: any = await this.readerDataSource.execute(`
                SELECT
                    i.infra_item_id as "infraItemId",
                    i.mac_address as "macAddress",
                    i.infra_display_name as "infraDisplayName",
                    i.description as "description",
                    i.status as "status",
                    i.real_infra as "realInfra",
                    i.installation_image as "installationImage",
                    i.serial_number as "serialNumber",
                    i.asset_tag as "assetTag",
                    i.enabled as "enabled",
                    i.infra_type_id as "infraTypeId",
                    i.infra_category as "infraCategory",
                    i.ap_profile_id as "apProfileId",
                    i.rf_profile_id as "rfProfileId",
                    i.switch_profile_id as "switchProfileId",
                    i.org_id as "orgId",
                    i.venue_id as "venueId",
                    i.venue_name as "venueName",
                    i.alarm as "alarm",
                    i.provisioned as "provisioned",
                    i.source_id as "sourceId",
					(o.capabilities->'ols'->>'ok')::boolean as "OLSEnable",
                    mm.suggested_infra_type_id as "suggestedInfraTypeId",
                    mm.reported_model as "reportedModel"
                FROM "Infrastructure" i
                LEFT JOIN "Organization" o ON i.org_id = o.org_id AND o.is_active = true
                LEFT JOIN "ModelMismatch" mm ON mm.infra_item_id = i.infra_item_id
                WHERE i.infra_item_id = $1 AND i.is_active = true
            `, [id]);

            this.debug(
                `infraItem ${id} response: ${JSON.stringify(
                    response
                )}`
            );

            if (!response || response.length === 0) {
                this.error(
                    `infraItemId: ${id} Error: ${ErrorMessage.INFRASTRUCTURE_NOT_FOUND
                    }`
                );
                this.response.status(404);
                Util.throwCustomError(
                    404,
                    ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
                    ErrorCode.INFRASTRUCTURE_NOT_FOUND
                );
            }

            const infrastructureData = response[0];

            if (!infrastructureData?.OLSEnable && infrastructureData.infraCategory == 2) {
                let err = {
                    error: {
                        "statusCode": 403,
                        "message": ErrorMessage.INVALID_OLS_ACCESS,
                        "code": ErrorCode.INVALID_OLS_ACCESS
                    }
                }
                return err;
            }

            if (isAdmin) {
                if (infrastructureData.infraCategory == 1) {

                    const venueData: any = await this.venueCache.get(infrastructureData.venueId);
                    if (venueData && venueData?.vstack) {
                        const vstackInfo: any = await this.vStackRepository.findOne({
                            where: {
                                venueId: venueData.siteId,
                                isActive: true
                            },
                            fields: ['vStackConfig']
                        })
                        if (vstackInfo) {
                            infrastructureData.ssh = vstackInfo?.vStackConfig?.apConfig?.management?.ssh;
                            infrastructureData.randomPassword = vstackInfo?.vStackConfig?.apConfig?.management?.randomPassword;
                        }

                    } else{
                        const apProfileData: any = await this.profileRepository.findOne({
                            where: {
                                profileId: infrastructureData.apProfileId,
                                isActive: true
                            }
                        })
                        if (apProfileData) {
                            infrastructureData.ssh = Object.keys(apProfileData?.profileConfiguration?.apProfile?.services?.ssh || {}).length > 0;
                            infrastructureData.randomPassword = apProfileData?.profileConfiguration?.apProfile?.services?.["random-password"];

                        }else{
                            this.info(
                                `apProfileId: ${infrastructureData.apProfileId} Error: ${ErrorMessage.PROFILE_NOT_FOUND
                                }`
                            );
                        }
                    }


                }
                if (infrastructureData.infraCategory == 2) {
                    const venueData: any = await this.venueCache.get(infrastructureData.venueId);
                    if (venueData && venueData?.vstack) {
                        const vstackInfo: any = await this.vStackRepository.findOne({
                            where: {
                                venueId: venueData.siteId,
                                isActive: true
                            },
                            fields: ['vStackConfig']
                        })
                        if (vstackInfo) {
                            infrastructureData.ssh = vstackInfo?.vStackConfig?.switchConfig?.management?.ssh;
                            infrastructureData.randomPassword = vstackInfo?.vStackConfig?.switchConfig?.management?.randomPassword;
                        }

                    } else if (infrastructureData.switchProfileId) {

                        const switchProfileData: any = await this.profileRepository.findOne({
                            where: {
                                profileId: infrastructureData.switchProfileId,
                                isActive: true
                            }
                        })
                        if (switchProfileData) {
                            infrastructureData.ssh = switchProfileData?.profileConfiguration?.switchProfile?.services?.ssh;
                            infrastructureData.randomPassword = switchProfileData?.profileConfiguration?.switchProfile?.services?.["random-password"]?.enable;

                        }
                    }

                }
            }


            this.response.status(200);
            let res = infrastructureData;
            this.debug(
                `res: ${JSON.stringify(
                    res
                )}`
            );

            // await this.infrastructureRepository.updateById(id, {alarm: false});
            res.alarm = false;

            const intype = await this.infraModelCache.get(res?.infraTypeId);

            res.type = intype?.type;
            res.bands = intype?.bands;
            delete res.OLSEnable;

            this.info(
                `Returning infrastructure ${id} data: ${JSON.stringify(
                    res
                )}`
            );

            return res;
        } catch (e) {
            this.error(
                `Error: ${Util.stringifyError(
                    e
                )}`
            );
            Util.throwInternalError(e);
        }
    }

    @authenticate({strategy: "custom-auth", options: {scopes: ["discrepancies"]}})
    @get("/v1/infrastructure/infraTypeList", {
        responses: {
            '200': {
                description: "Infrastructure types retrieved successfully",
                content: {
                    "application/json": {
                        schema: {
                            type: "array",
                            items: {
                                title: "InfraTypeResponse",
                                description: "InfraType response",
                                type: "object",
                                properties: {
                                    ...Util._objectWithoutProperties(infratypeProperty, [
                                        "uri",
                                        "release"
                                    ]),
                                    images: {type: "string"}
                                }
                            }
                        }
                    }
                }
            },
            '500': {
                description: "Internal server error",
            },
        },
        summary: "Get list of all infrastructure device types",
        description: `Retrieves a complete list of all available infrastructure types (device models) in the system. Includes access points, switches, and other network infrastructure types with their specifications.

**Key Validations:**
- None - this is a read-only lookup endpoint

**Response:**
Returns an array of infrastructure type objects, each containing:
- \`infraTypeId\`: Unique identifier for the infrastructure type
- \`type\`: Device type/model name
- \`manufacturer\`: Device manufacturer name
- \`bands\`: Supported radio bands (e.g., \`["6G", "5G", "2G"]\`) for wireless devices
- \`downlinkPort\`: Number of downlink ports on the device
- \`uplinkPort\`: Number of uplink ports on the device
- \`ports\`: Detailed port configuration object
- \`infraCategory\`: Category identifier (\`1\` = Access Point, \`2\` = Switch)
- \`images\`: Device image URL or identifier
- Additional device-specific specifications and capabilities

**Behavior:**
- Queries all records from \`InfraType\` table
- No filtering applied - returns complete catalog
- Excludes \`uri\` and \`release\` fields from response
- Useful for device selection dropdowns, compatibility checks, and inventory management

**Error Responses:**
- **500**: Internal server error during database query`,
    })

    async getAllInfraTypesList(
    ): Promise<
        (InfraType & InfraTypeRelations)[] | undefined
    > {
        const identId = this.currentUser?.identityId;

        try {

            const response = await this.infraTypeRepository.find();

            return response;
        } catch (e) {
            this.error(
                `Error: ${Util.stringifyError(
                    e
                )}`
            );
            Util.throwInternalError(e);
        }
    }
    @authenticate({strategy: "custom-auth", options: {scopes: ["discrepancies"]}})
    @get("/v1/internal/venues/{venueId}/vstack/order", {
        responses: {
            '200': {
                description: "vStack stack order retrieved successfully",
                content: {
                    "application/json": {
                        schema: {
                            type: "object",
                            properties: {
                                vstackId: {type: "integer", description: "vStack configuration ID"},
                                stackOrder: {
                                    type: "array",
                                    description: "Ordered array of infrastructure IDs in the stack",
                                    items: {type: "integer"}
                                }
                            }
                        }
                    }
                }
            },
            '500': {
                description: "Internal server error",
            },
        },
        summary: "Get vStack device ordering for a venue",
        description: `Retrieves the vStack configuration and stack ordering for a specific venue. The stack order determines the logical arrangement of infrastructure devices in a vStack deployment.

**Key Validations:**
- None - returns empty \`stackOrder\` array if vStack not configured for venue

**Path Parameters:**
- \`venueId\`: Venue ID to retrieve vStack order for

**Response:**
Returns an object containing:
- \`vstackId\`: vStack configuration ID (integer)
- \`stackOrder\`: Array of infrastructure item IDs (\`infraItemId\`) in their logical stack order
  - Each element is an \`infraItemId\` representing a device in the stack
  - Order matters - represents the physical or logical stacking arrangement
  - Empty array \`[]\` if no vStack configured for the venue

**Behavior:**
- Queries \`vstack\` table for the specified venue
- Returns first matching record if multiple exist
- Returns \`{stackOrder: []}\` if no vStack configuration found (no error thrown)
- Used for managing vStack topologies and device relationships

**Error Responses:**
- **500**: Internal server error during database query`,
    })

    async getVstackOrder(
        @param(venueIdPathProperty) id: number
    ): Promise<any> {

        try {

            const response = await this.infraTypeRepository.execute(`
                SELECT
                    vstack_id as "vstackId",
                    stack_order as "stackOrder"
                FROM "vstack"
                WHERE venue_id = $1
            `, [id]);

            return response.length > 0 ? response[0] : {stackOrder: []};
        } catch (e) {
            this.error(e);
            Util.throwInternalError(e);
        }
    }
}
