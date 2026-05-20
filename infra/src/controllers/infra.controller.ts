import {authenticate, AuthenticationBindings} from "@loopback/authentication";
import {inject, intercept} from "@loopback/core";
import {repository, Transaction} from "@loopback/repository";
import {
    del,
    get,
    oas,
    param,
    patch,
    post,
    put,
    requestBody,
    Response,
    response,
    RestBindings,
    SchemaObject,
    tags,
} from "@loopback/rest";
import {attachAccessPointObj, CMD_STATUS} from "../constants";
import {
    CATEGORY_ALL,
    CATEGORY_AP,
    CATEGORY_SWITCH,
    CUSTOM_MODEL,
    event,
    FAKE_INFRA,
    REAL_INFRA,
    STATUS_CONNECTED,
    STATUS_DEMO,
    STATUS_PENDING,
} from "../constants/string";
import {BaseLogger} from "../logging";
import {
    adminQueryProperty,
    bandwidthProperty,
    cablePortsProperty,
    commandProperty,
    deleteQueryProperty,
    iesProperty,
    infraCategoryPathProperty,
    infraItemIdPathProperty,
    infraProperty,
    infraRealProperty,
    Infrastructure,
    InfrastructureRelations,
    InfraType,
    infraTypeIdPathProperty,
    infratypeProperty,
    infraTypeQueryProperty,
    InfraTypeRelations,
    limitProperty,
    offsetProperty,
    orderByForVenueProperty,
    orderByProperty,
    orderProperty,
    orgIdPathProperty,
    orgIdQueryProperty,
    powerCyclePortsProperty,
    searchProperty,
    statusQueryProperty,
    triggerProperty,
    venueIdPathProperty,
    venueIdsQueryProperty,
} from "../models";
import {
    InfrastructureRepository,
    InfraTypeRepository,
    OrganizationRepository,
    VenueRepository,
    CommandHistoryRepository,
} from "../repositories";
import {
    InfraFunctions,
    OrgUtility,
} from "../services";
import {BatchFaultHandler} from "../services/faulthandling.service";
import {CdsService} from "../components/pki/services";
import {PkiBindings} from "../components/pki/keys";



import {CommandHistory, commandHistoryProperty} from "../models/command-history";
const uuid = require("uuid");
var xl = require("excel4node");
import {Base64} from 'js-base64';
import {TopicMessages} from 'kafkajs';
import {BULK_CATEGORY, BULK_OPERATION_STATUS} from '../services/bulkManager.service';
import PromisePool from '@supercharge/promise-pool';
import {APIClientBindings, APIClient} from '../components/api-client';
import {AWSBindings, S3ClientHandler} from '../components/aws';
import {CacheBindings, OrgCache, InfraModelCache} from '../components/cache';
import {CGWBindings} from '../components/cgw/keys';
import {EntityBindings, EntityHandler} from '../components/entity';
import {KafkaBindings, KafkaProducerHandler} from '../components/kafka';
import {MSPFQDNBindings, FQDNResolver} from '../components/msp-fqdn';
import {TipBindings, TipRestAPI} from '../components/tip';
import {BackProcessUtil, UtilBindings} from '../components/util';
import {vStackBindings, vStackService} from '../components';
import {infraCacheInterceptor, warehousePermissionInterceptor} from '../interceptors';
const fileName = "infrastructureImportTemplate.csv";
const CDS_ORG_ID = "ShastaCloud";

export class InfraController extends BaseLogger {
    constructor(
        @repository(InfrastructureRepository)
        public infrastructureRepository: InfrastructureRepository,
        @repository(VenueRepository)
        public venueRepository: VenueRepository,
        @repository(OrganizationRepository)
        public organizationRepository: OrganizationRepository,
        @repository(InfraTypeRepository)
        public infraTypeRepository: InfraTypeRepository,
        @repository(CommandHistoryRepository)
        public commandHistoryRepository: CommandHistoryRepository,
        @inject(KafkaBindings.PRODUCER_HANDLER)
        private producer: KafkaProducerHandler,
        @inject(UtilBindings.BACKPROCESS_UTIL) private backProcessUtil: BackProcessUtil,
        @inject(vStackBindings.VSTACK_SERVICE) private vStackService: vStackService,
        @inject(TipBindings.REST_API) public tipService: TipRestAPI,
        @inject(CacheBindings.ORG_CACHE) public orgCache: OrgCache,
        @inject("services.org-service") private orgUtil: OrgUtility,
        @inject(RestBindings.Http.RESPONSE) protected response: Response,
        @inject(AWSBindings.S3_HANDLER) protected s3ClientHandler: S3ClientHandler,
        @inject("services.infra-service") private infraFunctions: InfraFunctions,
        @inject(APIClientBindings.CLIENT) private apiClient: APIClient,
        @inject(EntityBindings.ENTITY_HANDLER) private entityHandler: EntityHandler,
        @inject(MSPFQDNBindings.FQDN_RESOLVER) private fqdnResolver: FQDNResolver,
        @inject(CacheBindings.INFRA_MODEL_CACHE) private infraModelCache: InfraModelCache,
        @inject(CGWBindings.CGW_ENABLED, {optional: true}) private CGW_ENABLED: boolean,
        @inject(PkiBindings.CDS_SERVICE) private cdsService: CdsService,
        @inject(AuthenticationBindings.CURRENT_USER, {optional: true})
        private currentUser: IdentityContext = {} as IdentityContext
    ) {
        super({
            method: currentUser.method,
            identifier: `${currentUser.tokenType} user:${currentUser?.identityId || "unknown"}`,
            url: currentUser.url,
            os: currentUser.os,
            browser: currentUser.browser,
        });
        this.batchTipHandler = new BatchFaultHandler();
    }
    batchTipHandler: BatchFaultHandler;

    @post("/v1/infrastructure", {
        responses: {
            '201': {
                description: "Infrastructure model instance",
                content: {
                    "application/json": {
                        schema: {
                            title: "InfrastructureResponse",
                            description: "Infrastructure Response",
                            type: "object",
                            additionalProperties: false,
                            properties: {
                                ...Util._objectWithoutProperties(infraProperty, [
                                    "isActive",
                                    "venueName",
                                    "connected",
                                    "description",
                                    "ipAddress",
                                ]),
                                status: {type: "string"},
                                alarm: {type: "boolean"},
                                venueName: {type: "string"},
                                description: {type: "string"},
                            },
                        },
                        example: {
                            infraItemId: 20145,
                            macAddress: "903cb32d35c1",
                            infraDisplayName: "AP-35c1",
                            description: "",
                            rfProfileId: 833,
                            apProfileId: 832,
                            switchProfileId: 0,
                            networkAlert: false,
                            ieeeNtwkAlr: false,
                            vxLanConfiguration: null,
                            infraCategory: 1,
                            customConfig: false,
                            status: "ONLINE",
                            createdAt: "2026-02-02T07:13:05.244Z",
                            updatedAt: "2026-04-19T05:13:05.100Z",
                            realInfra: true,
                            installationImage: {},
                            metadata: null,
                            currentFirmware: null,
                            serialNumber: null,
                            assetTag: null,
                            enabled: true,
                            infraTypeId: 10,
                            orgId: 269,
                            venueId: 787,
                            venueName: "API-MSP-BUS1",
                            alarm: false,
                            provisioned: "2026-02-02T07:12:58.515Z",
                            sourceId: 2,
                            type: "Ceiling",
                        },
                    },
                },
            },
            '400': {
                description: "Validation failure — duplicate MAC address, invalid MAC format, or missing required fields",
            },
            '401': {
                description: "Missing or invalid authentication token",
            },
            '403': {
                description: "Invalid organization or hierarchy violation",
            },
            '404': {
                description: "Venue or infrastructure type not found",
            },
            '409': {
                description: "MAC address already exists in the system",
            },
            '500': {
                description: "Internal server error",
            },
        },
        summary: "Create a new infrastructure item",
        description: `Creates a new infrastructure item within a venue. Supports three device modes: real devices (with MAC address), 3rd-party devices (\`realInfra=false\` with MAC), and shell devices (placeholder with no MAC).

**Key Validations:**
- Venue existence and active status
- Organization validity and hierarchy
- Infrastructure type exists and matches organization capabilities
- MAC address uniqueness (if provided)
- Source validation (must be \`sourceId=2\` for manual creation)

**Required Fields:**
- \`infraTypeId\`: Infrastructure type identifier
- \`infraDisplayName\`: Display name (3–32 characters, alphanumeric and \`',. _-\`)
- \`orgId\`: Organization ID
- \`realInfra\`: \`true\` for a managed real device (MAC required); \`false\` for a 3rd-party device (MAC required) or shell placeholder (no MAC)
- \`venueId\`: Venue ID where infrastructure is located
- \`sourceId\`: Must be \`2\` for manual creation

**Optional Fields:**
- \`macAddress\`: Required when \`realInfra=true\` (real device) or for 3rd-party devices (\`realInfra=false\` with MAC); omit for shell placeholders
- \`serialNumber\`: Device serial number (informational, no uniqueness constraint)
- \`assetTag\`: Asset tracking tag
- \`mapping\`: Activation mapping to claim an existing device (\`action: "clone"\`)

**Behavior:**
- Shell devices (no MAC) are created as inactive placeholders
- Real and 3rd-party devices trigger device provisioning and default profile assignment
- Activating an existing device via \`mapping\` transfers ownership
- Emits Kafka events for infrastructure creation and venue updates
- Triggers vStack order creation for switches (if applicable)

**Error Responses:**
- \`400\`: Invalid request body, duplicate MAC address, or validation failure
- \`401\`: Missing or invalid authentication token
- \`403\`: Invalid organization or insufficient permissions
- \`404\`: Venue or infrastructure type not found
- \`409\`: MAC address already exists in the system
- \`500\`: Internal server error`,
    })
    @tags("APIs")
    @authenticate({
        strategy: "auth0-jwt",
        options: {scopes: [PERMISSION.INFRA.MANAGE, PERMISSION.WAREHOUSE.MANAGE], checkAllScopes: false, checkForVenue: true},
    })
    @intercept(warehousePermissionInterceptor({orgPermission: PERMISSION.INFRA.MANAGE}))
    async create(
        @requestBody({
            description: "Infrastructure item to create",
            required: true,
            content: {
                "application/json": {
                    schema: {
                        type: "object",
                        additionalProperties: false,
                        required: [
                            "infraTypeId",
                            "infraDisplayName",
                            "orgId",
                            "realInfra",
                            "venueId",
                            "sourceId",
                        ],
                        properties: Util._objectWithProperties(infraProperty, [
                            "venueId",
                            "infraTypeId",
                            "macAddress",
                            "infraDisplayName",
                            "orgId",
                            "realInfra",
                            "sourceId",
                            "assetTag",
                            "serialNumber",
                            "mapping"
                        ]) as SchemaObject,
                    },
                    example: {
                        venueId: 101,
                        infraTypeId: 3,
                        macAddress: "aabbccddeeff",
                        infraDisplayName: "AP-Floor1-Room101",
                        orgId: 42,
                        realInfra: true,
                        sourceId: 2,
                        serialNumber: "SN123456789",
                        assetTag: "IT-AP-001",
                    },
                },
            },
        })
        infrastructure: any,
        @param({
            name: "moveInfraBetweenOrg",
            in: "query",
            schema: {type: "boolean", default: false},
            description: "Set to true to move existing infrastructure between organizations within the same top-level MSP hierarchy. Silently ignored if macAddress is not provided.",
        })
        moveInfraBetweenOrg: boolean = false
    ): Promise<Infrastructure | undefined | null> {
        const {infraResult} = await this.createInfra(
            infrastructure,
            {moveInfraBetweenOrg}
        );
        this.response.status(201);
        return infraResult?.data;
    }


    @post("/v1/infrastructure/import", {
        responses: {
            '201': {
                description: "Bulk Import Infrastructure Response",
                content: {
                    "application/json": {
                        schema: {
                            title: "InfrastructureResponse",
                            description: "Infrastructure Response",
                            type: "array",
                            items: {
                                type: "object",
                                additionalProperties: false,
                                properties: {
                                    ...Util._objectWithoutProperties(infraProperty, [
                                        "isActive",
                                        "connected",
                                        "ipAddress",
                                        "infraItemId",
                                        "description",
                                        "createdAt",
                                        "updatedAt",
                                        "orgId",
                                    ]),
                                    error: {type: "boolean"},
                                    errorMessage: {
                                        type: "array",
                                        items: {type: "string"},
                                    },
                                },
                            },
                        },
                        example: [
                            {
                                venueId: 101,
                                infraTypeId: 3,
                                macAddress: "aabbccddeeff",
                                infraDisplayName: "AP-Floor1-Room101",
                                venueName: "Building A",
                                realInfra: true,
                                sourceId: 2,
                                error: false,
                                errorMessage: [],
                            },
                            {
                                venueId: 101,
                                infraTypeId: 3,
                                macAddress: "112233445566",
                                infraDisplayName: "AP-Floor1-Room102",
                                venueName: "Building A",
                                realInfra: true,
                                sourceId: 2,
                                error: true,
                                errorMessage: ["MAC address already exists"],
                            },
                        ],
                    },
                },
            },
            '401': {
                description: "Missing or invalid authentication token",
            },
            '403': {
                description: "Invalid organization or hierarchy violation",
            },
            '404': {
                description: "Organization or venue not found",
            },
            '422': {
                description: "Empty request body",
            },
            '500': {
                description: "Internal server error",
            },
        },
        summary: "Bulk import infrastructure from CSV data",
        description: `Imports multiple infrastructure items from CSV data. Supports preview mode for validation before actual import, and auto-assignment of infrastructure to venues.

**Key Validations:**
- Organization validity and hierarchy
- Venue existence for each infrastructure item
- Infrastructure type validity and organization capability match
- MAC address format and uniqueness (if provided)
- Duplicate MAC detection within the import batch

**Query Parameters:**
- \`orgId\`: Organization ID (**required**)
- \`uuid\`: Unique identifier for this bulk import operation (**required**)
- \`preview\`: Boolean flag for preview mode (**required**)
  - \`true\`: Validates data and returns preview without creating records
  - \`false\`: Performs actual import
- \`autoAssign\`: Boolean flag to auto-assign infrastructure to venues (optional)
- \`venueId\`: Default venue ID for items without venue specified (optional)

**Request Body:**
- Array of infrastructure objects with fields:
  - \`venueId\`: Venue identifier (or use \`venueName\`)
  - \`venueName\`: Venue name (resolved to \`venueId\`)
  - \`infraTypeId\`: Infrastructure type ID
  - \`macAddress\`: Device MAC address — required for real devices (\`realInfra=true\`) and 3rd-party devices (\`realInfra=false\` with MAC); omit for shell placeholders (\`realInfra=false\` with no MAC)
  - \`infraDisplayName\`: Display name
  - \`realInfra\`: \`true\` for managed real device, \`false\` for 3rd-party device (with MAC) or shell placeholder (no MAC)
  - \`serialNumber\`: Device serial number (optional, informational only)
  - \`assetTag\`: Asset tag (optional)
  - \`infraItemId\`: Existing infrastructure ID for updates (optional)

**Behavior:**
- **Preview Mode**: Validates all records and returns validation results without database changes
- **Import Mode**: Creates infrastructure items asynchronously via bulk manager
- Virtual organizations validated separately from regular venues
- Auto-assignment distributes infrastructure across child venues
- Each item in response includes \`error\` flag and \`errorMessage\` array
- Import tracked by \`uuid\` for status monitoring

**Response:**
- Returns array of infrastructure objects with validation status
- Each object includes \`error\` boolean and \`errorMessage\` array
- HTTP Status 201 on success (even if individual items have errors)

**Error Responses:**
- \`401\`: Missing or invalid authentication token
- \`403\`: Invalid organization or insufficient permissions
- \`404\`: Organization or venue not found
- \`422\`: Empty request body
- \`500\`: Internal server error`,
    })
    @tags("APIs")
    @authenticate({
        strategy: "auth0-jwt",
        options: {scopes: [PERMISSION.INFRA.MANAGE, PERMISSION.WAREHOUSE.MANAGE], checkAllScopes: false, checkForVenue: true},
    })
    @intercept(warehousePermissionInterceptor({orgPermission: PERMISSION.INFRA.MANAGE, orgIdArgIndex: 0}))
    async importInfrastructuresInOrganization(
        @param({
            name: "orgId",
            in: "query",
            description: "Organization Id",
            required: true,
            schema: {type: "number"},
        })
        orgId: number,
        @param({
            name: "uuid",
            in: "query",
            description: "Unique UUID for bulk Import",
            required: true,
            schema: {type: "string"},
        })
        uuid: string,
        @param({
            name: "preview",
            in: "query",
            description: "Preview of CSV Data",
            required: true,
            schema: {type: "boolean"},
        })
        preview: boolean,
        @param({
            name: "autoAssign",
            in: "query",
            description: "Auto Assign of CSV Data",
            schema: {type: "boolean"},
        })
        autoAssign: boolean,
        @param({
            name: "venueId",
            in: "query",
            description: "Venue Id",
            schema: {type: "number"},
        })
        venueId: number,
        @requestBody({
            description: "Array of infrastructure items to import",
            required: true,
            content: {
                "application/json": {
                    schema: {
                        type: "array",
                        items: {
                            type: "object",
                            additionalProperties: false,
                            //required: ["venueId","infraTypeId","macAddress","infraDisplayName","realInfra"],
                            properties: {
                                venueId: {type: "integer"},
                                infraTypeId: {type: "integer"},
                                macAddress: {type: "string"},
                                infraDisplayName: {type: "string"},
                                venueName: {type: "string"},
                                realInfra: {type: "boolean"},
                                sourceId: {type: "integer", enum: [2]},
                                serialNumber: {type: "string"},
                                assetTag: {type: "string"},
                                infraItemId: {type: "integer"}
                            } as SchemaObject,
                        },
                    },
                    example: [
                        {
                            infraDisplayName: "AP-Floor1-Room101",
                            macAddress: "aabbccddeeff",
                            venueName: "Building A",
                            infraTypeId: 3,
                            realInfra: true,
                            sourceId: 2,
                        },
                        {
                            infraDisplayName: "Shell-AP-Placeholder",
                            venueName: "Building B",
                            infraTypeId: 3,
                            realInfra: false,
                            sourceId: 2,
                        },
                    ],
                },
            },
        })
        infrastructure: any
    ) {
        const identId = this.currentUser?.identityId;

        try {
            this.info(
                `Request Body => infrastructure: ${JSON.stringify(
                    infrastructure
                )} Query => orgId: ${orgId} preview: ${preview} autoAssign: ${autoAssign}`
            );

            autoAssign = autoAssign ?? false;
            const validateOrg = await this.orgUtil.verifyParent(orgId);
            this.debug(`ValidateOrg result: ${validateOrg}`);
            if (!validateOrg) {
                this.error(`${ErrorMessage.INVALID_ORGANIZATION}`);
                this.response.status(403);
                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_ORGANIZATION,
                    ErrorCode.INVALID_ORGANIZATION
                );
            }
            if (
                !infrastructure ||
                (Array.isArray(infrastructure) && !infrastructure.length)
            ) {
                this.error(`Error: ${ErrorMessage.BODY_NOT_SENT}`);
                this.response.status(400);
                Util.throwCustomError(
                    400,
                    ErrorMessage.BODY_NOT_SENT,
                    ErrorCode.BODY_NOT_SENT
                );
            }
            let venue: any;
            if (venueId) {
                venue = await this.venueRepository.findOne({where: {venueId: venueId, orgId: orgId, isActive: true}})
                if (!venue) {
                    this.error(`${ErrorMessage.VENUE_NOT_FOUND}`);
                    this.response.status(400);
                    Util.throwCustomError(
                        400,
                        ErrorMessage.VENUE_NOT_FOUND,
                        ErrorCode.VENUE_NOT_FOUND
                    );
                }
            }

            const virtualOrg = await this.organizationRepository.execute(
                `select venue_id, name from public."Venue" where org_id in (select org_id from public."Organization" where org_id = $1 and is_active=true and org_type_id = $2) and is_active=true`,
                [orgId, CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID]
            );

            if (virtualOrg.length) {
                infrastructure = infrastructure.map((infra: any) => {
                    infra.venueId = virtualOrg[0].venue_id;
                    infra.venueName = virtualOrg[0].name;
                    return infra;
                });
            } else if (venue) {
                infrastructure = infrastructure.map((infra: any) => {
                    if (!infra.venueId) {
                        infra.venueId = venue.venueId;
                        infra.venueName = venue.name;
                    }
                    return infra;
                });
            }
            infrastructure = infrastructure.map((infra: any) => {
                infra.orgId = orgId;
                return infra;
            });

            if (preview) {
                let {invalidData, validData, shellDevices} = await this.prePorcessBulkImport(infrastructure, orgId, true, autoAssign, venueId)
                let result = invalidData.concat(validData)
                this.response.status(201);
                return {infras: result, shellDevices};
            } else {
                let response: any = await this.startBulkImport(
                    identId,
                    uuid,
                    infrastructure,
                    orgId,
                    autoAssign,
                    venueId
                );
                this.response.status(response.status);
                return response;
            }
        } catch (e) {
            this.error(`Error: ${Util.stringifyError(e)}`);
            Util.throwInternalError(e);
        }
    }

    @put("/v1/infrastructure/{id}", {
        responses: {
            '200': {
                description: "Infrastructure PUT success",
                content: {
                    "application/json": {
                        schema: {
                            title: "InfrastructureResponse",
                            description: "Updated Infrastructure Response",
                            type: "object",
                            additionalProperties: false,
                            properties: {
                                ...Util._objectWithoutProperties(infraProperty, [
                                    "orgId",
                                    "isActive",
                                    "ipAddress",
                                    "connected",
                                ]),
                                status: {type: "string"},
                                alarm: {type: "boolean"},
                            },
                        },
                        example: {
                            infraItemId: 20145,
                            macAddress: "903cb32d35c1",
                            infraDisplayName: "AP-35c1-Updated",
                            description: "Relocated to east wing",
                            rfProfileId: 833,
                            apProfileId: 832,
                            switchProfileId: 0,
                            networkAlert: false,
                            ieeeNtwkAlr: false,
                            vxLanConfiguration: null,
                            infraCategory: 1,
                            customConfig: false,
                            status: "ONLINE",
                            createdAt: "2026-02-02T07:13:05.244Z",
                            updatedAt: "2026-04-20T10:00:00.000Z",
                            realInfra: true,
                            installationImage: {},
                            metadata: null,
                            currentFirmware: null,
                            serialNumber: null,
                            assetTag: "IT-AP-001",
                            enabled: true,
                            infraTypeId: 10,
                            venueId: 787,
                            venueName: "API-MSP-BUS1",
                            alarm: false,
                            provisioned: "2026-02-02T07:12:58.515Z",
                            sourceId: 2,
                            type: "Ceiling",
                        },
                    },
                },
            },
            '400': {
                description: "Validation failure — invalid MAC address format, infrastructure type change attempted, or organization change attempted",
            },
            '401': {
                description: "Missing or invalid authentication token",
            },
            '403': {
                description: "Invalid organization, hierarchy violation, or OLS capability not enabled for switch operations",
            },
            '404': {
                description: "Infrastructure, venue, or infrastructure type not found",
            },
            '409': {
                description: "MAC address already exists in the system",
            },
            '422': {
                description: "Empty request body",
            },
            '500': {
                description: "Internal server error",
            },
        },
        summary: "Update infrastructure item",
        description: `Updates an infrastructure item's properties. Supports MAC address changes (activate/deactivate/replace operations), venue moves, and property updates.

**Key Validations:**
- Infrastructure existence and active status
- Infrastructure type cannot be changed
- Organization cannot be changed
- MAC address uniqueness (if changing)
- Venue existence and organization match
- Organization validity and hierarchy
- Venue-level permissions

**Path Parameters:**
- \`id\`: Infrastructure item ID

**Updatable Fields:**
- \`venueId\`: Move to different venue
- \`infraDisplayName\`: Rename infrastructure (3–32 characters)
- \`macAddress\`: Activate MAC on a shell device (assign MAC where none existed)
- \`description\`: Update description
- \`serialNumber\`: Update serial number (informational, no uniqueness constraint)
- \`assetTag\`: Update asset tag
- \`enabled\`: Enable/disable infrastructure

**Behavior:**
- **MAC Address Changes**:
  - \`activate\`: Assign MAC to a shell device (device had no MAC before)
  - \`deactivate\`: Not supported via this endpoint — returns 400
  - \`replace\`: Not supported via this endpoint — returns 400
- **Venue Moves**: Triggers configuration rebuild and venue event emissions
- **Switch Venue Moves**: Reassigns built-in network mappings (FABRIC, AP_UPLINK)
- Automatically updates vStack orders for switches
- Emits Kafka events for infrastructure and venue updates
- Triggers configuration push if enabled state changes or venue moves
- Rollback support for failed operations

**Response:**
- Returns updated infrastructure object with status and alarm state
- HTTP Status 200 on success

**Error Responses:**
- \`400\`: Invalid update operation or MAC address validation failure
- \`401\`: Missing or invalid authentication token
- \`403\`: Invalid organization or insufficient permissions
- \`404\`: Infrastructure, venue, or infrastructure type not found
- \`409\`: MAC address already exists in the system
- \`422\`: Empty request body
- \`500\`: Internal server error`,
    })
    @tags("APIs")
    @authenticate({
        strategy: "auth0-jwt",
        options: {scopes: [PERMISSION.INFRA.MANAGE, PERMISSION.WAREHOUSE.MANAGE], checkAllScopes: false, checkForVenue: true},
    })
    @intercept(infraCacheInterceptor({orgPermission: PERMISSION.INFRA.MANAGE}))
    @intercept(warehousePermissionInterceptor({orgPermission: PERMISSION.INFRA.MANAGE}))
    async replaceById(
        @param(infraItemIdPathProperty) id: number,
        @requestBody({
            description: "Fields to update on the infrastructure item",
            required: true,
            content: {
                "application/json": {
                    schema: {
                        description: "Update Infrastructure details",
                        type: "object",
                        additionalProperties: false,

                        properties: Util._objectWithProperties(infraProperty, [
                            "venueId",
                            "infraTypeId",
                            "macAddress",
                            "infraDisplayName",
                            "orgId",
                            "description",
                            "serialNumber",
                            "assetTag",
                            "enabled",
                        ]) as SchemaObject,
                    },
                    example: {
                        infraDisplayName: "AP-Floor1-Room101-Updated",
                        description: "Relocated to east wing",
                        assetTag: "IT-AP-002",
                        enabled: true,
                    },
                },
            },
        })
        infrastructure: any
    ): Promise<Infrastructure | undefined | null> {
        const identId = this.currentUser?.identityId;

        try {
            this.info(`Request Body Infrastructure: ${JSON.stringify(infrastructure)}`);
            if (!infrastructure || Object.keys(infrastructure).length == 0) {
                this.error(`Error: Empty body sent by user ${identId}`);
                Util.throwCustomError(
                    400,
                    ErrorMessage.BODY_NOT_SENT,
                    ErrorCode.BODY_NOT_SENT
                );
            }

            const infraObj: any = await this.infrastructureRepository.findOne({
                where: {infraItemId: id, isActive: true}
            });

            if (!infraObj) {
                this.error(`Error: ${ErrorMessage.INFRASTRUCTURE_NOT_FOUND}`);
                Util.throwCustomError(
                    404,
                    ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
                    ErrorCode.INFRASTRUCTURE_NOT_FOUND
                );
            }
            this.debug(`infraObj: ${JSON.stringify(infraObj)}`);
            const infraTypeObj: any = await this.infraModelCache.get(infraObj!.infraTypeId);
            if (!infraTypeObj) {
                this.error(`Error: ${ErrorMessage.INFRATYPE_NOT_FOUND}`);
                Util.throwCustomError(
                    404,
                    ErrorMessage.INFRATYPE_NOT_FOUND,
                    ErrorCode.INFRATYPE_NOT_FOUND
                );
            }
            if (!infrastructure.infraTypeId) {
                infrastructure.infraTypeId = infraObj.infraTypeId;
            }
            if (infrastructure.infraTypeId && infrastructure.infraTypeId != infraObj.infraTypeId) {
                this.error(
                    `createInfra: ${infrastructure.macAddress} Error: ${ErrorMessage.INVALID_INFRATYPE}`
                );
                Util.throwCustomError(
                    400,
                    ErrorMessage.INVALID_INFRATYPE,
                    ErrorCode.INVALID_INFRATYPE
                );
            }
            if (infrastructure.orgIdPathProperty && infrastructure.orgId != infraObj.orgId) {
                this.error(
                    `createInfra: ${infrastructure.macAddress} Error: ${ErrorMessage.INVALID_ORGANIZATION}`
                );
                Util.throwCustomError(
                    400,
                    ErrorMessage.INVALID_ORGANIZATION,
                    ErrorCode.INVALID_ORGANIZATION
                );
            }
            if (infraTypeObj.infraCategory == 2) {
                const orgData = await this.organizationRepository.findOne({
                    where: {orgId: infraObj?.orgId, isActive: true},
                    fields: {capabilities: true, orgDisplayName: true}
                });
                if (!orgData?.capabilities?.ols?.ok) {
                    this.error(`${ErrorMessage.INVALID_OLS_ACCESS}`);
                    this.response.status(403);
                    Util.throwCustomError(
                        403,
                        ErrorMessage.INVALID_OLS_ACCESS,
                        ErrorCode.INVALID_OLS_ACCESS
                    );
                }
            }
            const ven = await this.venueRepository.findOne({
                where: {venueId: infraObj.venueId, isActive: true},
            });



            const mapping: any = {};
            if (infrastructure?.macAddress != undefined) {
                if (infrastructure?.macAddress == '') {
                    infrastructure.macAddress = null;
                }
                var re = new RegExp("[0-9a-fA-F]{12}");
                if (infrastructure?.macAddress && !re.test(infrastructure.macAddress)) {
                    // not valid macAddress
                    this.error(
                        `serial: ${infrastructure.macAddress} ${ErrorMessage.INVALID_MACADDRESS}`
                    );
                    Util.throwCustomError(
                        400,
                        ErrorMessage.INVALID_MACADDRESS,
                        ErrorCode.INVALID_MACADDRESS
                    );
                }
                if (infrastructure?.macAddress) {
                    infrastructure.macAddress = infrastructure.macAddress.toLowerCase();
                } else {
                    infrastructure.realInfra = false;
                }


                if (infrastructure?.macAddress != infraObj?.macAddress) {
                    if (infrastructure?.macAddress && infraObj?.macAddress == null) {
                        mapping.macAddress = infrastructure?.macAddress;
                        mapping.action = 'activate';
                    }
                    if (infrastructure?.macAddress == null && infraObj?.macAddress) {
                        mapping.macAddress = infraObj?.macAddress;
                        mapping.venueId = infraObj?.venueId;
                        mapping.orgId = infraObj?.orgId;
                        mapping.action = 'deactivate';
                        this.error(
                            `serial: ${infrastructure.macAddress} oldMACAddress: ${infraObj.macAddress} ${ErrorMessage.INVALID_MACADDRESS}`
                        );
                        Util.throwCustomError(
                            400,
                            ErrorMessage.INVALID_MACADDRESS,
                            ErrorCode.INVALID_MACADDRESS
                        );
                    }
                    if (infrastructure?.macAddress != null && infraObj?.macAddress != null) {
                        mapping.macAddress = infrastructure?.macAddress;
                        mapping.oldMACAddress = infraObj?.macAddress;
                        mapping.action = 'replace';
                        this.debug(`macAddress: ${infrastructure.macAddress} oldMACAddress: ${infraObj.macAddress} Not allowed to replace`);
                        Util.throwCustomError(
                            400,
                            ErrorMessage.INVALID_MACADDRESS,
                            ErrorCode.INVALID_MACADDRESS
                        );
                    }

                }

            }

            const getCategoryInfrastructure = await this.infraModelCache.getCategory(infraObj?.infraTypeId);




            var venueObj;

            if (infrastructure.venueId) {
                venueObj = await this.venueRepository.findOne({
                    where: {
                        venueId: infrastructure.venueId,
                        orgId: infraObj.orgId,
                        isActive: true,
                    },
                });
                this.debug(`venueObj: ${JSON.stringify(venueObj)}`);
                if (!venueObj) {
                    this.error(`Error: ${ErrorMessage.VENUE_NOT_FOUND}`);
                    Util.throwCustomError(
                        404,
                        ErrorMessage.VENUE_NOT_FOUND,
                        ErrorCode.VENUE_NOT_FOUND
                    );
                }
            } else {
                venueObj = {...ven};
                infrastructure.venueId = venueObj?.venueId;
            }

            await this.orgUtil.verifyParent(infraObj.orgId);
            this.orgUtil.verifyVenueLevel({
                venueId: infrastructure.venueId,
                sessionId: infraObj.orgId,
            });

            let revertAction = null;
            const kafkaMessages: any = [];
            const otherUpdateKafkaPayload: any = {};
            if (mapping?.action == 'activate') {
                this.debug(`activate: ${JSON.stringify(infrastructure)}`);
                infrastructure.realInfra = true;
                const {infraResult, revertInfraCreation, topicMessages} = await this.createInfra(
                    {
                        infraTypeId: infrastructure.infraTypeId ?? infraObj.infraTypeId,
                        infraDisplayName: infrastructure.infraDisplayName ?? infraObj.infraDisplayName,
                        orgId: infrastructure.orgId ?? infraObj.orgId,
                        realInfra: true,
                        venueId: infrastructure.venueId ?? infraObj.venueId,
                        sourceId: infrastructure.sourceId ?? infraObj.sourceId,
                        macAddress: infrastructure.macAddress ?? infraObj.macAddress,
                    }, {
                    dbAction: false,
                    throwErrorOnCertFailure: false,
                }
                );
                infrastructure = {...infrastructure, ...infraResult?.data};
                revertAction = revertInfraCreation;

                otherUpdateKafkaPayload.status = infrastructure.status;
                otherUpdateKafkaPayload.realInfra = infrastructure.realInfra;
                otherUpdateKafkaPayload.provisioned = infrastructure.provisioned;
                otherUpdateKafkaPayload.mapping = {...mapping};

                kafkaMessages.push(...topicMessages);
            } else if (mapping?.action == 'deactivate') {
                // const {publishInfraDeleteMessage, revertInfraDeletion} = await this.d1eleteInfra({
                //     infraItemId: infraObj.infraItemId,
                //     macAddress: infraObj.macAddress,
                //     infraDisplayName: infraObj.infraDisplayName,
                //     siteId: ven?.siteId,
                //     venueId: infraObj.venueId,
                //     orgId: infraObj.orgId,
                //     tipVenueId: ven?.tipVenueId,
                //     infraCategory: infraTypeObj?.infraCategory,
                //     tipDeviceType: infraTypeObj?.tipDeviceType,
                //     infraTypeId: infraObj.infraTypeId,
                //     status: infraObj.status,
                //     publishOnKafka: false,
                //     identityId: identId,
                //     dbAction: false
                // });
                // revertAction = revertInfraDeletion;
                // infrastructure.status = 'shell';
                // infrastructure.realInfra = false;
                // infrastructure.installationImage = {};
                // otherUpdateKafkaPayload.status = 'shell';
                // otherUpdateKafkaPayload.realInfra = false;
                // otherUpdateKafkaPayload.mapping = {...mapping};
                // if (publishInfraDeleteMessage) {
                //     kafkaMessages.push(...await p1ublishInfraDeleteMessage());
                // }
            } else if (mapping?.action == 'replace') {

            } else {
                const {infraSDKResult, revertInfraUpdationAtSDK} = await this.updateInfraAtSDK({
                    newInfraObj: {
                        infraItemId: infraObj.infraItemId,
                        macAddress: infrastructure?.macAddress,
                        infraDisplayName: infrastructure?.infraDisplayName,
                        siteId: venueObj?.siteId,
                        venueId: infrastructure.venueId,
                        orgId: venueObj?.orgId,
                        tipVenueId: venueObj?.tipVenueId,
                        infraCategory: infraTypeObj?.infraCategory,
                        tipDeviceType: infraTypeObj?.tipDeviceType,
                        infraTypeId: infraObj.infraTypeId
                    }, oldInfraObj: {
                        infraItemId: infraObj.infraItemId,
                        macAddress: infraObj.macAddress,
                        infraDisplayName: infraObj.infraDisplayName,
                        siteId: ven?.siteId,
                        venueId: infraObj.venueId,
                        orgId: infraObj.orgId,
                        tipVenueId: ven?.tipVenueId,
                        infraCategory: infraTypeObj?.infraCategory,
                        tipDeviceType: infraTypeObj?.tipDeviceType,
                        infraTypeId: infraObj.infraTypeId
                    }, identityId: identId
                });
                if (infraSDKResult.error) {
                    this.debug(
                        `tipService updateAccessPont response: Error`,
                        infraSDKResult.error
                    );
                    Util.throwTipError(infraSDKResult.error);
                }
                revertAction = revertInfraUpdationAtSDK;
            }
            let infraItemNew = infrastructure;
            infraItemNew.updatedAt = new Date();
            infraItemNew.venueId = infrastructure.venueId ?? venueObj?.venueId;
            infraItemNew.venueName = venueObj?.venueName;

            this.debug(`infraItemNew: ${JSON.stringify(infraItemNew)}`);

            try {
                const res = {...infraObj, ...infraItemNew};



                this.debug(
                    `infrastructureRepo findOne response: ${JSON.stringify(res)}`
                );

                let pushVenueConfig = mapping?.action == 'activate' || (infraObj?.infraDisplayName !== res?.infraDisplayName || (res?.enabled !== infraObj?.enabled && res?.enabled === true)) ? false : true;
                if (infraObj?.venueId !== res?.venueId) {
                    this.debug(`venueId changed, Old: ${infraObj?.venueId} New: ${res?.venueId}`);
                    pushVenueConfig = true;
                }
                this.debug(`pushVenueConfig: ${pushVenueConfig}`);
                let profiles: any;
                let toUpdateFields: any = {};
                if (res.enabled && (mapping?.action == 'activate' || infraObj?.venueId !== res?.venueId || infraObj?.infraDisplayName !== res?.infraDisplayName)) {
                    if (res.infraCategory == 1) {
                        profiles = await this.backProcessUtil.getInfraProfiles([res], {venue: venueObj, logPrefix: this.toString(), pushVenueConfig});

                        otherUpdateKafkaPayload.apProfileId = profiles[0].apProfileId;
                        otherUpdateKafkaPayload.rfProfileId = profiles[0].rfProfileId;
                        otherUpdateKafkaPayload.apProfile = profiles[0].apProfile;
                        otherUpdateKafkaPayload.rfProfile = profiles[0].rfProfile;
                        toUpdateFields = {
                            apProfileId: profiles[0].apProfileId,
                            rfProfileId: profiles[0].rfProfileId,
                        }
                    } else {
                        profiles = await this.backProcessUtil.getSwitchProfiles([res], {venue: venueObj, logPrefix: this.toString(), pushVenueConfig});

                        otherUpdateKafkaPayload.switchProfileId = profiles[0].switchProfileId;
                        otherUpdateKafkaPayload.switchProfile = profiles[0].switchProfile;
                        toUpdateFields = {
                            switchProfileId: profiles[0].switchProfileId,
                        }
                    }
                }
                await this.infrastructureRepository.updateById(
                    id,
                    {...infraItemNew, ...toUpdateFields}
                );


                const updatedKafkaPayload = {
                    venueId: res.venueId,
                    previousVenueId: infraObj.venueId,
                    venueName: venueObj?.venueName,
                    infraItemId: res.infraItemId,
                    macAddress: res.macAddress ?? null,
                    serialNumber: res.serialNumber,
                    infraDisplayName: res.infraDisplayName,
                    isActive: true,
                    orgId: res.orgId,
                    infraCategory:
                        getCategoryInfrastructure == CATEGORY_AP ? 1 : 2,
                    assetTag: res?.assetTag,
                    enabled: res?.enabled,
                    ...otherUpdateKafkaPayload
                }

                kafkaMessages.push(...await this.publishInfraUpdateMessage({
                    updatedInfra: res,
                    previousInfra: infraObj,
                    updatedKafkaPayload,
                    infraTypeObj,
                    publishOnKafka: false,
                    identityId: identId,

                }))
                if (kafkaMessages.length > 0) {
                    await this.producer.sendBatch(identId, kafkaMessages);
                }
                await this.vStackService.updateVstackOrder(ven, venueObj, res.infraItemId, infraTypeObj, identId);

                // Reassign built-in network mappings (FABRIC + AP_UPLINK) when a switch moves to a different site
                if (infraObj?.venueId !== res?.venueId && res.infraCategory == 2) {
                    if (!ven?.vstack && venueObj?.siteId && venueObj?.vstack) {
                        // Moving from non-vStack venue to a vStack venue — apply default Fabric mapping
                        await this.backProcessUtil.applyDefaultNetworkMappingForInfrastructure(
                            {infraItemId: res.infraItemId, orgId: res.orgId, venueId: res.venueId},
                            res.infraCategory,
                            identId,
                            `PUT /v1/infrastructure/${id}`
                        );
                    }else if (ven?.siteId && venueObj?.siteId && ven.siteId !== venueObj.siteId && venueObj?.vstack) {
                        // Both venues have sites — transfer existing port mappings from old site to new site
                        await this.backProcessUtil.reassignBuiltInNetworkMappings(
                            {infraItemId: res.infraItemId, orgId: res.orgId, venueId: res.venueId},
                            ven.siteId,
                            venueObj.siteId,
                            identId,
                            `PUT /v1/infrastructure/${id}`
                        );
                    }

                    if (ven?.vstack && !venueObj?.vstack) {
                        // Moving from vStack venue to non-vStack venue — clear all old network mappings
                        await this.backProcessUtil.clearNetworkMappingsForInfrastructure(
                            res.infraItemId, identId, `PUT /v1/infrastructure/${id}`
                        );
                    }
                }
                if (mapping?.action == 'activate' || (infraObj?.venueId !== res?.venueId) || (infraObj?.infraDisplayName !== res?.infraDisplayName || (res?.enabled !== infraObj?.enabled && res?.enabled === true))) {
                    if (res.infraCategory == 1) {
                        this.backProcessUtil.buildInfraConfig([res], {venue: venueObj, profiles, publishOnKafka: true, logPrefix: this.toString(), pushVenueConfig, identityId: identId})
                    } else {
                        this.backProcessUtil.buildSwitchConfig([res], {venue: venueObj, profiles, publishOnKafka: true, logPrefix: this.toString(), pushVenueConfig, identityId: identId})
                    }
                }
                const data = Util._objectWithoutProperties(res, [
                    "isActive",
                ]);
                this.info(`Returning update response: ${JSON.stringify(data)}`);
                return data;
            } catch (e) {
                this.error(`Error: `, e);
                if (typeof revertAction === 'function') {
                    await revertAction();
                }

                throw e;
            }



        } catch (e) {
            this.error(`Error: `, e);
            Util.throwInternalError(e);
        }
    }

    @patch("/v1/infrastructure/{id}", {
        responses: {
            '200': {
                description: "Infrastructure PATCH success",
                content: {
                    "application/json": {
                        schema: {
                            title: "InfrastructureResponse",
                            description: "Updated Infrastructure Response",
                            type: "object",
                            additionalProperties: false,
                            properties: {
                                ...Util._objectWithoutProperties(infraProperty, [
                                    "orgId",
                                    "isActive",
                                    "ipAddress",
                                    "connected",
                                ]),
                                status: {type: "string"},
                                alarm: {type: "boolean"},
                            },
                        },
                        example: {
                            infraItemId: 20145,
                            macAddress: "903cb32d35c1",
                            infraDisplayName: "AP-35c1",
                            description: "Temporarily disabled for maintenance",
                            rfProfileId: 833,
                            apProfileId: 832,
                            switchProfileId: 0,
                            networkAlert: false,
                            ieeeNtwkAlr: false,
                            vxLanConfiguration: null,
                            infraCategory: 1,
                            customConfig: false,
                            status: "ONLINE",
                            createdAt: "2026-02-02T07:13:05.244Z",
                            updatedAt: "2026-04-20T10:00:00.000Z",
                            realInfra: true,
                            installationImage: {},
                            metadata: null,
                            currentFirmware: null,
                            serialNumber: null,
                            assetTag: null,
                            enabled: false,
                            infraTypeId: 10,
                            venueId: 787,
                            venueName: "API-MSP-BUS1",
                            alarm: false,
                            provisioned: "2026-02-02T07:12:58.515Z",
                            sourceId: 2,
                            type: "Ceiling",
                        },
                    },
                },
            },
            '400': {
                description: "Validation failure — invalid MAC address format, infrastructure type change attempted, or organization change attempted",
            },
            '401': {
                description: "Missing or invalid authentication token",
            },
            '403': {
                description: "Invalid organization, hierarchy violation, or OLS capability not enabled for switch operations",
            },
            '404': {
                description: "Infrastructure, venue, or infrastructure type not found",
            },
            '409': {
                description: "MAC address already exists in the system",
            },
            '422': {
                description: "Empty request body",
            },
            '500': {
                description: "Internal server error",
            },
        },
        summary: "Partially update infrastructure item",
        description: `Partially updates an infrastructure item's properties. This endpoint delegates to the PUT endpoint internally, allowing partial updates without requiring all fields.

**Key Validations:**
- Same as PUT \`/v1/infrastructure/{id}\` endpoint
- Infrastructure existence and active status
- Organization validity and venue-level permissions

**Path Parameters:**
- \`id\`: Infrastructure item ID

**Updatable Fields:**
- \`venueId\`: Move to different venue
- \`infraDisplayName\`: Rename infrastructure (3–32 characters)
- \`description\`: Update description
- \`serialNumber\`: Update serial number (informational, no uniqueness constraint)
- \`assetTag\`: Update asset tag
- \`enabled\`: Enable/disable infrastructure
- \`macAddress\`: Activate MAC on a shell device

**Behavior:**
- Internally delegates to PUT endpoint with same validation and behavior
- Only provided fields are updated; omitted fields remain unchanged
- Triggers same Kafka events and configuration updates as PUT

**Response:**
- Returns updated infrastructure object with status and alarm state
- HTTP Status 200 on success

**Error Responses:**
- \`400\`: Invalid update operation or MAC address validation failure
- \`401\`: Missing or invalid authentication token
- \`403\`: Invalid organization or insufficient permissions
- \`404\`: Infrastructure, venue, or infrastructure type not found
- \`409\`: MAC address already exists in the system
- \`422\`: Empty request body
- \`500\`: Internal server error`,
    })
    @tags("APIs")
    @authenticate({
        strategy: "auth0-jwt",
        options: {scopes: [PERMISSION.INFRA.MANAGE, PERMISSION.WAREHOUSE.MANAGE], checkAllScopes: false, checkForVenue: true},
    })
    @intercept(infraCacheInterceptor({orgPermission: PERMISSION.INFRA.MANAGE}))
    @intercept(warehousePermissionInterceptor({orgPermission: PERMISSION.INFRA.MANAGE}))
    async updateById(
        @param(infraItemIdPathProperty) id: number,
        @requestBody({
            description: "Fields to partially update on the infrastructure item",
            required: true,
            content: {
                "application/json": {
                    schema: {
                        description: "Update Infrastructure details",
                        type: "object",
                        additionalProperties: false,
                        properties: Util._objectWithProperties(infraProperty, [
                            "venueId",
                            "infraDisplayName",
                            "description",
                            "serialNumber",
                            "assetTag",
                            "enabled",
                            "macAddress",

                        ]) as SchemaObject,
                    },
                    example: {
                        enabled: false,
                        description: "Temporarily disabled for maintenance",
                    },
                },
            },
        })
        infrastructure: any
    ): Promise<Infrastructure | undefined | null> {
        return this.replaceById(id, infrastructure);
    }

    @put("/v1/infrastructure/move/venue/{venueId}", {
        responses: {
            '204': {
                description: "Bulk Move Infrastructure Success",
                content: {
                    "application/json": {
                        schema: {
                            title: "ResponseOfBulkMove",
                            type: "object",
                            properties: {
                                totalInfra: {type: "array", items: {type: "number"}},
                                successfulInfra: {type: "array", items: {type: "number"}},
                                failInfra: {type: "array", items: {type: "number"}},
                            },
                        },
                        example: {
                            totalInfra: [1001, 1002, 1003],
                            successfulInfra: [1001, 1002],
                            failInfra: [1003],
                        },
                    },
                },
            },
            '401': {
                description: "Missing or invalid authentication token",
            },
            '403': {
                description: "Invalid organization, hierarchy violation, or insufficient permissions",
            },
            '404': {
                description: "Target venue or organization not found",
            },
            '422': {
                description: "Empty request body",
            },
            '500': {
                description: "Internal server error",
            },
        },
        summary: "Bulk move infrastructure to different venue",
        description: `Moves multiple infrastructure items to a different venue. Supports cross-organization moves within the same hierarchy and handles vStack reassignment for switches.

**Key Validations:**
- Target venue existence and active status
- Organization validity for both source and target
- Organization hierarchy validation for cross-org moves
- Request body not empty
- Venue-level permissions
- Each infrastructure item's existence and permissions

**Path Parameters:**
- \`venueId\`: Target venue ID where infrastructure will be moved (**required**)

**Query Parameters:**
- \`orgId\`: Source organization ID (**required**)
- \`uuid\`: Unique identifier for this bulk operation (**required**)
- \`waitUntilDone\`: Boolean flag to wait for completion (default: false)
  - \`false\`: Returns immediately, operation runs asynchronously
  - \`true\`: Waits for completion and returns results

**Request Body:**
- Array of infrastructure item IDs (numbers) to move
- Duplicates are automatically removed

**Behavior:**
- **Asynchronous Mode** (\`waitUntilDone=false\`):
  - Initiates bulk move operation and returns immediately
  - Operation tracked by \`uuid\` for status monitoring
  - No response body returned
- **Synchronous Mode** (\`waitUntilDone=true\`):
  - Waits for all moves to complete
  - Returns summary with success/failure counts
- Validates organization hierarchy for cross-org moves
- Updates vStack orders for switches
- Triggers configuration rebuild and venue event emissions
- Reassigns built-in network mappings for switches
- Each item processed independently; partial failures possible

**Response:**
- **Async**: HTTP Status 204, no body
- **Sync**: Returns object with:
  - \`totalInfra\`: Array of all infrastructure IDs attempted
  - \`successfulInfra\`: Array of successfully moved IDs
  - \`failInfra\`: Array of failed infrastructure IDs

**Error Responses:**
- \`403\`: Invalid organization, hierarchy violation, or insufficient permissions
- \`404\`: Venue or organization not found
- \`422\`: Empty request body
- \`500\`: Internal server error`,
    })
    @tags("APIs")
    @authenticate({
        strategy: "auth0-jwt",
        options: {scopes: [PERMISSION.INFRA.MANAGE], checkForVenue: true},
    })
    async bulkMoveInfrastructure(
        @param({
            name: "venueId",
            in: "path",
            description: "venueId to which infrastructure is to be moved",
            required: true,
            schema: {type: "integer"},
        })
        venueId: number,
        @param({
            name: "orgId",
            in: "query",
            description: "orgId to which infrastructure belongs currently",
            required: true,
            schema: {type: "integer"},
        })
        orgId: number,
        @param({
            name: "uuid",
            in: "query",
            description: "Unique UUID for bulk move",
            required: true,
            schema: {type: "string"},
        })
        uuid: string,
        @param({
            name: "waitUntilDone",
            in: "query",
            description: "Set to true to get completion results",
            required: false,
            schema: {type: "boolean", default: false},
        })
        waitUntilDone: boolean,
        @requestBody({
            description: "Array of infrastructure item IDs to move to the target venue",
            required: true,
            content: {
                "application/json": {
                    schema: {
                        description: "Move Infrastructure details",
                        type: "array",
                        items: {
                            type: "number",
                        },
                    },
                    example: [1001, 1002, 1003],
                },
            },
        })
        infrastructure: any
    ) {
        const identId = this.currentUser?.identityId;
        waitUntilDone = waitUntilDone ? waitUntilDone : false;

        try {
            this.info(
                `Request Body Infrastructure: ${JSON.stringify(infrastructure)}`
            );
            if (!infrastructure) {
                this.error(`Error: Empty body sent by user ${identId}`);
                this.response.status(422);
                Util.throwCustomError(
                    422,
                    ErrorMessage.BODY_NOT_SENT,
                    ErrorCode.BODY_NOT_SENT
                );
            }
            if (infrastructure.length == 0) {
                this.error(`Error: Empty body sent by user ${identId}`);
                this.response.status(422);
                Util.throwCustomError(
                    422,
                    ErrorMessage.BODY_NOT_SENT,
                    ErrorCode.BODY_NOT_SENT
                );
            }
            infrastructure = Array.from(new Set(infrastructure));
            const ven = await this.venueRepository.findOne({
                where: {venueId: venueId, isActive: true},
            });
            this.debug(`venueRepo findOne response ven: ${JSON.stringify(ven)}`);
            if (!ven) {
                this.error(`Error: ${ErrorMessage.VENUE_NOT_FOUND}`);
                this.response.status(404);
                Util.throwCustomError(
                    404,
                    ErrorMessage.VENUE_NOT_FOUND,
                    ErrorCode.VENUE_NOT_FOUND
                );
            }

            await this.orgUtil.verifyParent(
                ven?.orgId ? ven.orgId : -1
            );
            if (orgId != ven?.orgId) {
                await this.orgUtil.verifyParent(orgId);
            }

            this.orgUtil.verifyVenueLevel({
                venueId: venueId,
                sessionId: ven?.orgId,
            });


            const orgData = await this.organizationRepository.findOne({
                where: {orgId: ven?.orgId, isActive: true},
            });

            if (!orgData) {
                this.error(`Error: ${ErrorMessage.ORGANIZATION_NOT_FOUND}`);
                this.response.status(404);
                Util.throwCustomError(
                    404,
                    ErrorMessage.ORGANIZATION_NOT_FOUND,
                    ErrorCode.ORGANIZATION_NOT_FOUND
                );
            }
            if (orgData?.orgId != orgId) {
                const checkHierarchy = await this.apiClient.interMicroServiceCall(
                    {
                        method: "GET",
                        url: `${process.env.ORG_URL}/organization/check-hierarchy?fromOrg=${orgId}&toOrg=${orgData?.orgId}`,
                    }
                );
                if (checkHierarchy.error) {
                    this.error(
                        `bulkMoveOperation: Error: `, checkHierarchy.error
                    );
                    Util.throwInternalError(checkHierarchy.error);
                }
                if (checkHierarchy.data == false) {
                    this.debug(
                        `bulkMoveOperation: Error: ${ErrorMessage.INFRASTRUCTURE_CANNOT_BE_MOVED}`
                    );
                    Util.throwCustomError(
                        403,
                        ErrorMessage.INFRASTRUCTURE_CANNOT_BE_MOVED,
                        ErrorCode.INFRASTRUCTURE_CANNOT_BE_MOVED
                    );
                }
            }

            if (waitUntilDone == false) {
                this.bulkMoveOperation(
                    uuid,
                    infrastructure,
                    orgData,
                    ven,
                    identId,
                    orgId
                );
                return;
            } else if (waitUntilDone == true) {
                const res = await this.bulkMoveOperation(
                    uuid,
                    infrastructure,
                    orgData,
                    ven,
                    identId,
                    orgId
                );
                this.info(`bulkMoveOperation: res: ${JSON.stringify(res)}`);
                return res;
            }
        } catch (e) {
            this.error(`Error: `, e);
            Util.throwInternalError(e);
        }
    }

    @put("/v1/infrastructure/state", {
        responses: {
            '204': {
                description: "Bulk Update Infrastructure State Success",
                content: {
                    "application/json": {
                        schema: {
                            title: "ResponseOfBulkUpdateState",
                            type: "object",
                            properties: {
                                totalInfra: {type: "array", items: {type: "number"}},
                                successfulInfra: {type: "array", items: {type: "number"}},
                                failInfra: {type: "array", items: {type: "number"}},
                            },
                        },
                        example: {
                            totalInfra: [1001, 1002, 1003],
                            successfulInfra: [1001, 1002],
                            failInfra: [1003],
                        },
                    },
                },
            },
            '401': {
                description: "Missing or invalid authentication token",
            },
            '403': {
                description: "Invalid organization or hierarchy violation",
            },
            '422': {
                description: "Empty request body",
            },
            '500': {
                description: "Internal server error",
            },
        },
        summary: "Bulk enable or disable infrastructure items",
        description: `Enables or disables multiple infrastructure items in bulk. Disabled infrastructure stops receiving configuration updates and is excluded from active monitoring.

**Key Validations:**
- Organization validity
- Request body not empty
- Each infrastructure item exists and belongs to specified organization
- Infrastructure items are active

**Query Parameters:**
- \`orgId\`: Organization ID (**required**)
- \`uuid\`: Unique identifier for this bulk operation (**required**)
- \`waitUntilDone\`: Boolean flag to wait for completion (default: false)
  - \`false\`: Returns immediately, operation runs asynchronously
  - \`true\`: Waits for completion and returns results
- \`state\`: State to set (**required**)
  - \`Enable\`: Enable infrastructure items
  - \`Disable\`: Disable infrastructure items

**Request Body:**
- Array of infrastructure item IDs (numbers) to update
- Duplicates are automatically removed

**Behavior:**
- **Asynchronous Mode** (\`waitUntilDone=false\`):
  - Initiates bulk state update and returns immediately
  - Operation tracked by \`uuid\` for status monitoring
  - No response body returned
- **Synchronous Mode** (\`waitUntilDone=true\`):
  - Waits for all updates to complete
  - Returns summary with success/failure counts
- **Enable**: Sets \`enabled=true\`, triggers configuration push
- **Disable**: Sets \`enabled=false\`, stops configuration updates
- Each item processed independently; partial failures possible
- Emits Kafka events for infrastructure state changes

**Response:**
- **Async**: HTTP Status 204, no body
- **Sync**: Returns object with:
  - \`totalInfra\`: Array of all infrastructure IDs attempted
  - \`successfulInfra\`: Array of successfully updated IDs
  - \`failInfra\`: Array of failed infrastructure IDs

**Error Responses:**
- \`401\`: Missing or invalid authentication token
- \`403\`: Invalid organization or insufficient permissions
- \`422\`: Empty request body
- \`500\`: Internal server error`,
    })
    @tags("APIs")
    @authenticate({
        strategy: "auth0-jwt",
        options: {scopes: [PERMISSION.INFRA.MANAGE]},
    })
    async bulkUpdateInfrastructureState(
        @param(orgIdQueryProperty) orgId: number,
        @param({
            name: "uuid",
            in: "query",
            description: "Unique UUID for bulk update state",
            required: true,
            schema: {type: "string"},
        })
        uuid: string,
        @param({
            name: "waitUntilDone",
            in: "query",
            description: "Set to true to get completion results",
            required: false,
            schema: {type: "boolean", default: false},
        })
        waitUntilDone: boolean,
        @param({
            name: "state",
            in: "query",
            description: "Infrastructure state update to be done",
            required: true,
            schema: {
                type: "string",
                enum: ["Enable", "Disable"],
                default: "Enable",
            },
        })
        state: string,
        @requestBody({
            description: "Array of infrastructure item IDs to enable or disable",
            required: true,
            content: {
                "application/json": {
                    schema: {
                        description: "List of Infrastructure to be updated",
                        type: "array",
                        items: {
                            type: "number",
                        },
                    },
                    example: [1001, 1002, 1003],
                },
            },
        })
        infrastructure: any
    ) {
        const identId = this.currentUser?.identityId;
        waitUntilDone = waitUntilDone ? waitUntilDone : false;

        try {
            this.info(
                `BulkUpdateInfraState: Request Body Infrastructure: ${JSON.stringify(
                    infrastructure
                )}`
            );
            if (!infrastructure) {
                this.error(
                    `BulkUpdateInfraState: Error: Empty body sent by user ${identId}`
                );
                this.response.status(422);
                Util.throwCustomError(
                    422,
                    ErrorMessage.BODY_NOT_SENT,
                    ErrorCode.BODY_NOT_SENT
                );
            }
            if (infrastructure.length == 0) {
                this.error(
                    `BulkUpdateInfraState: Error: Empty body sent by user ${identId}`
                );
                this.response.status(422);
                Util.throwCustomError(
                    422,
                    ErrorMessage.BODY_NOT_SENT,
                    ErrorCode.BODY_NOT_SENT
                );
            }
            infrastructure = Util.sanitizeNumericArray(Array.from(new Set(infrastructure)));

            const infraPlaceholders = infrastructure.map((_: any, i: number) => `$${i + 1}`).join(',');
            const infraParams = [...infrastructure, orgId];
            let infraList = await this.infrastructureRepository.execute(
                `select infra.*, org.display_name as org_name from public."Infrastructure" infra left join "Organization" org on (infra.org_id = org.org_id and org.is_active = true) where infra_item_id in(${infraPlaceholders}) and infra.org_id = $${infraParams.length} and  infra.is_active = true`,
                infraParams
            );

            const validateOrg = await this.orgUtil.verifyParent(orgId);
            this.debug(`BulkUpdateInfraState: ValidateOrg result: ${validateOrg}`);

            if (!validateOrg) {
                this.error(
                    `BulkUpdateInfraState: Error: ${ErrorMessage.INVALID_ORGANIZATION}`
                );
                this.response.status(403);
                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_ORGANIZATION,
                    ErrorCode.INVALID_ORGANIZATION
                );
            }

            if (waitUntilDone == false) {
                this.bulkUpdateStateOperation(
                    uuid,
                    infrastructure,
                    identId,
                    infraList,
                    state
                );
                return;
            } else if (waitUntilDone == true) {
                const res = await this.bulkUpdateStateOperation(
                    uuid,
                    infrastructure,
                    identId,
                    infraList,
                    state
                );
                this.info(`BulkUpdateInfraState: res: ${JSON.stringify(res)}`);
                return res;
            }
        } catch (e) {
            this.error(`BulkUpdateInfraState: Error: ${Util.stringifyError(e)}`);
            Util.throwInternalError(e);
        }
    }

    @put("/v1/infrastructure", {
        responses: {
            '204': {
                description: "Bulk Delete Infrastructure Success — operation runs asynchronously",
            },
            '401': {
                description: "Missing or invalid authentication token",
            },
            '403': {
                description: "Invalid organization or hierarchy violation",
            },
            '404': {
                description: "Organization not found",
            },
            '422': {
                description: "Empty request body",
            },
            '500': {
                description: "Internal server error",
            },
        },
        summary: "Bulk delete infrastructure items",
        description: `Bulk removes multiple infrastructure items. For each item, a factory reset command is always sent to non-shell devices; the behavior differs only in whether the record is transferred to the Virtual Warehouse.

**Key Validations:**
- Organization validity
- Request body not empty

**Query Parameters:**
- \`uuid\`: Unique identifier for this bulk operation (**required**)
- \`orgId\`: Organization ID (**required**)
- \`deleteInfra\`: Controls VWH transfer vs. permanent removal (default: \`false\`)
  - \`false\`: Transfer mode — soft-deletes and moves device to the organization's Virtual Warehouse (VWH) venue. Falls back to permanent removal if no VWH exists.
  - \`true\`: Permanent removal — soft-deletes without VWH transfer.

**Request Body:**
- Array of infrastructure item IDs (numbers) to delete
- Duplicates are automatically removed

**Behavior:**
- Factory reset command is sent to all non-shell devices in both modes
- Operation runs asynchronously, tracked by \`uuid\`
- Each item processed independently; partial failures possible
- Emits Kafka events for infrastructure deletion and venue updates
- Updates vStack orders for deleted switches

**Response:**
- HTTP Status 204 (No Content)
- No response body (operation runs asynchronously)

**Error Responses:**
- \`401\`: Missing or invalid authentication token
- \`403\`: Invalid organization or insufficient permissions
- \`404\`: Organization not found
- \`422\`: Empty request body
- \`500\`: Internal server error`,
    })
    @tags("APIs")
    @authenticate({
        strategy: "auth0-jwt",
        options: {scopes: [PERMISSION.INFRA.MANAGE, PERMISSION.WAREHOUSE.MANAGE], checkAllScopes: false, checkForVenue: true},
    })
    @intercept(warehousePermissionInterceptor({orgPermission: PERMISSION.INFRA.MANAGE, orgIdArgIndex: 0}))
    async bulkDeleteInfrastructure(
        @param(orgIdQueryProperty) orgId: number,
        @param({
            name: "uuid",
            in: "query",
            description: "Unique UUID for bulk Import",
            required: true,
            schema: {type: "string"},
        })
        uuid: string,
        @param(deleteQueryProperty) deleteInfra: boolean,
        @requestBody({
            description: "Array of infrastructure item IDs to delete",
            required: true,
            content: {
                "application/json": {
                    schema: {
                        description: "Delete Infrastructure details",
                        type: "array",
                        items: {
                            type: "number",
                        },
                    },
                    example: [1001, 1002, 1003],
                },
            },
        })
        infrastructure: any
    ) {
        const identId = this.currentUser?.identityId;
        this.debug(`bulkDeleteInfrastructure: identId: [${identId}]`)

        try {
            this.info(
                `Request Body Infrastructure: ${JSON.stringify(infrastructure)}`
            );

            deleteInfra = deleteInfra
                ? deleteInfra
                : deleteQueryProperty.schema.default;

            if (!infrastructure) {
                this.error(`Error: Empty body sent by user ${identId}`);
                this.response.status(422);
                Util.throwCustomError(
                    422,
                    ErrorMessage.BODY_NOT_SENT,
                    ErrorCode.BODY_NOT_SENT
                );
            }
            if (infrastructure.length == 0) {
                this.error(`Error: Empty body sent by user ${identId}`);
                this.response.status(422);
                Util.throwCustomError(
                    422,
                    ErrorMessage.BODY_NOT_SENT,
                    ErrorCode.BODY_NOT_SENT
                );
            }

            infrastructure = Util.sanitizeNumericArray(Array.from(new Set(infrastructure)));

            const validateOrg = await this.orgUtil.verifyParent(orgId);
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

            const orgData = await this.organizationRepository.findOne({
                where: {orgId: orgId, isActive: true},
            });

            if (!orgData) {
                this.error(`Error: ${ErrorMessage.ORGANIZATION_NOT_FOUND}`);
                this.response.status(404);
                Util.throwCustomError(
                    404,
                    ErrorMessage.ORGANIZATION_NOT_FOUND,
                    ErrorCode.ORGANIZATION_NOT_FOUND
                );
            }

            this.bulkDeleteOperation(
                uuid,
                infrastructure,
                orgData,
                deleteInfra,
                identId
            );

            return;
        } catch (e) {
            this.error(`Error: `, e);
            Util.throwInternalError(e);
        }
    }

    @del("/v1/infrastructure/{id}", {
        responses: {
            '204': {
                description: "Infrastructure DELETE success",
            },
            '401': {
                description: "Missing or invalid authentication token",
            },
            '403': {
                description: "Invalid organization, OLS capability not enabled, or insufficient permissions",
            },
            '404': {
                description: "Infrastructure not found",
            },
            '500': {
                description: "Internal server error",
            },
        },
        summary: "Delete a single infrastructure item",
        description: `Deletes a single infrastructure item. Supports both soft delete (mark inactive) and hard delete (factory reset + remove from system). Validates Virtual Warehouse dependencies before deletion.

**Key Validations:**
- Infrastructure existence and active status
- Organization validity
- Venue-level permissions
- Virtual Warehouse dependency checks (if applicable)

**Path Parameters:**
- \`id\`: Infrastructure item ID (**required**)

**Query Parameters:**
- \`deleteInfra\`: Controls whether the device is transferred to the Virtual Warehouse or permanently removed (default: \`false\`)
  - \`false\`: Transfer mode — moves the device to the organization's Virtual Warehouse (VWH) venue. If no VWH exists, behaves the same as \`true\`.
  - \`true\`: Permanent removal — removes the device from the system without VWH transfer.

**Behavior:**
- In both modes, the infrastructure record is soft-deleted and associated records (networks, configurations, passwords, wired ports) are cleaned up
- For non-shell devices, a factory reset command is always sent to the physical device regardless of \`deleteInfra\` value
- **Transfer mode** (\`deleteInfra=false\`, VWH exists): re-creates the infrastructure record under the VWH org/venue after removing it from the current org
- **Permanent removal** (\`deleteInfra=true\` or no VWH): removes without re-creating in VWH
- Emits Kafka events for infrastructure deletion and venue updates
- Updates vStack orders for deleted switches

**Response:**
- HTTP Status 204 (No Content)
- No response body

**Error Responses:**
- \`401\`: Missing or invalid authentication token
- \`403\`: Invalid organization, OLS capability not enabled, or insufficient permissions
- \`404\`: Infrastructure not found
- \`500\`: Internal server error`,
    })
    @tags("APIs")
    @authenticate({
        strategy: "auth0-jwt",
        options: {scopes: [PERMISSION.INFRA.MANAGE, PERMISSION.WAREHOUSE.MANAGE], checkAllScopes: false, checkForVenue: true},
    })
    @intercept(infraCacheInterceptor({orgPermission: PERMISSION.INFRA.MANAGE}))
    @intercept(warehousePermissionInterceptor({orgPermission: PERMISSION.INFRA.MANAGE}))
    async deleteById(
        @param(infraItemIdPathProperty) id: number,
        @param(deleteQueryProperty) deleteInfra: boolean
    ): Promise<void> {
        return this.deleteInfraWithVWHCheck({infraItemId: id, deleteInfra: deleteInfra});
    }

    @get("/v1/infrastructure/getTemplate/{orgId}", {
        responses: {
            '200': {
                description: "Excel template file for infrastructure import",
                content: {
                    "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet": {
                        schema: {
                            type: "string",
                            format: "binary",
                        },
                    },
                },
            },
            '401': {
                description: "Missing or invalid authentication token",
            },
            '403': {
                description: "Invalid organization or hierarchy violation",
            },
            '404': {
                description: "Organization or venue not found",
            },
            '500': {
                description: "Internal server error or file generation failure",
            },
        },
        summary: "Generate CSV import template for infrastructure",
        description: `Generates an Excel (.xlsx) template file for bulk infrastructure import. Includes data validation dropdowns for venues and device types, with example rows.

**Key Validations:**
- Organization existence and active status
- Organization validity and hierarchy
- If \`venueId\` provided, validates venue existence and organization match

**Path Parameters:**
- \`orgId\`: Organization ID (**required**)

**Query Parameters:**
- \`venueId\`: Optional venue ID to scope template to specific venue

**Auto-populated Fields:**
- \`venueId\`: Hidden column with venue IDs (mapped from venue name dropdown)
- \`infraTypeId\`: Hidden column with device type IDs (mapped from device type dropdown)
- Venue and device type dropdowns populated from organization's available options
- Example rows pre-filled with sample data

**Template Structure:**
- **Column A**: Infrastructure Name (e.g., "AP-0013ac42670b")
- **Column B**: Mac Address (e.g., "0013ac42670b")
- **Column C**: Venue Name (dropdown with data validation)
- **Column D**: Device Type (dropdown with data validation)
- **Column E**: Serial Number (optional)
- **Column F**: Asset Tag (optional)
- **Hidden Columns**: Venue/device type ID mappings and lookup tables

**Behavior:**
- Queries all venues in organization hierarchy
- Filters device types based on organization capabilities:
  - Access Points always included
  - Switches included if OLS capability enabled
  - Third-party models included if capability enabled
- Creates VLOOKUP formulas to map names to IDs
- Adds data validation dropdowns for venue and device type columns
- Generates unique hierarchical venue names (e.g., "VENUE > PARENT > GRANDPARENT")
- Includes 2 pre-filled example rows
- Template supports up to 5000 infrastructure items
- Sets response headers for file download
- Filename: \`ImportInfrastructure.xlsx\`

**Response:**
- Returns binary Excel file (.xlsx format)
- File ready for editing and re-import via \`POST /v1/infrastructure/import\`
- Content-Type: \`application/vnd.openxmlformats-officedocument.spreadsheetml.sheet\`
- HTTP Status 200 on success

**Error Responses:**
- \`401\`: Missing or invalid authentication token
- \`403\`: Invalid organization or insufficient permissions
- \`404\`: Organization or venue not found
- \`500\`: Internal server error or file generation failure`,
    })
    @tags("APIs")
    @authenticate({
        strategy: "auth0-jwt",
        options: {scopes: [PERMISSION.INFRA.VIEW], checkForVenue: true},
    })
    @oas.response.file()
    async generateCSVTemplate(
        @param(orgIdPathProperty) orgId: number,
        @param({
            name: "venueId",
            in: "query",
            description: "Venue Id",
            schema: {type: "number"},
        })
        venueId: number,
        @inject(RestBindings.Http.RESPONSE) res: Response
    ) {
        const identId = this.currentUser?.identityId;

        try {
            this.info(`Params => orgId: ${orgId}`);
            this.info("Creating Template");
            var wb = new xl.Workbook();
            this.info("Dependency for XLSX");

            var ws = wb.addWorksheet("Infrastructure Details");
            this.info(`worksheet added`);
            ws.cell(1, 1).string("Infrastructure Name");
            ws.cell(1, 2).string("Mac Address");
            ws.cell(1, 3).string("Venue Name");
            ws.cell(1, 4).string("Device Type");
            ws.cell(1, 5).string("Serial Number");
            ws.cell(1, 6).string("Asset Tag");

            ws.column(7).hide();
            ws.column(8).hide();
            ws.column(9).hide();
            ws.column(10).hide();
            ws.column(11).hide();
            ws.column(12).hide();
            ws.column(13).hide();
            ws.column(14).hide();

            ws.cell(1, 9).string("List of Venues");
            ws.cell(1, 10).string("mapVenueId");
            ws.cell(1, 11).string("venueId");
            ws.cell(1, 12).string("List of Device Types");
            ws.cell(1, 13).string("mapInfraTypeId");
            ws.cell(1, 14).string("infraTypeId");

            const fields = {
                venueName: true,
                venueId: true,
            };
            this.info("Before verifying parent");
            const validateOrg = await this.orgUtil.verifyParent(orgId);
            this.debug(`ValidateOrg result: ${validateOrg}`);
            if (!validateOrg) {
                this.error(`Error: Invalid access of Organization`);
                this.response.status(403);
                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_ORGANIZATION,
                    ErrorCode.INVALID_ORGANIZATION
                );
            }

            this.info("After verifying parent");
            let venue: any;
            if (venueId) {
                venue = await this.venueRepository.findOne({where: {venueId: venueId, orgId: orgId, isActive: true}})
                if (!venue) {
                    this.error(`${ErrorMessage.VENUE_NOT_FOUND}`);
                    this.response.status(400);
                    Util.throwCustomError(
                        400,
                        ErrorMessage.VENUE_NOT_FOUND,
                        ErrorCode.VENUE_NOT_FOUND
                    );
                }
            }
            const venueList = await this.orgUtil.getAllVenues(orgId, venueId);
            this.debug(`venueList for orgId ${orgId}: ${JSON.stringify(orgId)}`);
            if (!venueList.length) {
                this.error(`Error: No Venue found`);
                this.response.status(404);
                Util.throwCustomError(
                    404,
                    ErrorMessage.VENUE_NOT_FOUND,
                    ErrorCode.VENUE_NOT_FOUND
                );
            }

            let venueMap = {} as any;

            venueList.map((venue: any) => {
                venueMap[venue.venueId] = {
                    venueId: venue.venueId,
                    venueName: venue.venueName,
                    parentVenueId: venue.parentVenueId,
                };
            });
            this.debug(
                `venueList for orgId ${orgId} after mapping: ${JSON.stringify(orgId)}`
            );

            let venueNames = [] as any;

            venueList.map((venue: any) => {
                let name =
                    venue.venueName.toUpperCase() +
                    this.generateVenueNames(venueMap, venue.parentVenueId);
                let venueObj = {
                    venueName: name,
                    venueId: venue.venueId,
                };
                venueNames.push(venueObj);
            });

            this.debug(`venueNames: ${JSON.stringify(venueNames)}`);

            const orgData = await this.organizationRepository.findOne({
                where: {orgId: orgId, isActive: true},
            });

            var infracategory: any = [1];
            let customModel = false;

            if (orgData?.capabilities?.ols?.ok) {
                infracategory.push(2);
            }

            if (orgData?.capabilities?.third_party_model?.ok) {
                customModel = true;
            }

            var _where: any = {infraCategory: {inq: infracategory}};

            if (!customModel) {
                _where = {..._where, customModel: customModel};
            }

            this.info("Before generating venue name");
            const infraTypeObj = await this.infraTypeRepository.find({
                where: _where,
                order: ["infraCategory ASC", "infraType ASC"],
            });
            this.debug(`infraTypeObj: ${JSON.stringify(infraTypeObj)}`);
            let i = 5001;

            venueNames.map((venue: any) => {
                ws.cell(i, 9).string(venue.venueName);
                ws.cell(i, 10).string(venue.venueId?.toString());
                i--;
            });
            i++;

            let j = 5001;
            infraTypeObj.map((infraType) => {
                ws.cell(j, 12).string(infraType.infraType);
                ws.cell(j, 13).string(infraType.infraTypeId?.toString());
                j--;
            });
            j++;

            for (let k = 5001; k > 1; k--) {
                ws.cell(k, 11).formula(`VLOOKUP(C${k},I${i}:J5001,2,FALSE)`);
                ws.cell(k, 14).formula(`VLOOKUP(D${k},L${j}:M5001,2,FALSE)`);
            }

            this.debug(`Before worksheet validation`);

            ws.addDataValidation({
                type: "list",
                allowBlank: false,
                prompt: "Choose from dropdown",
                errorTitle: "Invalid Option",
                error: "Select Option from Dropdown",
                showDropDown: true,
                sqref: `C2:C5001`,
                formulas: [`=$I$${i}:$I$5001`],
            });

            ws.addDataValidation({
                type: "list",
                allowBlank: false,
                prompt: "Choose from dropdown",
                errorTitle: "Invalid Option",
                error: "Select Option from Dropdown",
                showDropDown: true,
                sqref: `D2:D5001`,
                formulas: [`=$L$${j}:$L$5001`],
            });
            this.debug(`After worksheet validation`);
            ws.cell(3, 1).string("AP-0013ac42670b");
            ws.cell(3, 2).string("0013ac42670b");
            ws.cell(3, 3).string(venueNames[0].venueName);
            ws.cell(3, 4).string(infraTypeObj[0].infraType);

            ws.cell(2, 1).string("AP-0013ac42671b");
            ws.cell(2, 2).string("0013ac42671b");
            ws.cell(2, 3).string(venueNames[0].venueName);
            ws.cell(2, 4).string(infraTypeObj[0].infraType);

            this.debug(`Before Creating the Import File`);
            wb.write(fileName, (err: any, done: any) => {
                if (err) {
                    this.error(
                        `${err.statusCode || err.status || 500}Error: ${JSON.stringify(
                            err
                        )}`
                    );
                } else {
                    const file = this.infraFunctions.validateFileName(fileName);
                    this.debug(`File: ${JSON.stringify(file)}`);

                    res.contentType(
                        "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
                    );
                    res.setHeader(
                        "Content-disposition",
                        "attachment;filename=" + fileName
                    );
                    res.download(file, fileName);
                }
            });

            this.info(`Returning res: ${res}`);
            return res;
        } catch (e) {
            this.error(`Error: `, e);
            Util.throwInternalError(e);
        }
    }

    async deleteInfraWithVWHCheck(params: {infraItemId: number, deleteInfra?: boolean, dbAction?: boolean, infraItem?: any}) {
        let {infraItemId, deleteInfra = deleteQueryProperty.schema.default, dbAction = true, infraItem} = params;
        const identId = this.currentUser?.identityId;
        let tx;
        let txOptions = {transaction: undefined as any};
        try {
            this.info(`Params => infraItemId: ${infraItemId}`);


            infraItem = infraItem ?? await this.infrastructureRepository.findOne({
                where: {isActive: true, infraItemId: infraItemId}
            });
            if (!infraItem) {
                this.error(`Error: ${ErrorMessage.INFRASTRUCTURE_NOT_FOUND}`);
                Util.throwCustomError(
                    404,
                    ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
                    ErrorCode.INFRASTRUCTURE_NOT_FOUND
                );
                return;
            }

            const isShell = !infraItem?.macAddress ? true : false;
            if (!infraItem?.orgId) {
                this.error(`Error: ${ErrorMessage.ORGANIZATION_NOT_FOUND}`);
                Util.throwCustomError(
                    404,
                    ErrorMessage.ORGANIZATION_NOT_FOUND,
                    ErrorCode.ORGANIZATION_NOT_FOUND
                );
            }
            const infraTypeObj = await this.infraModelCache.get(infraItem.infraTypeId);
            if (!infraTypeObj) {
                this.error(`Error: ${ErrorMessage.INFRATYPE_NOT_FOUND}`);
                Util.throwCustomError(
                    404,
                    ErrorMessage.INFRATYPE_NOT_FOUND,
                    ErrorCode.INFRATYPE_NOT_FOUND
                );
            } else {
                await this.orgUtil.verifyParent(
                    infraItem?.orgId ? infraItem?.orgId : -1
                );
                this.orgUtil.verifyVenueLevel({
                    venueId: infraItem.venueId,
                    sessionId: infraItem.orgId,
                });

                if (infraTypeObj?.infraCategory == 2) {
                    const orgData = await this.organizationRepository.findOne({
                        where: {orgId: infraItem?.orgId, isActive: true},
                        fields: {capabilities: true}
                    });

                    if (
                        !orgData?.capabilities?.ols?.ok &&
                        infraTypeObj?.infraCategory == 2
                    ) {
                        this.error(`${ErrorMessage.INVALID_OLS_ACCESS}`);
                        Util.throwCustomError(
                            403,
                            ErrorMessage.INVALID_OLS_ACCESS,
                            ErrorCode.INVALID_OLS_ACCESS
                        );
                    }
                }


                const vwhData = await this.orgCache.getVirtualWarehouse(infraItem.orgId);

                var vwhVenueId, vwhOrgId, vwhTipVenueId, venueName;
                if (vwhData) {
                    vwhVenueId = vwhData.vwhVenueId;
                    vwhOrgId = vwhData.vwhOrgId;
                    vwhTipVenueId = vwhData.tipVenueId;
                    venueName = vwhData.venueName;
                } else {

                    deleteInfra = true;
                }
                if(!tx){
                    tx = await this.infrastructureRepository.dataSource.beginTransaction({});
                    txOptions = {transaction: tx};
                }
                const {publishInfraDeleteMessage, revertInfraDeletion} = await this.deleteInfra({
                    infraItemId: infraItem.infraItemId!,
                    macAddress: infraItem.macAddress,
                    infraDisplayName: infraItem.infraDisplayName,
                    venueId: infraItem.venueId,
                    orgId: infraItem.orgId,
                    status: infraItem.status ?? '',
                    infraCategory: infraTypeObj?.infraCategory ?? '',
                    tipDeviceType: infraTypeObj?.tipDeviceType ?? '',
                    infraTypeId: infraItem.infraTypeId,
                    publishOnKafka: deleteInfra || vwhVenueId == infraItem.venueId,
                    identityId: identId,
                    dbAction: dbAction,
                    txOptions,
                    factoryResetInfra: true
                });
                if (!(deleteInfra || vwhVenueId == infraItem.venueId)) {

                    // create infra in new org

                    var infraCreateObj = {} as any;
                    infraCreateObj["orgId"] = vwhOrgId;
                    infraCreateObj["venueId"] = vwhVenueId;
                    infraCreateObj["venueName"] = venueName;
                    infraCreateObj["infraTypeId"] = infraItem.infraTypeId;
                    infraCreateObj["macAddress"] = infraItem.macAddress ?? null;
                    infraCreateObj["infraDisplayName"] = infraItem.infraDisplayName;
                    infraCreateObj["realInfra"] = infraItem.realInfra;
                    infraCreateObj["sourceId"] = 2;
                    infraCreateObj["serialNumber"] = infraItem.serialNumber || null;
                    infraCreateObj["assetTag"] = infraItem.assetTag || null;
                    infraCreateObj["enabled"] = true;
                    infraCreateObj["provisioned"] = infraItem.provisioned;
                    // field to indicate infra is moved to vwh on deletion
                    infraCreateObj["movedToOrFromVWH"] = true;

                    try {
                        await this.infraFunctions.createInfrastructure(
                            infraCreateObj, {
                            venue: vwhData,
                            infraType: infraTypeObj,
                            callback: publishInfraDeleteMessage,
                            ignoreInfraUpdate: true,
                            txOptions
                        }
                        );
                        return;
                    } catch (createErr) {
                        if (typeof revertInfraDeletion === 'function') {
                            await revertInfraDeletion({reason: 'Failed to create infra in vwh'});
                        }
                        throw createErr;
                    }
                }
            }
        } catch (e) {
            if(tx){
                await tx.rollback();
                this.info(`Transaction rolled back`);
            }
            this.error(`Error: `, e);
            Util.throwInternalError(e);
        }
    }
    async deleteInfra(params: {infraItemId: number, macAddress: string, infraDisplayName: string, siteId?: number, venueId: number, orgId: number, status: string, tipVenueId?: string, infraCategory: number, tipDeviceType: string, infraTypeId?: number, publishOnKafka?: boolean, dbAction?: boolean, identityId?: string, txOptions?: {transaction: any}, factoryResetInfra?: boolean}): Promise<{publishInfraDeleteMessage?: Function, revertInfraDeletion?: Function}> {
        const {infraItemId, macAddress, infraDisplayName, siteId, venueId, orgId, status, tipVenueId, infraCategory, tipDeviceType, infraTypeId, publishOnKafka = true, dbAction = true, identityId, txOptions, factoryResetInfra = false} = params;
        return new Promise(async (resolve, reject) => {
            const prefix = `deleteInfra [infraId:${infraItemId}][macAddress:${macAddress}]: `;
            try {
                this.info(`${prefix}Deleting Infrastructure`);
                const isShell = macAddress ? false : true;
                let response: {error?: any, data?: any} = {error: null, data: null};
                let infraItemObj: any = {...attachAccessPointObj};
                const infraTypeObj = await this.infraModelCache.get(infraTypeId!);
                const venue = await this.venueRepository.findOne({where: {venueId, orgId, isActive: true}, fields: ['siteId', 'tipVenueId']});

                if (!isShell) {
                    if (!siteId) {
                        if (!venue) {
                            this.error(`${prefix}Venue not found`);
                            return reject("Venue not found");
                        }
                        infraItemObj.siteId = venue.siteId;
                        infraItemObj.tipVenueId = venue.tipVenueId ?? '';
                    }

                    if (!tipDeviceType || !infraCategory) {


                        if (!infraTypeObj) {
                            this.error(`${prefix}InfraType not found`);
                            return reject("InfraType not found");
                        }
                        infraItemObj.tipDeviceType = infraTypeObj.tipDeviceType;
                        infraItemObj.infraCategory = infraTypeObj.infraCategory;
                    }
                    if (tipVenueId) {
                        infraItemObj.venue = tipVenueId;
                    }
                    if (siteId) {
                        infraItemObj.siteId = siteId;
                    }
                    if (tipDeviceType) {
                        infraItemObj.deviceType = tipDeviceType;
                    }
                    if (infraCategory) {
                        infraItemObj.infraCategory = infraCategory;
                    }
                    infraItemObj.serialNumber = macAddress;
                    infraItemObj.name = infraDisplayName;
                    infraItemObj.venueId = venueId;
                    infraItemObj.infraItemId = infraItemId;
                    response = await this.entityHandler.deleteInfrastructure(infraItemObj, {factoryResetInfra: factoryResetInfra});
                }

                if (
                    response.error === null ||
                    Util.extractStatusCodeWithAnyType(response.error) == 404
                ) {
                    try {
                        if (dbAction) {
                            await this.infrastructureRepository.updateById(
                                infraItemId,
                                {isActive: false, updatedAt: new Date()},
                                txOptions
                            );
                            this.info(`${prefix} marked infrastructure as soft deleted`);
                            await this.infrastructureRepository.execute(
                                `DELETE FROM "Failed Operation" WHERE infra_item_id = $1`,
                                [infraItemId],
                                txOptions
                            );
                            this.info(`${prefix} deleted failed operations`);

                            await this.infrastructureRepository.execute(
                                `DELETE FROM "InfraNetwork" WHERE infra_item_id = $1`,
                                [infraItemId],
                                txOptions
                            );
                            this.info(`${prefix} deleted infra networks`);
                            await this.infrastructureRepository.execute(
                                `DELETE FROM "Inherit" WHERE infra_item_id = $1`,
                                [infraItemId],
                                txOptions
                            );
                            this.info(`${prefix} deleted inherit`);
                            await this.infrastructureRepository.execute(
                                `UPDATE "InfraPassword" SET is_active = false WHERE infra_item_id = $1 AND is_active = true`,
                                [infraItemId],
                                txOptions
                            );
                            this.info(`${prefix} marked infra passwords as soft deleted`);

                            await this.vStackService.deleteInfraFromVstackOrder(venue, infraItemId, infraTypeObj, identityId, txOptions);
                            this.info(`${prefix} deleted infra from vStack orders`);

                            await this.venueRepository.execute(
                                `DELETE FROM "WiredPortNetworkMapping" WHERE infra_item_id = $1`,
                                [infraItemId], txOptions
                            );
                            this.info(`${prefix} deleted wired port network mappings`);

                            await this.infrastructureRepository.execute(
                                `DELETE FROM "WiredPorts" WHERE infra_item_id = $1`,
                                [infraItemId],
                                txOptions
                            );
                            this.info(`${prefix} deleted infra config backups`);

                        }
                        if (!publishOnKafka) {
                            return resolve({
                                revertInfraDeletion: (rbParams: {reason?: string}) => this.revertInfraDeletion({infraItemId, macAddress, infraItemObj: {...infraItemObj}, revertAtDB: false, ...rbParams}),
                                publishInfraDeleteMessage: () => this.publishInfraDeleteMessage({infraItemId, macAddress, status, orgId, venueId, publishOnKafka, identityId, dbAction})
                            })
                        }
                        if (dbAction && txOptions) {
                            await txOptions.transaction.commit();
                            this.info(`${prefix} committed transaction`);
                        }
                        await this.publishInfraDeleteMessage({infraItemId, macAddress, status, orgId, venueId, publishOnKafka, identityId, dbAction});
                        return resolve({});
                    } catch (e) {
                        if (!isShell) {
                            this.info(`${prefix}Creating Infrastructure again`);
                            await this.revertInfraDeletion({infraItemId, macAddress, infraItemObj: {...infraItemObj}, revertAtDB: false, reason: 'DBUpdateFailed'});
                        }
                        throw e;
                    }
                } else {
                    throw response.error;
                }
            } catch (error) {
                this.error(`${prefix}Error: `, error);
                reject(error);
            }
        })
    }
    publishInfraDeleteMessage = async (params: {infraItemId: number, macAddress?: string, status: string, orgId: number, venueId: number, publishOnKafka?: boolean, identityId?: string, dbAction?: boolean} | any) => {
        try {
            const {infraItemId, macAddress, status, orgId, venueId, publishOnKafka = true, dbAction = true, identityId = 'unknown'} = params;
            const topicMessages: TopicMessages[] = [];
            if (status == STATUS_CONNECTED) {
                topicMessages.push({
                    topic: KAFKA.TOPIC.CONNECTION,
                    messages: [
                        {
                            value: JSON.stringify({
                                system: {},
                                payload: {
                                    'cloud_disconnect_mark': {
                                        orgId,
                                        venueId,
                                        serialNumber: macAddress,
                                        timestamp: Math.floor(Date.now() / 1000),
                                    }
                                }
                            })
                        },
                    ],
                });
            }

            if (dbAction) {
                topicMessages.push({
                    topic: KAFKA.TOPIC.INFRASTRUCTURE_TOPIC,
                    messages: [
                        {
                            key: macAddress ?? infraItemId + '',
                            value: JSON.stringify({
                                id: identityId,
                                message: {
                                    category: KAFKA.CATEGORY.DELETE_INFRASTRUCTURE,
                                    data: {
                                        infraItemId,
                                        macAddress,
                                        venueId,
                                    },
                                },
                            }),
                        },
                    ],
                })
            }
            if (!publishOnKafka) {
                return topicMessages;
            }
            if (topicMessages.length > 0) {
                await this.producer.sendBatch(identityId, topicMessages);
            }
        } catch (e) {
            this.error(`Error publishing kafka deleting infra: `, e);
        };
    }
    publishInfraUpdateMessage = async (params: {updatedInfra: any, previousInfra: any, infraTypeObj: any, updatedKafkaPayload?: any, publishOnKafka?: boolean, identityId?: string}) => {
        try {
            const {updatedInfra, previousInfra, infraTypeObj, updatedKafkaPayload, publishOnKafka = true, identityId = 'unknown'} = params;
            const topicMessages: TopicMessages[] = [];


            if (
                updatedInfra?.enabled != undefined &&
                updatedInfra.enabled != previousInfra.enabled
            ) {
                const event_data = {
                    system: {},
                    payload: {
                        payload: {
                            user_name: this.currentUser?.userName,
                            email: this.currentUser?.email,
                            identity_id: identityId,
                            infra_category_name: infraTypeObj.infraCategory == 1 ? 'AP' : 'Switch',
                            infra_name: updatedInfra?.infraDisplayName ?? previousInfra?.infraDisplayName,
                        },
                        is_enable: updatedInfra.enabled,
                        serial: updatedInfra.macAddress ?? null,
                        infra_id: updatedInfra.infraItemId,
                        timestamp: Math.floor(new Date().getTime() / 1000),
                        type: 24,
                    },
                };

                topicMessages.push({
                    topic: KAFKA.TOPIC.CLOUD_EVENT_QUEUE_TOPIC,
                    messages: [
                        {
                            value: JSON.stringify({
                                id: identityId,
                                message: {
                                    category: KAFKA.CATEGORY.EVENT_QUEUE,
                                    data: event_data,
                                },
                            }),
                        },
                    ]
                });
            }



            if (previousInfra?.status == STATUS_CONNECTED && (updatedInfra?.venueId && previousInfra.venueId != updatedInfra.venueId)) {
                topicMessages.push({
                    topic: KAFKA.TOPIC.CONNECTION,
                    messages: [
                        {
                            value: JSON.stringify({
                                system: {},
                                payload: {
                                    'cloud_disconnect_mark': {
                                        orgId: previousInfra.orgId,
                                        venueId: previousInfra.venueId,
                                        serialNumber: previousInfra.macAddress,
                                        timestamp: Math.floor(Date.now() / 1000),
                                    }
                                }
                            })
                        },
                    ],
                });
                if (updatedInfra?.status == STATUS_CONNECTED && updatedInfra.macAddress) {
                    topicMessages.push({
                        topic: KAFKA.TOPIC.CONNECTION,
                        messages: [
                            {
                                value: JSON.stringify({
                                    system: {},
                                    payload: {
                                        'cloud_connect_mark': {
                                            orgId: updatedInfra.orgId,
                                            venueId: updatedInfra.venueId,
                                            serialNumber: updatedInfra.macAddress,
                                            timestamp: Math.floor(Date.now() / 1000),
                                        }
                                    }
                                })
                            },
                        ],
                    });
                }
            }
            topicMessages.push({
                topic: KAFKA.TOPIC.INFRASTRUCTURE_TOPIC,
                messages: [
                    {
                        key: updatedKafkaPayload?.macAddress ?? updatedInfra?.infraItemId + '',
                        value: JSON.stringify({
                            id: identityId,
                            message: {
                                category: KAFKA.CATEGORY.UPDATE_INFRASTRUCTURE,
                                data: updatedKafkaPayload,
                            },
                        }),
                    },
                ],
            })
            if (!publishOnKafka) {
                return topicMessages;
            }
            if (topicMessages.length > 0) {
                await this.producer.sendBatch(identityId, topicMessages);
            }
            return [];
        } catch (e) {
            this.error(`Error publishing kafka updating infra: `, e);
            return [];
        };
    }
    revertInfraDeletion = async (params: {infraItemId: number, macAddress?: string, infraItemObj?: any, revertAtCloudSDK?: boolean, revertAtDB?: boolean, reason?: string} | any) => {
        try {
            const {infraItemId, macAddress, infraItemObj, revertAtCloudSDK = true, revertAtDB = true, reason = 'Unknown'} = params;
            const prefix = `revertInfraDeletion [infraId:${infraItemId}][macAddress:${macAddress}]: ${reason}: `;
            const isShell = macAddress ? false : true;

            if (!isShell && revertAtCloudSDK && infraItemObj) {
                this.info(`${prefix}Creating Infrastructure again at CloudSDK`);
                const response = await this.entityHandler.createInfrastructure(infraItemObj);
                if (response.error) {
                    this.debug(`${prefix}Error creating infrastructure again at cloudsdk: `, response.error);
                }
            }
            if (revertAtDB) {
                this.info(`${prefix}Updating infrastructure status to active at DB`);
                await this.infrastructureRepository.updateById(infraItemId, {isActive: true});
            }
            this.info(`${prefix}Infrastructure rolled back successfully`);
        } catch (e) {
            this.error(`Error rolling back delete infra: `, e);
        }
    }

    certHandler = async (infrastructure: {macAddress?: string, orgId: number, infraTypeId: number, realInfra: boolean} | any, throwError: boolean = true, thirdParty?: number[]) => {
        const prefix = `certHandler [macAddress:${infrastructure?.macAddress}]: `;
        const isShell = infrastructure.macAddress ? false : true;

        thirdParty = thirdParty ?? await this.infraModelCache.getInfraTypes(CUSTOM_MODEL);
        const category = await this.infraModelCache.getCategory(infrastructure.infraTypeId);

        if (
            isShell ||
            !infrastructure.realInfra ||
            thirdParty!.includes(infrastructure.infraTypeId)
        ) {
            infrastructure.realInfra = false;
            this.info(`${prefix} Skipping cert validation as it is a shell infra or already marked as non-real or is a third party model`);
            return;
        }

        const topMsp: any = await this.orgCache.get(infrastructure.orgId);

        /* -------------------------------------------------
        *      PKI2.0 CLOUD-DISCOVERY-SERVICE VALIDATION
        * ------------------------------------------------- */

        const controllerEndpoint = this.fqdnResolver.resolveUrl('CERT_URL', category === CATEGORY_AP ? null : topMsp.topMspId);
        const validatedByCDS = await this.cdsService.provisionDevice(infrastructure.macAddress, CDS_ORG_ID, controllerEndpoint, prefix);

        infrastructure.realInfra = validatedByCDS;
        if (!infrastructure.realInfra) {
            this.error(`${prefix} CDS provisioning failed`);
            if (throwError) {
                Util.throwCustomError(
                    403,
                    ErrorMessage.FAKE_INFRASTRUCTURE,
                    ErrorCode.FAKE_INFRASTRUCTURE
                );
            }
        }
    }

    updateInfraAtSDK = async (params: {
        newInfraObj: {infraItemId: number, macAddress?: string, infraDisplayName?: string, siteId?: number, venueId: number, orgId?: number, tipVenueId?: string, infraCategory?: number, tipDeviceType?: string, infraTypeId?: number},
        oldInfraObj: {infraItemId: number, macAddress?: string, infraDisplayName?: string, siteId?: number, venueId: number, orgId?: number, tipVenueId?: string, infraCategory?: number, tipDeviceType?: string, infraTypeId?: number},
        identityId?: string
    }): Promise<{infraSDKResult: {data: any, error: any}, revertInfraUpdationAtSDK: Function}> => {
        return new Promise(async (resolve, reject) => {
            try {
                const {newInfraObj, oldInfraObj, identityId = 'unknown'} = params;
                const isShell = newInfraObj?.macAddress != undefined ? (newInfraObj.macAddress ? false : true) : (oldInfraObj.macAddress ? false : true);
                const isMACAddressChanged = newInfraObj?.macAddress != undefined && newInfraObj?.macAddress != oldInfraObj?.macAddress;
                const isVenueIdChanged = newInfraObj?.venueId != undefined && newInfraObj?.venueId != oldInfraObj?.venueId;
                const isInfraDisplayNameChanged = newInfraObj?.infraDisplayName != undefined && newInfraObj?.infraDisplayName != oldInfraObj?.infraDisplayName;
                const isChanged = isMACAddressChanged || isVenueIdChanged || isInfraDisplayNameChanged;

                if (!isShell && isChanged) {
                    if (
                        (this.CGW_ENABLED && isVenueIdChanged)
                        || (!this.CGW_ENABLED && (isVenueIdChanged || isInfraDisplayNameChanged))
                    ) {
                        const newUpdatedInfraObj: any = {...attachAccessPointObj};

                        newUpdatedInfraObj.serialNumber = newInfraObj.macAddress ?? oldInfraObj.macAddress;
                        newUpdatedInfraObj.name = newInfraObj.infraDisplayName ?? oldInfraObj.infraDisplayName;
                        newUpdatedInfraObj.venue = newInfraObj.tipVenueId ?? "";
                        newUpdatedInfraObj.deviceType = newInfraObj.tipDeviceType;
                        newUpdatedInfraObj.siteId = newInfraObj.siteId;
                        newUpdatedInfraObj.previousSiteId = oldInfraObj.siteId;
                        newUpdatedInfraObj.venueId = newInfraObj.venueId;
                        newUpdatedInfraObj.infraItemId = newInfraObj.infraItemId ?? oldInfraObj.infraItemId;
                        newUpdatedInfraObj.infraCategory = newInfraObj.infraCategory;

                        const res = await this.entityHandler.updateInfrastructure(newUpdatedInfraObj);

                        if (res.error) {
                            return resolve({infraSDKResult: {data: null, error: res.error}, revertInfraUpdationAtSDK: async () => { }});
                        }
                        const oldUpdatedInfraObj: any = {...attachAccessPointObj};

                        oldUpdatedInfraObj.serialNumber = oldInfraObj.macAddress;
                        oldUpdatedInfraObj.name = oldInfraObj.infraDisplayName;
                        oldUpdatedInfraObj.venue = oldInfraObj.tipVenueId ?? "";
                        oldUpdatedInfraObj.deviceType = oldInfraObj.tipDeviceType;
                        oldUpdatedInfraObj.siteId = oldInfraObj.siteId;
                        oldUpdatedInfraObj.previousSiteId = newInfraObj.siteId;
                        oldUpdatedInfraObj.venueId = oldInfraObj.venueId;
                        oldUpdatedInfraObj.infraItemId = oldInfraObj.infraItemId;
                        oldUpdatedInfraObj.infraCategory = oldInfraObj.infraCategory;

                        const revertInfraUpdationAtSDK = async () => {
                            this.info(`macAddress:${oldInfraObj?.macAddress}] Reverting Infrastructure at SDK`);
                            const revertRes = await this.entityHandler.updateInfrastructure(oldUpdatedInfraObj);
                            if (revertRes.error) {
                                this.error(`macAddress:${oldInfraObj?.macAddress}] Error Reverting Infrastructure at SDK:`, revertRes.error);
                            }

                        };

                        return resolve({infraSDKResult: {data: res.data, error: null}, revertInfraUpdationAtSDK});
                    }
                }
                return resolve({infraSDKResult: {data: null, error: null}, revertInfraUpdationAtSDK: async () => { }});
            } catch (err) {
                this.error(`Error updating infrastructure at SDK: `, err);
                return resolve({infraSDKResult: {data: null, error: err}, revertInfraUpdationAtSDK: async () => { }});
            }
        })
    }
    createInfraAtSDK = async (params: {
        infraItem: {infraItemId: number, macAddress?: string, infraDisplayName?: string, siteId?: number, venueId: number, orgId?: number, tipVenueId?: string, infraCategory?: number, tipDeviceType?: string, infraTypeId?: number, status?: string, realInfra?: boolean},
        venueItem: {venueId: number, venueName: string, tipVenueId: string, orgId?: number, siteId?: number},
        infraTypeItem: {infraTypeId?: number, infraCategory: number, tipDeviceType: string},
        identityId?: string
    }): Promise<{infraSDKResult: {data: any, error: any}, revertInfraCreationAtSDK: Function}> => {
        return new Promise(async (resolve, reject) => {
            try {
                const {infraItem, venueItem, infraTypeItem, identityId = 'unknown'} = params;
                const isShell = infraItem.macAddress ? false : true;
                infraItem.status = isShell ? 'shell' : ((infraItem.realInfra == true) ? STATUS_PENDING : STATUS_DEMO);

                if (!isShell) {

                    const infraObj: any = {...attachAccessPointObj};
                    infraObj.serialNumber = infraItem.macAddress;
                    infraObj.name = infraItem.infraDisplayName;
                    infraObj.venue = venueItem.tipVenueId ?? "";
                    infraObj.deviceType = infraTypeItem.tipDeviceType;
                    infraObj.siteId = venueItem.siteId;
                    infraObj.venueId = infraItem?.venueId;
                    infraObj.infraItemId = infraItem?.infraItemId;
                    infraObj.infraCategory = infraTypeItem?.infraCategory;
                    const res = await this.entityHandler.createInfrastructure({...infraObj});

                    if (res.error) {
                        this.error(`Error creating infrastructure at SDK: `, res.error);
                        throw res.error;
                    }
                    const result = infraItem.status ? {status: infraItem.status} : {};


                    const status = !isShell ? await this.infraFunctions.getDeviceConnectionStatus(infraItem.macAddress!) : {status: false};
                    this.debug(`status for ${infraItem.macAddress}: ${status}`);
                    if (status?.status) {
                        result.status = STATUS_CONNECTED;
                    }
                    const revertInfraCreationAtSDK = async () => {
                        this.info(`macAddress:${infraItem?.macAddress}] Reverting Infrastructure at SDK`);
                        const revertRes = await this.entityHandler.deleteInfrastructure({...infraObj});
                        if (revertRes.error) {
                            this.error(`macAddress:${infraItem?.macAddress}] Error Reverting Infrastructure at SDK:`, revertRes.error);
                        }

                    };

                    return resolve({infraSDKResult: {data: result, error: null}, revertInfraCreationAtSDK});

                }
                return resolve({infraSDKResult: {data: null, error: null}, revertInfraCreationAtSDK: async () => { }});
            } catch (err) {
                this.error(`Error creating infrastructure at SDK: `, err);
                reject(err);
            }
        })
    }
    async createInfra(
        infrastructure: any,
        options?: {
            dbAction?: boolean,
            throwErrorOnCertFailure?: boolean,
            moveInfraBetweenOrg?: boolean
        }
    ): Promise<{infraResult: {data: any, error: any}, revertInfraCreation: Function, topicMessages: KafkaMessage[]}> {
        let tx:any;
        let txOptions = {transaction: undefined as any};
        let {dbAction = true, throwErrorOnCertFailure = true, moveInfraBetweenOrg = false} = options || {};
        if (moveInfraBetweenOrg && !infrastructure.infraItemId && !infrastructure.macAddress) {
            this.warn(`moveInfraBetweenOrg ignored: neither infraItemId nor macAddress provided`);
            moveInfraBetweenOrg = false;
        }
        let result: any;
        try {
            result = await new Promise(async (resolve, reject) => {

                const identId = this.currentUser?.identityId;
                const customError = (statusCode: number, message: string, errorCode: number) => {
                    return {
                        statusCode: statusCode,
                        message: message,
                        code: errorCode
                    }
                }
                let revertInfraCreation = async () => { };
                try {
                    this.info(
                        `Request Body Infrastructure: ${JSON.stringify(infrastructure)}`
                    );
                    if (!infrastructure) {
                        this.error(`Error: No body sent by user ${identId}`);
                        return reject(customError(400, ErrorMessage.BODY_NOT_SENT, ErrorCode.BODY_NOT_SENT));
                    }

                    var re = new RegExp("[0-9a-fA-F]{12}");
                    const isShell = infrastructure?.macAddress ? false : true;
                    if (!isShell && !re.test(infrastructure.macAddress)) {
                        // not valid macAddress
                        this.error(
                            `serial: ${infrastructure.macAddress} ${ErrorMessage.INVALID_MACADDRESS}`
                        );
                        return reject(customError(400, ErrorMessage.INVALID_MACADDRESS, ErrorCode.INVALID_MACADDRESS));
                    }

                    if (!isShell) {
                        delete infrastructure.mapping;
                        infrastructure.macAddress = infrastructure.macAddress.toLowerCase();
                    } else {
                        infrastructure.macAddress = null;
                        infrastructure.realInfra = false;
                    }

                    const infraItem: any = !moveInfraBetweenOrg ? (!isShell ? await this.infrastructureRepository.findOne({
                        where: {macAddress: infrastructure.macAddress, isActive: true},
                    }) : null) : await this.infrastructureRepository.findOne({
                        where: infrastructure.infraItemId
                            ? {infraItemId: infrastructure.infraItemId, isActive: true}
                            : {macAddress: infrastructure.macAddress, isActive: true},
                    });
                    if (infrastructure.infraItem) {
                        delete infrastructure.infraItem;
                    }
                    this.debug(`infraItem: ${JSON.stringify(infraItem)}`);
                    let vwhData = await this.orgCache.getVirtualWarehouse(infrastructure.orgId)
                    const infraTypeObj = await this.infraModelCache.get(infrastructure.infraTypeId!);

                    if (!infraTypeObj) {
                        this.debug(`${ErrorMessage.INFRATYPE_NOT_FOUND}`);
                        return reject(customError(404, ErrorMessage.INFRATYPE_NOT_FOUND, ErrorCode.INFRATYPE_NOT_FOUND));
                    }
                    if (infraTypeObj.infraCategory == 2) {
                        const orgData = await this.organizationRepository.findOne({
                            where: {orgId: infrastructure.orgId, isActive: true}, fields: ['capabilities'],
                        });

                        if (!orgData?.capabilities?.ols?.ok) {
                            this.debug(`${ErrorMessage.INVALID_OLS_ACCESS}`);
                            return reject(customError(403, ErrorMessage.INVALID_OLS_ACCESS, ErrorCode.INVALID_OLS_ACCESS));
                        }
                    }
                    await this.orgUtil.verifyParent(infrastructure.orgId);
                    var venueObj = {} as any;
                    if (infrastructure.venueId) {
                        venueObj = await this.venueRepository.findOne({
                            where: {
                                venueId: infrastructure.venueId,
                                orgId: infrastructure.orgId,
                                isActive: true,
                            },
                        });
                        this.orgUtil.verifyVenueLevel({
                            venueId: infrastructure.venueId,
                            sessionId: infrastructure.orgId,
                        });

                        this.debug(`venueObj: ${JSON.stringify(venueObj)}`);
                    } else {
                        if (vwhData) {
                            venueObj = {
                                venueId: vwhData?.vwhVenueId,
                                orgId: vwhData?.vwhOrgId,
                                venueName: vwhData?.venueName,
                                tipVenueId: vwhData?.tipVenueId,
                                siteId: vwhData?.siteId,
                                vstack: vwhData?.vstack
                            };
                            infrastructure.venueId = vwhData?.vwhVenueId;
                            infrastructure.orgId = vwhData?.vwhOrgId;
                        }
                    }

                    if (!venueObj && infrastructure.venueId) {
                        this.error(
                            `venue:${infrastructure.venueId} ${ErrorMessage.VENUE_NOT_FOUND}`
                        );
                        return reject(customError(404, ErrorMessage.VENUE_NOT_FOUND, ErrorCode.VENUE_NOT_FOUND));
                    }
                    if (isShell && infrastructure.mapping) {
                        const _mapping = infrastructure.mapping;
                        const haveAtleastOneField = _mapping?.infraItemId || _mapping?.macAddress;
                        if (_mapping?.action != 'clone' || !haveAtleastOneField) {
                            this.error(`${ErrorMessage.INVALID_MAPPING} received mapping: ${JSON.stringify(_mapping)}`);
                            return reject(customError(400, ErrorMessage.INVALID_MAPPING, ErrorCode.INVALID_MAPPING));
                        }
                        const _whereQuery: {infraItemId?: number, macAddress?: string, isActive: boolean, orgId: number, venueId: number, infraTypeId?: number} = {isActive: true, orgId: infrastructure.orgId, venueId: infrastructure.venueId, infraTypeId: infrastructure.infraTypeId};
                        if (infrastructure.mapping?.infraItemId) {
                            _whereQuery['infraItemId'] = infrastructure.mapping?.infraItemId;
                        }
                        if (infrastructure.mapping?.macAddress) {
                            _whereQuery['macAddress'] = infrastructure.mapping?.macAddress;
                        }
                        const clonedInfraItem = await this.infrastructureRepository.findOne({
                            where: _whereQuery,
                        });
                        if (!clonedInfraItem) {
                            this.error(`${ErrorMessage.INFRASTRUCTURE_NOT_FOUND}`);
                            return reject(customError(404, ErrorMessage.INFRASTRUCTURE_NOT_FOUND, ErrorCode.INFRASTRUCTURE_NOT_FOUND));
                        }
                        infrastructure.mapping = {
                            ..._mapping,
                            infraItemId: clonedInfraItem?.infraItemId,
                            macAddress: clonedInfraItem?.macAddress,
                            venueId: clonedInfraItem?.venueId,
                            orgId: clonedInfraItem?.orgId,
                            infraTypeId: clonedInfraItem?.infraTypeId,
                        };
                    }
                    let publishInfraDeleteMessage: any, revertInfraDeletion: any;
                    if (infraItem) {
                        let vwhDataPresent = await this.orgCache.getVirtualWarehouse(infraItem.orgId)

                        console.log(JSON.stringify(vwhDataPresent));
                        console.log(JSON.stringify(vwhData));
                        if ((infraItem.orgId == infrastructure.orgId ||
                            infrastructure.orgId == vwhDataPresent?.vwhOrgId)
                            || !(vwhData?.vwhOrgId &&
                                vwhData?.vwhOrgId == vwhDataPresent?.vwhOrgId
                                && (moveInfraBetweenOrg || (!moveInfraBetweenOrg && vwhDataPresent?.vwhOrgId == infraItem.orgId))
                            )
                        ) {
                            this.error(`${ErrorMessage.INFRASTRUCTURE_EXISTS}`);
                            return reject(customError(409, ErrorMessage.INFRASTRUCTURE_EXISTS, ErrorCode.INFRASTRUCTURE_EXISTS));
                        }
                        if (moveInfraBetweenOrg && vwhDataPresent?.vwhOrgId !== infraItem.orgId) {
                            await this.orgUtil.verifyParent(infraItem.orgId);
                        }
                        if (infraItem.infraTypeId != infrastructure.infraTypeId) {
                            this.error(
                                `createInfra: ${infrastructure.macAddress} Error: ${ErrorMessage.INVALID_DEVICE_TYPE}`
                            );
                            return reject(customError(400, ErrorMessage.INVALID_DEVICE_TYPE, ErrorCode.INVALID_INFRATYPE));
                        }
                        if(!tx){
                            tx = await this.infrastructureRepository.dataSource.beginTransaction({});
                            txOptions = {transaction: tx};
                        }
                        // deleting infra from vwh and creating it in given org
                        try {
                            const delRes = await this.deleteInfra({
                                infraItemId: infraItem.infraItemId!,
                                macAddress: infraItem.macAddress,
                                infraDisplayName: infraItem.infraDisplayName,
                                venueId: infraItem.venueId,
                                orgId: infraItem.orgId,
                                status: infraItem.status ?? '',
                                infraCategory: infraTypeObj?.infraCategory ?? '',
                                tipDeviceType: infraTypeObj?.tipDeviceType ?? '',
                                infraTypeId: infraItem.infraTypeId,
                                publishOnKafka: false,
                                identityId: identId,
                                txOptions,
                                factoryResetInfra: false
                            });
                            publishInfraDeleteMessage = delRes.publishInfraDeleteMessage;
                            revertInfraDeletion = delRes.revertInfraDeletion;
                            var infraCreateObj = {} as any;
                            infraCreateObj["orgId"] = infrastructure?.orgId;
                            infraCreateObj["venueId"] = infrastructure?.venueId;
                            infraCreateObj["venueName"] = venueObj?.venueName;
                            infraCreateObj["infraTypeId"] = infrastructure.infraTypeId;
                            infraCreateObj["macAddress"] = infrastructure.macAddress ?? null;
                            infraCreateObj["infraDisplayName"] = infrastructure.infraDisplayName;
                            infraCreateObj["realInfra"] = infraItem.realInfra;
                            infraCreateObj["sourceId"] = 2;
                            infraCreateObj["serialNumber"] = infrastructure.serialNumber || null;
                            infraCreateObj["assetTag"] = infrastructure.assetTag || null;
                            infraCreateObj["enabled"] = moveInfraBetweenOrg ? infraItem.enabled : true;
                            infraCreateObj["provisioned"] = infraItem.provisioned;
                            // field to indicate infra is moved from vwh to org
                            infraCreateObj["movedToOrFromVWH"] = true;

                            infrastructure = {...infraCreateObj};
                        } catch (e) {
                            this.error(
                                `deleteInfra: ${infrastructure.macAddress
                                } Error creating infra: `, e
                            );
                            return reject(e);
                        }
                    } else {
                        infrastructure.venueName = venueObj.venueName;
                        infrastructure.provisioned = new Date();
                    }
                    await this.certHandler(infrastructure, throwErrorOnCertFailure);

                    try {
                        if (dbAction) {
                            if(!tx){
                                tx = await this.infrastructureRepository.dataSource.beginTransaction({});
                                txOptions = {transaction: tx};
                            }
                            const newInfra = await this.infraFunctions.createInfrastructure(
                                infrastructure,
                                {
                                    venue: venueObj,
                                    infraType: infraTypeObj,
                                    callback: publishInfraDeleteMessage,
                                    ignoreInfraUpdate: infraItem ? true : false,
                                    txOptions
                                }
                            );
                            newInfra.infraCategory = infraTypeObj.infraCategory;
                            this.info(`Returning response: ${JSON.stringify(newInfra)}`);
                            return resolve({infraResult: {data: newInfra, error: null}, revertInfraCreation, topicMessages: []});
                        } else {

                            const {infraSDKResult, revertInfraCreationAtSDK} = await this.createInfraAtSDK(
                                {
                                    infraItem: infrastructure,
                                    venueItem: venueObj,
                                    infraTypeItem: infraTypeObj,
                                    identityId: identId
                                }
                            )
                            if (infraItem) {
                                await tx.commit();
                                this.info(`Transaction committed`);
                            } else {
                                if(tx){
                                    await tx.rollback();
                                    this.info(`Transaction rolled back as no changes were made`);
                                }
                            }
                            revertInfraCreation = async () => {
                                if (typeof revertInfraCreationAtSDK === 'function') {
                                    await revertInfraCreationAtSDK();
                                }
                                if (typeof revertInfraDeletion === 'function') {
                                    await revertInfraDeletion({reason: 'Failed to create infra'});
                                }
                            }
                            let topicMessages = [];
                            if (typeof publishInfraDeleteMessage === 'function') {
                                topicMessages.push(...await publishInfraDeleteMessage());
                            }
                            return resolve({infraResult: {data: {...infrastructure, ...infraSDKResult.data}, error: null}, revertInfraCreation, topicMessages});

                        }

                    } catch (createErr) {
                        if (typeof revertInfraDeletion === 'function') {
                            await revertInfraDeletion({reason: 'Failed to create infra'});
                        }
                        throw createErr;
                    }


                } catch (e) {
                    this.error(`Error: `, e);
                    reject(e);
                }
            })
        } catch (e) {
            if(tx){
                await tx.rollback();
                this.info(`Rolling back transaction`);
            }
            this.error(`Error: `, e);
            throw e;
        }

        return result as any;

    }

    async bulkMoveOperation(bulkActionId: any, infrastructure: any, orgData: any, venueData: any, identId: any, orgId: number) {
        try {

            let infraList: any = [];
            this.info(
                `bulkMoveOperation: user:${identId} bulkActionId:${bulkActionId} infrastructure: ${JSON.stringify(
                    infrastructure
                )}
                orgData: ${JSON.stringify(orgData)}
                venueData: ${JSON.stringify(venueData)}
                `
            );
            if (!infrastructure || !infrastructure.length) {
                this.error(`bulkMoveOperation: user:${identId} empty infrastructure array`);
                return;
            }
            try {
                const bulkMovePlaceholders = infrastructure.map((_: any, i: number) => `$${i + 1}`).join(',');
                const bulkMoveParams = [...infrastructure, orgId];
                infraList = await this.infrastructureRepository.execute(
                    `select infra.*, org.display_name as org_name from public."Infrastructure" infra left join "Organization" org on (infra.org_id = org.org_id and org.is_active = true) where infra_item_id in(${bulkMovePlaceholders}) and infra.is_active = true and infra.org_id = $${bulkMoveParams.length}`,
                    bulkMoveParams
                );
            } catch (e) {
                this.error(`bulkMoveOperation: fetching infraList Error: `, e)
            }
            let successfullInfra: number[] = [];
            let failInfra: number[] = [];
            let totalInfra = infrastructure.length;
            let completedSofar = 0;
            let failedSofar = 0;
            // let infraList = await this.infrastructureRepository.execute(`select * from public."Infrastructure" where infra_item_id in(${infrastructure.join()}) and org_id = ${venueData?.orgId} and is_active = true`)

            let infraMap = new Map();
            bulkManager.init(identId, bulkActionId, totalInfra)
            infraList.map((item: any) => {
                infraMap.set(item.infra_item_id, item);
            })
            infrastructure.map((item: number) => {
                if (!infraMap.has(item)) {
                    failInfra.push(item);
                    //let tempInfraItem = infraMap.get(item);
                    failedSofar++;
                    this.toSocket(identId, BULK_CATEGORY.MOVE, bulkActionId, totalInfra, completedSofar, failedSofar,
                        {
                            infraItemId: item,
                            infraDisplayName: null,
                            macAddress: null,
                            venueId: null,
                            venueName: null,
                            orgName: null,
                            status: BULK_OPERATION_STATUS.FAILED,
                            errorCode: 404,
                            message: ErrorMessage.INFRASTRUCTURE_NOT_FOUND
                        })
                }
            })

            // Batch-fetch old venue siteIds and vstack flags for fabric network reassignment
            const uniqueOldVenueIds = [...new Set(infraList.map((inf: any) => inf.venue_id))].filter(Boolean);
            const oldVenueSiteMap = new Map<number, number>();
            const oldVenueVstackMap = new Map<number, boolean>();
            if (uniqueOldVenueIds.length > 0) {
                const oldVenues = await this.venueRepository.execute(
                    `SELECT venue_id, site_id, vstack FROM public."Venue" WHERE venue_id = ANY($1) AND is_active = true`,
                    [uniqueOldVenueIds]
                );
                oldVenues.forEach((v: any) => {
                    oldVenueSiteMap.set(v.venue_id, v.site_id);
                    oldVenueVstackMap.set(v.venue_id, v.vstack);
                });
            }

            const {results, errors} = await PromisePool.withConcurrency(Math.min(infraList.length, 5))
                .for(infraList)
                .process(async (inf: any) => {
                    {
                        try {
                            var getCategoryInfrastructure = await this.infraModelCache.getCategory(inf.infra_type_id!);
                            let infraItemId = inf.infra_item_id

                            if (!orgData?.capabilities?.ols?.ok && getCategoryInfrastructure === CATEGORY_SWITCH) {
                                this.debug(`bulkMoveOperation: user:${identId} OLS is not enabled: ${infraItemId}`);
                                failInfra.push(infraItemId);
                                failedSofar++;
                                this.toSocket(identId, BULK_CATEGORY.MOVE, bulkActionId, totalInfra, completedSofar, failedSofar,
                                    {
                                        infraItemId: infraItemId,
                                        infraDisplayName: inf.infra_display_name,
                                        macAddress: inf.mac_address,
                                        venueId: inf.venue_id,
                                        venueName: inf.venue_name,
                                        orgName: inf.org_name,
                                        status: BULK_OPERATION_STATUS.FAILED,
                                        errorCode: 409,
                                        message: ErrorMessage.INVALID_OLS_ACCESS
                                    })

                            } else {

                                // move infra within same org
                                if (inf.org_id == orgData.orgId) {
                                    try {
                                        await this.updateById(infraItemId, {venueId: venueData.venueId, updatedAt: new Date()});
                                        //await this.bulkMoveToSameOrg(infraItemId, inf, identId, venueData, orgData, infraTypeObj, getCategoryInfrastructure);

                                        // Reassign built-in network mappings (FABRIC + AP_UPLINK) when a switch moves to a different site
                                        if (getCategoryInfrastructure === CATEGORY_SWITCH) {
                                            const oldSiteId = oldVenueSiteMap.get(inf.venue_id);
                                            if (!oldVenueVstackMap.get(inf.venue_id) && venueData?.siteId && venueData?.vstack) {
                                                // Moving from non-vStack venue to a vStack venue — apply default Fabric mapping
                                                await this.backProcessUtil.applyDefaultNetworkMappingForInfrastructure(
                                                    {infraItemId, orgId: inf.org_id, venueId: venueData.venueId},
                                                    getCategoryInfrastructure,
                                                    identId,
                                                    'bulkMoveOperation'
                                                );
                                            }else if (oldSiteId && venueData?.siteId && oldSiteId !== venueData.siteId) {
                                                // Both venues have sites — transfer existing port mappings from old site to new site
                                                await this.backProcessUtil.reassignBuiltInNetworkMappings(
                                                    {infraItemId, orgId: inf.org_id, venueId: venueData.venueId},
                                                    oldSiteId,
                                                    venueData.siteId,
                                                    identId,
                                                    'bulkMoveOperation'
                                                );
                                            }

                                            if (oldVenueVstackMap.get(inf.venue_id) && !venueData?.vstack) {
                                                // Moving from vStack venue to non-vStack venue — remove from vStack order and clear all network mappings
                                                const oldVenueObj = {siteId: oldSiteId, vstack: true, venueId: inf.venue_id};
                                                await this.vStackService.deleteInfraFromVstackOrder(
                                                    oldVenueObj, infraItemId, {infraCategory: getCategoryInfrastructure}, identId
                                                );
                                                await this.backProcessUtil.clearNetworkMappingsForInfrastructure(
                                                    infraItemId, identId, 'bulkMoveOperation'
                                                );
                                            }
                                        }

                                        successfullInfra.push(infraItemId);
                                        completedSofar++;

                                        this.toSocket(identId, BULK_CATEGORY.MOVE, bulkActionId, totalInfra, completedSofar, failedSofar,
                                            {
                                                infraItemId: infraItemId,
                                                infraDisplayName: inf.infra_display_name,
                                                macAddress: inf.mac_address,
                                                venueId: venueData?.venueId,
                                                venueName: venueData?.venueName,
                                                orgName: orgData?.orgDisplayName,
                                                status: BULK_OPERATION_STATUS.CREATED,
                                                message: 'Created successfully'
                                            })
                                    } catch (error) {
                                        this.info(`bulkMoveOperation: Error in moving infra to same org: ${JSON.stringify(error)}`);

                                        failInfra.push(infraItemId);
                                        failedSofar++;

                                        this.toSocket(identId, BULK_CATEGORY.MOVE, bulkActionId, totalInfra, completedSofar, failedSofar,
                                            {
                                                infraItemId: inf.infra_item_id,
                                                infraDisplayName: inf.infra_display_name,
                                                macAddress: inf.mac_address,
                                                venueId: inf.venue_id,
                                                venueName: inf.venue_name,
                                                orgName: inf.org_name,
                                                status: BULK_OPERATION_STATUS.FAILED,
                                                errorCode: Util.extractErrorCode(error),
                                                message: Util.extractErrorMessage(error)
                                            })
                                    }
                                }
                                // move infra to different org
                                else if (inf.org_id != orgData.orgId) {
                                    try {
                                        await this.createInfra({
                                            venueId: venueData.venueId,
                                            infraTypeId: inf.infra_type_id,
                                            macAddress: inf.mac_address ?? null,
                                            infraItemId: inf.infra_item_id,
                                            infraDisplayName: inf.infra_display_name,
                                            orgId: venueData.orgId,
                                            realInfra: inf.real_infra,
                                            sourceId: 2,
                                            assetTag: inf.asset_tag,
                                            serialNumber: inf.serial_number,
                                            enabled: inf.enabled,
                                        }, {dbAction: true, throwErrorOnCertFailure: false, moveInfraBetweenOrg: true});
                                        //await this.bulkMoveToDifferentOrg(infraItemId, identId, inf, venueData, orgData, infraTypeObj, getCategoryInfrastructure);

                                        successfullInfra.push(infraItemId);
                                        completedSofar++;

                                        this.toSocket(identId, BULK_CATEGORY.MOVE, bulkActionId, totalInfra, completedSofar, failedSofar,
                                            {
                                                infraItemId: infraItemId,
                                                infraDisplayName: inf.infra_display_name,
                                                macAddress: inf.mac_address,
                                                venueId: venueData.venueId,
                                                venueName: venueData.venueName,
                                                orgName: orgData.orgDisplayName,
                                                status: BULK_OPERATION_STATUS.CREATED,
                                                message: 'Created successfully'
                                            })
                                    } catch (error) {
                                        this.info(`bulkMoveOperation: Error in moving infra to different org: ${JSON.stringify(error)}`);

                                        failInfra.push(infraItemId);
                                        failedSofar++;

                                        this.toSocket(identId, BULK_CATEGORY.MOVE, bulkActionId, totalInfra, completedSofar, failedSofar,
                                            {
                                                infraItemId: inf.infra_item_id,
                                                infraDisplayName: inf.infra_display_name,
                                                macAddress: inf.mac_address,
                                                venueId: inf.venue_id,
                                                venueName: inf.venue_name,
                                                orgName: inf.org_name,
                                                status: BULK_OPERATION_STATUS.FAILED,
                                                errorCode: Util.extractErrorCode(error),
                                                message: Util.extractErrorMessage(error)
                                            })
                                    }
                                }

                            }

                        } catch (e) {
                            this.error(`bulkMoveOperation: Moving infra Error: `, e);
                            failInfra.push(inf.infra_item_id);
                            failedSofar++;
                            this.toSocket(identId, BULK_CATEGORY.MOVE, bulkActionId, totalInfra, completedSofar, failedSofar,
                                {
                                    infraItemId: inf.infra_item_id,
                                    infraDisplayName: inf.infra_display_name,
                                    macAddress: inf.mac_address,
                                    venueId: inf.venue_id,
                                    venueName: inf.venue_name,
                                    orgName: inf.org_name,
                                    status: BULK_OPERATION_STATUS.FAILED,
                                    errorCode: Util.extractErrorCode(e),
                                    message: Util.extractErrorMessage(e)
                                })
                        }
                    }
                });

            this.debug(
                `failInfra: ${JSON.stringify(
                    failInfra
                )}`
            );
            this.debug(
                `successfullInfra: ${JSON.stringify(
                    successfullInfra
                )}`
            );

            return {"totalInfra": infrastructure, "successfulInfra": successfullInfra, "failInfra": failInfra};

        } catch (err) {
            this.error(`bulkMoveOperation Error: `, err);
            Util.throwInternalError(err);
        }
    }
    async bulkDeleteOperation(bulkActionId: any, infrastructure: any, orgData: any, deleteInfra: boolean, identId: any) {
        try {

            this.info(
                `bulkDeleteOperation: user:${identId} bulkActionId:${bulkActionId} deleteInfra: ${deleteInfra} infrastructure: ${JSON.stringify(
                    infrastructure
                )}
                orgData: ${JSON.stringify(orgData)}
                `
            );
            bulkManager.sendStartPayload(BULK_CATEGORY.DELETE, identId, bulkActionId, infrastructure.length);
            var vwhData: any = await this.orgCache.getVirtualWarehouse(orgData.orgId)

            this.info(
                `bulkDeleteOperation: user:${identId} virtual warehouse data: ${JSON.stringify(vwhData)}
                `
            );

            if (!vwhData) {
                deleteInfra = true;
            }

            if (!infrastructure || !infrastructure.length) {
                this.error(`bulkDeleteOperation: user:${identId} empty infrastructure array`);
                return;
            }
            let successfullInfra: number[] = [];
            let failInfra: number[] = [];
            let totalInfra = infrastructure.length;
            let completedSofar = 0;
            let failedSofar = 0;
            const infraPlaceholders = infrastructure.map((_: any, i: number) => `$${i + 1}`).join(',');
            let infraList: any = await this.infrastructureRepository.execute(`select * from public."Infrastructure" where infra_item_id in(${infraPlaceholders}) and org_id = $${infrastructure.length + 1} and is_active = true`, [...infrastructure, orgData.orgId])
            let infraMap = new Map();
            bulkManager.init(identId, bulkActionId, totalInfra)
            infraList.map((item: any) => {
                infraMap.set(item.infra_item_id, item);
            })
            infrastructure.map((item: number) => {
                if (!infraMap.has(item)) {
                    failInfra.push(item);
                  //  let tempInfraItem = infraMap.get(item);
                    failedSofar++;
                    this.toSocket(identId, BULK_CATEGORY.DELETE, bulkActionId, totalInfra, completedSofar, failedSofar,
                        {
                            infraItemId: item,
                            macAddress: null,
                            venueId: null,
                            venueName: null,
                            status: BULK_OPERATION_STATUS.FAILED,
                            errorCode: 404,
                            message: ErrorMessage.INFRASTRUCTURE_NOT_FOUND
                        })
                }
            })

            await PromisePool.withConcurrency(Math.min(infraList.length, 5))
                .for(infraList)
                .process(async (inf: any) => {
                    {
                        try {
                            await this.deleteInfraWithVWHCheck({
                                infraItemId: inf.infra_item_id,
                                deleteInfra: deleteInfra,
                                dbAction: true,
                            })
                            successfullInfra.push(inf.infra_item_id);
                            completedSofar++;
                            this.toSocket(identId, BULK_CATEGORY.DELETE, bulkActionId, totalInfra, completedSofar, failedSofar,
                                {
                                    infraItemId: inf.infra_item_id,
                                    macAddress: inf?.mac_address,
                                    venueId: inf?.venue_id,
                                    venueName: inf?.venue_name,
                                    status: BULK_OPERATION_STATUS.CREATED,
                                    message: 'Deleted successfully'
                                })
                        } catch (e) {
                            this.error(`delete infra Error: `, e);
                            failInfra.push(inf.infra_item_id);
                            failedSofar++;
                            this.toSocket(identId, BULK_CATEGORY.DELETE, bulkActionId, totalInfra, completedSofar, failedSofar,
                                {
                                    infraItemId: inf.infra_item_id,
                                    macAddress: inf?.mac_address,
                                    venueId: inf?.venue_id,
                                    venueName: inf?.venue_name,
                                    status: BULK_OPERATION_STATUS.FAILED,
                                    errorCode: Util.extractErrorCode(e),
                                    message: Util.extractErrorMessage(e)
                                })
                        }
                    }
                });

            this.debug(
                `failInfra: ${JSON.stringify(
                    failInfra
                )}`
            );
            this.debug(
                `successfullInfra: ${JSON.stringify(
                    failInfra
                )}`
            );

            return;

        } catch (err) {
            this.error(`bulkDeleteOperation Error: `, err);
            Util.throwInternalError(err);
        }
    }
    async createBulkInfrastructureswithProgress(identId: any, bulkActionId: string, data: any, orgId: number,
        venueIdMap: any, infraTypeIdMap: any) {
        try {
            bulkManager.init(identId, bulkActionId, data.length)
            let completedSofar = 0
            let failedSofar = 0
            let totalInfra = data.length
            bulkManager.sendStartPayload(BULK_CATEGORY.IMPORT, identId, bulkActionId, totalInfra);
            const orgData = await this.organizationRepository.findOne({where: {orgId: orgId, isActive: true}});
            const {results, errors} = await PromisePool.withConcurrency(Math.min(10, data.length))
                .for(data)
                .process(async (infrastructure: any) => {

                    var infraPreview = JSON.parse(JSON.stringify(infrastructure));
                    var errorMessage: any = []
                    try {
                        const venue = venueIdMap.get(infrastructure.venueId)
                        const infraTypeObj = infraTypeIdMap.get(infrastructure.infraTypeId)
                        if (!venue) {
                            infraPreview.error = true;
                            errorMessage.push(ErrorMessage.VENUE_NOT_FOUND);
                        }

                        if (!infraTypeObj) {
                            infraPreview.error = true;
                            errorMessage.push(ErrorMessage.INFRATYPE_NOT_FOUND);
                        }
                        if (!infraPreview.error && venue && infraTypeObj) {
                            let result: any;
                            if (infrastructure.infraItemId) {
                                result = await this.replaceById(infrastructure.infraItemId, {
                                    venueId: infrastructure.venueId,
                                    infraTypeId: infrastructure.infraTypeId,
                                    macAddress: infrastructure.macAddress ?? null,
                                    infraDisplayName: infrastructure.infraDisplayName,
                                    orgId: orgData?.orgId,
                                    assetTag: infrastructure.assetTag,
                                    serialNumber: infrastructure.serialNumber,
                                });
                            } else {
                                const {infraResult} = await this.createInfra({
                                    venueId: infrastructure.venueId,
                                    infraTypeId: infrastructure.infraTypeId,
                                    macAddress: infrastructure.macAddress ?? null,
                                    infraDisplayName: infrastructure.infraDisplayName,
                                    orgId: orgData?.orgId,
                                    realInfra: infrastructure.realInfra,
                                    sourceId: 2,
                                    assetTag: infrastructure.assetTag,
                                    serialNumber: infrastructure.serialNumber,
                                }, {dbAction: true, throwErrorOnCertFailure: false});
                                result = infraResult?.data;
                            }
                            completedSofar = completedSofar + 1;
                            //Completed

                            this.toSocket(identId, BULK_CATEGORY.IMPORT, bulkActionId, totalInfra, completedSofar, failedSofar,
                                {
                                    infraItemId: result?.infraItemId,
                                    macAddress: result?.macAddress,
                                    infraTypeId: result?.infraTypeId,
                                    infraDisplayName: result?.infraDisplayName,
                                    venueId: result?.venueId,
                                    venueName: venue?.venueName,
                                    status: BULK_OPERATION_STATUS.CREATED,
                                    message: 'Created successfully'
                                })

                            return Util._objectWithoutProperties(result, ["isActive"]);

                        } else {
                            failedSofar = failedSofar + 1;
                            this.toSocket(identId, BULK_CATEGORY.IMPORT, bulkActionId, totalInfra, completedSofar, failedSofar,
                                {
                                    macAddress: infraPreview?.macAddress,
                                    infraTypeId: infraPreview?.infraTypeId,
                                    infraDisplayName: infraPreview?.infraDisplayName,
                                    venueId: infraPreview?.venueId,
                                    venueName: venue?.venueName,
                                    message: errorMessage.join(),
                                    status: BULK_OPERATION_STATUS.FAILED,
                                    errorCode: 400
                                })
                            return infraPreview;
                        }





                    } catch (e) {
                        failedSofar = failedSofar + 1
                        //Failed
                        this.toSocket(identId, BULK_CATEGORY.IMPORT, bulkActionId, totalInfra, completedSofar, failedSofar,
                            {
                                macAddress: infraPreview.macAddress,
                                infraTypeId: infraPreview?.infraTypeId,
                                infraDisplayName: infraPreview?.infraDisplayName,
                                venueId: infraPreview?.venueId,
                                venueName: "",
                                message: Util.extractErrorMessage(e),
                                status: BULK_OPERATION_STATUS.FAILED,
                                errorCode: 500
                            }
                        )
                    }

                });

            return results;
        } catch (e) {
            bulkManager.onDequeue(identId, bulkActionId)
            throw e;
        }
    }
    async prePorcessBulkImport(data: any, orgId: any, checkInfra: boolean = true, autoAssign: boolean = false, venueId: number) {
        try {


            let beforeCount: number = data.length
            data = this.getUniqueMacAddresss(data);
            let uniqueCount: number = data.length
            if (beforeCount != uniqueCount) {
                throw {
                    "errorCode": 1333,
                    "message": "Duplicate serial number found",
                    "status": 400
                }
            }

            // const {results, errors} = await PromisePool.withConcurrency(Math.min(50, data.length))
            //     .for(data)
            //     .process(async (infra: any) => {

            //         try {
            //             var infraPreview = JSON.parse(JSON.stringify(infra));

            //             await this.certHandler(infra, false);



            //             return infraPreview;
            //         } catch (e) {

            //             return infraPreview
            //         }


            //     });

            data = data.map((infrastructure: any) => {
                try {
                    var infraPreview = JSON.parse(JSON.stringify(infrastructure));
                    var errorMsg = this.validateInfra(infraPreview);
                    if (errorMsg.length) {
                        infraPreview.error = true
                        infraPreview.errorMessage = errorMsg;
                        return infraPreview;
                    } else {
                        return infraPreview
                    }
                } catch (e) {
                    infraPreview.error = true
                    infraPreview.errorMessage = [e]
                    return infraPreview
                }

            })

            let validData = data.filter((item: any) => item.error == undefined)
            let inValidData = data.filter((item: any) => item.error !== undefined)
            console.log(validData.length)
            console.log(inValidData.length)

            const [macAddressMap, venueIdMap, infraTypeIdMap, shellDevices, infraIdsMap] = await Promise.all([
                checkInfra ? this.getAllInfra(validData.map((item: any) => item.macAddress).filter((macAddress: any) => macAddress)) : Promise.resolve(new Map()),
                this.getVenuesInfra(Array.from(new Set(validData.map((item: any) => item.venueId))), orgId, venueId),
                this.getInfraTypes(Array.from(new Set(validData.map((item: any) => item.infraTypeId)))),
                autoAssign ? this.infrastructureRepository.execute(`select infra_item_id as "infraItemId", venue_id as "venueId", org_id as "orgId", infra_type_id as "infraTypeId", infra_display_name as "infraDisplayName" from "Infrastructure" where is_active = true and org_id = $1 and mac_address is null`, [orgId]) : Promise.resolve([]),
                this.getAllInfraWithInfraItemId(validData.map((item: any) => item.infraItemId).filter((infraItemId: any) => infraItemId)),
            ]);



            const orgData = await this.organizationRepository.findOne({where: {orgId: orgId, isActive: true}});
            validData = await Promise.all(validData.map(async (item: any) => {
                const infraPreview = item
                const errorMessage: any = []

                if (checkInfra && macAddressMap.get(item.macAddress)) {
                    const infraItem: any = macAddressMap.get(item.macAddress);
                    const vwhData = await this.orgCache.getVirtualWarehouse(orgId);
                    const vwhDataPresent = await this.orgCache.getVirtualWarehouse(infraItem.orgId);

                    if ((infraItem.orgId == item.orgId ||
                        item.orgId == vwhDataPresent?.vwhOrgId)
                        || !(vwhData?.vwhOrgId &&
                            vwhData?.vwhOrgId == vwhDataPresent?.vwhOrgId
                            && (vwhDataPresent?.vwhOrgId == infraItem.orgId)
                        )
                    ) {
                        this.error(`${item.macAddress} Error: ${ErrorMessage.INFRASTRUCTURE_EXISTS}`);
                        infraPreview.error = true;
                        errorMessage.push(ErrorMessage.INFRASTRUCTURE_EXISTS);
                    }
                    if (infraItem.infraTypeId != item.infraTypeId) {
                        this.error(`${item.macAddress} Error: ${ErrorMessage.INVALID_DEVICE_TYPE}`);
                        infraPreview.error = true;
                        errorMessage.push(ErrorMessage.INVALID_DEVICE_TYPE);
                    }


                }
                if (item.infraItemId) {
                    const infraItem: any = infraIdsMap.get(item.infraItemId);
                    if (!infraItem) {
                        infraPreview.error = true;
                        errorMessage.push(ErrorMessage.INFRASTRUCTURE_NOT_FOUND);
                    } else {
                        if (infraItem.macAddress) {
                            infraPreview.error = true;
                            errorMessage.push(ErrorMessage.INFRASTRUCTURE_EXISTS);
                        }
                        if (infraItem.orgId != item.orgId) {
                            infraPreview.error = true;
                            errorMessage.push(ErrorMessage.ORGANIZATION_NOT_FOUND);
                        }
                        if (infraItem.infraTypeId != item.infraTypeId) {
                            infraPreview.error = true;
                            errorMessage.push(ErrorMessage.INVALID_INFRATYPE);
                        }
                        if (infraItem.venueId != item.venueId) {
                            infraPreview.error = true;
                            errorMessage.push(ErrorMessage.VENUE_NOT_FOUND);
                        }
                    }
                }
                if (!venueIdMap.get(item.venueId)) {
                    infraPreview.error = true;
                    errorMessage.push(ErrorMessage.VENUE_NOT_FOUND);
                }
                if (!infraTypeIdMap.get(item.infraTypeId)) {
                    infraPreview.error = true;
                    errorMessage.push(ErrorMessage.INFRATYPE_NOT_FOUND);
                }
                if (infraTypeIdMap.get(item.infraTypeId)) {
                    if (infraTypeIdMap.get(item.infraTypeId).infraCategory == 2) {
                        if (!orgData?.capabilities?.ols?.ok) {
                            this.error(
                                `${ErrorMessage.INVALID_OLS_ACCESS
                                }`
                            );
                            infraPreview.error = true;
                            errorMessage.push(ErrorMessage.INVALID_OLS_ACCESS);
                        }
                    }

                }
                if (infraPreview.error) {
                    infraPreview.errorMessage = errorMessage
                }


                return infraPreview;
            })
            )
            validData = validData.map((item: any) => {
                const infraPreview = item
                if (autoAssign && !infraPreview.error && !item.infraItemId) {
                    const shellDevice = shellDevices.find((shellDevice: any) => !shellDevice?.mapping && shellDevice.venueId == item.venueId && shellDevice.infraTypeId == item.infraTypeId)
                    if (shellDevice && item.macAddress) {
                        infraPreview.infraItemId = shellDevice.infraItemId;
                        shellDevice.mapping = {
                            action: 'activate',
                            macAddress: item.macAddress,
                            ...shellDevice
                        }
                    }
                }

                return infraPreview;
            })

            return {
                invalidData: inValidData.concat(validData.filter((item: any) => item.error !== undefined)),
                validData: validData.filter((item: any) => item.error == undefined),
                macAddressMap, venueIdMap, infraTypeIdMap, shellDevices
            }
        } catch (e) {
            throw e
        }
    }
    getUniqueMacAddresss(infrastructures: any) {
        try {
            var uniqueInfras = new Set();
            return infrastructures.filter((infra: any) => {
                if (!infra.macAddress) {
                    return true;
                }
                if (uniqueInfras.has(infra.macAddress)) {
                    return false;
                }

                uniqueInfras.add(infra.macAddress);
                return true;
            })
        } catch (e) {
            return []
        }
    }
    validateInfra(infrastructure: any) {
        var errorMsg = [];
        try {
            if (!infrastructure ||
                infrastructure == undefined ||
                Object.keys(infrastructure).length == 0
            ) {
                errorMsg.push("Please Provide Infrastructure Details");
            }
            if (!infrastructure.venueId) {
                errorMsg.push("Please Provide Venue");
            }
            if (!infrastructure.venueName) {
                errorMsg.push("Please Provide Venue Name");
            }
            if (!infrastructure.macAddress) {
                infrastructure.macAddress = null;
            }
            if (infrastructure.infraItemId && !infrastructure.macAddress) {
                errorMsg.push("Please Provide MAC Address");
            }
            if (!infrastructure.infraDisplayName) {
                errorMsg.push("Please Provide Infrastructure Name");
            }
            if (!infrastructure.infraTypeId) {
                errorMsg.push(ErrorMessage.INVALID_INFRATYPE);
            }
            if (!infrastructure.sourceId) {
                errorMsg.push("Please Provide Source");
            }
            if (typeof infrastructure.infraDisplayName === "string") {
                if (infrastructure.infraDisplayName.length < 3) {
                    errorMsg.push("Name should have minimum 3 characters");
                } else if (infrastructure.infraDisplayName.length > 32) {
                    errorMsg.push("Name should have maximum 32 characters");
                }
            } else {
                errorMsg.push("Infrastructure name should be a string");
            }
            var re = new RegExp("[0-9a-fA-F]{12}");

            if (infrastructure.macAddress && typeof infrastructure.macAddress === "string") {
                if (
                    !re.test(infrastructure.macAddress) ||
                    infrastructure.macAddress.length !== 12
                ) {
                    errorMsg.push(ErrorMessage.INVALID_MACADDRESS);
                }
            }

            if (infrastructure.macAddress && typeof infrastructure.macAddress == typeof "string") {
                infrastructure.macAddress = infrastructure.macAddress.toLowerCase();
            }

            if (typeof infrastructure.serialNumber === "string") {
                if (
                    infrastructure.serialNumber.length > 48
                ) {
                    errorMsg.push("Serial Number length should be less than 48 characters");
                }
            }

            if (typeof infrastructure.assetTag === "string") {
                if (
                    infrastructure.assetTag.length > 48
                ) {
                    errorMsg.push("Asset Tag length should be less than 48 characters");
                }
            }

            return errorMsg
        } catch (e) {
            console.log(`validateInfra: Error: `, e)
            return errorMsg;
        }


    }
    async getVenuesInfra(data: any, orgId: number, venueId?: number) {
        try {
            let map = new Map()
            if (!data || !(Array.isArray(data) && data.length)) {
                return map
            }
            let venueCheckQuery = ''
            let venueCheckParams: any[] = []
            if (venueId) {
                const res = await this.apiClient.interMicroServiceCall({url: process.env.TELEMETRY_URL + `/venues/${venueId}/ids`, method: 'GET'})
                if (res.error) {
                    this.error(`getVenuesInfra: Error: `, res.error)
                    throw res.error
                }
                if (res.data.length > 0) {
                    venueCheckParams = res.data
                }
            }
            const venueQueryParams: any[] = [...data, orgId, ...venueCheckParams];
            const dataPlaceholders = data.map((_: any, i: number) => `$${i + 1}`).join(',');
            const orgIdIndex = data.length + 1;
            if (venueCheckParams.length > 0) {
                const venueCheckPlaceholders = venueCheckParams.map((_: any, i: number) => `$${orgIdIndex + 1 + i}`).join(',');
                venueCheckQuery = ` and venue_id in (${venueCheckPlaceholders})`;
            }
            const venueData: any = await this.infrastructureRepository.execute(
                `select venue_id, tip_venue_id, name, site_id from "Venue" where venue_id IN(${dataPlaceholders}) and org_id=$${orgIdIndex} and is_active=true${venueCheckQuery}`,
                venueQueryParams
            )
            return venueData.reduce((acc: any, item: any) => {
                acc.set(item.venue_id, {venueId: item.venue_id, venueName: item.name, tipVenueId: item.tip_venue_id, siteId: item.site_id})
                return acc
            }, map)

        } catch (e) {
            console.log(e)
            Util.throwInternalError(e)
        }
    }
    async getInfraTypes(data: any) {
        try {
            let map = new Map()
            if (!data || !(Array.isArray(data) && data.length)) {
                return map
            }
            const infraTypeData: any = await this.infraModelCache.getArray(data)
            return infraTypeData.reduce((acc: any, item: any) => {
                acc.set(item.infraTypeId, item)
                return acc
            }, map)

        } catch (e) {
            console.log(e)
            Util.throwInternalError(e)
        }
    }
    async getAllInfra(data: any) {
        try {
            let map = new Map()
            if (!data || !(Array.isArray(data) && data.length)) {
                return map
            }
            const macPlaceholders = data.map((_: any, i: number) => `$${i + 1}`).join(',');
            let list: any = await this.infrastructureRepository.execute(
                `select infra_item_id as "infraItemId", mac_address as "macAddress", org_id as "orgId", venue_id as "venueId", infra_type_id as "infraTypeId" from "Infrastructure" where is_active = true and mac_address in(${macPlaceholders})`,
                data
            )
            return list.reduce((acc: any, item: any) => {
                acc.set(item.macAddress, item)
                return acc
            }, map)

        } catch (e) {
            console.log(e)
            Util.throwInternalError(e)
        }
    }
    async getAllInfraWithInfraItemId(data: any) {
        try {
            let map = new Map()
            if (!data || !(Array.isArray(data) && data.length)) {
                return map
            }
            const infraItemPlaceholders = data.map((_: any, i: number) => `$${i + 1}`).join(',');
            let list: any = await this.infrastructureRepository.execute(
                `select infra_item_id as "infraItemId", mac_address as "macAddress", org_id as "orgId", venue_id as "venueId", infra_type_id as "infraTypeId" from "Infrastructure" where is_active = true and infra_item_id in(${infraItemPlaceholders})`,
                data
            )
            return list.reduce((acc: any, item: any) => {
                acc.set(item.infraItemId, item)
                return acc
            }, map)

        } catch (e) {
            console.log(e)
            Util.throwInternalError(e)
        }
    }
    async startBulkImport(identId: any, bulkActionId: string, data: any, orgId: number, autoAssign: boolean, venueId: number) {

        let {invalidData, validData, venueIdMap, infraTypeIdMap} = await this.prePorcessBulkImport(data, orgId, false, autoAssign, venueId)



        if (invalidData.length) {
            throw {
                "code": ErrorCode.REQUIRED_PARAMETERS,
                "message": ErrorMessage.REQUIRED_PARAMETERS,
                "status": 422,
                //  "data": invalidData
            }
        } else {
            this.createBulkInfrastructureswithProgress(identId, bulkActionId, validData, orgId, venueIdMap, infraTypeIdMap)
            return {
                "message": "In Progress",
                "status": 201,
            }
        }

        //
    }
    toSocket(userId: string, category: string, bulkActionId: string, total: number, completedSofar: number, failedSofar: number, messageBody: any) {
        try {
            bulkManager.onQueue(userId, category, bulkActionId, total, completedSofar, failedSofar, messageBody)

        } catch (e) {
            console.log(`toSocket: Error: `, e)
        }

    }

    async bulkUpdateStateOperation(bulkActionId: any, infrastructure: any, identId: any, infraList: any, state: string) {
        try {

            this.info(`bulkUpdateStateOperation: user:${identId} bulkActionId:${bulkActionId} infrastructure: ${JSON.stringify(infrastructure)}`);

            let successfullInfra: number[] = [];
            let failInfra: number[] = [];
            let totalInfra = infrastructure.length;
            let completedSofar = 0;
            let failedSofar = 0;

            let infraMap = new Map();
            bulkManager.init(identId, bulkActionId, totalInfra)
            infraList.map((item: any) => {
                infraMap.set(item.infra_item_id, item);
            })
            infrastructure.map((item: number) => {
                if (!infraMap.has(item)) {
                    failInfra.push(item);
                    failedSofar++;
                    this.toSocket(identId, BULK_CATEGORY.UPDATE_STATE, bulkActionId, totalInfra, completedSofar, failedSofar,
                        {
                            infraItemId: item,
                            infraDisplayName: null,
                            macAddress: null,
                            venueId: null,
                            venueName: null,
                            orgName: null,
                            status: BULK_OPERATION_STATUS.FAILED,
                            errorCode: 404,
                            message: ErrorMessage.INFRASTRUCTURE_NOT_FOUND
                        })
                }
            })

            const {results, errors} = await PromisePool.withConcurrency(Math.min(infraList.length, 5))
                .for(infraList)
                .process(async (inf: any) => {
                    {
                        try {
                            let infraItemId = inf.infra_item_id
                            let infraUpdateData = {};
                            let kafkaData = {};

                            if (state == 'Enable' && inf.enabled == false) {
                                infraUpdateData = {enabled: true};
                                kafkaData = {
                                    infraItemId: infraItemId,
                                    macAddress: inf.mac_address ?? null,
                                    enabled: true
                                }
                            } else if (state == 'Disable' && inf.enabled == true) {
                                infraUpdateData = {enabled: false};
                                kafkaData = {
                                    infraItemId: infraItemId,
                                    macAddress: inf.mac_address ?? null,
                                    enabled: false
                                }
                            }
                            if (Object.keys(infraUpdateData).length > 0) {
                                await this.infrastructureRepository.updateById(infraItemId, {...infraUpdateData, updatedAt: new Date()});
                                await this.producer.send(
                                    KAFKA.TOPIC.INFRASTRUCTURE_TOPIC,
                                    identId,
                                    [{
                                        key: inf.mac_address ?? infraItemId + '',
                                        value: JSON.stringify({
                                            id: identId,
                                            message: {
                                                category: KAFKA.CATEGORY.UPDATE_INFRASTRUCTURE,
                                                data: kafkaData
                                            }
                                        })
                                    }]
                                );
                            }

                            successfullInfra.push(infraItemId);
                            completedSofar++;

                            this.toSocket(identId, BULK_CATEGORY.UPDATE_STATE, bulkActionId, totalInfra, completedSofar, failedSofar,
                                {
                                    infraItemId: infraItemId,
                                    infraDisplayName: inf.infra_display_name,
                                    macAddress: inf.mac_address,
                                    venueId: inf.venueId,
                                    venueName: inf.venueName,
                                    orgName: inf.org_name,
                                    status: BULK_OPERATION_STATUS.CREATED,
                                    message: 'Created successfully'
                                })


                        } catch (e) {
                            this.error(`bulkUpdateStateOperation: Updating infra state Error: ${Util.stringifyError(e)}`);

                            failInfra.push(inf.infra_item_id);
                            failedSofar++;
                            this.toSocket(identId, BULK_CATEGORY.UPDATE_STATE, bulkActionId, totalInfra, completedSofar, failedSofar,
                                {
                                    infraItemId: inf.infra_item_id,
                                    infraDisplayName: inf.infra_display_name,
                                    macAddress: inf.mac_address,
                                    venueId: inf.venue_id,
                                    venueName: inf.venue_name,
                                    orgName: inf.org_name,
                                    status: BULK_OPERATION_STATUS.FAILED,
                                    errorCode: Util.extractErrorCode(e),
                                    message: Util.extractErrorMessage(e)
                                })
                        }
                    }
                });

            this.debug(`bulkUpdateStateOperation: failInfra: ${JSON.stringify(failInfra)}`);
            this.debug(`bulkUpdateStateOperation: successfulInfra: ${JSON.stringify(successfullInfra)}`);

            return {"totalInfra": infrastructure, "successfulInfra": successfullInfra, "failInfra": failInfra};

        } catch (err) {
            this.error(`bulkUpdateStateOperation: Error: ${Util.stringifyError(err)}`);
            Util.throwInternalError(err);
        }
    }
    generateVenueNames(venueList: any, parentVenueId: any): any {
        if (parentVenueId === null) {
            return "";
        } else {
            return (
                " /" +
                venueList[parentVenueId].venueName +
                this.generateVenueNames(
                    venueList,
                    venueList[parentVenueId].parentVenueId
                )
            );
        }
    }
}
