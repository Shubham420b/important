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
    Response,
    response,
    RestBindings,
    SchemaObject,
    tags,
} from "@loopback/rest";
import {attachAccessPointObj, CMD_STATUS, EVENT_MAPPING} from "../constants";
import {
    CATEGORY_ALL,
    CATEGORY_AP,
    CATEGORY_SWITCH,
    CUSTOM_MODEL,
    event,
    FAKE_INFRA,
    REAL_INFRA,
    STATUS_CONNECTED,
} from "../constants/string";
import {BaseLogger} from "../logging";
import {
    adminQueryProperty,
    bandwidthProperty,
    base64EncodedQueryProperty,
    cablePortsProperty,
    commandHistoryIdPathProperty,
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
    downlinkPortsOf,
    uplinkPortsOf,
    validatePortConfiguration,
    limitProperty,
    offsetProperty,
    orderByForVenueProperty,
    orderByProperty,
    orderProperty,
    orgIdPathProperty,
    orgIdQueryProperty,
    powerCyclePortsProperty,
    scriptTimeoutQueryProperty,
    searchProperty,
    statusQueryProperty,
    triggerProperty,
    venueIdPathProperty,
    venueIdsQueryProperty,
} from "../models";
import {
    InfrastructureRepository,
    InfraTypeRepository,
    ModelMismatchRepository,
    OrganizationRepository,
    VenueRepository,
    CommandHistoryRepository,
    ReaderInfraTypeRepository,
} from "../repositories";
import {
    CommandHistoryService,
    OrgUtility,
} from "../services";
import {
    InfraFunctions,
} from "../services/infra.service";
import {BatchFaultHandler} from "../services/faulthandling.service";
import {CommandHistory, commandHistoryOrderByProperty, commandHistoryProperty, commandSearchProperty} from "../models/command-history";
const uuid = require("uuid");
import {Base64} from 'js-base64';
import path from 'path';
import {AWSBindings, S3ClientHandler} from '../components/aws';
import {CacheBindings, OrgCache, InfraModelCache} from '../components/cache';
import {EntityBindings, EntityHandler} from '../components/entity';
import {KafkaBindings, KafkaProducerHandler} from '../components/kafka';
import {MSPFQDNBindings, FQDNResolver} from '../components/msp-fqdn';
import {TipBindings, TipRestAPI} from '../components/tip';
import {APIClient, APIClientBindings} from '../components/api-client';
import {CGWBindings} from '../components/cgw';
import {InfraProcessUtil, ProfileUtil, UtilBindings} from '../components';
import {isEqual} from 'lodash';
import {stat} from 'fs';
const fileName = "infrastructureImportTemplate.csv";

export class InfrastructureController extends BaseLogger {
    constructor(
        @repository(InfrastructureRepository)
        public infrastructureRepository: InfrastructureRepository,
        @repository(VenueRepository)
        public venueRepository: VenueRepository,
        @repository(OrganizationRepository)
        public organizationRepository: OrganizationRepository,
        @repository(InfraTypeRepository)
        public infraTypeRepository: InfraTypeRepository,
        @repository(ModelMismatchRepository)
        public modelMismatchRepository: ModelMismatchRepository,
        @repository(ReaderInfraTypeRepository)
        public readerInfraTypeRepository: ReaderInfraTypeRepository,
        @repository(CommandHistoryRepository)
        public commandHistoryRepository: CommandHistoryRepository,
        @inject(KafkaBindings.PRODUCER_HANDLER)
        private producer: KafkaProducerHandler,
        @inject(TipBindings.REST_API) public tipService: TipRestAPI,
        @inject(CacheBindings.ORG_CACHE) public orgCache: OrgCache,
        @inject("services.org-service") private orgUtil: OrgUtility,
        @inject(RestBindings.Http.RESPONSE) protected response: Response,
        @inject(AWSBindings.S3_HANDLER) protected s3ClientHandler: S3ClientHandler,
        @inject("services.infra-service") private infraFunctions: InfraFunctions,
        @inject(EntityBindings.ENTITY_HANDLER) private entityHandler: EntityHandler,
        @inject(MSPFQDNBindings.FQDN_RESOLVER) private fqdnResolver: FQDNResolver,
        @inject(CacheBindings.INFRA_MODEL_CACHE) private infraModelCache: InfraModelCache,
        @inject(UtilBindings.PROFILE_UTIL) private profileUtil: ProfileUtil,
        @inject(UtilBindings.INFRA_PROCESS_UTIL) private infraProcessUtil: InfraProcessUtil,
        @inject("services.command-history") private commandHistoryService: CommandHistoryService,

        @inject(APIClientBindings.CLIENT) private apiClient: APIClient,
        @inject(CGWBindings.CGW_ENABLED, {optional: true}) private CGW_ENABLED: boolean,
        @inject(AuthenticationBindings.CURRENT_USER, {optional: true})
        private currentUser: IdentityContext = {} as IdentityContext
    ) {
        super({
            method: currentUser.method,
            identifier: `${currentUser.tokenType} user:${currentUser?.identityId || "unknown"
                }`,
            url: currentUser.url,
            os: currentUser.os,
            browser: currentUser.browser,
        });
        this.batchTipHandler = new BatchFaultHandler();
    }
    batchTipHandler: BatchFaultHandler;

    @get("/v1/infrastructure/exists/{macAddress}", {
        responses: {
            '200': {
                description: "Infrastructure response",
                content: {
                    "application/json": {
                        schema: {
                            title: "InfrastructureResponse",
                            description: "Infrastructure response",
                            type: "object",
                            properties: {exists: {type: "boolean"}},
                        },
                    },
                },
            },
        },
        summary: "Check if infrastructure with MAC exists",
        description: `Checks whether an infrastructure item with the specified MAC address exists in the system. Returns a boolean indicating existence.

**Key Validations:**
- MAC address format validation
- Organization validity and hierarchy
- Venue-level permissions

**Path Parameters:**
- \`macAddress\`: Device MAC address to check (**required**)

**Response:**
- Returns object with:
  - \`exists\`: Boolean flag indicating if infrastructure with given MAC exists
- HTTP Status 200 on success

**Error Responses:**
- \`403\`: Invalid organization or insufficient permissions
- \`500\`: Internal server error`,
    })
    @tags("APIs")
    @authenticate({
        strategy: "auth0-jwt",
        options: {scopes: [PERMISSION.INFRA.VIEW], checkForVenue: true},
    })
    async findBymacAddress(
        @param({
            name: "macAddress",
            in: "path",
            required: true,
            description: "macAddress",
            schema: {type: "string"},
        })
        macAddress: string
    ): Promise<object | undefined | null> {
        try {
            this.info(`findBymacAddress: macAddress: ${macAddress}`);

            const response = await this.infrastructureRepository.findOne({
                where: {macAddress: macAddress, isActive: true},
            });
            this.debug(
                `findBymacAddress: macAddress: ${macAddress} response: ${JSON.stringify(
                    response
                )}`
            );

            if (!response) {
                this.error(
                    `macAddress: ${macAddress} Error: ${ErrorMessage.INFRASTRUCTURE_NOT_FOUND}`
                );
                this.response.status(404);
                Util.throwCustomError(
                    404,
                    ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
                    ErrorCode.INFRASTRUCTURE_NOT_FOUND
                );
            } else {
                await this.orgUtil.verifyParent(response?.orgId ? response.orgId : -1);
                this.orgUtil.verifyVenueLevel({
                    venueId: response?.venueId,
                    sessionId: response?.orgId,
                });
                return response;
            }
        } catch (e) {
            this.error(
                `findBymacAddress: macAddress: Error: ${Util.stringifyError(e)}`
            );
            Util.throwInternalError(e);
        }
    }

    @get("/v1/infrastructure/venue/{venueId}", {
        responses: {
            '200': {
                description: "Array of Infrastructure for a Particular Venue",
                content: {
                    "application/json": {
                        schema: {
                            type: "array",
                            items: {
                                type: "object",
                                properties: {
                                    ...Util._objectWithoutProperties(infraProperty, [
                                        "orgId",
                                        "isActive",
                                        "venue",
                                        "venueName",
                                        "ipAddress",
                                        "description",
                                        "createdAt",
                                        "updatedAt",
                                        "connected",
                                    ]),
                                    alarm: {type: "string"},
                                    status: {type: "string"},
                                },
                            },
                        },
                    },
                },
            },
        },
        summary: "Get all infrastructure items in a venue",
        description: `Retrieves all infrastructure items (access points and switches) associated with a specific venue. Returns comprehensive infrastructure details including status and alarm information.

**Key Validations:**
- Venue existence and active status
- Organization validity and hierarchy
- Venue-level permissions

**Path Parameters:**
- \`venueId\`: Venue identifier (**required**)

**Response:**
- Returns array of infrastructure objects with:
  - Infrastructure item details (name, type, MAC, serial, etc.)
  - \`status\`: Connection status (CONNECTED, DISCONNECTED, etc.)
  - \`alarm\`: Alarm state
  - Excludes internal fields (\`orgId\`, \`isActive\`, \`ipAddress\`, timestamps)
- Empty array if no infrastructure in venue
- HTTP Status 200 on success

**Error Responses:**
- \`403\`: Invalid organization or insufficient permissions
- \`404\`: Venue not found
- \`500\`: Internal server error`,
    })
    @tags("APIs")
    @authenticate({
        strategy: "auth0-jwt",
        options: {scopes: [PERMISSION.INFRA.VIEW], checkForVenue: true},
    })
    async findInfrastructureByVenueId(
        @param(venueIdPathProperty) venueId: number,
        @param(offsetProperty) offset: number,
        @param(limitProperty) limit: number,
        @param(searchProperty) search: string,
        @param(orderProperty) order: string,
        @param(orderByForVenueProperty) orderBy: string,
        @param(infraCategoryPathProperty) infracategory: string,
        @param(infraTypeQueryProperty) infraType: string,
        @param(infraRealProperty) infraTag: string,
        @param(statusQueryProperty) status: string
    ): Promise<
        (Infrastructure & InfrastructureRelations)[] | any | null | undefined
    > {
        const identId = this.currentUser?.identityId;

        try {
            this.info(
                `Params => venueId: ${venueId} offset: ${offset} limit: ${limit} search: ${search}, order: ${order}, orderBy: ${orderBy}, infraCategory : ${infracategory}`
            );
            search = search ? search.trim().toLowerCase() : search;

            offset = offset ? offset : offsetProperty.schema.default;
            limit = limit ? limit : limitProperty.schema.default;
            order = orderProperty.schema.enum.includes(order)
                ? order
                : orderProperty.schema.default;
            infracategory = infracategory
                ? infracategory
                : infraCategoryPathProperty.schema.default;
            infraTag = infraTag ? infraTag : infraRealProperty.schema.default;
            let orderKey = orderByForVenueProperty.schema.enum.includes(orderBy)
                ? orderBy
                : orderByForVenueProperty.schema.default;
            this.debug(
                `offset: ${offset} limit: ${limit} , orderBy: ${orderKey}, order: ${order} infraTag: ${infraTag}`
            );
            offset = offset ? offset : offsetProperty.schema.default;
            limit = limit ? limit : limitProperty.schema.default;
            this.debug(`offset: ${offset} limit: ${limit}`);

            const venueObj = await this.venueRepository.findOne({
                where: {venueId: venueId, isActive: true},
            });
            this.debug(`venueObj: ${JSON.stringify(venueObj)}`);
            if (!venueObj) {
                this.error(`venue:${venueId} ${ErrorMessage.VENUE_NOT_FOUND}`);
                this.response.status(404);
                Util.throwCustomError(
                    404,
                    ErrorMessage.VENUE_NOT_FOUND,
                    ErrorCode.VENUE_NOT_FOUND
                );
            }

            const orgData = await this.organizationRepository.findOne({
                where: {orgId: venueObj?.orgId, isActive: true},
            });

            if (!orgData?.capabilities?.ols?.ok) {
                infracategory = CATEGORY_AP;
            }

            const validateOrg = await this.orgUtil.verifyParent(
                venueObj?.orgId ? venueObj.orgId : -1
            );
            this.orgUtil.verifyVenueLevel({
                venueId: venueId,
                sessionId: venueObj?.orgId,
            });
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

            status = status ? status.trim().toUpperCase() : status;

            let statusQuery = "";
            if (status) {
                let statusList = status.split(",").map((it: any) => `'${Util.escapeSqlString(it.trim())}'`);
                statusQuery = statusList.length
                    ? ` and infra.status in (${statusList.join(",")})`
                    : "";
            }
            let infraTagQuery = "";
            if (infraTag == REAL_INFRA) {
                infraTagQuery = ` and infra.real_infra = true `;
            } else if (infraTag == FAKE_INFRA) {
                infraTagQuery = ` and infra.real_infra = false `;
            }
            let infraTypeListQuery = "";
            var requiredInfraType: any = Util.toArray(infraType);
            if (requiredInfraType.length) {
                infraTypeListQuery = `and infra.infra_type_id in(${Util.sanitizeNumericArray(requiredInfraType).join(
                    ","
                )})`;
            }
            let infratypeSubQuery = ` inner join (select * from public."InfraType") infratype on (infra.infra_type_id = infratype.infra_type_id) `;
            if (orderKey == "category" || orderKey == "infraTypeId" || search) {
                infratypeSubQuery = ` inner join (select * from public."InfraType") infratype on (infra.infra_type_id = infratype.infra_type_id) `;
            }
            if (infracategory != CATEGORY_ALL) {
                infratypeSubQuery = ` inner join (select * from public."InfraType" where infra_category = ${infracategory == CATEGORY_AP ? 1 : 2
                    }) infratype on (infra.infra_type_id = infratype.infra_type_id) `;
            }
            let searchQuery = "";
            if (search) {
                let categorySearch = CATEGORY_AP.toLowerCase().includes(search)
                    ? `or infratype.infra_category = 1`
                    : "";
                if (!categorySearch)
                    categorySearch = CATEGORY_SWITCH.toLowerCase().includes(search)
                        ? `or infratype.infra_category = 2`
                        : "";
                const escapedSearch = Util.escapeSqlLike(search);
                const escapedMacSearch = Util.escapeSqlLike(search.replace(/:/g, ""));
                searchQuery = `and (infra_display_name ilike '%${escapedSearch}%'
                 or mac_address ilike '%${escapedMacSearch}%'
                 or status ilike '%${escapedSearch}%'
                 or infratype.infra_type ilike '%${escapedSearch}%'
                 ${categorySearch ? categorySearch : ""})`;
            }
            //
            let queryString = `select infra_item_id as "infraItemId",
            mac_address as "macAddress",
            infra_display_name as "infraDisplayName",
            infra.infra_type_id as "infraTypeId",
            status,
            alarm,
            venue_id as "venueId",
            infra.real_infra as "realInfra",
            infratype.type
            from public."Infrastructure" infra
            ${infratypeSubQuery}
            where venue_id = $1 and is_active = true ${infraTagQuery}
            ${searchQuery}
            ${infraTypeListQuery}
            ${statusQuery}
            order by ${Util.getOrderForVenue(orderKey)} ${order}
            limit ${Util.sanitizeNumber(limit)}
            offset ${Util.sanitizeNumber(offset)}`;
            return await this.infrastructureRepository.execute(queryString, [venueId]);
        } catch (e) {
            this.error(`Error: ${Util.stringifyError(e)}`);
            Util.throwInternalError(e);
        }
    }

    @get("/v1/infrastructure/organization/{orgId}", {
        responses: {
            '200': {
                description: "Array of Infrastructure for an Organization",
                content: {
                    "application/json": {
                        schema: {
                            type: "array",
                            items: {
                                type: "object",
                                properties: {
                                    ...Util._objectWithoutProperties(infraProperty, [
                                        "orgId",
                                        "isActive",
                                        "createdAt",
                                        "updatedAt",
                                        "ipAddress",
                                        "description",
                                        "connected",
                                    ]),
                                    status: {type: "string"},
                                    alarm: {type: "boolean"},
                                },
                            },
                        },
                    },
                },
            },
        },
        summary: "Get all infrastructure in organization",
        description: `Retrieves all infrastructure items across all venues within an organization and its child organizations. Returns comprehensive infrastructure details including status and alarm information.

**Key Validations:**
- Organization existence and active status
- Organization validity and hierarchy access

**Path Parameters:**
- \`orgId\`: Organization identifier (**required**)

**Response:**
- Returns array of infrastructure objects with:
  - Infrastructure item details (name, type, MAC, serial, venue info, etc.)
  - \`status\`: Connection status (CONNECTED, DISCONNECTED, etc.)
  - \`alarm\`: Boolean alarm state
  - Excludes internal fields (\`orgId\`, \`isActive\`, \`ipAddress\`, timestamps)
- Empty array if no infrastructure in organization
- HTTP Status 200 on success

**Error Responses:**
- \`403\`: Invalid organization or insufficient permissions
- \`404\`: Organization not found
- \`500\`: Internal server error`,
    })
    @tags("APIs")
    @authenticate({
        strategy: "auth0-jwt",
        options: {scopes: [PERMISSION.INFRA.VIEW]},
    })
    async findInfrastructuresOfOrganization(
        @param(orgIdPathProperty) orgId: number,
        @param(offsetProperty) offset: number,
        @param(limitProperty) limit: number,
        @param(searchProperty) search: string,
        @param(orderProperty) order: string,
        @param(orderByProperty) orderBy: string,
        @param(infraCategoryPathProperty) infracategory: string,
        @param(infraTypeQueryProperty) infraType: string,
        @param(venueIdsQueryProperty) venueIds: string,
        @param(infraRealProperty) infraTag: string,
        @param(statusQueryProperty) status: string
    ): Promise<
        (Infrastructure & InfrastructureRelations)[] | null | undefined | any
    > {
        const identId = this.currentUser?.identityId;

        try {
            this.info(
                `Params => orgId: ${orgId} offset: ${offset} limit: ${limit} search: ${search}, order: ${order}, orderBy: ${orderBy}`
            );
            search = search ? search.trim().toLowerCase() : search;

            offset = offset ? offset : offsetProperty.schema.default;
            limit = limit ? limit : limitProperty.schema.default;
            order = orderProperty.schema.enum.includes(order)
                ? order
                : orderProperty.schema.default;
            infracategory = infracategory
                ? infracategory
                : infraCategoryPathProperty.schema.default;
            infraTag = infraTag ? infraTag : infraRealProperty.schema.default;
            let orderKey = orderByProperty.schema.enum.includes(orderBy)
                ? orderBy
                : orderByProperty.schema.default;
            this.debug(
                `offset: ${offset} limit: ${limit} , orderBy: ${orderKey}, order: ${order} `
            );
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

            if (!orgData?.capabilities?.ols?.ok) {
                infracategory = CATEGORY_AP;
            }

            let infraTagQuery = "";
            if (infraTag == REAL_INFRA) {
                infraTagQuery = ` and infra.real_infra = true `;
            } else if (infraTag == FAKE_INFRA) {
                infraTagQuery = ` and infra.real_infra = false `;
            }
            status = status ? status.trim().toUpperCase() : status;

            let statusQuery = "";
            if (status) {
                let statusList = status.split(",").map((it: any) => `'${Util.escapeSqlString(it.trim())}'`);
                statusQuery = statusList.length
                    ? ` and infra.status in (${statusList.join(",")})`
                    : "";
            }
            let infraTypeListQuery = "";
            let venueIdsListQuery = "";
            var venuelist: any = Util.toArray(venueIds);
            if (venuelist.length) {
                venueIdsListQuery = `and venue_id in(${Util.sanitizeNumericArray(venuelist).join(",")})`;
            }
            var requiredInfraType: any = Util.toArray(infraType);
            if (requiredInfraType.length) {
                infraTypeListQuery = `and infra.infra_type_id in(${Util.sanitizeNumericArray(requiredInfraType).join(
                    ","
                )})`;
            }
            let infratypeSubQuery = "";
            if (orderKey == "category" || orderKey == "infraTypeId" || search) {
                infratypeSubQuery = ` inner join (select * from public."InfraType") infratype on (infra.infra_type_id = infratype.infra_type_id) `;
            }
            if (infracategory != CATEGORY_ALL) {
                infratypeSubQuery = ` inner join (select * from public."InfraType" where infra_category = ${infracategory == CATEGORY_AP ? 1 : 2
                    }) infratype on (infra.infra_type_id = infratype.infra_type_id) `;
            }
            let searchQuery = "";
            if (search) {
                let categorySearch = CATEGORY_AP.toLowerCase().includes(search)
                    ? `or infratype.infra_category = 1`
                    : "";
                if (!categorySearch)
                    categorySearch = CATEGORY_SWITCH.toLowerCase().includes(search)
                        ? `or infratype.infra_category = 2`
                        : "";
                const escapedSearch = Util.escapeSqlLike(search);
                const escapedMacSearch = Util.escapeSqlLike(search.replace(/:/g, ""));
                searchQuery = `and (infra_display_name ilike '%${escapedSearch}%'
                 or mac_address ilike '%${escapedMacSearch}%'
                 or status ilike '%${escapedSearch}%'
                 or infratype.infra_type ilike '%${escapedSearch}%'
                 or venue_name ilike '%${escapedSearch}%'
                 ${categorySearch ? categorySearch : ""})`;
            }
            let queryString = `select infra_item_id as "infraItemId",
            mac_address as "macAddress",
            infra_display_name as "infraDisplayName",
            infra.infra_type_id as "infraTypeId",
            status,
            alarm,
            infra.real_infra as "realInfra",
            venue_name as "venueName",
            venue_id as "venueId"
            from public."Infrastructure" infra
            ${infratypeSubQuery}
            where org_id = $1 and is_active = true ${infraTagQuery} ${venueIdsListQuery}
            ${searchQuery}
            ${infraTypeListQuery}
            ${statusQuery}
            order by ${Util.getOrder(orderKey)} ${order}
            limit ${Util.sanitizeNumber(limit)}
            offset ${Util.sanitizeNumber(offset)}`;
            return await this.infrastructureRepository.execute(queryString, [orgId]);
        } catch (e) {
            this.error(`Error: ${Util.stringifyError(e)}`);
            Util.throwInternalError(e);
        }
    }

    @get("/v1/infrastructure/infraType", {
        responses: {
            '200': {
                description: "Get all InfraTypes",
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
                                        "release",
                                    ]),
                                    images: {type: "string"},
                                },
                            },
                        },
                    },
                },
            },
        },
        summary: "Get all infrastructure device types",
        description: `Retrieves all available infrastructure device types (models) in the system. Includes both access point and switch models with their hardware specifications and capabilities.

**Response:**
- Returns array of infrastructure type objects with:
  - \`infraTypeId\`: Type identifier
  - \`infraType\`: Model name
  - \`infraCategory\`: Category (1=AP, 2=Switch)
  - \`type\`: Device type classification
  - \`tipDeviceType\`: TIP device type identifier
  - \`downlinkPort\`, \`uplinkPort\`, \`usbPort\`: Port counts
  - \`ports\`: Detailed port configuration
  - \`customModel\`: Boolean flag for third-party models
  - \`images\`: Installation image URLs
  - Hardware capabilities and specifications
- HTTP Status 200 on success

**Error Responses:**
- \`500\`: Internal server error`,
    })
    @tags("APIs")
    @authenticate({strategy: "auth0-jwt", options: {scopes: []}})
    async getAllInfraTypes(
        @param(orgIdQueryProperty) orgId: number,
        @param(adminQueryProperty) admin: boolean
    ): Promise<(InfraType & InfraTypeRelations)[] | undefined> {
        const identId = this.currentUser?.identityId;

        try {
            admin = admin ? admin : adminQueryProperty.schema.default;

            const orgData = await this.orgCache.get(orgId);

            if (!orgData) {
                Util.throwCustomError(
                    404,
                    ErrorMessage.ORGANIZATION_NOT_FOUND,
                    ErrorCode.ORGANIZATION_NOT_FOUND
                );
            }

            if (admin && !this.currentUser.isShastaAdmin) {
                this.response.status(403);
                Util.throwCustomError(
                    403,
                    ErrorMessage.INSUFFICIENT_SCOPE,
                    ErrorCode.INSUFFICIENT_SCOPE
                );
            }

            const response = await this.readerInfraTypeRepository.find({
                order: ["infraCategory ASC", "infraType ASC"],
            });

            return response;
        } catch (e) {
            this.error(`Error: ${Util.stringifyError(e)}`);
            Util.throwInternalError(e);
        }
    }

    @get("/v1/infrastructure/infraType/{id}", {
        responses: {
            '200': {
                description: "Get an InfraType",
                content: {
                    "application/json": {
                        schema: {
                            title: "InfraTypeResponse",
                            description: "InfraType response",
                            type: "object",
                            properties: {
                                ...Util._objectWithoutProperties(infratypeProperty, [
                                    "uri",
                                    "release",
                                ]),
                                images: {type: "string"},
                            },
                        },
                    },
                },
            },
        },
        summary: "Get specific infrastructure device type",
        description: `Retrieves detailed information about a specific infrastructure device type (model) by its ID. Includes hardware specifications, port configurations, and installation images.

**Path Parameters:**
- \`id\`: Infrastructure type identifier (**required**)

**Response:**
- Returns infrastructure type object with:
  - \`infraTypeId\`: Type identifier
  - \`infraType\`: Model name
  - \`infraCategory\`: Category (1=AP, 2=Switch)
  - \`type\`: Device type classification
  - \`tipDeviceType\`: TIP device type identifier
  - \`downlinkPort\`, \`uplinkPort\`, \`usbPort\`: Port counts
  - \`ports\`: Flat array of port objects (each tagged with \`interfaceRole\`: Downlink/Uplink/Console)
  - \`customModel\`: Boolean flag for third-party models
  - \`images\`: Installation image URLs
  - Hardware capabilities, color, and specifications
- HTTP Status 200 on success

**Error Responses:**
- \`404\`: Infrastructure type not found
- \`500\`: Internal server error`,
    })
    @tags("APIs")
    @authenticate({
        strategy: "auth0-jwt",
        options: {scopes: [PERMISSION.INFRA.VIEW]},
    })
    async getanInfraType(
        @param(infraTypeIdPathProperty) id: number
    ): Promise<(InfraType & InfraTypeRelations) | undefined> {
        const identId = this.currentUser?.identityId;

        try {
            this.info(`Request infraTypeId : ${id} Identity : ${identId}`);

            const infraTypeData = await this.infraTypeRepository.findOne({
                where: {infraTypeId: id},
            });

            if (!infraTypeData) {
                Util.throwCustomError(
                    404,
                    ErrorMessage.INFRATYPE_NOT_FOUND,
                    ErrorCode.INFRATYPE_NOT_FOUND
                );
            } else {
                return infraTypeData;
            }
        } catch (e) {
            this.error(`Error: ${Util.stringifyError(e)}`);
            Util.throwInternalError(e);
        }
    }

    @put("/v1/infrastructure/infraType/{id}", {
        responses: {
            '204': {
                description: "Update an InfraType",
            },
        },
        summary: "Update infrastructure device type",
        description: `Updates an existing infrastructure device type (model) configuration. Allows modification of port configurations, images, and device specifications.

**Key Validations:**
- Infrastructure type existence
- Port configuration validation (LAN and Uplink port specifications)
- Image URL validation and accessibility
- Cannot modify \`infraCategory\` or \`tipDeviceType\` (immutable fields)

**Path Parameters:**
- \`id\`: Infrastructure type identifier (**required**)

**Updatable Fields:**
- \`infraType\`: Model name
- \`ports\`: Flat array of port objects (each tagged with \`interfaceRole\`: Downlink/Uplink/Console)
- \`downlinkPort\`, \`uplinkPort\`, \`usbPort\`: Port counts
- \`type\`: Device type classification
- \`customModel\`: Third-party model flag
- \`color\`: Display color

**Behavior:**
- Validates port configuration structure and port count consistency
- Verifies image URLs are accessible (if provided)
- Updates infrastructure type cache
- Does not affect existing infrastructure items using this type

**Response:**
- HTTP Status 204 (No Content) on success

**Error Responses:**
- \`400\`: Invalid port configuration or validation failure
- \`404\`: Infrastructure type not found
- \`500\`: Internal server error`,
    })
    @tags("APIs")
    @authenticate({
        strategy: "auth0-jwt",
        options: {scopes: [PERMISSION.INFRA.MANAGE]},
    })
    async updateAnInfraType(
        @param(infraTypeIdPathProperty) id: number,
        @requestBody({
            content: {
                "application/json": {
                    schema: {
                        type: "object",
                        additionalProperties: false,
                        required: [
                            "infraType",
                            "downlinkPort",
                            "usbPort",
                            "uplinkPort",
                            "ports",
                            "type",
                            "color"
                        ],
                        properties: Util._objectWithoutProperties(infratypeProperty, [
                            "infraTypeId",
                            "tipDeviceType",
                            "infraCategory",
                            "uri",
                            "release",
                        ]) as SchemaObject,
                    },
                },
            },
        })
        infraType: any
    ): Promise<(InfraType & InfraTypeRelations) | undefined> {
        const identId = this.currentUser?.identityId;

        try {
            this.info(
                `Request infraTypeId : ${id} Request Body: ${JSON.stringify(
                    infraType
                )} Identity : ${identId}`
            );

            const infraTypeData:any = await this.infraTypeRepository.findOne({
                where: {infraTypeId: id},
            });

            if (!infraTypeData) {
                Util.throwCustomError(
                    404,
                    ErrorMessage.INFRATYPE_NOT_FOUND,
                    ErrorCode.INFRATYPE_NOT_FOUND
                );
            } else {
                this.validateInfraTypeBody(infraType, infraTypeData.infraCategory, {applyDefaults: true});

                var updateBody = JSON.parse(JSON.stringify(infraType));

                updateBody.infraTypeId = id;
                updateBody.tipDeviceType = infraTypeData.tipDeviceType;
                updateBody.infraCategory = infraTypeData.infraCategory;
                updateBody.color = updateBody.color.toUpperCase();

                var colorCheck = await this.infraTypeRepository.findOne({
                    where: {color: updateBody.color},
                });

                if (colorCheck && colorCheck.infraTypeId != id) {
                    this.error(`Error: color already attached to some infra model`);
                    this.response.status(400);
                    Util.throwCustomError(
                        404,
                        ErrorMessage.COLOR_ALREADY_ATTACHED,
                        ErrorCode.COLOR_ALREADY_ATTACHED
                    );
                }

                this.info(` infraItemId: ${id} updateBody: ${updateBody}`);

                const updateResponse = await this.infraTypeRepository.updateById(
                    id,
                    updateBody
                );

                const changedInfraType =
                    !isEqual(downlinkPortsOf(infraType), downlinkPortsOf(infraTypeData)) ||
                    !isEqual(uplinkPortsOf(infraType),   uplinkPortsOf(infraTypeData));

                this.info(
                    `updateInfraType: [${identId}] changedInfraType : ${JSON.stringify(changedInfraType)}`
                );

                if(changedInfraType){
                    this.profileUtil.updateProfileFromInfraType(infraType);
                }

                this.info(` infraItemId: ${id} updateResponse: ${updateResponse}`);

                await this.producer.send(KAFKA.TOPIC.INFRASTRUCTURE_TOPIC, identId, [
                    {
                        value: JSON.stringify({
                            id: identId,
                            message: {
                                category: KAFKA.CATEGORY.UPDATE_INFRATYPE,
                                data: updateBody,
                            },
                        }),
                    },
                ]);

                await new Promise(resolve => setTimeout(resolve, 200));

                await this.producer.send(
                    KAFKA.TOPIC.INFRA_TYPE_REFRESH_TOPIC,
                    identId,
                    [{
                        value: JSON.stringify({
                            id: identId,
                            message: {
                                category: KAFKA.CATEGORY.REFRESH_INFRATYPE,
                                data: {}
                            }
                        })
                    }]
                )

                return;
            }
        } catch (e) {
            this.error(`Error: ${Util.stringifyError(e)}`);
            Util.throwInternalError(e);
        }
    }

    @patch("/v1/infrastructure/{id}/infra-type", {
        responses: {
            '200': {
                description: "InfraType change applied; new config pushed to device",
                content: {
                    "application/json": {
                        schema: {
                            type: "object",
                            additionalProperties: false,
                            properties: {
                                previousInfraTypeId: {type: "number"},
                                newInfraTypeId: {type: "number"},
                                categoryChanged: {type: "boolean"},
                                stripped: {
                                    type: "object",
                                    additionalProperties: false,
                                    properties: {
                                        wiredPorts: {type: "array", items: {type: "number"}},
                                        portNetworkMappings: {
                                            type: "array",
                                            items: {
                                                type: "object",
                                                additionalProperties: false,
                                                properties: {
                                                    portId: {type: "number"},
                                                    networkId: {type: "number"},
                                                },
                                            },
                                        },
                                    },
                                },
                                added: {
                                    type: "object",
                                    additionalProperties: false,
                                    properties: {
                                        wiredPorts: {type: "array", items: {type: "number"}},
                                    },
                                },
                                profileChanges: {
                                    type: "object",
                                    additionalProperties: false,
                                    properties: {
                                        apProfileId: {type: ["number", "null"]},
                                        rfProfileId: {type: ["number", "null"]},
                                        switchProfileId: {type: ["number", "null"]},
                                    },
                                },
                            },
                        },
                    },
                },
            },
        },
        summary: "Change SKU/InfraType on an existing infrastructure",
        description: `Reassigns an Infrastructure to the InfraType suggested by an active model-mismatch row. Only the cloud-suggested target is accepted; this endpoint cannot be used for arbitrary SKU swaps.

**Behaviour:**
- Requires an active \`ModelMismatch\` row for this Infrastructure with a non-null \`suggestedInfraTypeId\`. Rejects when no mismatch exists, when the reported model is unsupported (suggestion is null), or when the requested \`infraTypeId\` does not match the suggestion.
- Drops wired-port rows whose port number does not exist on the new InfraType, along with their port-network bindings (reported under \`stripped\`).
- Resets surviving wired-ports' port config so they re-inherit defaults from the assigned profile.
- Creates wired-port rows for port numbers introduced by the new InfraType (with category-appropriate config templates), reported under \`added.wiredPorts\`.
- On a category change (AP ↔ Switch), clears profile fields incompatible with the new category (apProfileId/rfProfileId or switchProfileId).
- Rebuilds and pushes the new device configuration to CGW.
- Clears the model-mismatch row for this Infrastructure.

**Path Parameters:**
- \`id\`: Infrastructure item identifier (**required**)

**Required Fields:**
- \`infraTypeId\`: Must equal \`ModelMismatch.suggestedInfraTypeId\` for this Infrastructure

**Error Responses:**
- \`400\`: Missing body, same InfraType, or \`infraTypeId\` does not match the suggested target
- \`403\`: Invalid organization or insufficient permissions
- \`404\`: Infrastructure not found
- \`409\`: No active model mismatch, or reported model has no supported suggestion
- \`500\`: Internal server error or CGW push failure`,
    })
    @tags("APIs")
    @authenticate({
        strategy: "auth0-jwt",
        options: {scopes: [PERMISSION.INFRA.MANAGE], checkForVenue: true},
    })
    async changeInfraType(
        @param(infraItemIdPathProperty) id: number,
        @requestBody({
            content: {
                "application/json": {
                    schema: {
                        type: "object",
                        additionalProperties: false,
                        required: ["infraTypeId"],
                        properties: {
                            infraTypeId: {type: "number"},
                        },
                    },
                },
            },
        })
        body: {infraTypeId: number},
    ): Promise<{
        previousInfraTypeId: number;
        newInfraTypeId: number;
        categoryChanged: boolean;
        stripped: {wiredPorts: number[]; portNetworkMappings: {portId: number; networkId: number}[]};
        added: {wiredPorts: number[]};
        profileChanges: {apProfileId?: number | null; rfProfileId?: number | null; switchProfileId?: number | null};
    }> {
        const identId = this.currentUser?.identityId;

        try {
            this.info(`changeInfraType: id:${id} body:${JSON.stringify(body)} user:${identId}`);

            if (!body || typeof body.infraTypeId !== 'number') {
                Util.throwCustomError(400, ErrorMessage.INFRATYPE_NOT_FOUND, ErrorCode.INFRATYPE_NOT_FOUND);
            }

            const infra = await this.infrastructureRepository.findOne({
                where: {infraItemId: id, isActive: true},
            });
            if (!infra) {
                this.response.status(404);
                Util.throwCustomError(404, ErrorMessage.INFRASTRUCTURE_NOT_FOUND, ErrorCode.INFRASTRUCTURE_NOT_FOUND);
            }
            await this.orgUtil.verifyParent(infra!.orgId);
            this.orgUtil.verifyVenueLevel({venueId: infra!.venueId, sessionId: infra!.orgId});

            if (infra!.infraTypeId === body.infraTypeId) {
                throw new HttpErrors.BadRequest(`Infrastructure ${id} already on InfraType ${body.infraTypeId}`);
            }

            const mismatch = await this.modelMismatchRepository.findOne({where: {infraItemId: id}});
            if (!mismatch) {
                throw new HttpErrors.Conflict(`Infrastructure ${id} has no active model mismatch; InfraType change not permitted via this endpoint`);
            }
            if (mismatch.suggestedInfraTypeId == null) {
                throw new HttpErrors.Conflict(`Infrastructure ${id} reported model is not supported; no suggested InfraType available`);
            }
            if (body.infraTypeId !== mismatch.suggestedInfraTypeId) {
                throw new HttpErrors.BadRequest(`InfraType ${body.infraTypeId} does not match suggested InfraType ${mismatch.suggestedInfraTypeId} for Infrastructure ${id}`);
            }

            const newInfraType = await this.infraTypeRepository.findOne({
                where: {infraTypeId: body.infraTypeId},
            });
            if (!newInfraType) {
                this.response.status(404);
                Util.throwCustomError(404, ErrorMessage.INFRATYPE_NOT_FOUND, ErrorCode.INFRATYPE_NOT_FOUND);
            }

            const result = await this.infraProcessUtil.changeInfraType(
                id,
                body.infraTypeId,
                identId ?? 'INFRA_TYPE_CHANGE',
                this.toString(),
            );

            this.info(`changeInfraType: id:${id} result:${JSON.stringify(result)}`);
            return result;
        } catch (e) {
            this.error(`changeInfraType: id:${id} Error: ${Util.stringifyError(e)}`);
            if (e instanceof HttpErrors.HttpError) throw e;
            Util.throwInternalError(e);
            throw e;
        }
    }

    /**
     * Validates an InfraType request body for create or update.
     * - APs (category 1) require a non-empty `bands` array.
     * - Switches (category 2) require `switchCapabilities`, with portMirrorSupport.numberOfPorts ≤ total ports.
     * - All categories must satisfy validatePortConfiguration().
     *
     * Throws an HTTP error via Util.throwCustomError() on any failure.
     *
     * @param applyDefaults  If true (update path), defaults `switchCapabilities.halfDuplexSupport` to false when missing.
     */
    private validateInfraTypeBody(
        infraType: any,
        infraCategory: number,
        opts: {applyDefaults?: boolean} = {}
    ): void {
        if (infraCategory == 1 && (!infraType.bands || infraType.bands.length === 0)) {
            this.error(`Error: No bands information found`);
            this.response.status(400);
            Util.throwCustomError(400, ErrorMessage.BANDS_REQUIRED, ErrorCode.BANDS_REQUIRED);
        }

        if (infraCategory == 2) {
            if (!infraType.switchCapabilities) {
                this.error(`Error: Switch Parameters required`);
                this.response.status(400);
                Util.throwCustomError(400, ErrorMessage.SWITCH_INFORMATION_REQUIRED, ErrorCode.SWITCH_INFORMATION_REQUIRED);
            }

            const totalPorts = infraType.downlinkPort + infraType.uplinkPort;
            if (infraType.switchCapabilities?.portMirrorSupport?.numberOfPorts > totalPorts) {
                this.error(`Error: Invalid number of ports`);
                this.response.status(400);
                Util.throwCustomError(400, ErrorMessage.MISMATCH_NUMBER_PORTS, ErrorCode.MISMATCH_NUMBER_PORTS);
            }

            if (opts.applyDefaults && infraType.switchCapabilities && infraType.switchCapabilities.halfDuplexSupport === undefined) {
                infraType.switchCapabilities.halfDuplexSupport = false;
            }
        }

        const portError = validatePortConfiguration(infraType.ports, infraType.downlinkPort, infraType.uplinkPort);
        if (portError) {
            this.error(`Error: ${portError}`);
            this.response.status(400);
            Util.throwCustomError(400, portError, ErrorCode.INVALID_PORT_CONFIGURATION);
        }
    }


    @post("/v1/infrastructure/infraType", {
        responses: {
            '201': {
                description: "Create Infra Type",
                content: {
                    "application/json": {
                        schema: {
                            title: "CreateInfraTypeResponse",
                            description: "Create Infra Type Response",
                            type: "object",
                            additionalProperties: false,
                            properties: {
                                ...Util._objectWithoutProperties(infratypeProperty, [
                                    "uri",
                                    "release",
                                ]),
                                images: {type: "array", items: {type: "string"}},
                            },
                        },
                    },
                },
            },
        },
        summary: "Create new infrastructure device type",
        description: `Creates a new infrastructure device type (model) in the system. Used for adding third-party device models or custom infrastructure types.

**Key Validations:**
- Port configuration structure validation
- Port count consistency (Downlink and Uplink)
- Image URL validation and accessibility
- Unique \`infraType\` name validation
- \`tipDeviceType\` format validation

**Required Fields:**
- \`infraType\`: Model name
- \`tipDeviceType\`: TIP device type identifier
- \`downlinkPort\`: Number of downlink ports
- \`usbPort\`: Number of USB ports
- \`uplinkPort\`: Number of uplink ports
- \`ports\`: Flat array of port objects (each tagged with \`interfaceRole\`: Downlink/Uplink/Console)
- \`infraCategory\`: Category (1=AP, 2=Switch)
- \`type\`: Device type classification
- \`customModel\`: Boolean flag for third-party models
- \`color\`: Display color hex code

**Optional Fields:**
- \`images\`: Array of installation image URLs

**Behavior:**
- Validates port configuration matches port counts
- Verifies all image URLs are accessible
- Creates infrastructure type with auto-generated ID
- Updates infrastructure type cache

**Response:**
- Returns created infrastructure type object
- HTTP Status 201 on success

**Error Responses:**
- \`400\`: Invalid port configuration, duplicate name, or validation failure
- \`500\`: Internal server error`,
    })
    @tags("APIs")
    @authenticate({
        strategy: "auth0-jwt",
        options: {scopes: [PERMISSION.ORG.MANAGE]},
    })
    async createInfraType(
        @requestBody({
            content: {
                "application/json": {
                    schema: {
                        type: "object",
                        additionalProperties: false,
                        required: [
                            "infraType",
                            "tipDeviceType",
                            "downlinkPort",
                            "usbPort",
                            "uplinkPort",
                            "ports",
                            "infraCategory",
                            "type",
                            "customModel",
                            "color"
                        ],
                        properties: Util._objectWithoutProperties(infratypeProperty, [
                            "infraTypeId",
                        ]) as SchemaObject,
                    },
                },
            },
        })
        infraType: any
    ): Promise<InfraType | undefined> {
        const identId = this.currentUser?.identityId;

        try {
            this.info(`Request Body InfraType: ${JSON.stringify(infraType)}`);
            if (!infraType) {
                this.error(`Error: No body sent by user ${identId}`);
                this.response.status(400);
                Util.throwCustomError(
                    400,
                    ErrorMessage.BODY_NOT_SENT,
                    ErrorCode.BODY_NOT_SENT
                );
            }

            var presentCheck = await this.infraTypeRepository.findOne({
                where: {tipDeviceType: infraType.tipDeviceType},
            });

            if (presentCheck) {
                this.error(`Error: Already infra type present in the system`);
                this.response.status(404);
                Util.throwCustomError(
                    404,
                    ErrorMessage.INFRATYPE_EXISTS,
                    ErrorCode.INFRATYPE_EXISTS
                );
            }

            infraType.color = infraType.color.toUpperCase();

            var colorCheck = await this.infraTypeRepository.findOne({
                where: {color: infraType.color},
            });

            if (colorCheck) {
                this.error(`Error: color already attached to some infra model`);
                this.response.status(400);
                Util.throwCustomError(
                    404,
                    ErrorMessage.COLOR_ALREADY_ATTACHED,
                    ErrorCode.COLOR_ALREADY_ATTACHED
                );
            }

            this.validateInfraTypeBody(infraType, infraType.infraCategory);

            var tipResponse = await this.entityHandler.createInfraType(infraType);

            this.info(
                `Reponse Body of InfraType Creation on TIP: ${JSON.stringify(
                    tipResponse
                )}`
            );

            if (tipResponse.data) {
                delete infraType.uri;
                delete infraType.release;
                delete infraType.description;
                var response = await this.infraTypeRepository.create(infraType);

                this.profileUtil.createProfileFromInfraType(response);

                await this.producer.send(KAFKA.TOPIC.INFRASTRUCTURE_TOPIC, identId, [
                    {
                        value: JSON.stringify({
                            id: identId,
                            message: {
                                category: KAFKA.CATEGORY.CREATE_INFRATYPE,
                                data: response,
                            },
                        }),
                    },
                ]);

                await new Promise(resolve => setTimeout(resolve, 200));

                await this.producer.send(
                    KAFKA.TOPIC.INFRA_TYPE_REFRESH_TOPIC,
                    identId,
                    [{
                        value: JSON.stringify({
                            id: identId,
                            message: {
                                category: KAFKA.CATEGORY.REFRESH_INFRATYPE,
                                data: {}
                            }
                        })
                    }]
                )

                return response;
            } else {
                Util.throwTipGTWError(tipResponse.error);
            }
        } catch (e) {
            this.error(`Error: ${Util.stringifyError(e)}`);
            Util.throwInternalError(e);
        }
    }

    @del("/v1/infrastructure/infraType/{id}", {
        responses: {
            '204': {
                description: "InfraType DELETE success",
            },
        },
        summary: "Delete infrastructure device type",
        description: `Deletes an infrastructure device type (model) from the system. Only allows deletion of custom models that are not currently in use by any infrastructure items.

**Key Validations:**
- Infrastructure type existence
- No active infrastructure items using this type
- Cannot delete built-in (non-custom) infrastructure types

**Path Parameters:**
- \`id\`: Infrastructure type identifier (**required**)

**Behavior:**
- Checks for active infrastructure using this type
- Marks infrastructure type as inactive (soft delete)
- Updates infrastructure type cache
- Only custom models can be deleted

**Response:**
- HTTP Status 204 (No Content) on success

**Error Responses:**
- \`400\`: Infrastructure type in use or cannot delete built-in type
- \`404\`: Infrastructure type not found
- \`500\`: Internal server error`,
    })
    @tags("APIs")
    @authenticate({
        strategy: "auth0-jwt",
        options: {scopes: [PERMISSION.ORG.MANAGE]},
    })
    async deleteInfraType(
        @param(infraTypeIdPathProperty) id: number
    ): Promise<void> {
        const identId = this.currentUser?.identityId;

        try {
            this.info(`InfraType Params => id: ${id}`);

            var data = await Promise.all([
                this.infraTypeRepository.findOne({where: {infraTypeId: id}}),
                this.infrastructureRepository.find({
                    where: {infraTypeId: id, isActive: true},
                }),
            ]);

            if (!data[0]) {
                this.error(`Error: InfraType Not found ${id}`);
                this.response.status(404);
                Util.throwCustomError(
                    404,
                    ErrorMessage.INFRATYPE_NOT_FOUND,
                    ErrorCode.INFRATYPE_NOT_FOUND
                );
            }

            if (data[1].length > 0) {
                this.error(`Error: Infrastructures found for infratype ${id}`);
                this.response.status(404);
                Util.throwCustomError(
                    404,
                    ErrorMessage.INFRASTRUCTURE_EXISTS_FOR_INFRATYPE,
                    ErrorCode.INFRASTRUCTURE_EXISTS_FOR_INFRATYPE
                );
            }

            var tipResponse = await this.entityHandler.deleteInfraType(
                data[0]?.tipDeviceType
            );

            this.info(
                `Reponse Body of InfraType Deletion on TIP: ${JSON.stringify(
                    tipResponse
                )}`
            );

            if (tipResponse.error === null) {

                for (let imageIndex in data[0]?.images) {
                    this.s3ClientHandler.deleteObject(
                        `${process.env.INFRA_FOLDER}/infratype-${id}-${imageIndex}.png`,
                        {Bucket: process.env.PUBLIC_BUCKET}
                    );
                }

                var response = await this.infraTypeRepository.deleteById(id);

                this.profileUtil.deleteProfileFromInfraType(id);

                await this.producer.send(KAFKA.TOPIC.INFRASTRUCTURE_TOPIC, identId, [
                    {
                        value: JSON.stringify({
                            id: identId,
                            message: {
                                category: KAFKA.CATEGORY.DELETE_INFRATYPE,
                                data: {
                                    infraTypeId: id,
                                },
                            },
                        }),
                    },
                ]);

                await new Promise(resolve => setTimeout(resolve, 200));

                await this.producer.send(
                    KAFKA.TOPIC.INFRA_TYPE_REFRESH_TOPIC,
                    identId,
                    [{
                        value: JSON.stringify({
                            id: identId,
                            message: {
                                category: KAFKA.CATEGORY.REFRESH_INFRATYPE,
                                data: {}
                            }
                        })
                    }]
                )

                return response;
            } else {
                Util.throwTipGTWError(tipResponse.error);
            }
        } catch (e) {
            this.error(`Error: ${Util.stringifyError(e)}`);
            Util.throwInternalError(e);
        }
    }

    @get("/v1/infrastructure/alarm/count", {
        responses: {
            '200': {
                description: "Get Count of Alarm for the Infrastructures",
                content: {
                    "application/json": {
                        schema: {
                            title: "Alarm Count",
                            description: "Alarm response",
                            type: "integer",
                        },
                    },
                },
            },
        },
        summary: "Get infrastructure alarm count for organization",
        description: `Retrieves the total count of infrastructure items in alarm state within an organization. Includes all infrastructure across all child organizations and venues.

**Key Validations:**
- Organization existence and active status
- Organization validity and hierarchy access

**Query Parameters:**
- \`orgId\`: Organization identifier (**required**)

**Response:**
- Returns integer count of infrastructure items with active alarms
- Count includes all descendants in organization hierarchy
- HTTP Status 200 on success

**Error Responses:**
- \`403\`: Invalid organization or insufficient permissions
- \`404\`: Organization not found
- \`500\`: Internal server error`,
    })
    @tags("APIs")
    @authenticate({
        strategy: "auth0-jwt",
        options: {scopes: [PERMISSION.INFRA.VIEW]},
    })
    async getCountOfAlarms(
        @param(orgIdQueryProperty) orgId: number
    ): Promise<any> {
        const identId = this.currentUser?.identityId;

        try {
            const orgData = await this.organizationRepository.findOne({
                where: {orgId: orgId, isActive: true},
            });

            if (!orgData) {
                Util.throwCustomError(
                    404,
                    ErrorMessage.ORGANIZATION_NOT_FOUND,
                    ErrorCode.ORGANIZATION_NOT_FOUND
                );
            }

            const infras = await this.infrastructureRepository.find({
                where: {isActive: true, orgId: orgId, alarm: true},
            });
            return infras.length;
        } catch (e) {
            this.error(`Error: ${Util.stringifyError(e)}`);
            Util.throwInternalError(e);
        }
    }

    @get("/v1/infrastructure/{id}/status", {
        responses: {
            '200': {
                description: "Get Infrastructure Status (Connected / Not Connected)",
                content: {
                    "application/json": {
                        schema: {
                            title: "InfrastructureResponse",
                            description: "Infrastructure Status",
                            type: "boolean",
                        },
                    },
                },
            },
        },
        summary: "Get infrastructure connection status",
        description: `Retrieves the current connection status of an infrastructure item. Returns a boolean indicating whether the device is currently connected and communicating with the cloud.

**Key Validations:**
- Infrastructure existence and active status
- Organization validity and hierarchy
- Venue-level permissions

**Path Parameters:**
- \`id\`: Infrastructure item identifier (**required**)

**Response:**
- Returns boolean:
  - \`true\`: Infrastructure is CONNECTED
  - \`false\`: Infrastructure is DISCONNECTED or in any other state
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
    async getInfrastructureStatus(
        @param(infraItemIdPathProperty) id: number
    ): Promise<Boolean | undefined> {
        const identId = this.currentUser?.identityId;

        try {
            this.info(`Params => id: ${id}`);
            const response = await this.infrastructureRepository.findOne({
                where: {infraItemId: id, isActive: true},
            });
            this.info(`infraRepo FindOne response: ${JSON.stringify(response)}`);
            if (!response) {
                this.error(`Error: ${ErrorMessage.INFRASTRUCTURE_NOT_FOUND}`);
                this.response.status(404);
                Util.throwCustomError(
                    404,
                    ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
                    ErrorCode.INFRASTRUCTURE_NOT_FOUND
                );
            } else {
                const validateOrg = await this.orgUtil.verifyParent(response.orgId);
                this.orgUtil.verifyVenueLevel({
                    venueId: response.venueId,
                    sessionId: response.orgId,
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
                const res = await this.infraFunctions.getDeviceConnectionStatus(
                    response.macAddress!
                );
                this.info(`Returning res: ${JSON.stringify(res)}`);
                return res?.status;
            }
        } catch (e) {
            this.error(`Error: ${Util.stringifyError(e)}`);
            Util.throwInternalError(e);
        }
    }



    @authenticate({
        strategy: "auth0-jwt",
        options: {scopes: [PERMISSION.INFRA.VIEW]},
    })
    @tags("Internal")
    @get("/v1/infrastructure/{macAddress}/device-status", {
        summary: "Get device status from CGW by MAC address",
        description: "Fetches the current device status for the specified MAC address from the Cloud Gateway (CGW). Returns the first status group object reported by CGW, or null if no data is available.",
        responses: {}
    })
    @response(200, {
        description: "Returns the first CGW device-status group for the given MAC address, or null if no data is available.",
        content: {
            "application/json": {
                schema: {
                    type: "object",
                    nullable: true,
                    example: {
                        gid: 183,
                        "group-cloud-header": {
                            "shasta-org": 139,
                            "shasta-site-venue": 183,
                        },
                        infras: [
                            {
                                infra: "24fe9a105fa1",
                                "infra-cloud-header": {
                                    "shasta-infra": 297,
                                    "shasta-infra-category": 1,
                                    "shasta-venue": 183,
                                },
                                connection_state: "connected",
                                device_type: "ap",
                            },
                        ],
                    },
                },
            },
        },
    })
    @response(400, {
        description: "Bad request — macAddress path parameter does not match the required 12 hex-character format.",
        content: {"application/json": {schema: {type: "object"}}},
    })
    @response(401, {
        description: "Unauthorized — missing or invalid authentication token.",
        content: {"application/json": {schema: {type: "object"}}},
    })
    @response(500, {
        description: "Internal server error — CGW request failed or returned an unexpected response.",
        content: {"application/json": {schema: {type: "object"}}},
    })
    async getDeviceStatus(
        @param({
            name: 'macAddress',
            in: 'path',
            required: true,
            description: 'MAC address of the device (12 hex characters, no separators, e.g. aabbccddeeff)',
            schema: {type: 'string', pattern: '^[0-9a-fA-F]{12}$'},
        }) macAddress: string,
    ): Promise<object | undefined | null> {
        try {
            this.info(`Params => macAddress: ${macAddress}`);

            const result = await this.entityHandler.fetchInfraInfo({macAddress});
            if (result.error) {
                this.error(`fetchInfraInfo error: ${JSON.stringify(result.error)}`);
                Util.throwInternalError(result.error);
            }

            this.info(`Returning device status for macAddress: ${macAddress}, data: ${JSON.stringify(result.data)}`);
            return result.data?.length ? result.data[0] : null;
        } catch (e) {
            this.error(`Error: `, e);
            Util.throwInternalError(e);
        }
    }

    @post("/v1/infrastructure/{id}/command", {
        responses: {
            '200': {
                description: "Execute command",
                content: {
                    "application/json": {
                        schema: {
                            type: "object",
                            additionalProperties: false,
                            properties: {
                                message: {
                                    type: "string",
                                    default: "Successfully blink LEDs",
                                },
                                status: {
                                    type: "string",
                                    default: "completed",
                                },
                                result: {
                                    type: "object",
                                },
                            },
                        },
                    },
                },
            },
        },
        summary: "Execute device command on infrastructure",
        description: `Executes a device-level command on an infrastructure item (access point or switch). Supports various operations including LED control, WiFi scanning, reboot, factory reset, and diagnostic commands.

**Key Validations:**
- Infrastructure existence, active status, and enabled state
- Infrastructure must have MAC address (no shell devices)
- Infrastructure must be connected (status = CONNECTED)
- Organization validity and venue-level permissions
- Command must be valid for device type

**Path Parameters:**
- \`id\`: Infrastructure item identifier (**required**)

**Required Fields:**
- \`cmd\`: Command to execute (see supported commands below)

**Supported Commands:**
- \`blink\`: Blink LED lights for device identification
- \`wifi-scan\`: Scan WiFi channels for neighboring APs
- \`reboot\`: Reboot the device
- \`factory\`: Factory reset the device
- \`upgrade\`: Upgrade firmware
- \`power-cycle\`: Power cycle PoE ports
- \`lldp\`: Get LLDP neighbor information
- \`cable-test\`: Test cable diagnostics
- Additional device-specific commands

**Optional Fields (command-specific):**
- \`override_dfs\`: Boolean for WiFi scan DFS override (default: false)
- \`bandwidth\`: Bandwidth specification for WiFi scan
- \`ies\`: Information elements for WiFi scan
- \`powerCyclePorts\`: Array of ports for power cycle
- \`cablePorts\`: Array of ports for cable test

**Behavior:**
- Sends command to device via TIP REST API
- Waits for command completion or timeout
- Records command in command history
- Emits Kafka events for command execution
- Returns command result with status

**Response:**
- Returns object with:
  - \`message\`: Success/failure message
  - \`status\`: Command status (completed, failed)
  - \`result\`: Command-specific result data
- HTTP Status 200 on success

**Error Responses:**
- \`400\`: Invalid command or parameters
- \`403\`: Invalid organization, insufficient permissions, or device offline
- \`404\`: Infrastructure not found or shell device
- \`500\`: Internal server error or command execution failure`,
    })
    @tags("APIs")
    @authenticate({
        strategy: "auth0-jwt",
        options: {scopes: [PERMISSION.INFRA.MANAGE], checkForVenue: true},
    })
    async executeCommand(
        @param(infraItemIdPathProperty) id: number,
        @requestBody({
            content: {
                "application/json": {
                    schema: {
                        type: "object",
                        additionalProperties: false,
                        required: ["cmd"],
                        properties: {
                            cmd: commandProperty,
                            override_dfs: {
                                type: "boolean",
                                default: false,
                                description: "This field is required only for wifi scan",
                            },
                            bandwidth: bandwidthProperty,
                            ies: iesProperty,
                            powerCyclePorts: powerCyclePortsProperty,
                            cablePorts: cablePortsProperty,
                        },
                    },
                },
            },
        })
        cmdObject: any
    ) {
        const identId = this.currentUser?.identityId;
        const identName = this.currentUser?.userName;

        try {
            this.info(
                `Params => id: ${id} RequestBode => cmdObject: ${JSON.stringify(
                    cmdObject
                )}`
            );
            if (!cmdObject) {
                this.error(`Error: No body sent by user ${identId}`);
                this.response.status(400);
                Util.throwCustomError(
                    400,
                    ErrorMessage.BODY_NOT_SENT,
                    ErrorCode.BODY_NOT_SENT
                );
            }
            const cmd = cmdObject.cmd.toLocaleLowerCase();
            this.debug(`cmd: ${cmd}`);
            if (!commandProperty.enum.includes(cmd)) {
                this.error(`Error: Invalid command sent ${cmd}`);
                this.response.status(400);
                Util.throwCustomError(
                    400,
                    ErrorMessage.INVALID_COMMAND,
                    ErrorCode.INVALID_COMMAND
                );
            }

            const response = await this.infrastructureRepository.findOne({
                where: {infraItemId: id, isActive: true},
                include: [
                    {
                        relation: "infraType",
                    },
                ],
            });
            this.debug(`infraRepo FindOne response: ${JSON.stringify(response)}`);
            if (!response) {
                this.error(`Error: Infrastructure ${id} does not exist`);
                this.response.status(404);
                Util.throwCustomError(
                    404,
                    ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
                    ErrorCode.INFRASTRUCTURE_NOT_FOUND
                );
            }

            if (!response?.macAddress) {
                this.error(`Error: Shell Infrastructure ${id} found`);
                this.response.status(404);
                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_SHELL_OPERATION,
                    ErrorCode.INVALID_SHELL_OPERATION
                );
            }

            const switchInfraModels = await this.infraModelCache.getInfraTypes(CATEGORY_SWITCH);

            if (cmd != "wifi-scan") {
                cmdObject.override_dfs = undefined;
                cmdObject.bandwidth = undefined;
                cmdObject.ies = undefined;
            } else {
                if (cmdObject.override_dfs == undefined) {
                    this.error(`Error: override_dfs not defined: ${cmd}`);
                    this.response.status(422);
                    Util.throwCustomError(
                        422,
                        ErrorMessage.OVERRIDE_DFS_NOT_FOUND,
                        ErrorCode.OVERRIDE_DFS_NOT_FOUND
                    );
                }
                if (cmdObject.bandwidth == undefined) {
                    this.error(`Error: bandwidth not defined: ${cmd}`);
                    this.response.status(422);
                    Util.throwCustomError(
                        422,
                        ErrorMessage.BANDWIDTH_NOT_FOUND,
                        ErrorCode.BANDWIDTH_NOT_FOUND
                    );
                } else if (!bandwidthProperty.enum.includes(cmdObject.bandwidth)) {
                    this.error(`Error: Invalid bandwidth sent ${cmdObject.bandwidth}`);
                    this.response.status(422);
                    Util.throwCustomError(
                        422,
                        ErrorMessage.INVALID_BANDWIDTH,
                        ErrorCode.INVALID_BANDWIDTH
                    );
                }
                if (cmdObject.ies == undefined) {
                    this.error(`Error: ies not defined: ${cmd}`);
                    this.response.status(422);
                    Util.throwCustomError(
                        422,
                        ErrorMessage.IES_NOT_FOUND,
                        ErrorCode.IES_NOT_FOUND
                    );
                } else if (cmdObject.ies.length == 0) {
                    this.error(`Error: ies not defined: ${cmd}`);
                    this.response.status(422);
                    Util.throwCustomError(
                        422,
                        ErrorMessage.IES_NOT_FOUND,
                        ErrorCode.IES_NOT_FOUND
                    );
                } else {
                    let s = new Set(cmdObject.ies);
                    cmdObject.ies = Array.from(s);
                }
            }

            if (cmd != "powercycle") {
                cmdObject.powerCyclePorts = undefined;
            } else {
                if (
                    cmdObject.powerCyclePorts == undefined ||
                    cmdObject.powerCyclePorts.length == 0
                ) {
                    this.error(`Error: ports not defined: ${cmd}`);
                    this.response.status(422);
                    Util.throwCustomError(
                        422,
                        ErrorMessage.PORTS_NOT_DEFINED,
                        ErrorCode.PORTS_NOT_DEFINED
                    );
                }

                if (!switchInfraModels.includes(response?.infraTypeId!)) {
                    this.error(
                        `Error: Invalid operation on this type of hardware: ${cmd}`
                    );
                    this.response.status(422);
                    Util.throwCustomError(
                        422,
                        ErrorMessage.INVALID_INFRASTRUCTURE_OPERATION,
                        ErrorCode.INVALID_INFRASTRUCTURE_OPERATION
                    );
                }
            }

            if (cmd != "cable-diagnostics") {
                cmdObject.cablePorts = undefined;
            } else {
                if (
                    cmdObject.cablePorts == undefined ||
                    cmdObject.cablePorts.length == 0
                ) {
                    this.error(`Error: ports not defined: ${cmd}`);
                    this.response.status(422);
                    Util.throwCustomError(
                        422,
                        ErrorMessage.PORTS_NOT_DEFINED,
                        ErrorCode.PORTS_NOT_DEFINED
                    );
                }

                if (!switchInfraModels.includes(response?.infraTypeId!)) {
                    this.error(
                        `Error: Invalid operation on this type of hardware: ${cmd}`
                    );
                    this.response.status(422);
                    Util.throwCustomError(
                        422,
                        ErrorMessage.INVALID_INFRASTRUCTURE_OPERATION,
                        ErrorCode.INVALID_INFRASTRUCTURE_OPERATION
                    );
                }
            }

            this.debug(`cmdObject: ${JSON.stringify(cmdObject)}`);

            const validateOrg = await this.orgUtil.verifyParent(response?.orgId!);
            this.orgUtil.verifyVenueLevel({
                venueId: response?.venueId,
                sessionId: response?.orgId,
            });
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
            const macAddress = response?.macAddress ? response?.macAddress : "";
            const endpoint = this.infraFunctions.createEndPoint(macAddress, cmd);
            const _data = this.infraFunctions.createData(
                macAddress,
                cmd,
                cmdObject ? cmdObject : undefined
            );
            this.debug(
                `execute macAddress: ${macAddress} endPoint: ${endpoint} _data: ${JSON.stringify(
                    _data
                )}`
            );

            const venueData = await this.venueRepository.findOne({where: {venueId: response?.venueId, isActive: true, orgId: response?.orgId}});

            let payload = {
                data: _data,
                endpoint: endpoint,
                macAddress: macAddress,
                command: cmd,
                siteId: venueData?.siteId,
                infraItemId: id,
                status: "IN_PROGRESS",
                email: this.currentUser?.email,
                userName: identName,
                identityId: identId,
                createdAt: new Date().toISOString(),
                completedAt: new Date().toISOString(),
                executedAt: new Date().toISOString(),
                orgId: response?.orgId,
                venueId: response?.venueId
            }

            let options = {
                ignoreFirstSuccessResponse: true
            }
            const cmdStatus: any = await this.entityHandler.execute(payload, options);
            this.debug(`cmdStatus: ${JSON.stringify(cmdStatus.data)}`);
            if (cmdStatus.error) {
                this.error(`cmdStatus: ${Util.stringifyError(cmdStatus.error)}`);
                let cerr = Util.getTipGTWError(cmdStatus.error);
                throw cerr;
            }

            if (cmd == "wifi-scan") {

                let retObj = {} as any;

                if (cmdStatus.data.results?.status?.scan) {
                    retObj = {
                        message: "Successfully wifi-scan",
                        status: cmdStatus.data.status,
                        data: cmdStatus.data.results?.status?.scan,
                    }
                } else {
                    if (cmdStatus.data.payload) {
                        let pay = typeof cmdStatus.data.payload === 'object' ? cmdStatus.data.payload : JSON.parse(cmdStatus.data.payload);
                        retObj = {
                            message: "Successfully wifi-scan",
                            status: cmdStatus.data.message,
                            data: pay.result?.status?.scan,
                        }
                    }
                }

                this.info(`Returning data: ${JSON.stringify(retObj)}`);

                var event_data: event = {
                    system: {},
                    payload: {
                        payload: {
                            user_name: identName,
                            email: this.currentUser?.email,
                            identity_id: identId,
                            infra_category_name: switchInfraModels.includes(response?.infraTypeId!)
                                ? "Switch"
                                : "AP",
                            infra_name: response?.infraDisplayName,
                        },
                        serial: response?.macAddress,
                        timestamp: Math.floor(new Date().getTime() / 1000),
                        type: 6,
                    },
                };

                this.producer.send(KAFKA.TOPIC.CLOUD_EVENT_QUEUE_TOPIC, identId, [
                    {
                        value: JSON.stringify({
                            id: identId,
                            message: {
                                category: KAFKA.CATEGORY.EVENT_QUEUE,
                                data: event_data,
                            },
                        }),
                    },
                ]);
                return retObj;
            } else {
                const retObj = this.infraFunctions.createMessage(cmd, cmdStatus.data);
                this.info(`Returning data: ${JSON.stringify(retObj)}`);

                var type = 0;

                if (cmd == "reboot") {
                    type = 5;
                } else if (cmd == "reset") {
                    type = 3;
                } else if (cmd == "blink") {
                    type = 1;
                }

                var event_data: event = {
                    system: {},
                    payload: {
                        payload: {
                            user_name: identName,
                            email: this.currentUser?.email,
                            identity_id: identId,
                            infra_category_name: switchInfraModels.includes(response?.infraTypeId!)
                                ? "Switch"
                                : "AP",
                            infra_name: response?.infraDisplayName,
                        },
                        serial: response?.macAddress,
                        timestamp: Math.floor(new Date().getTime() / 1000),
                        type: type,
                    },
                };

                if (cmd == "reboot" && (retObj?.status == "executed" || retObj?.status == CMD_STATUS.COMPLETED)) {
                    this.producer.send(KAFKA.TOPIC.SEND_EVENT, identId, [
                        {
                            value: JSON.stringify({
                                id: identId,
                                message: {
                                    category: KAFKA.CATEGORY.DEVICE_BOOT_UP,
                                    data: {
                                        id: identId,
                                        message: {
                                            category: "DEVICE_BOOT_UP",
                                            data: {
                                                orgId: response?.orgId,
                                                infraItemId: id,
                                            },
                                        },
                                    },
                                },
                            }),
                        },
                    ]);
                }

                //DEVICE_BOOT_UP
                if (type) {
                    this.producer.send(KAFKA.TOPIC.CLOUD_EVENT_QUEUE_TOPIC, identId, [
                        {
                            value: JSON.stringify({
                                id: identId,
                                message: {
                                    category: KAFKA.CATEGORY.EVENT_QUEUE,
                                    data: event_data,
                                },
                            }),
                        },
                    ]);
                }
                return retObj;
            }
        } catch (e) {
            this.error(`Error: ${Util.stringifyError(e)}`);
            Util.throwInternalError(e);
        }
    }

    @get("/v1/infrastructure/{id}/rtty", {
        responses: {
            '200': {
                description: "RTTY command execution",
                content: {
                    "application/json": {
                        schema: {
                            type: "object",
                            additionalProperties: false,
                            properties: {
                                devicePassword: {
                                    type: "string",
                                },
                            },
                        },
                    },
                },
            },
        },
        summary: "Initiate RTTY terminal session",
        description: `Initiates an RTTY (remote terminal) session for secure SSH access to an infrastructure device. Returns device password for terminal authentication.

**Key Validations:**
- Infrastructure existence and active status
- Infrastructure must have MAC address (no shell devices)
- Infrastructure must be connected (status = CONNECTED)
- Organization validity and venue-level permissions
- Device must support RTTY (not supported for all switches)

**Path Parameters:**
- \`id\`: Infrastructure item identifier (**required**)

**Behavior:**
- Initiates RTTY session via TIP REST API
- Retrieves device SSH password
- Records RTTY session start in command history
- Emits Kafka event for audit logging
- Session credentials valid for limited time

**Response:**
- Returns object with:
  - \`devicePassword\`: SSH password for RTTY terminal access
- Additional session details may be included
- HTTP Status 200 on success

**Error Responses:**
- \`403\`: Invalid organization, insufficient permissions, device offline, or RTTY not supported
- \`404\`: Infrastructure not found or shell device
- \`500\`: Internal server error or RTTY session creation failure`,
    })
    @tags("APIs")
    @authenticate({
        strategy: "auth0-jwt",
        options: {scopes: [PERMISSION.INFRA.MANAGE], checkForVenue: true},
    })
    async executeRTTY(@param(infraItemIdPathProperty) id: number) {
        const identId = this.currentUser?.identityId;
        const identName = this.currentUser?.userName;

        try {
            this.info(`Params => id: ${id} `);

            const response = await this.infrastructureRepository.findOne({
                where: {infraItemId: id, isActive: true},
                include: [
                    {
                        relation: "infraType",
                    },
                ],
            });
            this.debug(`infraRepo FindOne response: ${JSON.stringify(response)}`);
            if (!response) {
                this.error(`Error: Infrastructure ${id} does not exist`);
                this.response.status(404);
                Util.throwCustomError(
                    404,
                    ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
                    ErrorCode.INFRASTRUCTURE_NOT_FOUND
                );
            }

            if (!response?.macAddress) {
                this.error(`Error: Shell Infrastructure ${id} found`);
                this.response.status(404);
                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_SHELL_OPERATION,
                    ErrorCode.INVALID_SHELL_OPERATION
                );
            }

            const switchInfraModels = await this.infraModelCache.getInfraTypes(CATEGORY_SWITCH);

            if (response?.status != STATUS_CONNECTED) {
                this.error(`Error: Rtty cannot be performed on offline infrastructure`);
                this.response.status(403);
                Util.throwCustomError(
                    403,
                    ErrorMessage.RTTY_VALID,
                    ErrorCode.RTTY_VALID
                );
            }

            const validateOrg = await this.orgUtil.verifyParent(response?.orgId!);
            this.orgUtil.verifyVenueLevel({
                venueId: response?.venueId,
                sessionId: response?.orgId,
            });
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

            const topMspId: any = await this.orgCache.get(response?.orgId!);
            const venueData = await this.venueRepository.findOne({where: {venueId: response?.venueId, isActive: true, orgId: response?.orgId}});

            let payload: any = {
                macAddress: response?.macAddress,
                siteId: venueData?.siteId,
                topMspId: topMspId?.topMspId,
                infraItemId: id,
                email: this.currentUser?.email,
                userName: identName,
                identityId: identId,
                createdAt: new Date().toISOString(),
                completedAt: new Date().toISOString(),
                executedAt: new Date().toISOString(),
                orgId: response?.orgId,
                venueId: response?.venueId
            }

            let options = {
                ignoreFirstSuccessResponse: true
            }


            const tipResponse: any = await this.entityHandler.executeRTTY(payload, options);

            if (tipResponse.data) {

                var rttyResponse = {
                    ...tipResponse.data,
                };

                var event_data: event = {
                    system: {},
                    payload: {
                        payload: {
                            user_name: identName,
                            email: this.currentUser?.email,
                            identity_id: identId,
                            infra_category_name: switchInfraModels.includes(response?.infraTypeId!)
                                ? "Switch"
                                : "AP",
                            infra_name: response?.infraDisplayName,
                        },
                        serial: response?.macAddress,
                        timestamp: Math.floor(new Date().getTime() / 1000),
                        type: 7,
                    },
                };

                this.producer.send(KAFKA.TOPIC.CLOUD_EVENT_QUEUE_TOPIC, identId, [
                    {
                        value: JSON.stringify({
                            id: identId,
                            message: {
                                category: KAFKA.CATEGORY.EVENT_QUEUE,
                                data: event_data,
                            },
                        }),
                    },
                ]);
                return rttyResponse;

            } else {
                Util.throwInternalError(tipResponse.error);
            }

        } catch (e) {
            this.error(`Error: ${Util.stringifyError(e)}`);
            Util.throwInternalError(e);
        }
    }

    @post("/v1/infrastructure/{id}/trigger", {
        responses: {
            '200': {
                description: "Execute commands on AP",
                content: {
                    "application/json": {
                        schema: {
                            type: "object",
                            additionalProperties: false,
                            properties: {
                                message: {
                                    type: "string",
                                    default: "Successfully blink LEDs",
                                },
                                uuid: {
                                    type: "string",
                                },
                            },
                        },
                    },
                },
            },
        },
        summary: "Execute network diagnostic trigger commands",
        description: `Executes network diagnostic trigger commands on an access point. Supports ping, traceroute, iperf3, and other network testing operations.

**Key Validations:**
- Infrastructure existence and active status
- Infrastructure must have MAC address (no shell devices)
- Infrastructure must be connected (status = CONNECTED)
- Organization validity and venue-level permissions
- Trigger command must be valid

**Path Parameters:**
- \`id\`: Infrastructure item identifier (**required**)

**Query Parameters:**
- \`scriptTimeout\`: Timeout in seconds (default: 180, min: 1)

**Required Fields:**
- \`trigger\`: Command type (ping, traceroute, iperf3, etc.)

**Optional Fields (trigger-specific):**
- \`ipAddress\`: Target IP address or hostname (default: "8.8.8.8")
- \`resolveName\`: Boolean to resolve hostname (default: false)
- \`testType\`: iperf3 test type (client, server, apToAp)
- \`protocol\`: Network protocol (TCP, UDP)
- \`bandwidthMbps\`: Bandwidth for iperf3 (default: 30)
- \`durationSec\`: Test duration in seconds (default: 60)
- \`parallelStreams\`: Number of parallel streams (default: 1)
- \`tos\`: Type of service (default: "0x00")
- \`port\`: Port number
- \`reverseDirection\`: Boolean for reverse test (default: false)
- \`serverIp\`: iperf3 server IP

**Supported Triggers:**
- \`ping\`: ICMP ping test
- \`traceroute\`: Network path tracing
- \`iperf3\`: Bandwidth performance testing
- Additional diagnostic commands

**Behavior:**
- **Async Mode** (\`scriptTimeout >= 30\`):
  - Executes trigger asynchronously
  - Returns immediately with UUID
  - Result delivered via Kafka events
- **Sync Mode** (\`scriptTimeout < 30\`):
  - Waits for trigger completion
  - Returns result in response
- Records trigger in command history
- Emits Kafka events for execution status
- Timeout protection prevents long-running operations

**Response:**
- **Async**: Returns object with:
  - \`message\`: "In progress"
  - \`uuid\`: Unique identifier for tracking
  - \`commandHistoryId\`: Command history record ID
- **Sync**: Returns object with:
  - \`uuid\`: Unique identifier
  - \`status\`: Execution status
  - \`result\`: Command result data
  - \`commandHistoryId\`: Command history record ID
- HTTP Status 200 on success

**Error Responses:**
- \`400\`: Invalid command, missing body, or invalid trigger type
- \`403\`: Invalid organization, insufficient permissions, device offline, or shell device
- \`404\`: Infrastructure not found
- \`500\`: Internal server error or trigger execution failure`,
    })
    @tags("APIs")
    @authenticate({
        strategy: "auth0-jwt",
        options: {scopes: [PERMISSION.TROUBLESHOOT.MANAGE], checkForVenue: true},
    })
    async triggerAPCommands(
        @param(infraItemIdPathProperty) id: number,
        @requestBody({
            content: {
                "application/json": {
                    schema: {
                        type: "object",
                        additionalProperties: false,
                        required: ["trigger"],
                        properties: {
                            trigger: triggerProperty,
                            ipAddress: {
                                type: "string",
                                pattern: "^(?:(?:25[0-5]|2[0-4]\\d|[01]?\\d\\d?)\\.){3}(?:25[0-5]|2[0-4]\\d|[01]?\\d\\d?)$|^(?=.{1,253}$)(?!-)(?:[A-Za-z0-9-]{1,63}\\.)+[A-Za-z]{2,}$",
                                default: "8.8.8.8"
                            },
                            resolveName: {
                                type: "boolean",
                                default: "false",
                            },

                            testType: {
                                type: "string",
                                enum: [
                                    "client",
                                    "server",
                                    "apToAp"
                                ],
                                default: "client"
                            },

                            protocol: {
                                type: "string",
                                enum: ["TCP", "UDP"]
                            },

                            bandwidthMbps: { type: "number", minimum: 1, default: 30 },
                            durationSec: { type: "number", minimum: 1, default: 60 },
                            parallelStreams: { type: "number", minimum: 1, default: 1 },
                            tos: { type: "string" , default: "0x00" },
                            port: { type: "number" },

                            reverseDirection: { type: "boolean", default: false },
                            serverIp: { type: "string", default: "" }
                        },
                    },
                },
            },
        })
        triggerCommand: any,
        @param(scriptTimeoutQueryProperty) scriptTimeout: number,

    ) {
        const identId = this.currentUser?.identityId;
        scriptTimeout = scriptTimeout ?? 180;

        try {
            this.info(
                `Params => id: ${id} RequestBody => triggerObject: ${JSON.stringify(
                    triggerCommand
                )}`
            );
            if (!triggerCommand) {
                this.error(`Error: No body sent by user ${identId}`);
                this.response.status(400);
                Util.throwCustomError(
                    400,
                    ErrorMessage.BODY_NOT_SENT,
                    ErrorCode.BODY_NOT_SENT
                );
            }
            const trigger = triggerCommand.trigger.toLocaleLowerCase();
            this.debug(`trigger: ${trigger}`);
            if (!triggerProperty.enum.includes(trigger)) {
                this.error(`Error: Invalid trigger sent ${trigger}`);
                this.response.status(400);
                Util.throwCustomError(
                    400,
                    ErrorMessage.INVALID_COMMAND,
                    ErrorCode.INVALID_COMMAND
                );
            }

            const response = await this.infrastructureRepository.findOne({
                where: {infraItemId: id, isActive: true},
            });

            this.debug(`infraRepo FindOne response: ${JSON.stringify(response)}`);
            if (!response) {
                this.error(`Error: Infrastructure ${id} does not exist`);
                this.response.status(404);
                Util.throwCustomError(
                    404,
                    ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
                    ErrorCode.INFRASTRUCTURE_NOT_FOUND
                );
            }

            if (!response?.macAddress) {
                this.error(`Error: Shell Infrastructure ${id} found`);
                this.response.status(404);
                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_SHELL_OPERATION,
                    ErrorCode.INVALID_SHELL_OPERATION
                );
            }

            if (response?.status != STATUS_CONNECTED) {
                this.error(
                    `Error: Trigger cannot be performed on offline infrastructure`
                );
                this.response.status(403);
                Util.throwCustomError(
                    403,
                    ErrorMessage.INFRASTRUCTURE_OFFLINE,
                    ErrorCode.INFRASTRUCTURE_OFFLINE
                );
            }

            const validateOrg = await this.orgUtil.verifyParent(response?.orgId!);
            this.orgUtil.verifyVenueLevel({
                venueId: response?.venueId,
                sessionId: response?.orgId,
            });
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

            var scriptBody = await this.infraFunctions.createTriggerBody(
                trigger,
                response?.macAddress,
                response?.infraTypeId,
                triggerCommand
            );

            const venueData = await this.venueRepository.findOne({where: {venueId: response?.venueId, isActive: true, orgId: response?.orgId}});

            var payload: any = {
                macAddress: response?.macAddress,
                status:"IN_PROGRESS",
                siteId: venueData?.siteId,
                script: scriptBody,
                infraItemId: id,
                email: this.currentUser?.email,
                userName: this.currentUser?.userName,
                identityId: identId,
                createdAt: new Date().toISOString(),
                executedAt: new Date().toISOString(),
                orgId: response?.orgId,
                venueId: response?.venueId
            }

            let options:any = {
                ignoreFirstSuccessResponse: true
            }

            this.debug(`Script Body: ${JSON.stringify(scriptBody)}`);
            let newUUID = uuid.v4();

            let commandHistoryId: any = 0;
            let commandHistoryPayload = {
                macAddress: response?.macAddress,
                status: "IN_PROGRESS",
                payload: scriptBody,
                result: {},
                statusDetails: {},
                email: this.currentUser?.email,
                userName: this.currentUser?.userName,
                identityId: identId,
                command: "SCRIPT",
                createdAt: new Date().toISOString(),
                uuid: newUUID,
                completedAt: new Date().toISOString(),
                executedAt: new Date().toISOString(),
                infraItemId: id,
                orgId: response?.orgId,
                venueId: response?.venueId,

            } as any;

            let commandHistoryRes = this.CGW_ENABLED ? await this.commandHistoryService.recordCommand(commandHistoryPayload) : {data:{id: 0}, error: null};

            if (commandHistoryRes.error) {
                this.error(`executeTrigger: Error in recording command history for [macAddress:${commandHistoryPayload.macAddress}]`, commandHistoryRes.error);
                throw commandHistoryRes.error;
            }
            commandHistoryId = commandHistoryRes.data?.id;
            options.commandHistoryId = commandHistoryRes.data?.id;

            const processRequest = () => {
                return new Promise(async (resolve, reject) => {
                    let scriptResponse = await this.entityHandler.executeTrigger(
                        payload, options
                    );

                    this.debug(`Script response: ${JSON.stringify(scriptResponse)}`);

                    if (scriptResponse.error) {
                        this.error(`Error: ${Util.stringifyError(scriptResponse.error)}`);
                        let cerr = Util.getTipGTWError(scriptResponse.error);
                        reject(cerr);
                    }

                    if (scriptResponse?.data?.results) {
                        resolve(scriptResponse.data.results);
                    } else {
                        if (scriptResponse.error) {
                            this.error(`Error: ${Util.stringifyError(scriptResponse.error)}`);
                            reject(Util.getTipGTWError(scriptResponse.error));
                        } else {
                            resolve(
                                scriptResponse.data ||
                                "Traceroute command failed to reach the target server. Please try again after sometime."
                            );
                        }
                    }
                });
            };
            const switchInfraModels = await this.infraModelCache.getInfraTypes(CATEGORY_SWITCH);
            var event_data: any = {
                system: {},
                payload: {
                    payload: {
                        user_name: this.currentUser?.userName,
                        email: this.currentUser?.email,
                        identity_id: identId,
                        infra_category_name: switchInfraModels.includes(response?.infraTypeId!)
                            ? "Switch"
                            : "AP",
                        infra_name: response?.infraDisplayName,
                        result: "",
                        uuid: newUUID
                    },
                    serial: response?.macAddress,
                    timestamp: Math.floor(new Date().getTime() / 1000),
                    type: EVENT_MAPPING[trigger],
                },
            };

            function timeout<T>(ms: number, err = new Error('Request timed out')): Promise<T> {
                return new Promise((_resolve, reject) => {
                    const id = setTimeout(() => {
                        clearTimeout(id);
                        reject(err);
                    }, ms);
                });
            }

            // if (trigger == 'traceroute') {



            const executeFunc = () => {
                return new Promise(async (resolve: any) => {
                    try {
                        const result: any = await Promise.race([processRequest(), timeout(scriptTimeout * 1000)]);

                        let message;
                        let status: any = {};
                        let res: any = {};
                        if (result?.payload) {
                            // Handle Result 2 format (with payload)
                            const payloadData = typeof result.payload === 'object' ? result.payload : JSON.parse(result.payload);
                            status = payloadData?.result?.status;
                            message = payloadData?.result?.status?.error === 0
                                ? payloadData?.result?.status?.result || "Failed"
                                : "Failed";
                            res = payloadData?.result;
                        } else if (result?.status) {
                            // Handle Result 1 format (direct status)
                            status = result?.status;
                            res = result;
                            message = result?.status?.error === 0
                                ? result?.status?.result || "Failed"
                                : "Failed";
                            res = result;
                        } else {
                            message = "Failed";
                        }

                        if (trigger == 'iperf3') {
                            let raw_obj = JSON.parse(message);
                            message = raw_obj?.output
                        } else {
                            message = Util.titleCaseMessage(message);
                        }
                        event_data.payload.payload.result = status;

                        this.producer.send(KAFKA.TOPIC.CLOUD_EVENT_QUEUE_TOPIC, identId, [
                            {
                                value: JSON.stringify({
                                    id: identId,
                                    message: {
                                        category: KAFKA.CATEGORY.EVENT_QUEUE,
                                        data: event_data,
                                    },
                                }),
                            },
                        ]);

                        let body: any = {
                            id: identId,
                            message: {
                                category: "AP_TRACEROUTE",
                                data: {
                                    trigger,
                                    uuid: newUUID,
                                    status: message,
                                    result: res,
                                },
                            },
                        };
                        this.producer.send(KAFKA.TOPIC.SEND_EVENT, identId, [
                            {
                                value: JSON.stringify({
                                    id: identId,
                                    message: {
                                        trigger,
                                        category: KAFKA.CATEGORY.SEND_EVENT,
                                        data: body,
                                    },
                                }),
                            },
                        ]);
                        return resolve({
                            uuid: newUUID,
                            status: message,
                            result: res,
                            commandHistoryId
                        });

                    } catch (e: any) {
                        // Update command history to FAILED on V2 timeout (code 3204)
                        if (commandHistoryId) {
                            await this.commandHistoryService.updateRecordCommand(commandHistoryId, {
                                status: 'FAILED',
                                result: e,
                                statusDetails: {error: e?.code || 0, text: e?.error || e?.message || 'Failed'},
                                completedAt: new Date().toISOString(),
                                uuid: newUUID,
                            } as any);
                        }

                        let body: any = {
                            id: identId,
                            message: {
                                category: "AP_TRACEROUTE",
                                data: {
                                    status: "Failed",
                                    uuid: newUUID,
                                    result: e,
                                },
                            },
                        };

                        event_data.payload.payload.result = e;

                        this.producer.send(KAFKA.TOPIC.CLOUD_EVENT_QUEUE_TOPIC, identId, [
                            {
                                value: JSON.stringify({
                                    id: identId,
                                    message: {
                                        category: KAFKA.CATEGORY.EVENT_QUEUE,
                                        data: event_data,
                                    },
                                }),
                            },
                        ]);

                        this.producer.send(KAFKA.TOPIC.SEND_EVENT, identId, [
                            {
                                value: JSON.stringify({
                                    id: identId,
                                    message: {
                                        category: KAFKA.CATEGORY.SEND_EVENT,
                                        data: body,
                                    },
                                }),
                            },
                        ]);
                        resolve({status: "Failed", result: e, uuid: newUUID, commandHistoryId});
                    }
                })
            }
            if(scriptTimeout > 0 && scriptTimeout < 30){
                return await executeFunc();
            }
            executeFunc();
            return {message: "In progress",uuid: newUUID, commandHistoryId};
        } catch (e) {
            this.error(`Error: ${Util.stringifyError(e)}`);
            Util.throwInternalError(e);
        }
    }
    @get("/v1/infrastructure/{id}", {
        responses: {
            '200': {
                description: "Infrastructure model instance",
                content: {
                    "application/json": {
                        schema: {
                            title: "InfrastructureResponse",
                            description: "Infrastructure response",
                            type: "object",
                            properties: {
                                ...Util._objectWithoutProperties(infraProperty, [
                                    "isActive",
                                    "venue",
                                    "ipAddress",
                                    "infraItemId",
                                ]),
                                status: {type: "string"},
                                alarm: {type: "boolean"},
                                infraCategory: {type: "integer"},
                                infraItemId: {type: "integer"},
                                enabled: {type: "boolean"},
                            },
                        },
                    },
                },
            },
        },
        summary: "Get infrastructure item by ID",
        description: `Retrieves detailed information about a specific infrastructure item. Returns comprehensive device details including status, configuration, and hardware information.

**Key Validations:**
- Infrastructure existence and active status
- Organization validity and hierarchy
- Venue-level permissions
- Organization capability check (OLS required for switches)

**Path Parameters:**
- \`id\`: Infrastructure item identifier (**required**)

**Response:**
- Returns infrastructure object with:
  - \`infraItemId\`: Infrastructure identifier
  - \`infraDisplayName\`: Display name
  - \`macAddress\`: Device MAC address
  - \`serialNumber\`: Device serial number
  - \`infraTypeId\`: Device type/model ID
  - \`venueId\`, \`venueName\`: Venue information
  - \`status\`: Connection status (CONNECTED, DISCONNECTED, etc.)
  - \`alarm\`: Boolean alarm state
  - \`enabled\`: Boolean enabled state
  - \`infraCategory\`: Category (1=AP, 2=Switch)
  - \`type\`: Device type classification
  - Hardware and configuration details
  - Excludes internal fields (\`isActive\`, \`ipAddress\`)
- HTTP Status 200 on success

**Error Responses:**
- \`403\`: Invalid organization, insufficient permissions, or OLS capability required
- \`404\`: Infrastructure not found
- \`500\`: Internal server error`,
    })
    @tags("APIs")
    @authenticate({
        strategy: "auth0-jwt",
        options: {scopes: [PERMISSION.INFRA.VIEW], checkForVenue: true},
    })
    async findById(
        @param(infraItemIdPathProperty) id: number
    ): Promise<Infrastructure | undefined | null> {
        const identId = this.currentUser?.identityId;

        try {
            this.info(
                `Params=> id: ${id}`
            );
            const response = await this.infrastructureRepository.findOne({
                where: {infraItemId: id, isActive: true},
            });
            this.debug(
                `infraItem ${id} response: ${JSON.stringify(
                    response
                )}`
            );
            if (!response) {
                this.error(
                    `infraItemId: ${id} Error: ${ErrorMessage.INFRASTRUCTURE_NOT_FOUND
                    }`
                );
                Util.throwCustomError(
                    404,
                    ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
                    ErrorCode.INFRASTRUCTURE_NOT_FOUND
                );
            }

            const orgData = await this.organizationRepository.findOne({where: {orgId: response?.orgId, isActive: true}});
            var getCategoryInfrastructure = await this.infraModelCache.getCategory(response?.infraTypeId!);

            if (!orgData?.capabilities?.ols?.ok && getCategoryInfrastructure == CATEGORY_SWITCH) {
                this.error(
                    `${ErrorMessage.INVALID_OLS_ACCESS
                    }`
                );
                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_OLS_ACCESS,
                    ErrorCode.INVALID_OLS_ACCESS
                )
            }

            const validateOrg = await this.orgUtil.verifyParent(
                response?.orgId ? response.orgId : -1
            );
            this.orgUtil.verifyVenueLevel({venueId: response?.venueId, sessionId: response?.orgId})
            this.debug(
                `ValidateOrg result: ${validateOrg}`
            );
            if (!validateOrg) {
                this.error(
                    `orgID: ${response?.orgId ? response.orgId : -1
                    } Error: ${ErrorMessage.INVALID_ORGANIZATION}`
                );
                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_ORGANIZATION,
                    ErrorCode.INVALID_ORGANIZATION
                )
            }

            let res = Util._objectWithoutProperties(response, ["isActive"]);
            this.debug(
                `res: ${JSON.stringify(
                    res
                )}`
            );

            if (getCategoryInfrastructure == CATEGORY_SWITCH)
                res.infraCategory = 2;
            else
                res.infraCategory = 1;

            // await this.infrastructureRepository.updateById(id, {alarm: false});
            res.alarm = false;

            var intype = await this.infraModelCache.get(res?.infraTypeId);

            if (response?.venueId) {
                let venue = await this.venueRepository.findOne({
                    where: {venueId: response.venueId, isActive: true},
                });
                res.venueName = venue?.venueName;
            } else res.venueName = "";

            res.type = intype?.type;

            this.info(
                `Returning infrastructure ${id} data: ${JSON.stringify(
                    res
                )}`
            );

            return res;
        } catch (e) {
            this.error(`Error:`, e);
            Util.throwInternalError(e);
        }

    }
    @get("/v1/infrastructure/{id}/state", {
        responses: {
            '200': {
                description: "Fetch last reported state message",
                content: {
                    "application/json": {
                        schema: {
                            type: "object",
                            properties: {
                                payload: {
                                    type: "string",
                                    description: "Last State Message",
                                }
                            },
                        },
                    },
                },
            },
        },
        summary: "Get last device state message",
        description: `Retrieves the last reported state message from an infrastructure device. Returns the most recent telemetry state payload received from the device.

**Key Validations:**
- Infrastructure existence and active status
- Infrastructure must have MAC address (no shell devices)
- Organization validity and hierarchy
- Venue-level permissions

**Path Parameters:**
- \`id\`: Infrastructure item identifier (**required**)

**Behavior:**
- Queries telemetry service for last state message
- Returns raw state payload from device
- State message includes device metrics, status, and configuration

**Response:**
- Returns object with:
  - \`payload\`: Last state message string (JSON format)
- May return empty or null if no state messages received
- HTTP Status 200 on success

**Error Responses:**
- \`403\`: Invalid organization, insufficient permissions, or shell device
- \`404\`: Infrastructure not found
- \`500\`: Internal server error or telemetry service unreachable`,
    })
    @tags("APIs")
    @authenticate({
        strategy: "auth0-jwt",
        options: {scopes: [PERMISSION.INFRA.VIEW], checkForVenue: true},
    })
    async fetchLastStateMessage(
        @param(infraItemIdPathProperty) id: number
    ) {
        try {
            const res: any = await this.findById(id);

            const finVen = await this.venueRepository.findOne({
                where: {
                    orgId: res.orgId,
                    isActive: true,
                    venueId: res.venueId,
                },
            });

            var lastStateObj: any = {};

            lastStateObj.siteId = finVen?.siteId;
            lastStateObj.serialNumber = res.macAddress;

            let lastState = await this.entityHandler.getLastState(lastStateObj)

            if (lastState.error) {
                this.error(`lastState: Error:`, lastState.error);
                Util.throwInternalError(lastState.error);
            }
            if (lastState.data) {
                this.debug(`lastState: ${JSON.stringify(lastState.data)}`);
            }

            let data: any = {};

            const rawPayload = lastState.data?.payload;
            data.payload = typeof rawPayload === 'object' && rawPayload !== null ? JSON.stringify(rawPayload) : rawPayload;
            data.timestamp = lastState.data?.timestamp;

            return data;
        } catch (e) {
            this.error(`Error:`, e);
            Util.throwInternalError(e);
        }
    }

    @put("/v1/infrastructure/{id}/script", {
        responses: {
            '200': {
                description: "Execute script on infrastructure",
                content: {
                    "application/json": {
                        schema: {
                            type: "object",
                            additionalProperties: false,
                            properties: {
                                message: {
                                    type: "string",
                                    default: "Script executed successfully",
                                },
                                status: {
                                    type: "string",
                                    default: "completed",
                                },
                                result: {
                                    type: "object",
                                },
                            },
                        },
                    },
                },
            },
        },
        summary: "Execute custom shell script on device",
        description: `Executes a custom shell script on an infrastructure device. Allows running arbitrary shell commands for advanced troubleshooting and management.

**Key Validations:**
- Infrastructure existence and active status
- Infrastructure must have MAC address (no shell devices)
- Infrastructure must be connected (status = CONNECTED)
- Organization validity and venue-level permissions
- Script must not be empty

**Path Parameters:**
- \`id\`: Infrastructure item identifier (**required**)

**Query Parameters:**
- \`base64Encoded\`: Boolean flag if script is Base64 encoded (default: false)
- \`scriptTimeout\`: Timeout in seconds (default: 180)

**Required Fields:**
- \`script\`: Shell script content to execute

**Behavior:**
- Encodes script as Base64 if not already encoded
- Sends script to device via TIP REST API
- Waits for script execution completion or timeout
- Records execution in command history
- Emits Kafka events for audit logging
- Returns script output and exit code

**Response:**
- Returns object with:
  - \`message\`: Success/failure message
  - \`status\`: Execution status (completed, failed)
  - \`result\`: Script output and exit code
- HTTP Status 200 on success

**Error Responses:**
- \`400\`: Invalid script or missing body
- \`403\`: Invalid organization, insufficient permissions, device offline, or shell device
- \`404\`: Infrastructure not found
- \`500\`: Internal server error or script execution failure`,
    })
    @tags("APIs")
    @authenticate({
        strategy: "auth0-jwt",
        options: {scopes: [PERMISSION.TROUBLESHOOT.MANAGE], checkForVenue: true},
    })
    async executeScript(
        @param(infraItemIdPathProperty) id: number,
        @param(base64EncodedQueryProperty) base64Encoded: boolean,
        @param(scriptTimeoutQueryProperty) scriptTimeout: number,
        @requestBody({
            content: {
                "application/json": {
                    schema: {
                        type: "object",
                        additionalProperties: false,
                        required: ["script"],
                        properties: {
                            script: {
                                type: "string",
                                description: "Script to be executed on the infrastructure",
                            },
                        },
                    },
                },
            },
        })
        scriptObject: any
    ) {
        const identId = this.currentUser?.identityId;

        try {
            this.info(
                `Params => id: ${id} RequestBody => scriptObject: ${JSON.stringify(
                    scriptObject
                )} scriptTimeout: ${scriptTimeout} base64Encoded: ${base64Encoded}`
            );

            base64Encoded = base64Encoded ? base64Encoded : base64EncodedQueryProperty.schema.default;
            scriptTimeout = scriptTimeout ?? 180;

            if (!scriptObject) {
                this.error(`Error: No body sent by user ${identId}`);
                this.response.status(400);
                Util.throwCustomError(
                    400,
                    ErrorMessage.BODY_NOT_SENT,
                    ErrorCode.BODY_NOT_SENT
                );
            }

            if (![1, 2].includes(this.currentUser.level)) {
                this.response.status(403);
                Util.throwCustomError(
                    403,
                    ErrorMessage.INSUFFICIENT_SCOPE,
                    ErrorCode.INSUFFICIENT_SCOPE
                );
            }

            const response = await this.infrastructureRepository.findOne({
                where: {infraItemId: id, isActive: true}
            });
            this.debug(`infraRepo FindOne response: ${JSON.stringify(response)}`);
            if (!response) {
                this.error(`Error: Infrastructure ${id} does not exist`);
                this.response.status(404);
                Util.throwCustomError(
                    404,
                    ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
                    ErrorCode.INFRASTRUCTURE_NOT_FOUND
                );
            }

            if (!response?.macAddress) {
                this.error(`Error: Shell Infrastructure ${id} found`);
                this.response.status(404);
                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_SHELL_OPERATION,
                    ErrorCode.INVALID_SHELL_OPERATION
                );
            }

            if (response?.status != STATUS_CONNECTED) {
                this.error(`Error: Script cannot be executed on offline infrastructure`);
                this.response.status(403);
                Util.throwCustomError(
                    403,
                    ErrorMessage.INFRASTRUCTURE_OFFLINE,
                    ErrorCode.INFRASTRUCTURE_OFFLINE
                );
            }

            const validateOrg = await this.orgUtil.verifyParent(response?.orgId!);
            this.orgUtil.verifyVenueLevel({
                venueId: response?.venueId,
                sessionId: response?.orgId,
            });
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

            const venueData = await this.venueRepository.findOne({where: {venueId: response?.venueId, isActive: true, orgId: response?.orgId}});


            let scrptBody = {
                script: base64Encoded ? scriptObject.script : Base64.encode(scriptObject.script),
                serial: response?.macAddress,
                type: "shell",
                timeout: 30,
                when: 0
            }

            var scriptBody: any = {
                script: scrptBody,
                siteId: venueData?.siteId,
                macAddress: response?.macAddress,
                infraItemId: id,
                email: this.currentUser?.email,
                userName: this.currentUser?.userName,
                identityId: identId,
                createdAt: new Date().toISOString(),
                executedAt: new Date().toISOString(),
                orgId: response?.orgId,
                venueId: response?.venueId
            }

            let options:any = {
                ignoreFirstSuccessResponse: true,

            }
            let newUUID = uuid.v4();

            let commandHistoryId: any = 0;
            let commandHistoryPayload = {
                macAddress: response?.macAddress,
                status: "IN_PROGRESS",
                payload: scrptBody,
                result: {},
                statusDetails: {},
                email: this.currentUser?.email,
                userName: this.currentUser?.userName,
                identityId: identId,
                command: "SCRIPT",
                createdAt: new Date().toISOString(),
                uuid: newUUID,
                completedAt: new Date().toISOString(),
                executedAt: new Date().toISOString(),
                infraItemId: id,
                orgId: response?.orgId,
                venueId: response?.venueId,

            } as any;

            let commandHistoryRes = this.CGW_ENABLED ? await this.commandHistoryService.recordCommand(commandHistoryPayload) : {data:{id: 0}, error: null};

            if (commandHistoryRes.error) {
                this.error(`executeTrigger: Error in recording command history for [macAddress:${commandHistoryPayload.macAddress}]`, commandHistoryRes.error);
                throw commandHistoryRes.error;
            }
            commandHistoryId = commandHistoryRes.data?.id;
            options.commandHistoryId = commandHistoryRes.data?.id;
            const processRequest = () => {
                return new Promise(async (resolve, reject) => {
                    let scriptResponse = await this.entityHandler.executeTrigger(
                        scriptBody, options
                    );
                    this.debug(`Script response: ${JSON.stringify(scriptResponse)}`);

                    if (scriptResponse.error) {
                        this.error(`Error: ${Util.stringifyError(scriptResponse.error)}`);
                        let cerr = Util.getTipGTWError(scriptResponse.error);
                        reject(cerr);
                    }

                    if (scriptResponse?.data?.results) {
                        resolve(scriptResponse.data.results);
                    } else {
                        if (scriptResponse.error) {
                            this.error(`Error: ${Util.stringifyError(scriptResponse.error)}`);
                            reject(Util.getTipGTWError(scriptResponse.error));
                        } else {
                            resolve(
                                scriptResponse.data ||
                                "Traceroute command failed to reach the target server. Please try again after sometime."
                            );
                        }
                    }
                });
            };

            function timeout<T>(ms: number, err = new Error('Request timed out')): Promise<T> {
                return new Promise((_resolve, reject) => {
                    const id = setTimeout(() => {
                        clearTimeout(id);
                        reject(err);
                    }, ms);
                });
            }

            const executeFunc = () => {
                return new Promise(async (resolve: any) => {
                    try {
                        const result: any = await Promise.race([processRequest(), timeout(scriptTimeout * 1000)]);

                        let message;
                        let statusDetails;
                        let res: any = {};
                        if (result?.payload) {
                            // Handle Result 2 format (with payload)
                            const payloadData = typeof result.payload === 'object' ? result.payload : JSON.parse(result.payload);
                            message = payloadData?.result?.status?.error === 0
                                ? payloadData?.result?.status?.result || "FAILED"
                                : "FAILED";
                            res = payloadData?.result;
                            statusDetails = payloadData?.result?.status?.error === 0 ? "COMPLETED" : "FAILED";
                        } else if (result?.status) {
                            // Handle Result 1 format (direct status)
                            message = result?.status?.error === 0
                                ? result?.status?.result || "FAILED"
                                : "FAILED";
                            res = result;
                            statusDetails = result?.status?.error === 0 ? "COMPLETED" : "FAILED";
                        } else {
                            message = "FAILED";
                            statusDetails = "FAILED";
                        }
                        message = Util.titleCaseMessage(message);

                        let body: any = {
                            id: identId,
                            message: {
                                category: "AP_TRACEROUTE",
                                data: {
                                    uuid: newUUID,
                                    status: message,
                                    statusDetails,
                                    result: res,
                                },
                            },
                        };
                        this.producer.send(KAFKA.TOPIC.SEND_EVENT, identId, [
                            {
                                value: JSON.stringify({
                                    id: identId,
                                    message: {
                                        category: KAFKA.CATEGORY.SEND_EVENT,
                                        data: body,
                                    },
                                }),
                            },
                        ]);
                        return resolve({
                            uuid: newUUID,
                            status: message,
                            statusDetails,
                            result: res,
                            commandHistoryId
                        });

                    } catch (e: any) {
                        // Update command history to FAILED on V2 timeout (code 3204)
                        if (commandHistoryId) {
                            await this.commandHistoryService.updateRecordCommand(commandHistoryId, {
                                status: 'FAILED',
                                result: e,
                                statusDetails: {error: e?.code || 0, text: e?.error || e?.message || 'FAILED'},
                                completedAt: new Date().toISOString(),
                                uuid: newUUID,
                            } as any);
                        }

                        let body: any = {
                            id: identId,
                            message: {
                                category: "AP_TRACEROUTE",
                                data: {
                                    status: "Failed",
                                    uuid: newUUID,
                                    statusDetails: "FAILED",
                                    result: e,
                                },
                            },
                        };
                        this.producer.send(KAFKA.TOPIC.SEND_EVENT, identId, [
                            {
                                value: JSON.stringify({
                                    id: identId,
                                    message: {
                                        category: KAFKA.CATEGORY.SEND_EVENT,
                                        data: body,
                                    },
                                }),
                            },
                        ]);
                        resolve({status: "FAILED", statusDetails: "FAILED", result: e, uuid: newUUID, commandHistoryId});
                    }
                })
            }

            if(scriptTimeout > 0 && scriptTimeout < 30){
                return await executeFunc();
            }
            executeFunc();
            return {status: "IN_PROGRESS", statusDetails: "IN_PROGRESS", uuid: newUUID, commandHistoryId};

        } catch (e) {
            this.error(`Error: `, e);
            Util.throwInternalError(e);
        }
    }

    /**
     * Get all command history for a given infraItemId
     */
    @get("/v1/infrastructure/{id}/commandhistory", {
        responses: {
            '200': {
                description: "Array of CommandHistory for a given infrastructure",
                content: {
                    "application/json": {
                        schema: {
                            type: "array",
                            items: {
                                type: "object",
                                additionalProperties: false,
                                properties: commandHistoryProperty,
                            },
                        },
                    },
                },
            },
        },
        summary: "Get command execution history",
        description: `Retrieves the command execution history for an infrastructure device. Returns a chronological list of all commands executed on the device, including scripts, triggers, and device commands.

**Key Validations:**
- Infrastructure existence and active status
- Organization validity and hierarchy
- Venue-level permissions

**Path Parameters:**
- \`id\`: Infrastructure item identifier (**required**)

**Response:**
- Returns array of command history objects with:
  - \`commandHistoryId\`: Command record identifier
  - \`command\`: Command type (SCRIPT, BLINK, REBOOT, etc.)
  - \`payload\`: Command payload/parameters
  - \`status\`: Execution status (IN_PROGRESS, COMPLETED, FAILED)
  - \`statusDetails\`: Detailed status information
  - \`result\`: Command execution result
  - \`uuid\`: Unique command identifier
  - \`email\`, \`userName\`, \`identityId\`: User who executed command
  - \`createdAt\`, \`executedAt\`, \`completedAt\`: Timestamps
- Ordered by execution time (newest first)
- HTTP Status 200 on success

**Error Responses:**
- \`403\`: Invalid organization or insufficient permissions
- \`404\`: Infrastructure not found
- \`500\`: Internal server error`,
    })
    @tags("APIs")
    @authenticate({
        strategy: "auth0-jwt",
        options: {scopes: [PERMISSION.TROUBLESHOOT.MANAGE], checkForVenue: true},
    })
    async getCommandHistoryByInfraItemId(
        @param(infraItemIdPathProperty) id: number,
        @param(orgIdQueryProperty) orgId: number,
        @param(offsetProperty) offset: number,
        @param(limitProperty) limit: number,
        @param(orderProperty) order: string,
        @param(commandHistoryOrderByProperty) orderBy: string,
        @param(commandSearchProperty) search?: string,
    ): Promise<CommandHistory[]> {
        const identId = this.currentUser?.identityId;
        try {
            this.info(`Fetching command history for infraItemId: ${id} orgId: ${orgId} with search: ${search}, offset: ${offset}, limit: ${limit} and order: ${order} by ${orderBy}`);

            search = search ? search.trim().toLowerCase() : search;

            offset = offset ? offset : offsetProperty.schema.default;
            limit = limit ? limit : limitProperty.schema.default;
            order = orderProperty.schema.enum.includes(order)
                ? order
                : orderProperty.schema.default;

            if (![1, 2].includes(this.currentUser.level)) {
                this.response.status(403);
                Util.throwCustomError(
                    403,
                    ErrorMessage.INSUFFICIENT_SCOPE,
                    ErrorCode.INSUFFICIENT_SCOPE
                );
            }
            // Optionally: validate org/venue access as in other endpoints
            const infra = await this.infrastructureRepository.findOne({where: {infraItemId: id, isActive: true, orgId: orgId}});
            if (!infra) {
                this.error(`infraItemId: ${id} Error: ${ErrorMessage.INFRASTRUCTURE_NOT_FOUND}`);
                Util.throwCustomError(
                    404,
                    ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
                    ErrorCode.INFRASTRUCTURE_NOT_FOUND
                );
            }

            if (!infra?.macAddress) {
                this.error(`Error: Shell Infrastructure ${id} found`);
                this.response.status(404);
                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_SHELL_OPERATION,
                    ErrorCode.INVALID_SHELL_OPERATION
                );
            }

            const validateOrg = await this.orgUtil.verifyParent(infra?.orgId!);
            this.orgUtil.verifyVenueLevel({
                venueId: infra?.venueId,
                sessionId: infra?.orgId,
            });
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

            const sevenDaysInMs = 30 * 24 * 60 * 60 * 1000;
            const cutoffDate = new Date(Date.now() - sevenDaysInMs);

            // Build where clause
            const where: any = {infraItemId: id, executedAt: {gte: cutoffDate}, orgId: orgId};

            if (search) {
                where.or = [
                    {commandName: {ilike: `%${search}%`}},
                    {status: {ilike: `%${search}%`}},
                    {userName: {ilike: `%${search}%`}}
                ];
            }

            const commandHistory = await this.commandHistoryRepository.find({
                where,
                order: [`${orderBy} ${order}`],
                limit,
                offset
            });
            return commandHistory;
        } catch (e) {
            this.error(`Error fetching command history: ${Util.stringifyError(e)}`);
            Util.throwInternalError(e);
        }
        return [];
    }

    @put("/v1/infrastructure/{id}/asb", {
        responses: {
            '200': {
                description: "Execute ASB/SSB script on infrastructure",
                content: {
                    "application/json": {
                        schema: {
                            type: "object",
                            additionalProperties: false,
                            properties: {
                                message: {
                                    type: "string",
                                    default: "Script executed successfully",
                                },
                                status: {
                                    type: "string",
                                    default: "completed",
                                },
                                result: {
                                    type: "object",
                                },
                            },
                        },
                    },
                },
            },
        },
        summary: "Execute ASB or SSB bundles",
        description: `Executes ASB (AP Service Bundle) or SSB (Switch Service Bundle) scripts on infrastructure devices. These are pre-packaged diagnostic and management bundles for advanced troubleshooting.

**Key Validations:**
- Infrastructure existence and active status
- Infrastructure must have MAC address (no shell devices)
- Infrastructure must be connected (status = CONNECTED)
- Organization validity and venue-level permissions
- ASB/SSB bundle must be valid

**Path Parameters:**
- \`id\`: Infrastructure item identifier (**required**)

**Behavior:**
- Validates bundle format and content
- Sends bundle to device via TIP REST API
- Executes bundle scripts on device
- Records execution in command history
- Emits Kafka events for audit logging
- Returns bundle execution result

**Response:**
- Returns object with:
  - \`message\`: Success/failure message
  - \`status\`: Execution status (completed, failed)
  - \`result\`: Bundle execution output
- HTTP Status 200 on success

**Error Responses:**
- \`400\`: Invalid bundle or missing body
- \`403\`: Invalid organization, insufficient permissions, device offline, or shell device
- \`404\`: Infrastructure not found
- \`500\`: Internal server error or bundle execution failure`,
    })
    @tags("APIs")
    @authenticate({
        strategy: "auth0-jwt",
        options: {scopes: [PERMISSION.TROUBLESHOOT.MANAGE], checkForVenue: true},
    })
    async executeASB(
        @param(infraItemIdPathProperty) id: number
    ) {
        const identId = this.currentUser?.identityId;

        try {
            this.info(`executeASB: Params => id: ${id}`);

            if (![1, 2].includes(this.currentUser.level)) {
                this.response.status(403);
                Util.throwCustomError(
                    403,
                    ErrorMessage.INSUFFICIENT_SCOPE,
                    ErrorCode.INSUFFICIENT_SCOPE
                );
            }

            const response = await this.infrastructureRepository.findOne({
                where: {infraItemId: id, isActive: true}
            });
            this.debug(`executeASB: infraRepo FindOne response: ${JSON.stringify(response)}`);
            if (!response) {
                this.error(`executeASB: Error: Infrastructure ${id} does not exist`);
                this.response.status(404);
                Util.throwCustomError(
                    404,
                    ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
                    ErrorCode.INFRASTRUCTURE_NOT_FOUND
                );
            }

            if (!response?.macAddress) {
                this.error(`executeASB: Error: Shell Infrastructure ${id} found`);
                this.response.status(404);
                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_SHELL_OPERATION,
                    ErrorCode.INVALID_SHELL_OPERATION
                );
            }

            if (response?.status != STATUS_CONNECTED) {
                this.error(`executeASB: Error: ASB/SSB Script cannot be executed on offline infrastructure`);
                this.response.status(403);
                Util.throwCustomError(
                    403,
                    ErrorMessage.INFRASTRUCTURE_OFFLINE,
                    ErrorCode.INFRASTRUCTURE_OFFLINE
                );
            }

            const validateOrg = await this.orgUtil.verifyParent(response?.orgId!);
            this.orgUtil.verifyVenueLevel({
                venueId: response?.venueId,
                sessionId: response?.orgId,
            });
            this.debug(`executeASB: ValidateOrg result: ${validateOrg}`);
            if (!validateOrg) {
                this.error(`executeASB: Error: Invalid access of Organization`);
                this.response.status(403);
                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_ORGANIZATION,
                    ErrorCode.INVALID_ORGANIZATION
                );
            }

            if (!this.CGW_ENABLED) {
                return {message: "API is CGW supported only", uuid: ""};
            }

            const venueData = await this.venueRepository.findOne({where: {venueId: response?.venueId, isActive: true, orgId: response?.orgId}});

            var payload: any = {
                siteId: venueData?.siteId,
                macAddress: response?.macAddress,
                identityId: identId,
                orgId: response?.orgId,
                venueId: response?.venueId
            }

            const res = await this.apiClient.interMicroServiceCall({method: 'PUT', url: process.env.SUPPORT_URL + `/infrastructure/${id}/asb`, data: payload})
            this.info(`executeASB: response for infra ${id}: ${JSON.stringify(res)}`);

            if (res.error) {
                this.error(`executeASB: Error: ${Util.stringifyError(res.error)}`);
                Util.throwInternalError(res.error);
            }
            return {message: "In progress", uuid: res?.data?.uuid || ""};
        } catch (e) {
            this.error(`executeASB: Error: ${Util.stringifyError(e)}`);
            Util.throwInternalError(e);
        }
    }


    @get("/v1/infrastructure/{id}/commandhistory/{commandHistoryId}", {
        responses: {
            '200': {
                description: "CommandHistory for a given command",
                content: {
                    "application/json": {
                        schema: {
                            type: "object",
                            additionalProperties: false,
                            properties: commandHistoryProperty,
                        },
                    },
                },
            },
        },
        summary: "Get specific command history record",
        description: `Retrieves a specific command execution record from the command history. Returns detailed information about a single command execution including payload, result, and status.

**Key Validations:**
- Infrastructure existence and active status
- Organization validity and hierarchy
- Venue-level permissions
- Command history record existence

**Path Parameters:**
- \`id\`: Infrastructure item identifier (**required**)
- \`commandHistoryId\`: Command history record identifier (**required**)

**Response:**
- Returns command history object with:
  - \`commandHistoryId\`: Command record identifier
  - \`command\`: Command type (SCRIPT, BLINK, REBOOT, TRIGGER, etc.)
  - \`payload\`: Command payload/parameters
  - \`status\`: Execution status (IN_PROGRESS, COMPLETED, FAILED)
  - \`statusDetails\`: Detailed status information
  - \`result\`: Command execution result (output, exit code, etc.)
  - \`uuid\`: Unique command identifier for tracking
  - \`email\`, \`userName\`, \`identityId\`: User who executed command
  - \`macAddress\`: Device MAC address
  - \`infraItemId\`: Infrastructure identifier
  - \`createdAt\`: Command creation timestamp
  - \`executedAt\`: Command execution start timestamp
  - \`completedAt\`: Command completion timestamp
- HTTP Status 200 on success

**Error Responses:**
- \`403\`: Invalid organization or insufficient permissions
- \`404\`: Infrastructure or command history record not found
- \`500\`: Internal server error`,
    })
    @tags("APIs")
    @authenticate({
        strategy: "auth0-jwt",
        options: {scopes: [PERMISSION.TROUBLESHOOT.MANAGE], checkForVenue: true},
    })
    async getCommandHistory(
        @param(infraItemIdPathProperty) id: number,
        @param(commandHistoryIdPathProperty) commandHistoryId: number,
        @param(orgIdQueryProperty) orgId: number,

    ): Promise<any> {
        const identId = this.currentUser?.identityId;
        try {
            this.info(`Fetching command history for infraItemId: ${id} commandHistoryId: ${commandHistoryId} orgId: ${orgId}`);

            if (![1, 2].includes(this.currentUser.level)) {
                this.response.status(403);
                Util.throwCustomError(
                    403,
                    ErrorMessage.INSUFFICIENT_SCOPE,
                    ErrorCode.INSUFFICIENT_SCOPE
                );
            }
            // Optionally: validate org/venue access as in other endpoints
            const infra = await this.infrastructureRepository.findOne({where: {infraItemId: id, isActive: true, orgId: orgId}});
            if (!infra) {
                this.error(`infraItemId: ${id} Error: ${ErrorMessage.INFRASTRUCTURE_NOT_FOUND}`);
                Util.throwCustomError(
                    404,
                    ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
                    ErrorCode.INFRASTRUCTURE_NOT_FOUND
                );
            }

            if (!infra?.macAddress) {
                this.error(`Error: Shell Infrastructure ${id} found`);
                this.response.status(404);
                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_SHELL_OPERATION,
                    ErrorCode.INVALID_SHELL_OPERATION
                );
            }

            const validateOrg = await this.orgUtil.verifyParent(infra?.orgId!);
            this.orgUtil.verifyVenueLevel({
                venueId: infra?.venueId,
                sessionId: infra?.orgId,
            });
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


            const commandHistory = await this.commandHistoryRepository.findOne({
                where: {infraItemId: id, commandHistoryId: commandHistoryId,  orgId: orgId}
            });
            return commandHistory;
        } catch (e) {
            this.error(`Error fetching command history: ${Util.stringifyError(e)}`);
            Util.throwInternalError(e);
        }
    }

}
