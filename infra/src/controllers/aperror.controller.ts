import {authenticate, AuthenticationBindings} from "@loopback/authentication";
import {inject} from "@loopback/core";
import {repository} from "@loopback/repository";
import {
    get,
    param,
    post,
    requestBody,
    Response,
    response,
    RestBindings,
    SchemaObject,
    tags
} from "@loopback/rest";
import {BaseLogger} from '../logging';
import {
    venueIdRQueryProperty
} from "../models";
import {APError, aperror} from '../models/aperror';
import {
    InfrastructureRepository,
    VenueRepository
} from "../repositories";
import {APErrorRepository} from '../repositories/aperror.repository';
import {
    OrgUtility
} from "../services";





export class APErrorController extends BaseLogger {
    constructor(
        @repository(VenueRepository)
        public venueRepository: VenueRepository,
        @repository(InfrastructureRepository)
        public infrastructureRepository: InfrastructureRepository,

        @repository(APErrorRepository)
        public apErrorRepository: APErrorRepository,
        @inject("services.org-service") private orgUtil: OrgUtility,
        @inject(RestBindings.Http.RESPONSE) protected response: Response,
        @inject(AuthenticationBindings.CURRENT_USER, {optional: true}) private currentUser: IdentityContext = {} as IdentityContext,
    ) {
        super({
            method: currentUser.method,
            identifier: `${currentUser?.tokenType} user:${currentUser?.identityId || 'unknown'}`,
            url:currentUser.url,
            os: currentUser.os,
            browser: currentUser.browser
        })

    }

    @authenticate({strategy: "auth0-jwt", options: {scopes: [PERMISSION.INFRA.MANAGE]}})
    @tags("APIs")
    @post("/v1/infrastructure/aperror", {
        responses: {
            '201': {
                content: {
                    "application/json": {
                        schema: {
                            title: "APErrorResponse",
                            description: "AP Error Response",
                            type: "object",
                            additionalProperties: false,
                            properties: aperror,
                        },
                    },
                },
            },
        },
        summary: "Record an access point error event",
        description: `Records error events occurring on access point infrastructure devices for troubleshooting and analysis.

**Key Validations:**
- Infrastructure item must exist at the specified venue and be active
- User must have organizational access to the infrastructure's parent organization

**Auto-populated Fields:**
- \`macAddress\` and \`infraName\` are retrieved from the infrastructure record and should not be provided in the request

**Required Fields:** \`infraItemId\`, \`venueId\`, \`errorCode\`, \`date\`


**Error Responses:**
- 404: Infrastructure not found
- 403: Invalid organization access`,
    })
    async create(
        @requestBody({
            content: {
                "application/json": {
                    schema: {
                        type: "object",
                        additionalProperties: false,
                        required: ['infraItemId', 'venueId', 'errorCode', 'date'],
                        properties: Util._objectWithoutProperties(aperror, [
                            "macAddress",
                            "infraName",
                            "errorId",
                        ]) as SchemaObject,
                    },
                },
            },
        })
        apdata: APError
    ): Promise<any | undefined> {
        try {
            this.info(
                `Request Body Infrastructure: ${JSON.stringify(
                    apdata
                )}`
            );
            if (!apdata) {
                this.error(
                    `Error: No body sent`
                );
                Util.throwCustomError(
                    400,
                    ErrorMessage.BODY_NOT_SENT,
                    ErrorCode.BODY_NOT_SENT
                );
            }




            // infrastructure.macAddress = infrastructure.macAddress.toLowerCase();

            const infraItem: any = await this.infrastructureRepository.findOne({
                where: {infraItemId: apdata.infraItemId, venueId: apdata.venueId, isActive: true},
            });

            if (!infraItem) {

                Util.throwCustomError(
                    404,
                    ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
                    ErrorCode.INFRASTRUCTURE_NOT_FOUND
                )
            }

            const validateOrg = await this.orgUtil.verifyParent(infraItem.orgId);
            this.debug(
                `ValidateOrg result: ${validateOrg}`
            );

            if (!validateOrg) {
                this.error(
                    `Error: ${ErrorMessage.INVALID_ORGANIZATION
                    }`
                );
                this.response.status(403);
                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_ORGANIZATION,
                    ErrorCode.INVALID_ORGANIZATION
                )
            }
            apdata.macAddress = infraItem.macAddress
            apdata.infraName = infraItem.infraDisplayName
            return await this.apErrorRepository.create(apdata)
        } catch (e) {
            this.error(
                `Error: ${Util.stringifyError(
                    e
                )}`
            );
            Util.throwInternalError(e);
        }
    }

    @authenticate({strategy: "auth0-jwt", options: {scopes: [PERMISSION.INFRA.VIEW]}})
    @tags("APIs")
    @get("/v1/infrastructure/aperror", {
        responses: {
            '200': {
                content: {
                    "application/json": {
                        schema: {
                            title: "InfrastructureResponse",
                            description: "Infrastructure response",
                            type: "object",
                            properties: aperror,
                        },
                    },
                },
            },
        },
        summary: "Retrieve error statistics for a venue",
        description: `Returns aggregated error counts grouped by error code for all access points within a specified venue.

**Query Parameter:**
- \`venueId\` (required): The venue identifier to retrieve error statistics for

**Response:**
- Array of objects containing \`errorCode\` and count of occurrences

**Key Validations:**
- Venue must exist and be active
- User must have organizational access to the venue's parent organization


**Error Responses:**
- 404: Venue not found
- 403: Invalid organization access`,
    })
    async findById(
        @param(venueIdRQueryProperty) id: number
    ): Promise<any | undefined> {

        try {

            const response = await this.venueRepository.findOne({
                where: {venueId: id, isActive: true},
            });

            if (!response) {
                this.error(
                    `venueId: ${id} Error: ${ErrorMessage.VENUE_NOT_FOUND
                    }`
                );
                this.response.status(404);
                Util.throwCustomError(
                    404,
                    ErrorMessage.VENUE_NOT_FOUND,
                    ErrorCode.VENUE_NOT_FOUND
                );
            }


            const validateOrg = await this.orgUtil.verifyParent(
                response?.orgId ? response.orgId : -1
            );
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
            return await this.apErrorRepository.execute(`
            select error_code as "errorCode", count(*)::integer
                from "APError" where venue_id = $1
            group by error_code`, [id])
        } catch (e) {
            this.error(
                `Error: ${Util.stringifyError(
                    e
                )}`
            );
            Util.throwInternalError(e);
        }
    }
}
