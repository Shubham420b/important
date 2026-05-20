import {
    inject
} from "@loopback/core";

import {
    repository
} from "@loopback/repository";

import {
    get,
    param,
    post,
    Request,
    requestBody,
    response,
    RestBindings,
    SchemaObject
} from "@loopback/rest";


import {
    OrganizationMasterDBRepository, OrganizationRepository,
} from "../../repositories";

import {
    BaseLogger
} from '../../logging';
import { authenticate, AuthenticationBindings } from "@loopback/authentication";


export class InternalClientsController extends BaseLogger {
    constructor(
        @repository(OrganizationRepository) private organizationRepository: OrganizationRepository,
        @inject(RestBindings.Http.REQUEST) private req: Request,
        @inject(AuthenticationBindings.CURRENT_USER, { optional: true }) private currentUser: IdentityContext,
    ) {
        currentUser = currentUser || {}
        super({ method: currentUser.method, identifier: `${currentUser.tokenType} user:${currentUser?.identityId || 'system'}`, url: currentUser.url, os: currentUser.os, browser: currentUser.browser })
    }

    @authenticate({
        strategy: "custom-auth",
        options: { scopes: ["discrepancies"] },
    })
    @get("/client/{mac}", {
        responses: {
            '200': {
                description: "Client details retrieved successfully",
                content: {
                    "application/json": {
                        schema: {
                            title: "ClientResponse",
                            description: "Client Response",
                            type: "object",
                            additionalProperties: false,
                            properties: {
                                clientName: {
                                    type: "string",
                                    description: "Display name of the client device"
                                }
                            }
                        },
                    },
                },
            },
            '400': {
                description: "Bad request - invalid parameters",
                content: {
                    "application/json": {
                        schema: {
                            type: "object",
                            properties: {
                                error: {
                                    type: "object",
                                    properties: {
                                        statusCode: { type: "number" },
                                        message: { type: "string" }
                                    }
                                }
                            }
                        }
                    }
                }
            },
            '500': {
                description: "Internal server error",
                content: {
                    "application/json": {
                        schema: {
                            type: "object",
                            properties: {
                                error: {
                                    type: "object",
                                    properties: {
                                        statusCode: { type: "number" },
                                        message: { type: "string" }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        },
        summary: "Retrieve client device name by MAC address",
        description: `Fetches the display name of a client device from the telemetry database using its MAC address and organization ID. Returns an empty object if the client is not found.

**Purpose:**
Provides a lookup mechanism for retrieving client device names from the \`userdevice_lookup\` table, primarily used for internal service-to-service communication and client identification.

**Key Validations:**
- \`mac\` parameter is automatically trimmed and converted to lowercase
- Empty or null \`mac\` values return an empty object without querying the database
- \`orgId\` must be a positive integer (minimum value: 1)

**Path Parameters:**
- \`mac\` (string, required): MAC address of the client device in any case format (will be normalized to lowercase)

**Query Parameters:**
- \`orgId\` (integer, required): Organization ID to scope the client lookup (must be >= 1)

**Response:**
Returns a JSON object with the following structure:
- Success with client found: \`{ "clientName": "Device Name" }\`
- Success with no client found: \`{}\` (empty object)
- The \`clientName\` field contains the human-readable name assigned to the client device

**Behavior:**
- MAC address normalization: Automatically trims whitespace and converts to lowercase before database query
- Empty MAC handling: Returns \`{}\` immediately without database query if MAC is empty/null
- Single record return: Returns the first matching record if multiple exist
- Organization scoping: Query is restricted to devices within the specified \`orgId\`

**Error Responses:**
- **400**: Invalid \`orgId\` format or value (not a positive integer)
- **500**: Database query errors or internal processing failures`,
    })
    async create(
        @param({
            name: 'mac',
            in: 'path',
            description: 'Client mac address',
            required: true,
            schema: { type: 'string' },
        })
        mac: string,
        @param({
            name: 'orgId',
            in: 'query',
            description: 'orgId',
            required: true,
            schema: { type: 'integer', minimum: 1 },
        })
        orgId: number,
    ): Promise<any | undefined> {
        try {
            mac = mac ? mac.trim().toLowerCase() : '';
            if (!mac) {
                return {};
            }
            const res = await this.organizationRepository.execute(`select client_name as "clientName" from userdevice_lookup where mac = $1 and org_id = $2`, [mac, orgId])
            return res.length ? res[0] : {};
        } catch (e) {
            this.error(`Error: `, e)
            Util.throwInternalError(e)
        }
    }
    @authenticate({
        strategy: "custom-auth",
        options: { scopes: ["discrepancies"] },
    })
    @get("/venues/{venueId}/ids", {
        responses: {
            '200': {
                description: "Venue IDs retrieved successfully",
                content: {
                    "application/json": {
                        schema: {
                            title: "VenueIdsResponse",
                            description: "VenueIds Response - Array of venue IDs including the queried venue and all its children",
                            type: 'array',
                            items: {
                                type: 'number',
                                description: "Venue ID"
                            }
                        },
                    },
                },
            },
            '400': {
                description: "Bad request - invalid venue ID",
                content: {
                    "application/json": {
                        schema: {
                            type: "object",
                            properties: {
                                error: {
                                    type: "object",
                                    properties: {
                                        statusCode: { type: "number" },
                                        message: { type: "string" }
                                    }
                                }
                            }
                        }
                    }
                }
            },
            '500': {
                description: "Internal server error",
                content: {
                    "application/json": {
                        schema: {
                            type: "object",
                            properties: {
                                error: {
                                    type: "object",
                                    properties: {
                                        statusCode: { type: "number" },
                                        message: { type: "string" }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        },
        summary: "Retrieve venue and all descendant venue IDs",
        description: `Fetches a complete list of venue IDs including the specified venue and all its child venues from the organizational hierarchy. Returns an empty array if the venue is not found or inactive.

**Purpose:**
Provides hierarchical venue expansion for operations that need to include a venue and all its descendants. Used internally for bulk operations, reporting, and cascading updates across venue hierarchies.

**Key Validations:**
- \`venueId\` must be a valid number
- Empty or null \`venueId\` values return an empty array
- Only active venues (\`is_active = true\`) are included in results

**Path Parameters:**
- \`venueId\` (number, required): The parent venue ID to retrieve the hierarchy for

**Response:**
Returns a JSON array of venue IDs with the following structure:
- Success with venue found: \`[venueId, childId1, childId2, ...]\`
- Success with no venue found: \`[]\` (empty array)
- The first element is always the queried \`venueId\` (if found)
- Subsequent elements are all child venue IDs from the \`children\` array

**Behavior:**
- **Hierarchical inclusion**: Returns the specified venue ID plus all direct children stored in the \`children\` column
- **Active venues only**: Filters results to include only venues where \`is_active = true\`
- **Empty handling**: Returns \`[]\` immediately without database query if \`venueId\` is falsy
- **Not found handling**: Returns \`[]\` if the venue doesn't exist or is inactive
- **Array structure**: The response always includes the queried \`venueId\` as the first element, followed by children

**Use Cases:**
- Bulk data retrieval across a venue hierarchy
- Permission checks requiring descendant venue access
- Reporting operations that aggregate data from parent and child venues
- Cascading updates or deletions across venue hierarchies

**Error Responses:**
- **400**: Invalid \`venueId\` format (not a valid number)
- **500**: Database query errors or internal processing failures`,
    })
    async getVenueIds(
        @param({
            name: 'venueId',
            in: 'path',
            description: 'venueId',
            required: true,
            schema: { type: 'number' },
        })
        venueId: number,
    ): Promise<any | undefined> {
        try {
            if (!venueId) {
                return [];
            }
            const res = await this.organizationRepository.execute(`select children from "Venue" where venue_id = $1 and is_active = true`, [venueId])
            return res.length ? [venueId, ...res[0].children] : [];
        } catch (e) {
            this.error(`Error: `, e)
            Util.throwInternalError(e)
        }
    }

}
