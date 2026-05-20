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
    @get("/client/{mac}")
    @response(201, {
        description: "successful operation",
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

                        }
                    }
                },
            },
        },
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
            const res = await this.organizationRepository.execute(`select client_name as "clientName" from userdevice_lookup where mac = '${mac}' and org_id = ${orgId}`)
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
    @get("/venues/{venueId}/ids")
    @response(201, {
        description: "successful operation",
        content: {
            "application/json": {
                schema: {
                    title: "VenueIdsResponse",
                    description: "VenueIds Response",
                    additionalProperties: false,
                    type: 'array',
                    items: {
                        type: 'number',
                    }
                },
            },
        },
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
            const res = await this.organizationRepository.execute(`select children from "Venue" where venue_id = ${venueId} and is_active = true`)
            return res.length ? [venueId, ...res[0].children] : [];
        } catch (e) {
            this.error(`Error: `, e)
            Util.throwInternalError(e)
        }
    }

}
