/***
 * 
 * Export controllers
 * @file discrepancies.controller.ts
 * @description To access discrepancies api.
 * @author Ajay Kumawat
 * @since 02 Feb 2023
 */

import { authenticate, AuthenticationBindings } from "@loopback/authentication";
import { inject } from "@loopback/core";
import { repository } from "@loopback/repository";
import { get, param, post, Request, requestBody, response, RestBindings, SchemaObject } from "@loopback/rest";
import PromisePool from "@supercharge/promise-pool/dist";
import { organizationResponseProperty, orgIdProperty, userIdProperty, venueIdProperty } from "../../models";
import { OrganizationRepository, VenueRepository } from "../../repositories";
import { BaseLogger } from "../../logging";
import { getShortCode } from "../../util/country-info";
import { KafkaBindings, KafkaProducerHandler } from "../../components";

export class DiscrepanciesController extends BaseLogger {
    constructor(
        @repository(OrganizationRepository)
        private organizationRepository: OrganizationRepository,
        @repository(VenueRepository)
        public venueRepository: VenueRepository,
        @inject(KafkaBindings.PRODUCER_HANDLER) private producer: KafkaProducerHandler,
        @inject(AuthenticationBindings.CURRENT_USER, { optional: true })
        private currentUser: IdentityContext = {} as IdentityContext,

    ) {
        super({method: currentUser.method, identifier: `${currentUser?.tokenType} user:${currentUser?.identityId}`, url: currentUser.url, os: currentUser.os, browser: currentUser.browser})    
    }
    toArray(data: string, isNumber: boolean = true) {
        if (!data || typeof data != 'string') {
            return []
        }
        const format = /[!@#$ %^&*()_+\-=\[\]{};':"\\/.<>\/?]/;
        if (isNumber && format.test(data)) {
            this.error(`Invalid data: ${data}. Data should be comma seperated`)
            return []
        }
        var data_org: any = data.split(',');
        if (!data_org || !Array.isArray(data_org) || (Array.isArray(data_org) && !data_org.length)) {
            this.error(`Error: No data for add operation`);
            return [];
        } else {
            if (isNumber) {
                data_org = data_org.filter((item: any) => Util.isNumeric(item)).map((item: any) => Number(item))
            } else {
                data_org = data_org.filter((item: any) => item)
            }
            return Array.from(new Set(data_org))
        }
    }
    @authenticate({
        strategy: "custom-auth",
        options: { scopes: ["discrepancies"] },
    })
    @get("/orgDiscrepancies")
    @response(201, {
        description: "Org Discrepancies Response",
        content: {
            "application/json": {
                schema: {
                    title: "OrgDiscrepanciesResponse",
                    description: "Org Discrepancies Response",
                    type: "object",
                    additionalProperties: false,
                    properties: {
                        add: {
                            type: "array",
                            items: orgIdProperty as SchemaObject
                        },
                        remove: {
                            type: "array",
                            items: orgIdProperty as SchemaObject
                        }
                    }
                },
            },
        },
    })
    async find(
        @param.query.string('add') add: string,
        @param.query.string('remove') remove: string,

    ): Promise<any | undefined> {
        try {
            this.info(`recevied data: add: ${JSON.stringify(add)}`)
            this.info(`recevied data: remove: ${JSON.stringify(remove)}`)

            var add_org: any = this.toArray(add);
            if (!add_org || !Array.isArray(add_org) || (Array.isArray(add_org) && !add_org.length)) {
                this.error(`Error: No data for add operation`);
            } else {
                const cnt = await this.organizationRepository.execute(`select array_agg(org_id) from Public."Organization" where org_id = any($1) and is_active = true`, [add_org]);
                add_org = cnt[0]?.array_agg || []
            }
            var remove_org: any = this.toArray(remove);
            if (!remove_org || !Array.isArray(remove_org) || (Array.isArray(remove_org) && !remove_org.length)) {
                this.error(`Error: No data for remove operation`);
            } else {
                const cnt = await this.organizationRepository.execute(`select array_agg(org_id) from Public."Organization" where org_id = any($1) and is_active = false`,[remove_org]);
                const cnt1 = await this.organizationRepository.execute(`select array_agg(org_id) from Public."Organization" where org_id = any($1)`,[remove_org]);
                const temp1 = Array.from(remove_org)
                remove_org = cnt[0]?.array_agg || []
                const temp = cnt1[0]?.array_agg || []
                let s = new Set(temp)
                temp1.map((item: any) => {
                    if (!s.has(item)) {
                        remove_org.push(item)
                    }
                })
                remove_org = Array.from(new Set(remove_org))

            }
            return { add: add_org, remove: remove_org }
        } catch (e) {
            this.error(`Error: ${Util.stringifyError(e)}`)
            Util.throwInternalError(e)
        }
    }
    @authenticate({
        strategy: "custom-auth",
        options: { scopes: ["discrepancies"] },
    })
    @get("/identityDiscrepancies")
    @response(201, {
        description: "Identity Discrepancies Response",
        content: {
            "application/json": {
                schema: {
                    title: "IdentityDiscrepanciesResponse",
                    description: "Identity Discrepancies Response",
                    type: "object",
                    additionalProperties: false,
                    properties: {
                        add: {
                            type: "array",
                            items: userIdProperty as SchemaObject
                        },
                        remove: {
                            type: "array",
                            items: userIdProperty as SchemaObject
                        }
                    }
                },
            },
        },
    })
    async findIdentity(
        @param.query.string('add') add: string,
        @param.query.string('remove') remove: string,

    ): Promise<any | undefined> {
        try {
            this.info(`recevied data: add: ${JSON.stringify(add)}`)
            this.info(`recevied data: remove: ${JSON.stringify(remove)}`)

            var add_identity: any = this.toArray(add, false);
            if (!add_identity || !Array.isArray(add_identity) || (Array.isArray(add_identity) && !add_identity.length)) {
                this.error(`Error: No data for add operation`);
            } else {
                const cnt = await this.organizationRepository.execute(`select array_agg(identity_id) from Public."Identity" where identity_id IN(${add_identity.map((item: any) => `'${item}'`).join()}) and is_active = true`);
                add_identity = cnt[0]?.array_agg || []
            }
            var remove_identity: any = this.toArray(remove, false);
            if (!remove_identity || !Array.isArray(remove_identity) || (Array.isArray(remove_identity) && !remove_identity.length)) {
                this.error(`Error: No data for remove operation`);
            } else {
                const cnt = await this.organizationRepository.execute(`select array_agg(identity_id) from Public."Identity" where identity_id IN(${remove_identity.map((item: any) => `'${item}'`).join()}) and is_active = false`);
                const cnt1 = await this.organizationRepository.execute(`select array_agg(identity_id) from Public."Identity" where identity_id IN(${remove_identity.map((item: any) => `'${item}'`).join()})`);
                const temp1 = Array.from(remove_identity)
                remove_identity = cnt[0]?.array_agg || []
                const temp = cnt1[0]?.array_agg || []
                let s = new Set(temp)
                temp1.map((item: any) => {
                    if (!s.has(item)) {
                        remove_identity.push(item)
                    }
                })
                remove_identity = Array.from(new Set(remove_identity))
            }
            return { add: add_identity, remove: remove_identity }
        } catch (e) {
            this.error(`Error: ${Util.stringifyError(e)}`)
            Util.throwInternalError(e)
        }
    }

    @authenticate({
        strategy: "custom-auth",
        options: { scopes: ["discrepancies"] },
    })
    @get("/venueDiscrepancies")
    @response(201, {
        description: "Venue Discrepancies Response",
        content: {
            "application/json": {
                schema: {
                    title: "VenueDiscrepanciesResponse",
                    description: "Venue Discrepancies Response",
                    type: "object",
                    additionalProperties: false,
                    properties: {
                        add: {
                            type: "array",
                            items: venueIdProperty as SchemaObject
                        },
                        remove: {
                            type: "array",
                            items: venueIdProperty as SchemaObject
                        }
                    }
                },
            },
        },
    })
    async findVenue(
        @param.query.string('add') add: string,
        @param.query.string('remove') remove: string,
    ): Promise<any | undefined> {
        try {
            this.info(`recevied data: add: ${JSON.stringify(add)}`)
            this.info(`recevied data: remove: ${JSON.stringify(remove)}`)


            var add_venue: any = this.toArray(add);
            if (!add_venue || !Array.isArray(add_venue) || (Array.isArray(add_venue) && !add_venue.length)) {
                this.error(`Error: No data for add operation`);
            } else {
                const cnt = await this.organizationRepository.execute(`select array_agg(venue_id) from Public."Venue" where venue_id = any($1) and is_active = true`,[add_venue]);
                add_venue = cnt[0]?.array_agg || []
            }

            let removeVenueVWH = {}
            var remove_venue: any = this.toArray(remove);
            if (!remove_venue || !Array.isArray(remove_venue) || (Array.isArray(remove_venue) && !remove_venue.length)) {
                this.debug(`Error: No data for remove operation`);
            } else {
                const cnt = await this.organizationRepository.execute(`select array_agg(venue_id) from Public."Venue" where venue_id = any($1) and is_active = false`,[remove_venue]);

                const cnt1 = await this.organizationRepository.execute(`select array_agg(venue_id) from Public."Venue" where venue_id = any($1)`,[remove_venue]);
                const temp1 = Array.from(remove_venue)
                remove_venue = cnt[0]?.array_agg || []
                const temp = cnt1[0]?.array_agg || []
                let s = new Set(temp)
                temp1.map((item: any) => {
                    if (!s.has(item)) {
                        remove_venue.push(item)
                    }
                })
                remove_venue = Array.from(new Set(remove_venue))
                if (remove_venue.length) {
                    const venue_org_query = `select venue_id,org_id,parent_path from Public."Venue" where venue_id = any($1)`
                    const venue_org_res = await this.venueRepository.execute(venue_org_query,[remove_venue])
                    if (venue_org_res.length) {
                        const distinct_org = Array.from(new Set(venue_org_res.map((it: { venue_id: number, org_id: number }) => it.org_id)))
                        const vwh_query = `
                        with recursive parent_info AS
                        (select org_id, parent_org_id, level, org_id as b_org_id
                        from "Organization" where org_id in (${distinct_org.join(',')})
                        union all
                        select
                        org.org_id, org.parent_org_id, org.level, parent_info.b_org_id
                        from parent_info
                        inner join "Organization" org on
                        (parent_info.parent_org_id = org.org_id )
                        ), 
                        msp_b_data as (select org_id, b_org_id from parent_info where level = 2),
                        virtual_wh_org as (select distinct b_org_id, org.org_id as vwg_org_id from "Organization" org
                        join msp_b_data on (org.parent_org_id = msp_b_data.org_id)
                        where org.org_type_id = ${CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID})
                        select b_org_id as org_id, vwho.vwg_org_id as "vwhOrgId", venue_id as "vwhVenueId"  from virtual_wh_org vwho
                        join "Venue" venue on (vwho.vwg_org_id = venue.org_id) 
    
                        `
                        const vwh_res = await this.venueRepository.execute(vwh_query)
                        removeVenueVWH = venue_org_res.reduce((acc: any, it: any) => {

                            const _val = vwh_res.find((item: any) => item.org_id = it.org_id);

                            if (_val && _val['vwhVenueId'] != it.venue_id) {
                                delete _val.org_id
                                acc[it.venue_id] = _val;
                                acc[it.venue_id] = { ...acc[it.venue_id], parentPath: it.parent_path };

                            }else{
                            acc[it.venue_id] = {parentPath: it.parent_path };

                            }
                            return acc;
                        }, {})
                    }

                }

            }
            return { add: add_venue, remove: remove_venue, removeVenueVWH }
        } catch (e) {
            this.error(`Error: ${Util.stringifyError(e)}`)
            Util.throwInternalError(e)
        }
    }
    @authenticate({
        strategy: "custom-auth",
        options: { scopes: ["discrepancies"] },
    })
    @post("/venueDiscrepancies")
    @response(201, {
        description: "Venue Discrepancies Response",
        content: {
            "application/json": {
                schema: {
                    title: "VenueDiscrepanciesResponse",
                    description: "Venue Discrepancies Response",
                    type: "object",
                    additionalProperties: false,
                    properties: {
                        
                    }
                },
            },
        },
    })
    async updateVenue(
        @requestBody({
            content: {
                "application/json": {
                    schema: {
                        title: "VenueDiscrepanciesRequest",
                        description: "Venue Discrepancies Request",
                        type: "object",
                        required: ["venueId", "tipVenueId"],
                        additionalProperties: false,
                        properties: {
                            venueId: {
                                type: "number",
                            },
                            tipVenueId: {
                                type: "string",
                            }
                        }
                    },
                },
            },
        })
        data: any
    ): Promise<any | undefined> {
        try {
            this.info(`recevied data: ${JSON.stringify(data)}`)
            if (!data || !data.venueId || !data.tipVenueId) {
                this.error(`Error: No data for update operation`);
                return { message: "No data for update operation" };
            } else {
                await this.venueRepository.updateById(data.venueId, { tipVenueId: data.tipVenueId });
            }
            return { message: "Venue updated successfully" };
        } catch (e) {
            this.error(`Error: `,e)
            Util.throwInternalError(e)
        }
    }
    @authenticate({
        strategy: "custom-auth",
        options: { scopes: ["discrepancies"] },
    })
    @post("/orgDiscrepancies")
    @response(201, {
        description: "Organization Discrepancies Response",
        content: {
            "application/json": {
                schema: {
                    title: "OrganizationDiscrepanciesResponse",
                    description: "Organization Discrepancies Response",
                    type: "object",
                    additionalProperties: false,
                    properties: {
                        
                    }
                },
            },
        },
    })
    async updateOrg(
        @requestBody({
            content: {
                "application/json": {
                    schema: {
                        title: "OrganizationDiscrepanciesRequest",
                        description: "Organization Discrepancies Request",
                        type: "object",
                        required: ["orgId", "tipEntityId"],
                        additionalProperties: false,
                        properties: {
                            orgId: {
                                type: "number",
                            },
                            tipEntityId: {
                                type: "string",
                            }
                        }
                    },
                },
            },
        })
        data: any
    ): Promise<any | undefined> {
        try {
            this.info(`recevied data: ${JSON.stringify(data)}`)
            if (!data || !data.orgId || !data.tipEntityId) {
                this.error(`Error: No data for update operation`);
                return { message: "No data for update operation" };
            } else {
                await this.organizationRepository.updateById(data.orgId, { tipEntityId: data.tipEntityId });
            }
            return { message: "Organization updated successfully" };
        } catch (e) {
            this.error(`Error: `,e)
            Util.throwInternalError(e)
        }
    }
}