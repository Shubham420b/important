import { authenticate, AuthenticationBindings } from "@loopback/authentication"
import { inject } from "@loopback/core"
import { get, param, response, tags } from '@loopback/rest';
import { DbDataSource } from "../../datasources"
import { BaseLogger } from "../../logging"
import { operationsQueryProperty, firmwareVersionQueryProperty, infraCategoryPathProperty, infraStatusQueryProperty, tasksQueryProperty, infraTypeQueryProperty, macAddressQueryProperty, venueIdsQueryProperty, listResponseProperty, viewTypeProperty, infraColumnProperty, timezoneOffsetProperty, infraQuickFilterProperty, venueIdPathProperty, orderProperty, orderInfrasProperty, orderByInfraProperty, searchInfraProperty, forAssociationQueryProperty, infraIdsQueryProperty, exportQueryProperty, billingFlagProperty } from "../../models";
import { OrgUtility } from "../../services"
import { offsetProperty, limitProperty } from "./telemetry.userdevices.controller";
import { InfraAssociationGrid, InfraFlatGrid, InfraTreeGrid } from "../../services/datagrid";
import { orgIdPathProperty } from "../properties";
import { CacheBindings, InfraInventoryCache } from "../../components/cache";

export class TelemetryInfraController extends BaseLogger {


    constructor(
        @inject('datasources.db') private dataSource: DbDataSource,
        @inject('services.org-service') private orgUtil: OrgUtility,
        @inject("services.infra-flat-grid") private infraFlatGrid: InfraFlatGrid,
        @inject("services.infra-tree-grid") private infraTreeGrid: InfraTreeGrid,
        @inject("services.infra-association-grid") private infraAssociationGrid: InfraAssociationGrid,
        @inject(AuthenticationBindings.CURRENT_USER, { optional: true }) private currentUser: IdentityContext = {} as IdentityContext,
    ) {
        super({ method: currentUser.method, identifier: `${currentUser.tokenType} user:${currentUser?.identityId || 'unknown'}`, url: currentUser.url, os: currentUser.os, browser: currentUser.browser })
    }


    // to get the ap count based on sku type
    @authenticate({
        strategy: "custom-auth",
        options: {scopes: ["discrepancies"]},
    })
    @get('venues/{id}/sku-count')
    @response(200, {
        description: 'Get list of Infra based on sku type',
        content: {
            'application/json': {
                schema: {
                    title: 'VenueInfraTypeList',
                    description: 'Get list of Infra Type which is added in the Venue',
                    type: 'object'
                },
            },
        }
    }
    ) async getInfraCount(
        @param(venueIdPathProperty) venueId: number,
    ): Promise<any | null> {
        try {
            return await this.dataSource.execute(`WITH venue_cte as (select unnest(array_append(children, $1)) as venue_id from "Venue" where venue_id = $1 and is_active = true)
            SELECT 
                it.sku_name AS "skuType", 
                COUNT(*) FILTER (WHERE it.infra_category = 1)::integer AS "apCount",
                COUNT(*) FILTER (WHERE it.infra_category = 2)::integer AS "switchCount",
                COUNT(*) FILTER (WHERE it.infra_category = 1 AND ii.status = 'connected')::integer AS "onlineApCount",
                COUNT(*) FILTER (WHERE it.infra_category = 2 AND ii.status = 'connected')::integer AS "onlineSwitchCount"
            FROM "Infrastructure" ii
            JOIN "InfraType" it ON ii.infra_type_id = it.infra_type_id
            JOIN venue_cte vc ON ii.venue_id = vc.venue_id
            WHERE ii.status != 'demo'
            AND ii.is_active = true
            AND ii.enabled = true
            AND it.sku_name IS NOT NULL
            GROUP BY it.sku_name
            ORDER BY it.sku_name;`, [venueId])
        } catch (err) {
            this.error(`getInfraCount: Error: `, err)
            Util.throwInternalError(err)
        }
    }


    @authenticate({
        strategy: 'auth0-jwt',
        options: { scopes: [PERMISSION.INFRA.VIEW], checkForVenue: true }
    })
    @get('/organization/{id}/venue-infra-relation')
    @tags("APIs")
    @response(200, {
        description: 'get infras for organization',
        content: {
            'application/json': {
                schema: {
                    title: 'OrganizationInfras',
                    description: 'Infra data for organization',
                    type: 'object'
                },
            },
        }
    }
    )
    async getInfrasVenueRel(
        @param(orgIdPathProperty) orgId: number,
        @param({
            name: 'getSiteOnly',
            in: 'query',
            description: 'Set to true to get site venues only',
            schema: { type: 'boolean', default: false },
        })
        getSiteOnly: boolean,
    ): Promise<any | null> {
        try {
            let orgRes = await this.dataSource.execute(`select org_id as "orgId", org_type_id as "orgTypeId", children, parent_path from "Organization" where org_id = ${orgId} and is_active = true`)
            orgRes = orgRes?.length ? orgRes[0] : null;
            if (!orgRes) {
                this.error(`getVenueList: orgID: ${orgId} Error: ${ErrorMessage.ORGANIZATION_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.ORGANIZATION_NOT_FOUND,
                    ErrorCode.ORGANIZATION_NOT_FOUND,
                )
            }
            var orgPermission = true;

            await this.orgUtil.verifyParent(orgId);
            try {
                this.orgUtil.verifyVenueLevel({ sessionId: orgId });
            } catch (e) {
                this.error(`getInfras: orgID: ${orgId} Org level permission is not given for the user`);
                if (this.currentUser.permissionId != orgId) {
                    throw e
                }
                orgPermission = false;
            }
            let queryForOrgVenue = ''
            let queryForVenueInfra = ''
            let orgIds = [orgId]
            if (orgRes.children?.length > 0) {
                orgIds = [orgId, ...orgRes.children]
            }
            let getSiteQuery = ``;

            if (getSiteOnly != undefined && getSiteOnly == true) {
                getSiteQuery = `and venue_type = 1`
            }

            queryForOrgVenue = `with
                   org_list as (
                               select org_id, parent_org_id from "Organization"
                               where is_active = true and org_id in (${orgIds.join(',')})
                           ),
                           
                   org_with_child as (select ol.org_id, ol.parent_org_id, (select array_agg(org_id) as org from org_list where parent_org_id = ol.org_id group by ol.org_id) from org_list ol)		
                   select org_with_child.org_id, org_with_child.parent_org_id as "parentOrgId", coalesce(org_with_child.org,'{}'::integer[]) as org, coalesce(array_agg(venue_id), '{}'::integer[]) as venue from "Venue" venue
                                 join org_with_child on (venue.org_id = org_with_child.org_id)
                                 where venue.is_active = true ${getSiteQuery}
                                 group by org_with_child.org_id, org_with_child.parent_org_id, org_with_child.org`

            queryForVenueInfra = `with
                venue_list as (
                            select venue_id, parent_venue_id, org_id from "Venue"
                            where is_active = true and org_id in (${orgIds.join(',')}) ${getSiteQuery}
                        ),
				venue_with_child as (select vl.venue_id, vl.org_id, (select array_agg(venue_id) as venue from venue_list where parent_venue_id = vl.venue_id group by vl.venue_id) from venue_list vl)
				select venue_with_child.venue_id, venue_with_child.org_id as "orgId", coalesce(venue_with_child.venue,'{}'::integer[]) as venue, coalesce(array_agg(infra_item_id), '{}'::integer[]) as infrastructure
				from venue_with_child
				left join "Infrastructure" infra
							   on (infra.venue_id = venue_with_child.venue_id and infra.is_active = true)
							  group by venue_with_child.venue_id, venue_with_child.org_id, venue_with_child.venue`
            const [res1, res2] = await Promise.all([this.dataSource.execute(queryForOrgVenue), this.dataSource.execute(queryForVenueInfra)]);
            return {
                'org': res1.reduce((acc: any, it: any) => {
                    acc[it.org_id] = { parentOrgId: it.parentOrgId, org: it.org, venue: it.venue }
                    return acc;
                }, {}),
                'venue': res2.reduce((acc: any, it: any) => {
                    acc[it.venue_id] = { orgId: it.orgId, venue: it.venue, infrastructure: it.infrastructure.filter((item: any) => item) }
                    return acc;
                }, {}),
            }
        } catch (err) {
            this.error(`Error: `, err)
            Util.throwInternalError(err)
        }
    }




    getValidVenues = (orgId: number) => {
        if (this.currentUser.permissionId == orgId && this.currentUser.allVenues == false && this.currentUser.orgTypeId == CONSTANT.LEVEL_TYPE.BUSINESS.ID) {
            var venueList = this.orgUtil.allowedVenues(orgId);
            if (venueList.length == 0) {
                return { excludeOrg: true, allowedVenues: [] };
            } else {
                venueList = venueList.reduce((acc: number[], venueid: number) => {
                    try {
                        this.orgUtil.verifyVenueLevel({ venueId: venueid, sessionId: orgId });
                        acc.push(venueid);
                    } catch {
                    }
                    return acc;
                }, [])
                return { excludeOrg: venueList?.length == 0, allowedVenues: venueList };
            }
        } else {
            return { excludeOrg: false, allowedVenues: [] }
        }
    }

    @authenticate({
        strategy: 'auth0-jwt',
        options: { scopes: [PERMISSION.INFRA.VIEW], checkForVenue: true }
    })
    @get('/organization/{id}/infra-inventory-stats')
    @tags("APIs")
    @response(200, {
        description: 'Get breakdown of Infrastructure Inventory on the basis of Model/Type',
        content: {
            'application/json': {
                schema: {
                    title: 'OrganizationInfrasBreakdown',
                    description: 'Get breakdown of Infrastructure Inventory on the basis of Model/Type',
                    type: 'object'
                },
            },
        }
    }
    ) async getInfraInventoryStats(
        @param(orgIdPathProperty) orgId: number,
        @param({
            name: 'type',
            in: 'query',
            required: true,
            description: 'Breakdown on the basis of which type',
            schema: { type: 'string', enum: ['Type', 'Model'], default: 'Type' },
        })
        type: string,
        @inject(CacheBindings.INFRA_INVENTORY_CACHE) infraInventoryCache: InfraInventoryCache,
    ): Promise<any | null> {
        try {
            type = type ?? 'Type';
            // Validating organization access
            await this.orgUtil.verifyParent(orgId);
            return await infraInventoryCache.get(orgId, type);
        } catch (err) {
            this.error(`getInfraInventoryStats: Error: `, err)
            Util.throwInternalError(err)
        }
    }

    @authenticate({
        strategy: 'auth0-jwt',
        options: { scopes: [PERMISSION.INFRA.VIEW] }
    })
    @get('/organization/{id}/infratype')
    @tags("APIs")
    @response(200, {
        description: 'Get list of Infra Type which is added in the organization',
        content: {
            'application/json': {
                schema: {
                    title: 'OrganizationInfraTypeList',
                    description: 'Get list of Infra Type which is added in the organization',
                    type: 'object'
                },
            },
        }
    }
    ) async getOrgInfraType(
        @param(orgIdPathProperty) orgId: number,
    ): Promise<any | null> {
        try {

            // Validating organization access
            await this.orgUtil.verifyParent(orgId);

            let query =
                `
            with org_list as (
                select array_append(children, ${orgId}) org_id from "Organization" where org_id = ${orgId} and is_active = true
            )
            select infra.infra_type_id "infraTypeId", type, infra.infra_category "infraCategory", infra_type.infra_type "infraType"
			from "Infrastructure" infra left join "InfraType" infra_type on (infra.infra_type_id = infra_type.infra_type_id) 
            where org_id in (select unnest(org_id) from org_list) and is_active = true
            group by infra.infra_type_id, infra.type, infra.infra_category, infra_type.infra_type
            order by infra.infra_category asc, infra_type.infra_type asc
            `

            let res = await this.dataSource.execute(query)
            return res || []
        }
        catch (err) {
            this.error(`getInfraInventoryStats: Error: `, err)
            Util.throwInternalError(err)
        }
    }

    @authenticate({
        strategy: 'auth0-jwt',
        options: { scopes: [PERMISSION.INFRA.VIEW], checkForVenue: true }
    })
    @get('/venues/{id}/infratype')
    @tags("APIs")
    @response(200, {
        description: 'Get list of Infra Type which is added in the Venue',
        content: {
            'application/json': {
                schema: {
                    title: 'VenueInfraTypeList',
                    description: 'Get list of Infra Type which is added in the Venue',
                    type: 'object'
                },
            },
        }
    }
    ) async getVenueInfraType(
        @param(venueIdPathProperty) venueId: number,
        @param({
            name: 'children',
            in: 'query',
            description: 'Set if child venues should be included or not',
            schema: { type: 'boolean', default: true }
        })
        children: boolean,
    ): Promise<any | null> {
        try {
            const venueRes: any = (await this.dataSource.execute(`select venue_id as "venueId", org_id as "orgId" from "Venue" where venue_id = ${venueId} and is_active = true`))[0];
            if (!venueRes) {
                this.error(`getVenueInfraType: Error: ${ErrorMessage.VENUE_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.VENUE_NOT_FOUND,
                    ErrorCode.VENUE_NOT_FOUND,
                )
            }

            // Venue level validations
            await this.orgUtil.verifyParent(venueRes?.orgId);
            this.orgUtil.verifyVenueLevel({ venueId: venueId, sessionId: venueRes?.orgId })

            const { excludeOrg, allowedVenues }: any = this.getValidVenues(venueRes?.orgId);
            if (excludeOrg) return []

            children = children ?? true

            let cte = children == true ?
                `
            with venue_list as (
                select array_append(children, ${venueId}) venue_id from "Venue" where venue_id = ${venueId} and is_active = true
            )
            ` : ``

            let getChildrenWhereClause = children == true ? `select unnest(venue_id) from venue_list` : `${venueId}`

            // Where clauses
            let whereClause = ['is_active = true', `venue_id in (${getChildrenWhereClause})`]
            if (allowedVenues.length) whereClause.push(`venue_id in (${allowedVenues.join(',')})`)

            let query =
                `
            ${cte}
            select infra.infra_type_id "infraTypeId", type, infra.infra_category "infraCategory", infra_type.infra_type "infraType"
			from "Infrastructure" infra left join "InfraType" infra_type on (infra.infra_type_id = infra_type.infra_type_id) 
            where ${whereClause.join(' and ')}
            group by infra.infra_type_id, infra.type, infra.infra_category, infra_type.infra_type
            order by infra.infra_category asc, infra_type.infra_type asc
            
            `

            let res = await this.dataSource.execute(query)
            return res || []
        }
        catch (err) {
            this.error(`getInfraInventoryStats: Error: `, err)
            Util.throwInternalError(err)
        }
    }
    private executeWithTiming = async (gridName: string, gridMethod: () => Promise<any>, context: string, contextId: number) => {
        const startTime = Date.now();
        const result = await gridMethod();
        const executionTime = Date.now() - startTime;
        this.inspect(`${gridName} execution time: ${executionTime}ms for ${context}: ${contextId}`);
        return result;
    };
}

