import { AuthenticationBindings } from "@loopback/authentication";
import { injectable, BindingScope, inject } from "@loopback/core";
import { RestBindings, Request } from "@loopback/rest";
import { DbDataSource } from "../../../datasources";
import { BaseLogger } from "../../../logging";
import { GraphService } from "../../graph.service";
import { VenueFieldSelector } from "./venue-field-selector";
import { InfraFieldSelector } from "../infra/infra-field-selector";
import { VenueFunctions } from "./venue-functions";
@injectable({ scope: BindingScope.TRANSIENT })
export class VenueMSPGrid extends BaseLogger {
    constructor(
        @inject(RestBindings.Http.REQUEST) protected req: Request,
        @inject('datasources.db') private DataSource: DbDataSource,
        @inject("services.graph-service") private graphService: GraphService,
        @inject("services.venue-field-selector") private venueFieldSelector: VenueFieldSelector,
        @inject("services.infra-field-selector") private infraFieldSelector: InfraFieldSelector,
        @inject("services.venue-functions") private venueFunctions: VenueFunctions,
        @inject(AuthenticationBindings.CURRENT_USER, { optional: true }) private currentUser: IdentityContext,
    ) {
        super({method: req?.method || 'VenueMSPGrid', identifier:`user:${(req?.headers?.user as any)?.sub || 'VenueMSPGrid'}`, url: req?.url, os: Util.currentOS(req?.headers), browser: Util.currentBrowser(req?.headers)})
    }

    async getVenuesForMSPOrg(parameters: any) {

        let { id, orgChildren, orgTypeId, columns, viewType, offset, limit, orderBy, order,
            timezoneOffset, filter, search, country, operations, state, firmwareVersion,
            orglist, allowedVenues, buildHierarchy, needHierarchy, exportData, orderVenues, rollupInfras, 
            getAlarms, getSiteOnly, level, identityLevel, venueType, stateSorting } = parameters;

        var orgOrder = 'lower(display_name)'
        const isMSP: boolean = orgTypeId == CONSTANT.LEVEL_TYPE.MSP.ID;
        const orgTypeList: string = `${CONSTANT.LEVEL_TYPE.BUSINESS.ID},${CONSTANT.LEVEL_TYPE.MSP.ID}`;

        let params = {
            id, columns, viewType, filter, country, operations,
            firmwareVersion, state, orglist, search, offset, limit,
            orderBy, order, isMSP, orgTypeList, orgChildren, rollupInfras, 
            getAlarms, orgTypeId, level, getSiteOnly, venueType, stateSorting
        };

        const fieldRes: any = await this.venueFunctions.buildVenueFields(params);

        var groupByQuery = '';
        if (params?.columns?.includes('VenueAddress')) {
           groupByQuery = `,org.address`;
        }

        if(Array.isArray(fieldRes) && fieldRes?.length == 0) {
            return [];
        }

        var mainQuery = '';
        const cteList = [fieldRes.orgListCTE, fieldRes.infraCTE, fieldRes.optCTE].filter((it: string) => it)
        const joinList = [fieldRes.viewOrgVenueJoin, fieldRes.viewInfraVenueJoin, fieldRes.viewOptVenueJoin].filter((it: string) => it)

        const viewVenueFieldsArr = this.venueFieldSelector.buildFields(fieldRes.viewVenueFields, fieldRes.viewVenueFieldsDesc)
        const viewOrgFieldsArr = this.venueFieldSelector.buildFields(fieldRes.viewOrgFields, fieldRes.viewOrgFieldsDesc)

        if (buildHierarchy) {
            fieldRes.viewVenueFields.add('highlighted');
        } else if ((!buildHierarchy && orglist.length)) {
            fieldRes.viewVenueFields.add('highlighted');
            fieldRes.selectVenueFieldsDesc['highlighted'] = 'true as "highlighted"';
        }

        const selectVenueFieldsArr: string[] = this.venueFieldSelector.buildFields(fieldRes.viewVenueFields, fieldRes.selectVenueFieldsDesc)
        const selectOrgFieldsArr = this.venueFieldSelector.buildFields(fieldRes.viewOrgFields, fieldRes.selectOrgFieldsDesc)

        const resultFields: { venueFields: string[], infraFields: string[], orgFields: string[] } = this.venueFieldSelector.buildSelector({ venueFields: fieldRes.viewVenueFields, infraFields: new Set(), venueFieldsDesc: fieldRes.selectVenueFieldsDesc, infraFieldsDesc: {}, orgFields: fieldRes.viewOrgFields, orgFieldsDesc: fieldRes.selectOrgFieldsDesc })

        if (!buildHierarchy) {
            if (!exportData) {
                fieldRes.viewVenueFilter.add('venue_type = 1')
            }

            if (orglist?.length) {
                fieldRes.viewVenueFilter.add(`venue.org_id in (${orglist?.join(',')})`);
            } 

            var parentOrder = '';
            if(exportData == true) {
                parentOrder = 'parent_venue_id asc nulls first,';
            }
            
            mainQuery = `with 
                ${cteList.join(', \n')},
                combined_list as (
                select ${viewVenueFieldsArr.join(',\n')} 
                from "Venue" venue
                ${joinList.join('\n')}
                where ${Array.from(fieldRes.viewVenueFilter).join(' and ')}
                group by venue.venue_id
                ),
                org_result as (
                select
                ${viewOrgFieldsArr.join(',\n')}
                from org_list org
                inner join combined_list cl on (org.org_id = cl.org_id or cl.org_id = any(org.children))
                group by org.org_id, org.leaf_node ${groupByQuery}
                ),
                org_data as (
                    select *,coalesce(array_length(org_path, 1),0) as len
                    from org_result
                    order by len asc, ${orgOrder} ${order}
                ),
				unique_org as (
					select org_id as "orgid" from org_data where len = ${level} ${fieldRes.offsetLimitQuery}
				),
				final_orgs as (
					select * from org_data join unique_org on (unique_org.orgid = org_data.org_id or unique_org.orgid = any(org_data.org_path))
				)
                select
                ${resultFields.orgFields.join(',\n')}
                from final_orgs org
                union all
                (select
                ${resultFields.venueFields.join(',\n')}
                from combined_list
                order by ${parentOrder}${fieldRes.stateSorting ? fieldRes.stateSorting + ', ' : ''}${fieldRes.orderBy} ${fieldRes.order})
                `
        } else {
            const havingQuery = fieldRes.viewVenueHavingFilter.size ? `having ${Array.from(fieldRes.viewVenueHavingFilter).join(' and ')}` : '';
            
            if (orglist?.length) {
                fieldRes.viewVenueFilter.add(`venue.org_id in (${orglist?.join(',')})`);
            }
            
            let _viewVenueFilter = Array.from(fieldRes.viewVenueFilter).join(' and ');
 
            if (allowedVenues?.length > 0) {
                _viewVenueFilter = `(${_viewVenueFilter} and venue.org_id != ${id} ${!needHierarchy ? ' and venue.venue_type = 1' : ''}) or (${_viewVenueFilter} and venue.venue_id in (${allowedVenues.join(',')}))`
            }
            mainQuery = `with
                ${cteList.join(', \n')},
                result as (
                    select ${viewVenueFieldsArr.join(',\n')}
                from "Venue" venue
                ${joinList.join('\n')}
                where ${_viewVenueFilter}
                group by venue.venue_id
                ${havingQuery}
                ),
                required_venue as (
                select parent_list.venue_id
                from (
                select distinct _venue_id as venue_id from result, unnest(parent_path)  _venue_id
                ) as parent_list
                left join result
                on(parent_list.venue_id = result.venue_id)
                where result.venue_id is null
                ),
                prefix_venue_list as (
                    select ${viewVenueFieldsArr.join(',\n')}
                from "Venue" venue
                ${joinList.join('\n')}
                where venue.venue_id in(select venue_id from required_venue) and venue.is_active = true
                group by venue.venue_id
                ),
                combined_list_without_sort as (
                select result.*, true as highlighted
                from result
                union all
                select prefix_venue_list.*, false as highlighted
                from prefix_venue_list
                ),
                combined_list as (
                select *,coalesce(array_length(parent_path, 1),0) as len
                from combined_list_without_sort
                order by len asc${fieldRes.stateSorting ? ', ' + fieldRes.stateSorting : ''}, ${fieldRes.orderBy} ${fieldRes.order}
                ),
                site_list as (
                select venue_id from combined_list where len = 0
                ),
                org_result as (
                select
                ${viewOrgFieldsArr.join(',\n')}
                from org_list org
                inner join combined_list cl on (org.org_id = cl.org_id or cl.org_id = any(org.children))
                group by org.org_id, org.leaf_node ${groupByQuery}
                ),
                org_data as (
                    select *,coalesce(array_length(org_path, 1),0) as len
                    from org_result
                    order by len asc, ${orgOrder} ${order}
                ),
                unique_org as (
					select org_id as "orgid" from org_data where len = ${level} ${fieldRes.offsetLimitQuery}
				),
				final_orgs as (
					select * from org_data join unique_org on (unique_org.orgid = org_data.org_id or unique_org.orgid = any(org_data.org_path))
				)
                select
                ${resultFields.orgFields.join(',\n')}
                from final_orgs org
                union all
                select
                ${resultFields.venueFields.join(',\n')}
                from combined_list
                join site_list
                on (combined_list.venue_id = site_list.venue_id or
                site_list.venue_id = combined_list.parent_path[1]
                )`
        }
        // console.log(mainQuery);
        const res = await this.DataSource.execute(mainQuery);
        let root = [] as any;
        var result = res;

        result = await this.venueFunctions.buildResultData(result, columns, viewType, timezoneOffset, selectVenueFieldsArr, selectOrgFieldsArr,identityLevel, this.currentUser.isShastaAdmin ? this.currentUser.isShastaAdmin : false);

        // result = this.buildMSPHierarchy(result, root, params.id, params.level);
        result = this.infraFieldSelector.buildHierarchy(result, {topVenueParentLength: 0, includeOrgs: true, orgId: params.id , topOrgParentLength: params.level})
        
        // Sort tree by viewType after building hierarchy
        //result = this.venueFunctions.sortTreeByViewType(result, viewType, orderBy, order);

        return result;

    }

    buildMSPHierarchy(data: any, root: any) {
        if (!data?.length) {
            return [];
        }
        const venueData: Map<number, any[]> = new Map<number, any[]>();
        const orgData: any[] = [];
        for (let i = 0; i < data.length; i++) {
            if (data[i]?.venueId) {
                data[i].children = venueData.get(data[i].venueId) || [];
                this.venueFunctions.buildTree(data[i], root);
            } else {
                data[i].children = [];
                orgData.push(data[i]);
            }
        }
        for (let i = 0; i < orgData.length; i++) {
            orgData[i].children = root.filter((it: any) => it.orgId == orgData[i].orgId);
            orgData[i].leafNode = orgData[i].children?.length == 0;
        }
        return orgData;

    }

}