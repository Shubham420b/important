import { AuthenticationBindings } from "@loopback/authentication";
import { injectable, BindingScope, inject } from "@loopback/core";
import { RestBindings, Request } from "@loopback/rest";
import { DbDataSource } from "../../../datasources";
import { venueStateMapping } from "../../../global";
import { BaseLogger } from "../../../logging";
import { GraphService } from "../../graph.service";
import { VenueFieldSelector } from "./venue-field-selector";
import { VenueFunctions } from "./venue-functions";
import { InfraFieldSelector } from "../infra";

@injectable({ scope: BindingScope.TRANSIENT })
export class VenueBusinessGrid extends BaseLogger {
    constructor(
        @inject(RestBindings.Http.REQUEST) protected req: Request,
        @inject('datasources.db') private DataSource: DbDataSource,
        @inject("services.venue-field-selector") private venueFieldSelector: VenueFieldSelector,
        @inject("services.venue-functions") private venueFunctions: VenueFunctions,
        @inject("services.graph-service") private graphService: GraphService,
        @inject("services.infra-field-selector") private infraFieldSelector: InfraFieldSelector,
        @inject(AuthenticationBindings.CURRENT_USER, { optional: true }) private currentUser: IdentityContext,
    ) {
        super({method: req?.method || 'VenueBusinessGrid', identifier:`user:${(req?.headers?.user as any)?.sub || 'VenueBusinessGrid'}`, url: req?.url, os: Util.currentOS(req?.headers), browser: Util.currentBrowser(req?.headers)})
    }

    async getVenuesForBusinessOrg(parameters: any) {

        let { id, orgChildren, orgTypeId, columns, viewType, offset, limit, orderBy, order,
            timezoneOffset, filter, search, country, operations, state, firmwareVersion,
            orglist, allowedVenues, buildHierarchy, needHierarchy, exportData,
            orderVenues, rollupInfras, getAlarms, getSiteOnly, level, identityLevel, venueType, stateSorting } = parameters;

        const isMSP: boolean = orgTypeId == CONSTANT.LEVEL_TYPE.MSP.ID;
        const orgTypeList: string = orgTypeId == CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID ? `${CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID}` : `${CONSTANT.LEVEL_TYPE.BUSINESS.ID}`;

        let params = {
            id, columns, viewType, filter, country, operations,
            firmwareVersion, state, orglist, search, offset, limit,
            orderBy, order, isMSP, orgTypeList, orgChildren, rollupInfras,
            getAlarms, level, getSiteOnly, orgTypeId, venueType, stateSorting
        };

        const fieldRes: any = await this.venueFunctions.buildVenueFields(params);

        var orgOrder = 'lower(min(display_name))'
        var groupByQuery = '';
        if (params?.columns?.includes('VenueAddress')) {
            groupByQuery = `,org.address`;
        }

        if (Array.isArray(fieldRes) && fieldRes?.length == 0) {
            return [];
        }

        var mainQuery = '';

        if ((buildHierarchy || orglist?.length) || (exportData && !buildHierarchy)) {
            fieldRes.viewOrgFields.add('parent_org_id');
            fieldRes.viewOrgFieldsDesc['parent_org_id'] = 'min(parent_org_id) as parent_org_id';
            fieldRes.selectOrgFieldsDesc['parent_org_id'] = 'parent_org_id as "parentOrgId"';
        }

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
            var parentQuery = ``;
            var listAllOrgsQuery = `and ((select count(*)::integer from "Venue" where (org_id = any(org.children) or org_id = org.org_id) and is_active = true) > 0)`

            if (!exportData) {
                fieldRes.viewVenueFilter.add('venue_type = 1');
                parentQuery = `and org.parent_org_id = ${id}`
            }

            if (orglist?.length) {
                fieldRes.viewVenueFilter.add(`venue.org_id in (${orglist?.join(',')})`);
                parentQuery = '';
                listAllOrgsQuery = `and (
                org.org_id = any(select distinct org_id from combined_list)
                or org.org_id = any(select distinct unnest(org_path) from combined_list)
                )`
            } else {
                fieldRes.viewVenueFilter.add(`venue.org_id in (select org_id from org_list)`);
            }

            var parentOrder = '';
            if (exportData == true) {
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
                where org.org_type_id = ${orgTypeId} ${parentQuery} 
                ${listAllOrgsQuery}
                group by org.org_id, org.leaf_node ${groupByQuery}
                order by ${orgOrder} ${order}
                )
                (select
               ${resultFields.venueFields.join(',\n')}
                from combined_list
                order by ${parentOrder}${fieldRes.stateSorting ? fieldRes.stateSorting + ', ' : ''}${fieldRes.orderBy} ${fieldRes.order})
                union all
                (select
                ${resultFields.orgFields.join(',\n')}
                from org_result org) ${fieldRes.offsetLimitQuery}
                `
        } else {
            const havingQuery = fieldRes.viewVenueHavingFilter.size ? `having ${Array.from(fieldRes.viewVenueHavingFilter).join(' and ')}` : '';

            if (orglist?.length) {
                fieldRes.viewVenueFilter.add(`venue.org_id in (${orglist?.join(',')})`);;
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
                select *,coalesce(array_length(parent_path, 1),0) as len,
                row_number() over (order by coalesce(array_length(parent_path, 1), 0) asc${fieldRes.stateSorting ? ', ' + fieldRes.stateSorting : ''}, ${fieldRes.orderBy} ${fieldRes.order}) as rownum
                from combined_list_without_sort
                order by len asc${fieldRes.stateSorting ? ', ' + fieldRes.stateSorting : ''}, ${fieldRes.orderBy} ${fieldRes.order}
                ),
                site_list as (
                select venue_id, org_id from combined_list where len = 0
                ),
                filtered_orgs as (
		        select * from org_list org
		        where org.org_type_id = ${orgTypeId} and exists ( select 1 from combined_list cl where org.org_id = cl.org_id)
	            ),
	            parent_orgs as (
		        select * from org_list org
		        where org.org_type_id = ${orgTypeId} and exists ( select 1 from filtered_orgs fo where org.org_id = any(fo.org_path))
	            ),
	            combined_orgs as (
		        select * from filtered_orgs where (parent_org_id in (select org_id from parent_orgs) or parent_org_id = ${id}) union
		        select * from parent_orgs where org_id in (select parent_org_id from filtered_orgs)  
	            ),
	            venue_org_list as (
                select venue_id, org_id, display_name
                from ( select venue_id, org_id, null as display_name, row_number() OVER () AS site_list_order from site_list where org_id = ${id}
                union all
                select null as venue_id, org_id, lower(display_name) as display_name, null as site_list_order from combined_orgs where parent_org_id = ${id}
                ) subquery
                order by case when site_list_order is null then 1 else 0 end, site_list_order,
                venue_id NULLS LAST,
                display_name ${order}
				${fieldRes.offsetLimitQuery}
                ),
                org_result as (
                select
                ${viewOrgFieldsArr.join(',\n')}
                from org_list org
                where (org_id in (select org_id from venue_org_list where venue_id is null) or (parent_org_id in (select org_id from venue_org_list where venue_id is null) and org_id in (select org_id from filtered_orgs)))
                group by org.org_id, org.leaf_node ${groupByQuery}
                order by ${orgOrder} ${order}
                )
                (select
                ${resultFields.venueFields.join(',\n')}
                from combined_list
                join venue_org_list vo on ( (vo.venue_id is null and (vo.org_id = any(combined_list.org_path) or vo.org_id = combined_list.org_id)) or (vo.venue_id is not null and (vo.venue_id = combined_list.venue_id or vo.venue_id = combined_list.parent_path[1])) )
                order by rownum)
                union all
                select
                ${resultFields.orgFields.join(',\n')}
                from org_result org
                `
        }
        //console.log(mainQuery);
        const res = await this.DataSource.execute(mainQuery);
        let root = [] as any;
        var result = res;

        result = await this.venueFunctions.buildResultData(result, columns, viewType, timezoneOffset, selectVenueFieldsArr, selectOrgFieldsArr,identityLevel, this.currentUser.isShastaAdmin ? this.currentUser.isShastaAdmin : false);

        result = this.infraFieldSelector.buildHierarchy(result, { topVenueParentLength: 0, includeOrgs: true, orgId: params.id, topOrgParentLength: params.level })
        
        // Sort tree by viewType after building hierarchy
        // result = this.venueFunctions.sortTreeByViewType(result, viewType, orderBy, order);

        return result;

    }

}