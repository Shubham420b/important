import { AuthenticationBindings } from "@loopback/authentication";
import { injectable, BindingScope, inject } from "@loopback/core";
import { RestBindings, Request } from "@loopback/rest";
import { DbDataSource } from "../../../datasources";
import { BaseLogger } from "../../../logging";
import { VenueMSPGrid } from "./venue-msp";
import { VenueFieldSelector } from "./venue-field-selector";
import { InfraFieldSelector } from "../infra/infra-field-selector";
import { VenueFunctions } from "./venue-functions";

@injectable({ scope: BindingScope.TRANSIENT })
export class VenueShastaGrid extends BaseLogger {
    constructor(
        @inject(RestBindings.Http.REQUEST) protected req: Request,
        @inject('datasources.db') private DataSource: DbDataSource,
        @inject("services.venue-msp-grid") private venueMSPGrid: VenueMSPGrid,
        @inject("services.venue-field-selector") private venueFieldSelector: VenueFieldSelector,
        @inject("services.infra-field-selector") private infraFieldSelector: InfraFieldSelector,
        @inject("services.venue-functions") private venueFunctions: VenueFunctions,
        @inject(AuthenticationBindings.CURRENT_USER, { optional: true }) private currentUser: IdentityContext,
    ) {
        super({method: req?.method || 'VenueShastaGrid', identifier:`user:${(req?.headers?.user as any)?.sub || 'VenueShastaGrid'}`, url: req?.url, os: Util.currentOS(req?.headers), browser: Util.currentBrowser(req?.headers)})
    }

    async getVenuesForShastaOrg(parameters: any) {

        let { id, orgChildren, orgTypeId, columns, viewType, offset, limit, orderBy, order,
            timezoneOffset, filter, search, country, operations, state, firmwareVersion,
            orglist, allowedVenues, buildHierarchy, needHierarchy, exportData, orderVenues,
             rollupInfras, getAlarms, getSiteOnly, level, identityLevel, venueType, stateSorting } = parameters;

        var orgOrder = 'lower(display_name)'
        const isMSP: boolean = orgTypeId == CONSTANT.LEVEL_TYPE.MSP.ID;
        const orgTypeList: string = `${CONSTANT.LEVEL_TYPE.MSP.ID}, ${CONSTANT.LEVEL_TYPE.BUSINESS.ID}`;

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
            var shastaQuery = ''
            var listAllOrgsQuery = `and ((select count(*)::integer from "Venue" where (org_id = any(org.children) or org_id = org.org_id) and is_active = true) > 0)`
            
            if (!exportData) {
                fieldRes.viewVenueFilter.add('venue_type = 1');
                shastaQuery = `and org.parent_org_id = ${id}`;
            }
            
            if (orglist?.length) {
                fieldRes.viewVenueFilter.add(`venue.org_id in (${orglist?.join(',')})`); 
                shastaQuery = '';
                listAllOrgsQuery = `and (
                org.org_id = any(select distinct org_id from combined_list)
                or org.org_id = any(select distinct unnest(org_path) from combined_list)
                )`
            } else {
                if(!exportData)
                fieldRes.viewVenueFilter.add(`venue.org_id = ${id}`);
                else
                fieldRes.viewVenueFilter.add(`venue.org_id in (select org_id from org_list)`);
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
                where org.org_type_id != ${orgTypeId} ${shastaQuery} 
                ${listAllOrgsQuery}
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
                (select
               ${resultFields.venueFields.join(',\n')}
                from combined_list
                order by ${parentOrder}${fieldRes.stateSorting ? fieldRes.stateSorting + ', ' : ''}${fieldRes.orderBy} ${fieldRes.order})
                union all
                (select
                ${resultFields.orgFields.join(',\n')}
                from final_orgs org)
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
		        where org.org_type_id != ${orgTypeId} and exists ( select 1 from combined_list cl where org.org_id = cl.org_id)
	            ),
	            parent_orgs as (
		        select * from org_list org
		        where org.org_type_id != ${orgTypeId} and exists ( select 1 from filtered_orgs fo where org.org_id = any(fo.org_path))
	            ),
	            combined_orgs as (
		        select * from filtered_orgs where (parent_org_id in (select org_id from parent_orgs) or parent_org_id = ${id}) union
		        select * from parent_orgs  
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
                final_orgs as (
                select org_id, org_path from filtered_orgs fl 
                where exists ( select 1 from venue_org_list vl where vl.org_id = any(fl.org_path) ) ),
                org_result as (
                select
                ${viewOrgFieldsArr.join(',\n')}
                from org_list org
                join final_orgs fo on (org.org_id = fo.org_id or org.org_id = any(fo.org_path))
                group by org.org_id, org.leaf_node ${groupByQuery}
                ),
                org_data as (
                    select *,coalesce(array_length(org_path, 1),0) as len
                    from org_result
                    order by len asc, ${orgOrder} ${order}
                )
                (select
                ${resultFields.venueFields.join(',\n')}
                from combined_list
                join final_orgs fo on (combined_list.org_id = fo.org_id)
                order by rownum)
                union all
                select
                ${resultFields.orgFields.join(',\n')}
                from org_data org
                `
        }
        //console.log(mainQuery);
        const res = await this.DataSource.execute(mainQuery);
        let root = [] as any;
        var result = res;

        result = await this.venueFunctions.buildResultData(result, columns, viewType, timezoneOffset, selectVenueFieldsArr, selectOrgFieldsArr, identityLevel, this.currentUser.isShastaAdmin ? this.currentUser.isShastaAdmin : false);

        if ((buildHierarchy || orglist?.length) || (exportData && !buildHierarchy)) {
            //result = this.buildShastaHierarchy(allowedVenues?.length > 0 ? this.venueFieldSelector.denyParentVenue(result, new Set(allowedVenues), id) : result, root, id);
            
            result = this.infraFieldSelector.buildHierarchy(allowedVenues?.length > 0 ? this.venueFieldSelector.denyParentVenue(result, new Set(allowedVenues), id) : result, { includeOrgs: true, orgId: id , topOrgParentLength: params.level});
            
            // Sort tree by viewType after building hierarchy
            // result = this.venueFunctions.sortTreeByViewType(result, viewType, orderBy, order);
        }

        return result;

    }

    buildShastaHierarchy(data: any, root: any, shastaId: number) {
        if (!data?.length) {
            return [];
        }
        const venueData: Map<number, any[]> = new Map<number, any[]>();
        const orgData: any[] = [];
        const shastaData: any[] = [];

        for (let i = 0; i < data.length; i++) {
            if (data[i]?.venueId) {
                data[i].children = venueData.get(data[i].venueId) || [];
                this.venueFunctions.buildTree(data[i], root);

                if (data[i].orgId == shastaId && data[i].parentVenueId == null) {
                    shastaData.push(data[i])
                }
            } else {
                data[i].children = [];
                orgData.push(data[i]);
            }
        }

        for (let i = 0; i < orgData.length; i++) {
            orgData[i].children = root.filter((it: any) => it.orgId == orgData[i].orgId);
            orgData[i].leafNode = orgData[i].children?.length == 0;

            if (orgData[i].parentOrgId == shastaId) {
                shastaData.push(orgData[i])
            }
        }

        for (let i = 0; i < shastaData.length; i++) {
            if (shastaData[i].orgTypeId == CONSTANT.LEVEL_TYPE.MSP.ID) {
                shastaData[i].children = orgData.filter((it: any) => it.parentOrgId == shastaData[i].orgId);
                shastaData[i].leafNode = shastaData[i].children?.length == 0;
            }
        }

        return shastaData;

    }
}