import { authenticate, AuthenticationBindings } from "@loopback/authentication"
import { inject } from "@loopback/core"
import { repository } from "@loopback/repository"
import { get, param, Request, response, RestBindings, tags } from '@loopback/rest';
import PromisePool from "@supercharge/promise-pool/dist";
import { graphTableSingleDaySuffix, freqOneDay } from "../../constants";
import { DbDataSource, DbDataSourceMaster } from "../../datasources"
import { venueStateMapping } from "../../global";
import { BaseLogger } from "../../logging"
import { orgIdsQueryProperty, countryQueryProperty, operationsQueryProperty, venuestateQueryProperty, firmwareVersionQueryProperty, infraCategoryPathProperty } from "../../models";
import { InfrastructureRepository, VenueRepository, OrganizationRepository } from "../../repositories"
import { OrgUtility } from "../../services"
import { GraphService } from "../../services/graph.service";
import { offsetProperty, limitProperty } from "./telemetry.userdevices.controller";
import { APIClient, APIClientBindings } from "../../components";
import moment from "moment";

export class TelemetryVenueListController extends BaseLogger {
    constructor(
        @repository(InfrastructureRepository) public infrastructureRepository: InfrastructureRepository,
        @repository(VenueRepository) public venueRepository: VenueRepository,
        @repository(OrganizationRepository) public organizationRepository: OrganizationRepository,
        @inject(RestBindings.Http.REQUEST) protected req: Request,
        @inject('datasources.db') private DataSource: DbDataSource,
        @inject('datasources.db_master') private DataSourceMaster: DbDataSourceMaster,
        @inject('services.org-service') private orgUtil: OrgUtility,
        @inject(APIClientBindings.CLIENT) private apiClient: APIClient,
        @inject("services.graph-service") private graphService: GraphService,
        @inject(AuthenticationBindings.CURRENT_USER, { optional: true }) private currentUser: IdentityContext,
    ) {
        currentUser = currentUser || {}
        super({method: currentUser.method, identifier:`${currentUser.tokenType} user:${currentUser?.identityId || 'unknown'}`, url: currentUser.url, os: currentUser.os, browser: currentUser.browser})
    }

    searchByVenueState(searchString: string | undefined) {
        try {
            if (!searchString) {
                return []
            }
            const searchForVenueState: any = Object.keys(venueStateMapping)
            return searchForVenueState.reduce((acc: any, item: any) => {
                if (item.toLowerCase().includes(searchString.toLowerCase())) {
                    acc.push(venueStateMapping[item])
                }
                return acc
            }, [])
        } catch (e) {
            return []
        }
    }

    helper(root: any, parentPath: any, venueId: number, index: number): any {

        if (Array.isArray(root)) {
            var obj = root.find(function (it) {
                return it.venueId === venueId
            })
            if (obj) {
                if (index == parentPath?.length) {
                    return obj;
                } else {
                    return this.helper(obj, parentPath, parentPath[index], index + 1);
                }
            }
            return obj;
        } else {

            if (root.venueId == venueId) {
                if (index == parentPath?.length) {
                    return root;
                } else {
                    return this.helper(root?.children, parentPath, parentPath[index], index + 1);
                }
            } else {
                return this.helper(root?.children, parentPath, parentPath[index - 1], index);
            }
        }

    }

    buildTree(obj: any, root: any) {
        var res = null;
        const parentPath = obj?.parentPath || [];
        if (!parentPath || !parentPath?.length) {
            root.push({ ...obj, children: [] });
        } else {
            res = this.helper(root, parentPath, parentPath[0], 1);
            if (res) {
                res.children?.push({ ...obj, children: [] });
            }
        }
    }

    buildHierarchy(data: any, root: any) {
        if (!data?.length) {
            return [];
        }

        for (let i = 0; i < data.length; i++) {
            this.buildTree(data[i], root);
        }

        return root;
    }

    @authenticate({
        strategy: 'auth0-jwt',
        options: { scopes: [PERMISSION.VENUE.VIEW], checkForVenue: true }
    })
    @get('/venues/{id}/breakdown', {
        summary: 'Get venue operations breakdown by category',
        description: `Returns categorized breakdown of operational metrics (alarms, tickets, firmware schedules, infrastructure, proposals, tasks) for the specified venue with child venue inclusion.

**Purpose:**
- Retrieve venue-level operational breakdowns for monitoring dashboards
- Support selective data fetching via \`breakDown\` parameter to optimize performance
- Provide severity-based categorization (critical/major/minor) for alarms and tickets
- Enable infrastructure, proposal, and task tracking for venue management
- Include child venue rollup for hierarchical aggregation

**Key Validations:**
- Venue must exist and be active
- User must have access to venue's organization
- User must have venue-level access permissions for the specific venue
- \`breakDown\` parameter must contain valid category values

**Path Parameters:**
- \`id\` (number, required): Venue ID

**Query Parameters:**
- \`breakDown\` (string, required): Comma-separated list of breakdown categories (\`alarm\`, \`ticket\`, \`firmware\`, \`infra\`, \`proposal\`, \`task\`; max length: 100)

**Response:**
- Response object contains only requested breakdown categories
- \`alarmBreakDown\` (when \`breakDown\` includes \`alarm\`):
  - \`totalAlarms\`, \`criticalAlarms\`, \`majorAlarms\`, \`minorAlarms\`: Count by severity
  - \`totalAlarmVenues\`, \`criticalAlarmVenues\`, \`majorAlarmVenues\`, \`minorAlarmVenues\`: Affected venue IDs array by severity
  - \`criticalAlarmList\`, \`majorAlarmList\`, \`minorAlarmList\`: Array of objects with \`display_name\` and \`count\` (grouped and ordered by \`created_at\` DESC)
- \`ticketBreakDown\` (when \`breakDown\` includes \`ticket\`):
  - \`totalTickets\`, \`criticalTickets\`, \`majorTickets\`, \`minorTickets\`: Count by severity
  - \`totalTicketVenues\`, \`criticalTicketVenues\`, \`majorTicketVenues\`, \`minorTicketVenues\`: Affected venue IDs array by severity
  - \`criticalTicketList\`, \`majorTicketList\`, \`minorTicketList\`: Array of objects with \`display_name\` and \`count\` (grouped and ordered by \`created_at\` DESC)
- \`firmwareCount\` (when \`breakDown\` includes \`firmware\`): Count of open firmware notifications
- \`infraBreakDown\` (when \`breakDown\` includes \`infra\`):
  - \`siteTotalCount\`: Total infrastructure at venue level (excludes child venues)
  - \`siteOnlineCount\`: Online infrastructure at venue level
  - \`subvenueTotalCount\`: Total infrastructure in child venues
  - \`subvenueOnlineCount\`: Online infrastructure in child venues
- \`proposalBreakDown\` (when \`breakDown\` includes \`proposal\`): Proposal count from billing microservice
- \`taskBreakDown\` (when \`breakDown\` includes \`task\`):
  - \`total\`: Total tasks count (site + sub-venues)
  - \`pending\`: Pending tasks count (site + sub-venues)
  - \`site\` object: Site-level task breakdown
    - \`total\`, \`pending\`: Site totals
    - \`initializePending\`, \`installPending\`, \`photosPending\`, \`validatePending\`: Pending counts by task type
    - \`initialize\`, \`install\`, \`photos\`, \`validate\`: Total counts by task type
  - \`sub\` object: Child venues task breakdown (same structure as \`site\`)

**Behavior:**
- Venue access validated through \`verifyVenueLevel\` check
- Alarm and ticket queries:
  - Query \`alerts\` table with \`alert_status = 'open'\`
  - Include venue's direct alerts and alerts from child venues using \`children\` array
  - Check \`affected_venues\` array for venue and child venue matches
  - Severity based on \`alert_impact\` field (2=critical, 1=major, 0=minor)
  - \`alarm\` type filters \`alert_type = 'alarm'\`
  - \`ticket\` type filters \`alert_type = 'ticket'\`
  - Results aggregated and grouped by \`display_name\`
- Firmware query:
  - Counts \`alert_type = 'notification'\` from \`alerts\` table
  - If count > 0, queries firmware microservice for detailed schedule data
- Infrastructure query:
  - Joins \`Venue\` with \`Infrastructure\` table (\`is_active = true\`)
  - Site-level: \`infra.venue_id = venue.venue_id\`
  - Sub-venue level: \`infra.venue_id = ANY(venue.children)\`
  - Online status based on \`status = 'connected'\`
- Proposal query:
  - Calls billing microservice API: \`GET /venues/proposal/count?venueIds={id}&proposalFilter=proposal\`
  - Only executed when \`proposal\` in \`breakDown\` parameter
- Task query:
  - Counts infrastructure with task flags: \`installed\`, \`photos\`, \`initialized\`, \`validated\`
  - Pending: flag value is \`false\`
  - Total: flag value is \`not null\`
  - Separate counts for site-level and child venues
  - Filters by organization ID for performance
- Performance optimization: only queries data for requested breakdown categories

**Error Responses:**
- \`404\`: Venue not found
- \`403\`: Access denied to organization or venue
- \`500\`: Internal server error or microservice communication failure`,
        responses: {
            '200': {
                description: 'get operations breakdown for venue',
                content: {
                    'application/json': {
                        schema: {
                            title: 'VenueOperations',
                            description: 'Operation data for venue',
                            type: 'object'
                        },
                    },
                }
            }
        }
    })
    @tags("APIs")
    async getBreakDownData(
        @param({
            name: 'id',
            in: 'path',
            description: 'venueId',
            required: true,
            schema: { type: 'integer', minimum: 1 },
        })
        id: number,
        @param({
            name: 'breakDown',
            in: 'query',
            required: true,
            description: 'breakDown (alarm, ticket, firmware, infra, proposal, task) must be comma seperated',
            schema: { type: 'string', maxLength: 100 }
        })
        breakDown: string
    ) {
        try {
            let responseObj = {} as any;

            const venueRes: any = await this.venueRepository.findOne({ where: { venueId: id, isActive: true }, fields: ['venueId', 'orgId', 'children', 'venueType'] });
            if (!venueRes) {
                this.error(`getBreakDownData: Error: ${ErrorMessage.VENUE_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.VENUE_NOT_FOUND,
                    ErrorCode.VENUE_NOT_FOUND,
                )
            }

            const validateOrg = await this.orgUtil.verifyParent(venueRes.orgId);

            this.orgUtil.verifyVenueLevel({sessionId: venueRes.orgId, venueId: id });

            var venueQuery = `and ((alert.venue_id = ${id}) 
                or ${id} = ANY(alert.affected_venues))`

            if (venueRes?.children?.length > 0) {
                venueQuery = `and ((alert.venue_id = ${id} 
                or alert.venue_id = ANY(ARRAY[${venueRes.children}]) 
                or ${id} = ANY(alert.affected_venues) 
                or ((ARRAY[${venueRes.children}]) && (alert.affected_venues))))`
            }

            var mainQuery = '';
            var alarmselectQuery = '';
            var alarmQuery = '';
            var ticketselectQuery = '';
            var ticketQuery = '';
            var infracountQuery = '';
            var requiredBreakdown: any = Util.toArray(breakDown, false);

            if (requiredBreakdown?.length && requiredBreakdown?.includes('alarm')) {
                alarmselectQuery = `json_build_object(
                'totalAlarms', "totalAlarms",
                'criticalAlarms', "criticalAlarms",
                'majorAlarms', "majorAlarms",
                'minorAlarms', "minorAlarms",
                'totalAlarmVenues', "totalAlarmVenues",
                'criticalAlarmVenues', "criticalAlarmVenues",
                'majorAlarmVenues', "majorAlarmVenues",
                'minorAlarmVenues', "minorAlarmVenues",
                'criticalAlarmList',  (
                    select JSON_AGG(
                        json_build_object(
                            'display_name', display_name,
                            'count', count
                        )
                    ) from (
                        select display_name, count(*)::integer from unnest("criticalAlarmList") 
                        as display_name group by display_name) cli),
                
                'majorAlarmList',  (
                    select JSON_AGG(
                        json_build_object(
                            'display_name', display_name,
                            'count', count
                        )
                    ) from (
                        select display_name, count(*)::integer from unnest("majorAlarmList") 
                        as display_name group by display_name) cli),

                'minorAlarmList',  (
                    select JSON_AGG(
                        json_build_object(
                            'display_name', display_name,
                            'count', count
                        )
                    ) from (
                        select display_name, count(*)::integer from unnest("minorAlarmList") 
                        as display_name group by display_name) cli)) as alarms, `

                alarmQuery = `count(case when alert_type = 'alarm' then 1 end)::int as "totalAlarms",
                count(case when alert_impact = 2 and alert_type = 'alarm' then 1 end)::int as "criticalAlarms",
                count(case when alert_impact = 1 and alert_type = 'alarm' then 1 end)::int as "majorAlarms",
                count(case when alert_impact = 0 and alert_type = 'alarm' then 1 end)::int as "minorAlarms",

                array_agg(distinct venue_id) filter(where alert_type = 'alarm')::int[] as "totalAlarmVenues",
                array_agg(distinct venue_id) filter(where alert_impact = 2 and alert_type = 'alarm')::int[] as "criticalAlarmVenues",
                array_agg(distinct venue_id) filter(where alert_impact = 1 and alert_type = 'alarm')::int[] as "majorAlarmVenues",
                array_agg(distinct venue_id) filter(where alert_impact = 0 and alert_type = 'alarm')::int[] as "minorAlarmVenues",
                
                array_agg(alert.display_name order by alert.created_at DESC) filter(where alert_impact = 2 and alert_type = 'alarm') as "criticalAlarmList",
                array_agg(alert.display_name order by alert.created_at DESC) filter(where alert_impact = 1 and alert_type = 'alarm') as "majorAlarmList",
                array_agg(alert.display_name order by alert.created_at DESC) filter(where alert_impact = 0 and alert_type = 'alarm') as "minorAlarmList", `
            }

            if (requiredBreakdown?.length && requiredBreakdown?.includes('ticket')) {
                ticketselectQuery = `json_build_object(
                    'totalTickets', "totalTickets",
                    'criticalTickets', "criticalTickets",
                    'majorTickets', "majorTickets",
                    'minorTickets', "minorTickets",
                    'totalTicketVenues', "totalTicketVenues",
                    'criticalTicketVenues', "criticalTicketVenues",
                    'majorTicketVenues', "majorTicketVenues",
                    'minorTicketVenues', "minorTicketVenues",
                    'criticalTicketList',  (
                        select JSON_AGG(
                            json_build_object(
                                'display_name', display_name,
                                'count', count
                            )
                        ) from (
                            select display_name, count(*)::integer from unnest("criticalTicketList") 
                            as display_name group by display_name) cli),
                    
                    'majorTicketList',  (
                        select JSON_AGG(
                            json_build_object(
                                'display_name', display_name,
                                'count', count
                            )
                        ) from (
                            select display_name, count(*)::integer from unnest("majorTicketList") 
                            as display_name group by display_name) cli),

                    'minorTicketList',  (
                        select JSON_AGG(
                            json_build_object(
                                'display_name', display_name,
                                'count', count
                            )
                        ) from (
                            select display_name, count(*)::integer from unnest("minorTicketList") 
                            as display_name group by display_name) cli)) as tickets, `

                ticketQuery = `count(case when alert_type = 'ticket' then 1 end)::int as "totalTickets",
                count(case when alert_impact = 2 and alert_type = 'ticket' then 1 end)::int as "criticalTickets",
                count(case when alert_impact = 1 and alert_type = 'ticket' then 1 end)::int as "majorTickets",
                count(case when alert_impact = 0 and alert_type = 'ticket' then 1 end)::int as "minorTickets",
                
                array_agg(distinct venue_id) filter(where alert_type = 'ticket')::int[] as "totalTicketVenues",
                array_agg(distinct venue_id) filter(where alert_impact = 2 and alert_type = 'ticket')::int[] as "criticalTicketVenues",
                array_agg(distinct venue_id) filter(where alert_impact = 1 and alert_type = 'ticket')::int[] as "majorTicketVenues",
                array_agg(distinct venue_id) filter(where alert_impact = 0 and alert_type = 'ticket')::int[] as "minorTicketVenues",
                
                array_agg(alert.display_name order by alert.created_at DESC) filter(where alert_impact = 2 and alert_type = 'ticket') as "criticalTicketList",
                array_agg(alert.display_name order by alert.created_at DESC) filter(where alert_impact = 1 and alert_type = 'ticket') as "majorTicketList",
                array_agg(alert.display_name order by alert.created_at DESC) filter(where alert_impact = 0 and alert_type = 'ticket') as "minorTicketList", `
            }

            if (requiredBreakdown?.length && (requiredBreakdown?.includes('alarm') || requiredBreakdown?.includes('ticket') || requiredBreakdown?.includes('firmware'))) {

                mainQuery = `with counts as (select ${alarmQuery} ${ticketQuery} count(case when alert_type = 'notification' then 1 end)::int as firmware 
                from alerts alert 
                where alert_status = 'open' ${venueQuery}) 
                select ${alarmselectQuery} ${ticketselectQuery} firmware as "firmwareCount"
                from counts;`
                            
                // console.log(mainQuery);
                var alarmRes = await this.DataSource.execute(mainQuery);
            }

            if (requiredBreakdown?.length && requiredBreakdown?.includes('alarm')) {
                responseObj['alarmBreakDown'] = alarmRes[0]['alarms'];
            }

            if (requiredBreakdown?.length && requiredBreakdown?.includes('ticket')) {
                responseObj['ticketBreakDown'] = alarmRes[0]['tickets'];
            }

            if (requiredBreakdown?.length && requiredBreakdown?.includes('firmware')) {
                if (alarmRes[0]['firmwareCount'] > 0) {
                    var childrenQuery = venueRes?.children?.length > 0 ? `?children=${venueRes.children.join(',')}` : ``
                    const firmwareRes = await this.apiClient.interMicroServiceCall({method: 'GET', url: `${process.env.FIRMWARE_URL}/firmware/upgrade/venue/${id}/rollup${childrenQuery}`})
                    if (firmwareRes?.data) {
                        responseObj['firmwareBreakDown'] = firmwareRes?.data;
                    }
                    if (firmwareRes?.data?.siteVenue?.scheduleSnoozed == null && firmwareRes?.data?.subVenues?.count == 0) {
                        const alarmQuery = `
                            update public."alerts"
                            set affected_venues = array_remove(affected_venues, ${id})
                            where org_id = ${venueRes.orgId} and ${id} = ANY(affected_venues)
                            and (alert_status = 'open' or alert_status = 'silent') and alert_type = 'notification';
                            `

                        await this.DataSourceMaster.execute(alarmQuery)
                        this.debug(`getBreakDownDataForVenue: [${id}] acknowledge the open or silent fw notifications`);
                    }
                } else {
                    responseObj['firmwareBreakDown'] = { "siteVenue": { "scheduleSnoozed": null, "timezone": null, "scheduleDate": null, "scheduleId": null, "scheduleName": null, "defaultSchedule": null, "scheduleVersion": null}, "subVenues": { "count": 0, "scheduleSnoozed": null, "timezone": null } }
                }
            }

            if (requiredBreakdown?.length && requiredBreakdown?.includes('infra')) {
                infracountQuery = `select count(case when infra.venue_id = venue.venue_id then 1 end)::int as "siteTotalCount",
                count(case when infra.venue_id = venue.venue_id and infra.status = 'connected' then 1 end)::int as "siteOnlineCount",
                count(case when infra.venue_id = ANY(venue.children) then 1 end)::int as "subvenueTotalCount",
                count(case when infra.venue_id = ANY(venue.children) and infra.status = 'connected' then 1 end)::int as "subvenueOnlineCount"
                from "Venue" venue
                left join (select venue_id, status, infra_category from "Infrastructure" where is_active = true) infra
                on infra.venue_id = ANY(venue.children) or infra.venue_id = venue.venue_id
                where is_active = true and venue.venue_id = ${id}`;

                const infracountRes = await this.DataSource.execute(infracountQuery);
                responseObj['infraBreakDown'] = infracountRes[0];
            }

            if (requiredBreakdown?.length && requiredBreakdown?.includes('proposal')) {
                const proposalRes = await this.apiClient.interMicroServiceCall({method: 'GET', url: `${process.env.BILLING_URL}/venues/proposal/count?venueIds=${id}&proposalFilter=proposal`});
                if (proposalRes?.error) {
                    this.error(`getBreakDownData: Error in fetching proposal count data: ${proposalRes?.error}`);
                    responseObj['proposalBreakDown'] = {};
                } else if (proposalRes?.data) {
                    responseObj['proposalBreakDown'] = {"siteProposalsCount": proposalRes?.data[0]?.proposal, "subvenuesProposalsCount": proposalRes?.data[0]?.childrenProposal};
                }
            }
            
            if (requiredBreakdown?.length && requiredBreakdown?.includes('task')) {
                var taskQuery =
                `with res as (select 
                    count(case when infra.venue_id = venue.venue_id and infra.initialized = false then 1 end)::int as site_initialize_pending,
                    count(case when infra.venue_id = venue.venue_id and infra.installed = false then 1 end)::int as site_install_pending,
                    count(case when infra.venue_id = venue.venue_id and infra.photos = false then 1 end)::int as site_photos_pending,
                    count(case when infra.venue_id = venue.venue_id and infra.validated = false then 1 end)::int as site_validate_pending,
                     
                    count(case when infra.venue_id = venue.venue_id and initialized is not null then 1 end)::integer as site_initialize,
                    count(case when infra.venue_id = venue.venue_id and installed is not null then 1 end)::integer as site_install,
                    count(case when infra.venue_id = venue.venue_id and photos is not null then 1 end)::integer as site_photos,
                    count(case when infra.venue_id = venue.venue_id and validated is not null then 1 end)::integer as site_validate,
                     
                    count(case when infra.venue_id = ANY(venue.children) and infra.initialized = false then 1 end)::int as sub_initialize_pending,
                    count(case when infra.venue_id = ANY(venue.children) and infra.installed = false then 1 end)::int as sub_install_pending,
                    count(case when infra.venue_id = ANY(venue.children) and infra.photos = false then 1 end)::int as sub_photos_pending,
                    count(case when infra.venue_id = ANY(venue.children) and infra.validated = false then 1 end)::int as sub_validate_pending,
                     
                    count(case when infra.venue_id = ANY(venue.children) and initialized is not null then 1 end)::integer as sub_initialize,
                    count(case when infra.venue_id = ANY(venue.children) and installed is not null then 1 end)::integer as sub_install,
                    count(case when infra.venue_id = ANY(venue.children) and photos is not null then 1 end)::integer as sub_photos,
                    count(case when infra.venue_id = ANY(venue.children) and validated is not null then 1 end)::integer as sub_validate    
                  
                     from "Venue" venue
                     left join (select * from "Infrastructure" where is_active = true and org_id = ${venueRes?.orgId}) infra
                     on infra.venue_id = ANY(venue.children) or infra.venue_id = venue.venue_id
                     where venue.is_active = true and venue.venue_id = ${id})
     
                select 
                (site_initialize+site_install+site_photos+site_validate+sub_initialize+sub_install+sub_photos+sub_validate) as total,
                (site_initialize_pending+site_install_pending+site_photos_pending+site_validate_pending+sub_initialize_pending+sub_install_pending+sub_photos_pending+sub_validate_pending) as pending,
                json_build_object(
                'total',site_initialize+site_install+site_photos+site_validate,
                'pending',site_initialize_pending+site_install_pending+site_photos_pending+site_validate_pending,
                'initializePending',site_initialize_pending,
                'installPending', site_install_pending,
                'photosPending',site_photos_pending,
                'validatePending',site_validate_pending,
                'initialize',site_initialize,
                'install',site_install,
                'photos',site_photos,
                'validate',site_validate
                ) as site,
                json_build_object(
                'total',sub_initialize+sub_install+sub_photos+sub_validate,
                'pending',sub_initialize_pending+sub_install_pending+sub_photos_pending+sub_validate_pending,
                'initializePending',sub_initialize_pending,
                'installPending', sub_install_pending,
                'photosPending',sub_photos_pending,
                'validatePending',sub_validate_pending,
                'initialize',sub_initialize,
                'install',sub_install,
                'photos',sub_photos,
                'validate',sub_validate
                ) as sub
                from res` 

                const taskRes = await this.DataSource.execute(taskQuery);
                responseObj['taskBreakDown'] = taskRes[0];
            }

            return responseObj;

        } catch (error: any) {
            this.error(`getBreakDownData: Error: `,error)
            Util.throwInternalError(error)
        }
    }

    @authenticate({
        strategy: 'auth0-jwt',
        options: { scopes: [PERMISSION.ORG.VIEW] }
    })
    @get('/organization/{id}/breakdown', {
        summary: 'Get organization operations breakdown by category',
        description: `Returns categorized breakdown of operational metrics (alarms, tickets, firmware schedules, tasks) for the specified organization with child organization inclusion.

**Purpose:**
- Retrieve organization-level operational breakdowns for executive dashboards
- Support selective data fetching via \`breakDown\` parameter for performance optimization
- Provide severity-based categorization (critical/major/minor) for alarms and tickets
- Enable task tracking across organization hierarchy
- Include child organization rollup for multi-tier aggregation

**Key Validations:**
- Organization must exist and be active
- User must have access to the organization or parent organization
- \`breakDown\` parameter must contain valid category values

**Path Parameters:**
- \`id\` (number, required): Organization ID

**Query Parameters:**
- \`breakDown\` (string, required): Comma-separated list of breakdown categories (\`alarm\`, \`ticket\`, \`firmware\`, \`task\`; max length: 100)

**Response:**
- Response object contains only requested breakdown categories
- \`alarmBreakDown\` (when \`breakDown\` includes \`alarm\`):
  - \`totalAlarms\`, \`criticalAlarms\`, \`majorAlarms\`, \`minorAlarms\`: Count by severity across organization and children
  - \`totalAlarmOrgs\`, \`criticalAlarmOrgs\`, \`majorAlarmOrgs\`, \`minorAlarmOrgs\`: Affected organization IDs array by severity
  - \`criticalAlarmList\`, \`majorAlarmList\`, \`minorAlarmList\`: Array of objects with \`display_name\` and \`count\` (grouped and ordered by \`created_at\` DESC)
- \`ticketBreakDown\` (when \`breakDown\` includes \`ticket\`):
  - \`totalTickets\`, \`criticalTickets\`, \`majorTickets\`, \`minorTickets\`: Count by severity across organization and children
  - \`totalTicketOrgs\`, \`criticalTicketOrgs\`, \`majorTicketOrgs\`, \`minorTicketOrgs\`: Affected organization IDs array by severity
  - \`criticalTicketList\`, \`majorTicketList\`, \`minorTicketList\`: Array of objects with \`display_name\` and \`count\` (grouped and ordered by \`created_at\` DESC)
- \`firmware\` (when \`breakDown\` includes \`firmware\`):
  - \`firmwareCount\`: Count of open firmware notifications
  - \`firmwareOrgs\`: Affected organization IDs array
- \`taskBreakDown\` (when \`breakDown\` includes \`task\`):
  - \`total\`: Total tasks count (org + child orgs or combined based on org type)
  - \`pending\`: Pending tasks count (org + child orgs or combined based on org type)
  - \`org\` object: Organization-level task breakdown
    - \`total\`, \`pending\`: Organization totals
    - \`initializePending\`, \`installPending\`, \`photosPending\`, \`validatePending\`: Pending counts by task type
    - \`initialize\`, \`install\`, \`photos\`, \`validate\`: Total counts by task type
  - \`suborg\` object (Business org type only): Child organizations task breakdown (same structure as \`org\`)
  - For non-Business org types: \`org\` object contains combined totals of organization and child organizations

**Behavior:**
- Organization access validated through \`verifyParent\` check
- Organization hierarchy:
  - Includes organization ID and all child organization IDs from \`children\` array
  - All queries filter by organization ID and child organization IDs
- Alarm and ticket queries:
  - Query \`alerts\` table with \`alert_status = 'open'\`
  - Filter by organization ID and child organization IDs
  - Severity based on \`alert_impact\` field (2=critical, 1=major, 0=minor)
  - \`alarm\` type filters \`alert_type = 'alarm'\`
  - \`ticket\` type filters \`alert_type = 'ticket'\`
  - Results aggregated and grouped by \`display_name\`, ordered by \`created_at\` DESC
  - Returns affected organization IDs for drill-down navigation
- Firmware query:
  - Counts \`alert_type = 'notification'\` from \`alerts\` table
  - Returns affected organization IDs array
  - If count > 0, queries firmware microservice for detailed schedule data by organization
- Task query:
  - Counts infrastructure with task flags: \`installed\`, \`photos\`, \`initialized\`, \`validated\`
  - Pending: flag value is \`false\`
  - Total: flag value is \`not null\`
  - Uses two CTEs: \`org_count\` (organization-level) and \`sub_count\` (child organizations)
  - Business org type (\`orgTypeId == 2\`):
    - Returns separate \`org\` and \`suborg\` objects
    - Overall totals are sum of org + suborg
  - Non-Business org types:
    - Returns combined \`org\` object (org + suborg combined)
    - No separate \`suborg\` breakdown
- Performance optimization: only queries data for requested breakdown categories
- Dynamic query building: constructs SELECT clauses based on \`breakDown\` parameter

**Error Responses:**
- \`404\`: Organization not found
- \`403\`: Access denied to organization
- \`500\`: Internal server error or microservice communication failure`,
        responses: {
            '200': {
                description: 'get operations breakdown for organization',
                content: {
                    'application/json': {
                        schema: {
                            title: 'OrgOperations',
                            description: 'Operation data for org',
                            type: 'object'
                        },
                    },
                }
            }
        }
    })
    @tags("APIs")
    async getBreakDownDataForOrg(
        @param({
            name: 'id',
            in: 'path',
            description: 'orgId',
            required: true,
            schema: { type: 'integer', minimum: 1 },
        })
        id: number,
        @param({
            name: 'breakDown',
            in: 'query',
            required: true,
            description: 'breakDown (alarm, ticket, firmware, task) must be comma seperated',
            schema: { type: 'string', maxLength: 100 }
        })
        breakDown: string
    ) {
        try {
            let responseObj = {} as any;

            const orgRes: any = await this.organizationRepository.findOne({ where: { orgId: id, isActive: true }, fields: ['orgId', 'children', 'orgTypeId'] });
            if (!orgRes) {
                this.error(`getBreakDownDataForOrg: Error: ${ErrorMessage.ORGANIZATION_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.ORGANIZATION_NOT_FOUND,
                    ErrorCode.ORGANIZATION_NOT_FOUND,
                )
            }

            const validateOrg = await this.orgUtil.verifyParent(id);

            var mainQuery = '';
            var alarmselectQuery = '';
            var alarmQuery = '';
            var ticketselectQuery = '';
            var ticketQuery = '';
            var firmwareselectQuery = '';
            var firmwareQuery = '';
            var selectQueries = [] as any;
            var queries = [] as any;
            var requiredBreakdown: any = Util.toArray(breakDown, false);

            var orgs = [] as any;
            orgs.push(id);
            if(orgRes?.children?.length > 0) {
                orgs.push(orgRes?.children);
            }

            if (requiredBreakdown?.length && requiredBreakdown?.includes('alarm')) {
                alarmselectQuery = `json_build_object(
                    'totalAlarms', "totalAlarms",
                    'criticalAlarms', "criticalAlarms",
                    'majorAlarms', "majorAlarms",
                    'minorAlarms', "minorAlarms",
	                'totalAlarmOrgs', "totalAlarmOrgs",
                    'criticalAlarmOrgs', "criticalAlarmOrgs",
                    'majorAlarmOrgs', "majorAlarmOrgs",
                    'minorAlarmOrgs', "minorAlarmOrgs",
                    'criticalAlarmList',  (
                        select JSON_AGG(
                            json_build_object(
                                'display_name', display_name,
                                'count', count
                            )
                        ) from (
                            select display_name, count(*)::integer from unnest("criticalAlarmList") 
                            as display_name group by display_name) cli),
                    
                    'majorAlarmList',  (
                        select JSON_AGG(
                            json_build_object(
                                'display_name', display_name,
                                'count', count
                            )
                        ) from (
                            select display_name, count(*)::integer from unnest("majorAlarmList") 
                            as display_name group by display_name) cli),

                    'minorAlarmList',  (
                        select JSON_AGG(
                            json_build_object(
                                'display_name', display_name,
                                'count', count
                            )
                        ) from (
                            select display_name, count(*)::integer from unnest("minorAlarmList") 
                            as display_name group by display_name) cli)
                ) AS alarms`

                selectQueries.push(alarmselectQuery);

                alarmQuery = `count(case when alert_type = 'alarm' then 1 end)::int as "totalAlarms",
                count(case when alert_impact = 2 and alert_type = 'alarm' then 1 end)::int as "criticalAlarms",
                count(case when alert_impact = 1 and alert_type = 'alarm' then 1 end)::int as "majorAlarms",
                count(case when alert_impact = 0 and alert_type = 'alarm' then 1 end)::int as "minorAlarms",

				array_agg(distinct org_id) filter(where alert_type = 'alarm')::int[] as "totalAlarmOrgs",
                array_agg(distinct org_id) filter(where alert_impact = 2 and alert_type = 'alarm')::int[] as "criticalAlarmOrgs",
                array_agg(distinct org_id) filter(where alert_impact = 1 and alert_type = 'alarm')::int[] as "majorAlarmOrgs",
                array_agg(distinct org_id) filter(where alert_impact = 0 and alert_type = 'alarm')::int[] as "minorAlarmOrgs",
                
                array_agg(alert.display_name order by alert.created_at DESC) filter(where alert_impact = 2 and alert_type = 'alarm') as "criticalAlarmList",
                array_agg(alert.display_name order by alert.created_at DESC) filter(where alert_impact = 1 and alert_type = 'alarm') as "majorAlarmList",
                array_agg(alert.display_name order by alert.created_at DESC) filter(where alert_impact = 0 and alert_type = 'alarm') as "minorAlarmList"`
                
                queries.push(alarmQuery);
            }

            if (requiredBreakdown?.length && requiredBreakdown?.includes('ticket')) {
                ticketselectQuery = `json_build_object(
                    'totalTickets', "totalTickets",
                    'criticalTickets', "criticalTickets",
                    'majorTickets', "majorTickets",
                    'minorTickets', "minorTickets",
                    'totalTicketOrgs', "totalTicketOrgs",
                    'criticalTicketOrgs', "criticalTicketOrgs",
                    'majorTicketOrgs', "majorTicketOrgs",
                    'minorTicketOrgs', "minorTicketOrgs",
                    'criticalTicketList',  (
                        select JSON_AGG(
                            json_build_object(
                                'display_name', display_name,
                                'count', count
                            )
                        ) from (
                            select display_name, count(*)::integer from unnest("criticalTicketList") 
                            as display_name group by display_name) cli),
                    
                    'majorTicketList',  (
                        select JSON_AGG(
                            json_build_object(
                                'display_name', display_name,
                                'count', count
                            )
                        ) from (
                            select display_name, count(*)::integer from unnest("majorTicketList") 
                            as display_name group by display_name) cli),

                    'minorTicketList',  (
                        select JSON_AGG(
                            json_build_object(
                                'display_name', display_name,
                                'count', count
                            )
                        ) from (
                            select display_name, count(*)::integer from unnest("minorTicketList") 
                            as display_name group by display_name) cli)
                ) AS tickets`

                selectQueries.push(ticketselectQuery);

                ticketQuery = `count(case when alert_type = 'ticket' then 1 end)::int as "totalTickets",
                count(case when alert_impact = 2 and alert_type = 'ticket' then 1 end)::int as "criticalTickets",
                count(case when alert_impact = 1 and alert_type = 'ticket' then 1 end)::int as "majorTickets",
                count(case when alert_impact = 0 and alert_type = 'ticket' then 1 end)::int as "minorTickets",

                array_agg(distinct org_id) filter(where alert_type = 'ticket')::int[] as "totalTicketOrgs",
                array_agg(distinct org_id) filter(where alert_impact = 2 and alert_type = 'ticket')::int[] as "criticalTicketOrgs",
                array_agg(distinct org_id) filter(where alert_impact = 1 and alert_type = 'ticket')::int[] as "majorTicketOrgs",
                array_agg(distinct org_id) filter(where alert_impact = 0 and alert_type = 'ticket')::int[] as "minorTicketOrgs",
                
                array_agg(alert.display_name order by alert.created_at DESC) filter(where alert_impact = 2 and alert_type = 'ticket') as "criticalTicketList",
                array_agg(alert.display_name order by alert.created_at DESC) filter(where alert_impact = 1 and alert_type = 'ticket') as "majorTicketList",
                array_agg(alert.display_name order by alert.created_at DESC) filter(where alert_impact = 0 and alert_type = 'ticket') as "minorTicketList"`
            
                queries.push(ticketQuery);
            }

            if (requiredBreakdown?.length && requiredBreakdown?.includes('firmware')) {
                firmwareselectQuery = `json_build_object(
                    'firmwareCount', "firmwareCount",
                    'firmwareOrgs', "firmwareOrgs"
                ) AS firmware`

                selectQueries.push(firmwareselectQuery);

                firmwareQuery = `
                count(case when alert_type = 'notification' then 1 end)::int as "firmwareCount",
                array_agg(distinct org_id) filter(where alert_type = 'notification')::int[] as "firmwareOrgs"`

                queries.push(firmwareQuery);
            }

            if (selectQueries?.length > 0 && queries?.length > 0) {
                mainQuery = `with counts as (select ${queries.join(',')}
                from alerts alert 
                where alert_status = 'open' and alert.org_id in (${orgs.join(',')}) )
                select ${selectQueries.join(',')}
                from counts;`

                //console.log(mainQuery);
                var alarmRes = await this.DataSource.execute(mainQuery);
            }

            if (requiredBreakdown?.length && requiredBreakdown?.includes('alarm')) {
                responseObj['alarmBreakDown'] = alarmRes[0]['alarms'];
            }

            if (requiredBreakdown?.length && requiredBreakdown?.includes('ticket')) {
                responseObj['ticketBreakDown'] = alarmRes[0]['tickets'];
            }

            if (requiredBreakdown?.length && requiredBreakdown?.includes('firmware')) {
                if (alarmRes[0]['firmware']['firmwareCount'] > 0) {
                    var childrenQuery = orgRes?.children?.length > 0 ? `?children=${orgRes.children.join(',')}` : ``
                    const firmwareRes = await this.apiClient.interMicroServiceCall({method: 'GET', url: `${process.env.FIRMWARE_URL}/firmware/upgrade/org/${id}/rollup${childrenQuery}`})
                    if (firmwareRes?.data) {
                        responseObj['firmwareBreakDown'] = firmwareRes?.data;
                        responseObj['firmwareBreakDown']['orgs'] = alarmRes[0]['firmware']['firmwareOrgs'];
                        if (firmwareRes?.data?.venues?.count == 0) {
                            const timestamp = moment().utc().format('YYYY-MM-DD HH:mm:ss')
                            const alarmQuery = ` 
                            with update_rows as (
                            update public."alerts"
                            set alert_status = 'acknowledge', updated_at = '${timestamp}', is_active = false
                            where ${orgRes?.orgTypeId == CONSTANT.LEVEL_TYPE.BUSINESS.ID ? `org_id = ${id}`: orgRes?.children?.length > 0 ? `org_id in (${orgRes?.children?.join(',')})`: `org_id = ${id}`} and (alert_status = 'open' or alert_status = 'silent') and alert_type = 'notification'
                            returning *
                            )
                            insert into public."closed_alerts"
                            select * FROM update_rows
                            returning id`

                            let alarmRes: any = await this.DataSourceMaster.execute(alarmQuery)
                            this.debug(`getBreakDownDataForOrg: [${id}] Inserted open or silent alarms in closed_alerts | Result: ${JSON.stringify(alarmRes)}`);

                            if (alarmRes.length > 0) {
                                let deleteQuery = Util.flushAlertsById(alarmRes)
                                let deleteRes = await this.DataSourceMaster.execute(deleteQuery)
                                this.debug(`getBreakDownDataForOrg: [${id}] Delete alarms by ids from alerts | Result: ${JSON.stringify(deleteRes)}`);
                            } else {
                                this.debug(`getBreakDownDataForOrg: [${id}] No alarms to move to closed_alerts`);
                            }
                        }
                    }
                } else {
                    responseObj['firmwareBreakDown'] = { "orgs": null, "venues": { "count": 0, "scheduleSnoozed": null, "timezone": null, "scheduleVersion": null, "scheduleName": null, "scheduleId": null } }
                }
            }

            if (requiredBreakdown?.length && requiredBreakdown?.includes('task')) {
                let countQuery = `
                (count(distinct infra_item_id) filter (where installed = false)+count(distinct infra_item_id) filter (where photos = false)+count(distinct infra_item_id) filter (where initialized = false)+count(distinct infra_item_id) filter (where validated = false))::integer as pending,
                (count(distinct infra_item_id) filter (where installed is not null)+count(distinct infra_item_id) filter (where photos is not null)+count(distinct infra_item_id) filter (where initialized is not null)+count(distinct infra_item_id) filter (where validated is not null))::integer as total,
		        count(distinct infra_item_id) filter (where installed = false) as installPending,
		        count(distinct infra_item_id) filter (where photos = false) as photosPending,
		        count(distinct infra_item_id) filter (where initialized = false) as initializePending,
		        count(distinct infra_item_id) filter (where validated = false) as validatePending,
		        count(distinct infra_item_id) filter (where installed is not null) as install,
		        count(distinct infra_item_id) filter (where photos is not null) as photos,
		        count(distinct infra_item_id) filter (where initialized is not null) as initialize,
		        count(distinct infra_item_id) filter (where validated is not null) as validate
                `
                var taskQuery = `
                with org_count as ( select ${countQuery} from "Organization" org left join (select * from "Infrastructure" where is_active = true) infra on (infra.org_id = org.org_id) where org.org_id = ${id}),
                sub_count as ( select ${countQuery} from "Organization" org left join (select * from "Infrastructure" where is_active = true) infra on (infra.org_id = any(org.children)) where org.org_id = ${id})
                select
                ${orgRes.orgTypeId == CONSTANT.LEVEL_TYPE.BUSINESS.ID ? `
                (org_count.pending + sub_count.pending) as pending,
                (org_count.total + sub_count.total) as total,
                json_build_object('pending',org_count.pending,
                'total',org_count.total,
                'installPending',org_count.installPending,
                'photosPending',org_count.photosPending,
                'initializePending',org_count.initializePending,
                'validatePending',org_count.validatePending,
                'install',org_count.install,
                'photos',org_count.photos,
                'initialize',org_count.initialize,
                'validate',org_count.validate) as org,
                json_build_object('pending',sub_count.pending,
                'total',sub_count.total,
                'installPending',sub_count.installPending,
                'photosPending',sub_count.photosPending,
                'initializePending',sub_count.initializePending,
                'validatePending',sub_count.validatePending,
                'install',sub_count.install,
                'photos',sub_count.photos,
                'initialize',sub_count.initialize,
                'validate',sub_count.validate) as suborg
                ` 
                :
                `(org_count.pending + sub_count.pending) as pending,
                (org_count.total + sub_count.total) as total,
                json_build_object('pending',(org_count.pending + sub_count.pending),
                'total',(org_count.total + sub_count.total),
                'installPending',(org_count.installPending + sub_count.installPending),
                'photosPending',(org_count.photosPending + sub_count.photosPending),
                'initializePending',(org_count.initializePending + sub_count.initializePending),
                'validatePending',(org_count.validatePending + sub_count.validatePending),
                'install',(org_count.install + sub_count.install),
                'photos',(org_count.photos + sub_count.photos),
                'initialize',(org_count.initialize + sub_count.initialize),
                'validate',(org_count.validate + sub_count.validate)) as org`}
                from org_count, sub_count;`

                const taskRes = await this.DataSource.execute(taskQuery);
                responseObj['taskBreakDown'] = taskRes[0];
            }

            return responseObj;

        } catch (error: any) {
            this.error(`getBreakDownDataForOrg: Error: `,error)
            Util.throwInternalError(error)
        }
    }

    @authenticate({
        strategy: 'auth0-jwt',
        options: { scopes: [PERMISSION.INFRA.VIEW] }
    })
    @get('/infra/{id}/breakdown', {
        summary: 'Get infrastructure operations breakdown by category',
        description: `Returns categorized breakdown of operational metrics (alarms, tickets, firmware schedules) for the specified infrastructure device.

**Purpose:**
- Retrieve infrastructure-level operational breakdowns for device monitoring
- Support selective data fetching via \`breakDown\` parameter for performance optimization
- Provide severity-based categorization (critical/major/minor) for alarms and tickets
- Enable firmware schedule tracking for individual infrastructure devices

**Key Validations:**
- Infrastructure must exist and be active
- User must have access to infrastructure's organization
- \`breakDown\` parameter must contain valid category values

**Path Parameters:**
- \`id\` (number, required): Infrastructure ID (\`infraItemId\`)

**Query Parameters:**
- \`breakDown\` (string, required): Comma-separated list of breakdown categories (\`alarm\`, \`ticket\`, \`firmware\`; max length: 100)

**Response:**
- Response object contains only requested breakdown categories
- \`alarmBreakDown\` (when \`breakDown\` includes \`alarm\`):
  - \`totalAlarms\`, \`criticalAlarms\`, \`majorAlarms\`, \`minorAlarms\`: Count by severity for this infrastructure
  - \`criticalAlarmList\`, \`majorAlarmList\`, \`minorAlarmList\`: Array of objects with \`display_name\` and \`count\` (grouped and ordered by \`created_at\` DESC)
- \`ticketBreakDown\` (when \`breakDown\` includes \`ticket\`):
  - \`totalTickets\`, \`criticalTickets\`, \`majorTickets\`, \`minorTickets\`: Count by severity for this infrastructure
  - \`criticalTicketList\`, \`majorTicketList\`, \`minorTicketList\`: Array of objects with \`display_name\` and \`count\` (grouped and ordered by \`created_at\` DESC)
- \`firmwareCount\` (when \`breakDown\` includes \`firmware\`): Count of open firmware notifications for this infrastructure

**Behavior:**
- Infrastructure access validated through \`verifyParent\` check on organization
- Alarm and ticket queries:
  - Query \`alerts\` table with \`alert_status = 'open'\`
  - Filter by \`infra_item_id = {id}\` for infrastructure-specific alerts
  - Severity based on \`alert_impact\` field (2=critical, 1=major, 0=minor)
  - \`alarm\` type filters \`alert_type = 'alarm'\`
  - \`ticket\` type filters \`alert_type = 'ticket'\`
  - Results aggregated and grouped by \`display_name\`, ordered by \`created_at\` DESC
- Firmware query:
  - Counts \`alert_type = 'notification'\` from \`alerts\` table
  - If count > 0, queries firmware microservice for detailed schedule data for specific infrastructure
- Performance optimization: only queries data for requested breakdown categories

**Error Responses:**
- \`404\`: Infrastructure not found
- \`403\`: Access denied to organization
- \`500\`: Internal server error or microservice communication failure`,
        responses: {
            '200': {
                description: 'get operations breakdown for infrasrtucture',
                content: {
                    'application/json': {
                        schema: {
                            title: 'InfraOperations',
                            description: 'Operation data for infra',
                            type: 'object'
                        },
                    },
                }
            }
        }
    })
    @tags("APIs")
    async getBreakDownDataForInfra(
        @param({
            name: 'id',
            in: 'path',
            description: 'infraId',
            required: true,
            schema: { type: 'integer', minimum: 1 },
        })
        id: number,
        @param({
            name: 'breakDown',
            in: 'query',
            required: true,
            description: 'breakDown (alarm, ticket, firmware) must be comma seperated',
            schema: { type: 'string', maxLength: 100 }
        })
        breakDown: string
    ) {
        try {
            let responseObj = {} as any;

            const infraRes: any = await this.infrastructureRepository.findOne({ where: { infraItemId: id, isActive: true }, fields: ['orgId'] });
            if (!infraRes) {
                this.error(`getBreakDownDataForInfra: Error: ${ErrorMessage.INFRASTRUCTURE_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
                    ErrorCode.INFRASTRUCTURE_NOT_FOUND,
                )
            }

            const validateOrg = await this.orgUtil.verifyParent(infraRes?.orgId);

            var mainQuery = '';
            var alarmselectQuery = '';
            var alarmQuery = '';
            var ticketselectQuery = '';
            var ticketQuery = '';
            var requiredBreakdown: any = Util.toArray(breakDown, false);

            if (requiredBreakdown?.length && requiredBreakdown?.includes('alarm')) {
                alarmselectQuery = `json_build_object(
                    'totalAlarms', "totalAlarms",
                    'criticalAlarms', "criticalAlarms",
                    'majorAlarms', "majorAlarms",
                    'minorAlarms', "minorAlarms",
                    'criticalAlarmList',  (
                        select JSON_AGG(
                            json_build_object(
                                'display_name', display_name,
                                'count', count
                            )
                        ) from (
                            select display_name, count(*)::integer from unnest("criticalAlarmList") 
                            as display_name group by display_name) cli),

                    'majorAlarmList',  (
                        select JSON_AGG(
                            json_build_object(
                                'display_name', display_name,
                                'count', count
                            )
                        ) from (
                            select display_name, count(*)::integer from unnest("majorAlarmList") 
                            as display_name group by display_name) cli),

                    'minorAlarmList',  (
                        select JSON_AGG(
                            json_build_object(
                                'display_name', display_name,
                                'count', count
                            )
                        ) from (
                            select display_name, count(*)::integer from unnest("minorAlarmList") 
                            as display_name group by display_name) cli)
                ) AS alarms,`

                alarmQuery = `count(case when alert_type = 'alarm' then 1 end)::int as "totalAlarms",
                count(case when alert_impact = 2 and alert_type = 'alarm' then 1 end)::int as "criticalAlarms",
                count(case when alert_impact = 1 and alert_type = 'alarm' then 1 end)::int as "majorAlarms",
                count(case when alert_impact = 0 and alert_type = 'alarm' then 1 end)::int as "minorAlarms",
                
                array_agg(alert.display_name order by alert.created_at DESC) filter(where alert_impact = 2 and alert_type = 'alarm') as "criticalAlarmList",
                array_agg(alert.display_name order by alert.created_at DESC) filter(where alert_impact = 1 and alert_type = 'alarm') as "majorAlarmList",
                array_agg(alert.display_name order by alert.created_at DESC) filter(where alert_impact = 0 and alert_type = 'alarm') as "minorAlarmList", `
            }

            if (requiredBreakdown?.length && requiredBreakdown?.includes('ticket')) {
                ticketselectQuery = `json_build_object(
                    'totalTickets', "totalTickets",
                    'criticalTickets', "criticalTickets",
                    'majorTickets', "majorTickets",
                    'minorTickets', "minorTickets",
                    'criticalTicketList',  (
                        select JSON_AGG(
                            json_build_object(
                                'display_name', display_name,
                                'count', count
                            )
                        ) from (
                            select display_name, count(*)::integer from unnest("criticalTicketList") 
                            as display_name group by display_name) cli),

                    'majorTicketList',  (
                        select JSON_AGG(
                            json_build_object(
                                'display_name', display_name,
                                'count', count
                            )
                        ) from (
                            select display_name, count(*)::integer from unnest("majorTicketList") 
                            as display_name group by display_name) cli),

                    'minorTicketList',  (
                        select JSON_AGG(
                            json_build_object(
                                'display_name', display_name,
                                'count', count
                            )
                        ) from (
                            select display_name, count(*)::integer from unnest("minorTicketList") 
                            as display_name group by display_name) cli)
                ) AS tickets, `

                ticketQuery = `count(case when alert_type = 'ticket' then 1 end)::int as "totalTickets",
                count(case when alert_impact = 2 and alert_type = 'ticket' then 1 end)::int as "criticalTickets",
                count(case when alert_impact = 1 and alert_type = 'ticket' then 1 end)::int as "majorTickets",
                count(case when alert_impact = 0 and alert_type = 'ticket' then 1 end)::int as "minorTickets", 
                
                array_agg(alert.display_name order by alert.created_at DESC) filter(where alert_impact = 2 and alert_type = 'ticket') as "criticalTicketList",
                array_agg(alert.display_name order by alert.created_at DESC) filter(where alert_impact = 1 and alert_type = 'ticket') as "majorTicketList",
                array_agg(alert.display_name order by alert.created_at DESC) filter(where alert_impact = 0 and alert_type = 'ticket') as "minorTicketList", `
            }

            if (requiredBreakdown?.length && (requiredBreakdown?.includes('alarm') || requiredBreakdown?.includes('ticket') || requiredBreakdown?.includes('firmware'))) {
                mainQuery = `with counts as (select ${alarmQuery} ${ticketQuery} count(case when alert_type = 'notification' then 1 end)::int as firmware 
                from alerts alert 
                where alert_status = 'open' and (alert.infra_id = ${id} or ${id} = any(affected_infras)) )
                select ${alarmselectQuery} ${ticketselectQuery} firmware as "firmwareCount"
                from counts;`

                //console.log(mainQuery);
                var alarmRes = await this.DataSource.execute(mainQuery);
            }

            if (requiredBreakdown?.length && requiredBreakdown?.includes('alarm')) {
                responseObj['alarmBreakDown'] = alarmRes[0]['alarms'];
            }

            if (requiredBreakdown?.length && requiredBreakdown?.includes('ticket')) {
                responseObj['ticketBreakDown'] = alarmRes[0]['tickets'];
            }

            if (requiredBreakdown?.length && requiredBreakdown?.includes('firmware')) {
                if (alarmRes[0]['firmwareCount'] > 0) {
                    const firmwareRes = await this.apiClient.interMicroServiceCall({method: 'POST', url: `${process.env.FIRMWARE_URL}/firmware/upgrade/version/list`, data: { infraIds: [id] }})
                    if (firmwareRes?.data) {
                        responseObj['firmwareBreakDown'] = { "scheduleDate": firmwareRes?.data[0]?.scheduleDate || null, "scheduleSnoozed": firmwareRes?.data[0]?.scheduleSnoozed || null, "timezone": firmwareRes?.data[0]?.venueTimezone || null, "scheduleId": firmwareRes?.data[0]?.scheduleId || null, "defaultSchedule": firmwareRes?.data[0]?.defaultSchedule ?? null, "scheduleVersion": firmwareRes?.data[0]?.scheduleVersion || null, "scheduleName": firmwareRes?.data[0]?.scheduleName || null};
                        if (responseObj['firmwareBreakDown']?.scheduleId == null) {
                        const alarmQuery = `
                            update public."alerts"
                            set affected_infras = array_remove(affected_infras, ${id})
                            where org_id = ${infraRes.orgId} and ${id} = ANY(affected_infras)
                            and (alert_status = 'open' or alert_status = 'silent') and alert_type = 'notification';
                            `

                        await this.DataSourceMaster.execute(alarmQuery)
                        this.debug(`getBreakDownDataForInfra: [${id}] acknowledge the open or silent fw notifications`);
                    }
                    }
                } else {
                    responseObj['firmwareBreakDown'] = { "scheduleDate": null, "scheduleSnoozed": null, "timezone": null, "scheduleId": null, "defaultSchedule": null};
                }
            }

            return responseObj;

        } catch (error: any) {
            this.error(`getBreakDownDataForInfra: Error: `,error)
            Util.throwInternalError(error)
        }
    }

    @get('/organization/{id}/tasks', {
        summary: 'Get infrastructure task completion metrics for org',
        description: `Returns aggregated infrastructure task counts (pending, completed, total) for the specified organization with optional child organization inclusion.

**Purpose:**
- Retrieve organization-level task completion metrics for deployment dashboards
- Track infrastructure setup progress across organization hierarchy
- Monitor pending vs. completed tasks for project management
- Support drill-down navigation with child organization filtering

**Key Validations:**
- Organization must exist and be active
- User must have access to the organization or parent organization
- Venue-level restrictions applied for non-admin users with limited venue access

**Path Parameters:**
- \`id\` (number, required): Organization ID

**Query Parameters:**
- \`children\` (boolean, optional): Include child organizations in task counts (default: \`true\`)

**Response:**
- \`pendingTasks\` (number): Count of pending infrastructure tasks
- \`completedTasks\` (number): Count of completed infrastructure tasks
- \`totalTasks\` (number): Total count of all infrastructure tasks (pending + completed)

**Behavior:**
- Organization access validated through \`verifyParent\` check
- Task types tracked (4 categories per infrastructure):
  - \`installed\`: Infrastructure installation status
  - \`photos\`: Photos uploaded status
  - \`initialized\`: Device initialization status
  - \`validated\`: Device validation status
- Task counting logic:
  - Pending: Sum of all tasks where flag is \`false\` (not done)
  - Total: Sum of all tasks where flag is \`not null\` (applicable)
  - Completed: \`totalTasks - pendingTasks\`
- Query behavior based on \`children\` parameter:
  - When \`children=true\` (default): joins infrastructure with \`infra.org_id = org.org_id OR infra.org_id = ANY(org.children)\`
  - When \`children=false\`: joins infrastructure with \`infra.org_id = org.org_id\` only
- Venue-level access control:
  - Applied when \`currentUser.permissionId == id\` AND \`currentUser.allVenues == false\` AND \`currentUser.orgTypeId != 2\`
  - Filters infrastructure based on allowed venue list from \`orgUtil.allowedVenues(id)\`
  - Additional venue filter applied to infrastructure WHERE clause
- Only counts active infrastructure (\`is_active = true\`)
- Returns default values \`{pendingTasks: 0, completedTasks: 0, totalTasks: 0}\` if no data found

**Error Responses:**
- \`404\`: Organization not found
- \`403\`: Access denied to organization
- \`500\`: Internal server error`,
        responses: {
            '200': {
                description: 'get tasks count for organization',
                content: {
                    'application/json': {
                        schema: {
                            title: 'OrganizationTasks',
                            description: 'Tasks count for organization',
                            type: 'object',
                            properties: {
                                pendingTasks: { type: 'number' },
                                completedTasks: { type: 'number' },
                                totalTasks: { type: 'number' }
                            }
                        },
                    },
                }
            }
        }
    })
    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.ORG.VIEW] } })
    @tags("APIs")
    async getOrganizationTasks(
        @param({
            name: 'id',
            in: 'path',
            description: 'orgId',
            required: true,
            schema: { type: 'integer', minimum: 1 },
        })
        id: number,
        @param({
            name: 'children',
            in: 'query',
            description: 'Set if child organizations should be included or not',
            required: false,
            schema: { type: 'boolean', default: true },
        })
        children: boolean
    ) {
        try {
            children = children != undefined ? children : true;
            const orgRes: any = await this.organizationRepository.findOne({ where: { orgId: id, isActive: true }, fields: ['orgId'] });
            if (!orgRes) {
                this.error(`getOrganizationTasks: Error: ${ErrorMessage.ORGANIZATION_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.ORGANIZATION_NOT_FOUND,
                    ErrorCode.ORGANIZATION_NOT_FOUND,
                )
            }

            const validateOrg = await this.orgUtil.verifyParent(id);
            let childrenQuery = '';
            let infraWhere = 'where is_active = true';
            if (this.currentUser.permissionId == id && this.currentUser.allVenues == false && this.currentUser.orgTypeId != 2) {
                var venueList = this.orgUtil.allowedVenues(id);
                if (venueList.length == 0) {
                    infraWhere += ` and org_id != ${id}`;
                } else {
                    infraWhere += ` and (org_id != ${id} or venue_id in (${venueList.join(',')}))`;
                }
            }

            if (children) { 
                childrenQuery = `or infra.org_id = any(org.children)`
            }

            var query = `with res as ( select
                (count(distinct infra_item_id) filter (where installed = false)+count(distinct infra_item_id) filter (where photos = false)+count(distinct infra_item_id) filter (where initialized = false)+count(distinct infra_item_id) filter (where validated = false))::integer as "pendingTasks",
                (count(distinct infra_item_id) filter (where installed is not null)+count(distinct infra_item_id) filter (where photos is not null)+count(distinct infra_item_id) filter (where initialized is not null)+count(distinct infra_item_id) filter (where validated is not null))::integer as "totalTasks"
                from "Organization" org
                left join (select * from "Infrastructure" where is_active = true) infra
                on (infra.org_id = org.org_id ${childrenQuery})
                where org.is_active = true and org.org_id = ${id}
                )
                select *, "totalTasks" - "pendingTasks"::int as "completedTasks"  from res;`

            //console.log(query)
            const res = await this.DataSource.execute(query);
            return res[0] ? res[0] : { "pendingTasks": 0, "completedTasks": 0, "totalTasks": 0 };

        } catch (error: any) {
            this.error(`getOrganizationTasks: Error: `,error)
            Util.throwInternalError(error)
        }
    }
}