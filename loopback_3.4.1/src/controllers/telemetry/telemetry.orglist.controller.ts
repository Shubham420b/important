import { authenticate, AuthenticationBindings } from "@loopback/authentication"
import { inject } from "@loopback/core"
import { repository } from "@loopback/repository"
import { get, post, param, Request, requestBody, RestBindings, tags } from '@loopback/rest';
import { DbDataSource } from "../../datasources"
import { BaseLogger } from "../../logging"
import { orgIdsQueryProperty, countryQueryProperty, operationsQueryProperty, venuestateQueryProperty, firmwareVersionQueryProperty, infraCategoryPathProperty, listResponseProperty, exportQueryProperty } from "../../models";
import { InfrastructureRepository, VenueRepository, OrganizationRepository } from "../../repositories"
import { OrgUtility } from "../../services"
import { GraphService } from "../../services/graph.service";
import { offsetProperty, limitProperty } from "./telemetry.userdevices.controller";
import { OrgFieldSelector } from "../../services/datagrid/org/org-field-selector";
import { OrgFlatGrid } from "../../services/datagrid/org/org-flat";
import { OrgFilterGrid } from "../../services/datagrid/org/org-filter";
import { OrgAlarmDashboard, OrgMain } from "../../services/datagrid/org";
import { APIClient, APIClientBindings } from "../../components";
import moment from "moment";

export class TelemetryOrgListController extends BaseLogger {
    constructor(
        @repository(InfrastructureRepository) public infrastructureRepository: InfrastructureRepository,
        @repository(VenueRepository) public venueRepository: VenueRepository,
        @repository(OrganizationRepository) public organizationRepository: OrganizationRepository,
        @inject(RestBindings.Http.REQUEST) protected req: Request,
        @inject('datasources.db') private DataSource: DbDataSource,
        @inject('services.org-service') private orgUtil: OrgUtility,
        @inject(APIClientBindings.CLIENT) private apiClient: APIClient,
        @inject("services.graph-service") private graphService: GraphService,
        @inject("services.org-field-selector") private orgFieldSelector: OrgFieldSelector,
        @inject("services.org-filter-grid") private orgFilterGrid: OrgFilterGrid,
        @inject("services.org-flat-grid") private orgFlatGrid: OrgFlatGrid,
        @inject("services.org-alarm-dashboard-grid") private orgAlarmDashboardGrid: OrgAlarmDashboard,
        @inject("services.org-main-grid") private orgMain: OrgMain,
        @inject(AuthenticationBindings.CURRENT_USER, { optional: true }) private currentUser: IdentityContext,
    ) {
        currentUser = currentUser || {}
        super({method: currentUser.method, identifier:`${currentUser.tokenType} user:${currentUser?.identityId || 'unknown'}`, url: currentUser.url, os: currentUser.os, browser: currentUser.browser})
    }

    
    @authenticate({
        strategy: 'auth0-jwt',
        options: { scopes: [PERMISSION.ORG_STATS.VIEW, PERMISSION.ORG.VIEW]}
    })
    @get('/organization/{id}/orglist', {
        summary: 'Get comprehensive organization list with filters',
        description: `Returns a flexible, paginated, and filterable list of organizations under the specified parent organization with support for multiple view types, response formats, and extensive filtering capabilities.

**Purpose:**
- Retrieve child organizations for dashboard and dropdown displays
- Support multiple view types: Network, Business, Deployment
- Enable multiple response formats: Tree (hierarchical), Flat (list), Orgs (organization-only), Firmware (expanded)
- Provide alarm-based filtering and dashboard views
- Support extensive filtering by country, state, alarms, and custom criteria
- Enable column-based data projection for optimized queries

**Key Validations:**
- Organization must exist and be active
- User must have access to the organization
- View organization must exist and be active
- Venue-level permissions enforced for restricted users

**Path Parameters:**
- \`id\` (number, required): Parent organization ID

**Query Parameters:**
- \`offset\` (number): Pagination offset (default: \`0\`)
- \`limit\` (number): Number of records to return (default: \`50\`)
- \`viewType\` (string): View type - Network, Business, Deployment (default: \`Network\`)
- \`timezoneOffset\` (string): User's timezone offset for date formatting
- \`columns\` (string): Comma-separated column list - Operations, Country, Infrastructure, Venues, State, Live Sites, Proposed Amt, Proposed Subscription, Alarms, Org Address, Design Sites, Deployment Sites, Tasks, CreatedAt, Notes, RebootTrend
- \`filter\` (string): Filter preset - All, Critical, Major, Issues, Offline, Opportunity, Onboarding, Live, Disabled (default: \`All\`)
- \`order\` (string): Sort order - ASC or DESC
- \`orderBy\` (string): Sort field - Name, Venues, Infrastructure, Country, Live Sites, State, Alarms, Deployment Sites, Design Sites, UpTime, CreatedAt
- \`search\` (string): Search by organization or venue name (minimum 2 characters)
- \`country\` (string): Comma-separated country codes filter (minimum 2 characters)
- \`state\` (string): Comma-separated state IDs filter
- \`getAlarms\` (boolean): Return organizations with alarms only (default: \`false\`)
- \`response\` (string): Response format - Tree, Flat, Orgs, Firmware (default: \`Tree\`)
- \`exportData\` (boolean): Set to \`true\` for data export format
- \`orderOrgs\` (string): Comma-separated organization IDs for custom ordering
- \`onlyMSP\` (boolean): Return only MSP organizations in Flat view (default: \`false\`)
- \`getCurrentOrg\` (boolean): Include current organization in response (default: \`false\`)
- \`venueIds\` (string): Comma-separated venue IDs to filter

**Response:**
- Tree format: Returns hierarchical organization structure with nested children
- Flat format: Returns flat list of organizations
- Orgs format: Returns organization-only list without venue details
- Firmware format: Returns expanded organization list for firmware operations
- Alarm dashboard: Returns organizations with alarm details when \`getAlarms=true\`

**Behavior:**
- Routes to different grid services based on \`response\` and \`getAlarms\` parameters
- Flat view: uses \`orgFlatGrid\` for flat list presentation
- Firmware view: uses \`orgFlatGrid\` for expanded organization list
- Orgs view: uses \`orgMain\` for organization-only list
- Alarm dashboard: uses \`orgAlarmDashboardGrid\` when \`getAlarms=true\`
- Tree view: uses \`orgMain\` for hierarchical presentation
- Column selection optimizes query performance by fetching only required data
- Filter presets map to state filters: Opportunity (state 4), Onboarding (state 3), Live (state 2), Disabled (state 1)
- Search supports case-insensitive partial matching with special character escaping
- Permission-based filtering restricts data to accessible venues for restricted users
- Organization type detection: Shasta (type 1), MSP (type 2), Business (type 3)
- Custom ordering applied when \`orderOrgs\` parameter provided

**Error Responses:**
- \`404\`: Organization not found or view organization not found
- \`403\`: Access denied to organization
- \`500\`: Internal server error`,
        responses: {
            '200': {
                description: 'get org list',
                content: {
                    'application/json': {
                        schema: {
                            title: 'OrganizationVenues',
                            description: 'Org Children data for organization',
                            type: 'object'
                        },
                    },
                }
            }
        }
    })
    @tags("APIs")
    async getOrgs(
        @param({
            name: 'id',
            in: 'path',
            description: 'orgId',
            required: true,
            schema: { type: 'integer', minimum: 1 },
        })
        orgId: number,
        @param(offsetProperty) offset: number,
        @param(limitProperty) limit: number,
        @param({
            name: 'viewType',
            in: 'query',
            description: 'View type',
            schema: { type: 'string', enum: ['Network', 'Business', 'Deployment'], default: 'Network' },
        })
        viewType: string,
        @param({
            name: 'timezoneOffset',
            in: 'query',
            description: 'Timezone offset of user',
            schema: { type: 'string' }
        })
        timezoneOffset: string,
        @param({
            name: 'columns',
            in: 'query',
            description: 'Comma seperated list of Columns [Operations, Country, Infrastructure, Venues, State, Live Sites, Proposed Amt, Proposed Subscription, Alarms, Org Address, Design Sites, Deployment Sites, Tasks, CreatedAt, Notes, RebootTrend, Clients Count]',
            schema: { type: 'string' },
        })
        columns: string,
        @param({
            name: 'filter',
            in: 'query',
            description: 'Filter by',
            schema: { type: 'string', enum: ['All', 'Critical', 'Major', 'Issues', 'Offline', 'Opportunity', 'Onboarding', 'Live', 'Disabled'], default: 'All' },
        })
        filter: string,
        @param({
            name: 'order',
            in: 'query',
            description: 'Sorting order',
            schema: { type: 'string', enum: ['DESC', 'ASC'] },
        })
        order: string,
        @param({
            name: 'orderBy',
            in: 'query',
            description: 'Sorting order',
            schema: { type: 'string', enum: ['Name', 'Venues', 'Infrastructure', 'Country', 'Live Sites', 'State', 'Alarms', 'Deployment Sites', 'Design Sites', 'UpTime', 'CreatedAt'] }
        })
        orderBy: string,
        @param({
            name: 'search',
            in: 'query',
            description: 'Search by Org/Venue name',
            schema: { type: 'string', minimum: 2 },
        })
        search: string,
        @param({
            name: 'country',
            in: 'query',
            description: 'Comma separated list of Country',
            schema: { type: 'string', minimum: 2 },
        })
        country: string,
        @param({
            name: 'state',
            in: 'query',
            description: 'Comma separated list of State',
            schema: { type: 'string', minimum: 1 },
        })
        state: string,
        @param({
            name: 'getAlarms',
            in: 'query',
            description: 'Set true to return list of Orgs having alarms',
            schema: { type: 'boolean', default: false }
        })
        getAlarms: Boolean,
        @param({
            name: 'response',
            in: 'query',
            description: 'Response type of list, whether the list will be as tree view or flat view',
            schema: { type: 'string', enum: ['Tree', 'Flat', 'Orgs', 'Firmware'], default: 'Tree' },
        }) response: string,
        @param(exportQueryProperty) exportData: boolean,
        @param({
            name: 'orderOrgs',
            in: 'query',
            description: 'org ids must be comma seperated',
            schema: {type: 'string'}
        })
        orderOrgs: string,
        @param({
            name: 'onlyMSP',
            in: 'query',
            description: 'Return only MSPs in Flat view',
            schema: { type: 'boolean', default: false }
        }) onlyMSP: string,
        @param({
            name: 'getCurrentOrg',
            in: 'query',
            description: 'Mark it true to include current org in the response',
            schema: { type: 'boolean', default: false }
        }) getCurrentOrg: boolean,
        @param({
            name: 'venueIds',
            in: 'query', 
            description: 'List of Venue Ids',
            schema: { type: 'string' }
        })
        venueIds: string,
    ): Promise<any | null> {
        try {
            offset = offset ? offset : offsetProperty.schema.default;
            limit = limit ? limit : limitProperty.schema.default;
            filter = filter ? filter : 'All';
            viewType = viewType ? viewType == 'Deployment' ? 'Network' : viewType : 'Network'
            columns = columns ? columns.toLowerCase().trim().replace(/\s+/g, '') : '';
            let requiredOrderOrgs: Number[] = Util.toArray(orderOrgs, true)
            let requiredVenueIds: Number[] = Util.toArray(venueIds, true)
            getCurrentOrg = getCurrentOrg ?? false

            orderBy = orderBy?.toLowerCase().trim().replace(/\s+/g, '')
            if (orderBy) {
                if(!columns?.includes(orderBy)) {
                    orderBy = 'name'
                } 
            } else orderBy = 'name'

            order = order ? order : 'ASC';
            search = search ? search.trim().toLowerCase() : search
            country = country ? country.trim().toUpperCase() : '';

            // Data to fetch
            var traffic: boolean = false 
            var clients: boolean = false 
            var ticket: boolean = false
            var proposedAmt: boolean = false
            var proposedSubscription: boolean = false
            var getOnlineVenueCount: boolean = false
            var getOptCount: boolean = false
            var getZone: boolean = false 
            var getCloudConnectivity: boolean = false
            var getTasks: boolean = false
            var getRebootTrend: boolean = false
            var getClientsCount: boolean = false

            let isFilter: boolean = false
            let buildHierarchy:boolean = false 

            if(filter == 'Opportunity' || filter == 'Onboarding' || filter == 'Live' || filter == 'Disabled') {
                state = filter == 'Disabled' ? (state ?? "") + ',1' : filter == 'Live' ? (state ?? "") + ',2' : filter == 'Onboarding' ? (state ?? "") + ',3' : filter == 'Opportunity' ? (state ?? "") + ',4' : state
                filter = 'All'
                isFilter = true
            }

            state = state ? state.trim() : '';

            if (search?.includes('\'')) {
                search = search.replace(/'/g, "''");
            }

            const orgRes = await this.organizationRepository.findOne({where: { orgId: orgId, isActive: true }});
            if (!orgRes) {
                this.error(`getOrgList: orgID: ${orgId} Error: ${ErrorMessage.ORGANIZATION_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.ORGANIZATION_NOT_FOUND,
                    ErrorCode.ORGANIZATION_NOT_FOUND,
                )
            }

            const orgType = orgRes?.orgTypeId
            const level = (orgRes?.parentPath?.length)! + 1 
            const viewOrgId = this.currentUser?.sessionId
            const leafNode = orgRes?.leafNode

            const orgViewRes = await this.organizationRepository.findOne({where: { orgId: viewOrgId, isActive: true }});
            if (!orgViewRes) {
                this.error(`getOrgList: viewOrgId: ${orgId} Error: ${ErrorMessage.ORGANIZATION_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.ORGANIZATION_NOT_FOUND,
                    ErrorCode.ORGANIZATION_NOT_FOUND,
                )
            }


            //Gathering allowed venue list
            let allowedVenue:any
            let traverseVenues:boolean = false

            if (this.currentUser.permissionId == orgId && this.currentUser.allVenues == false) {
                traverseVenues = true
                let allowedVenues = this.currentUser.venues
                allowedVenue = allowedVenues?.map((ele: any) => {
                    return ele.venueId
                })
            }

            await this.orgUtil.verifyParent(orgId);

            const isShasta = orgType == 1 ? true : false
            const isMSP = orgType == 2 && level == 2 ? true : false
            const isSubMSP = orgType == 2 && level == 3 ? true : false
            const isBusiness = orgType == 3 ? true : false

            const isMSPView = orgViewRes?.orgTypeId == 1 || orgViewRes?.orgTypeId == 2 ? true : false
            const isLeafNodeBusView = orgViewRes?.orgTypeId == 3 && orgViewRes.leafNode ? true : false
            const orgWhereClauseSet: Set<string> = new Set([])
            const venueWhereClauseSet: Set<string> = new Set([])
            
            if(country) {
                const countryFilterArray = await Util.toArray(country, false)
                const orgCountryFilter = `org.country in (${countryFilterArray.map((it:any) => `'${it}'`).join(',')})`
                const venueCountryFilter = `venue.country in (${countryFilterArray.map((it:any) => `'${it}'`).join(',')})`
                orgWhereClauseSet.add(orgCountryFilter)
                venueWhereClauseSet.add(venueCountryFilter)
                isFilter = true
            }

            let startDate = ''
            let endDate = ''
            let startDateReboot = ''
            let endDateReboot = ''
            
            if(columns?.includes('connectivity')) {
                let result = Util.getDatesWithDaysGap(parseInt(timezoneOffset), 7)
                startDate = result.startDate
                endDate = result.endDate
            }

            if(columns?.includes('reboottrend')) {
                let result = Util.getDatesWithDaysGap(parseInt(timezoneOffset), 7, true)
                startDateReboot = result.startDate
                endDateReboot = result.endDate
            }
            
            let params = {orgId, offset, limit, response, filter, getAlarms, viewType, columns, exportData, onlyMSP, orgViewRes, timezoneOffset, orderBy, order, search, state, traffic, clients, ticket, proposedAmt, proposedSubscription, getOnlineVenueCount, getOptCount, getZone, isFilter, buildHierarchy, orgType, level, leafNode, allowedVenue, traverseVenues, isShasta, isMSP, isSubMSP, isBusiness, isMSPView, isLeafNodeBusView, orgWhereClauseSet, venueWhereClauseSet, requiredOrderOrgs, country, orgRes, viewOrgId, getCurrentOrg, getCloudConnectivity, startDate, endDate, getTasks, requiredVenueIds, getRebootTrend, startDateReboot, endDateReboot, getClientsCount}

            if(!getAlarms && response == 'Flat') {
                return await this.orgFlatGrid.getOrgFlatList(params)
            }
            else if (!getAlarms && response == 'Firmware') {
                return await this.orgFlatGrid.getOnlyOrgsExpandedList(params)
            }
            else if (!getAlarms && response == 'Orgs') {
                return await this.orgMain.getOnlyOrgsList(params)
            }
            else if (getAlarms) {
                return await this.orgAlarmDashboardGrid.getAlarmDashboard(params)
            }
            else if(!getAlarms) {
                return await this.orgMain.getMainOrgList(params) 
            }
        }
        catch (error: any) {
            this.error(` getOrgList: Error: `,error)
            Util.throwInternalError(error)
        }  
    }


    @authenticate({
        strategy: 'auth0-jwt',
        options: { scopes: [PERMISSION.ORG_STATS.VIEW, PERMISSION.ORG.VIEW]}
    })
    @get('/organization/{id}/orglist/count', {
        summary: 'Get organization list counts by filter category',
        description: `Returns aggregated counts of child organizations grouped by filter category (All, Issues, Offline, Critical, Major) for dashboard display.

**Purpose:**
- Provide organization or venue filter counts for dashboard UI
- Support counts for Network view (All, Issues, Offline) and Business view (All, Disabled, Live, Onboarding, Opportunity)
- Enable alarm-based counts when \`getAlarms=true\` (All, Major, Critical)
- Apply same filtering criteria as organization list endpoint

**Key Validations:**
- Organization must exist and be active
- User must have access to the organization
- View organization must exist and be active

**Path Parameters:**
- \`id\` (number, required): Parent organization ID

**Query Parameters:**
- \`search\` (string): Search filter by venue name (minimum 2 characters)
- \`country\` (string): Comma-separated country codes filter (minimum 2 characters)
- \`state\` (string): Comma-separated state IDs filter
- \`getAlarms\` (boolean): Return alarm-based venue counts (default: \`false\`)
- \`viewType\` (string): View type - Network, Business, Deployment (default: \`Network\`)
- \`columns\` (string): Comma-separated column list (affects query optimization) - Operations, Country, Infrastructure, Venues, State, Live Sites, Proposed Amt, Proposed Subscription, Alarms, Org Address, Design Sites, Deployment Sites, Tasks, CreatedAt, Notes
- \`onlyMSP\` (boolean): Include only top-level MSP organizations (default: \`false\`)

**Response:**
- When \`getAlarms=true\`: Returns \`All\`, \`Major\`, \`Critical\` venue counts with alarms
- When \`viewType=Network\`: Returns \`All\`, \`Issues\`, \`Offline\` organization counts
- When \`viewType=Business\`: Returns \`All\`, \`Disabled\`, \`Live\`, \`Onboarding\`, \`Opportunity\` organization counts

**Behavior:**
- Alarm counts: queries venues with open alarm-type alerts grouped by severity
- Network view counts:
  - \`All\`: Total organizations matching criteria
  - \`Issues\`: Organizations with at least one open alarm
  - \`Offline\`: Organizations where all infrastructure is disconnected (online count = 0 and offline count > 0)
- Business view counts: organizations grouped by state field (1=Disabled, 2=Live, 3=Onboarding, 4=Opportunity)
- Only includes active organizations (\`is_active = true\`)
- When \`onlyMSP=true\`, filters to MSP organizations (\`org_type_id = 2\` and top-level only)
- For MSP views, alarm counts include venue hierarchy (children venues)
- Search supports case-insensitive partial matching with special character escaping
- Country and state filters apply to organization/venue aggregation

**Error Responses:**
- \`404\`: Organization not found or view organization not found
- \`403\`: Access denied to organization
- \`500\`: Internal server error`,
        responses: {
            '200': {
                description: 'get org count',
                content: {
                    'application/json': {
                        schema: {
                            title: 'OrganizationVenues',
                            description: 'Org Children count for organization',
                            type: 'object'
                        },
                    },
                }
            }
        }
    })
    @tags("APIs")
    async getOrgsCount(
        @param({
            name: 'id',
            in: 'path',
            description: 'orgId',
            required: true,
            schema: { type: 'integer', minimum: 1 },
        })
        orgId: number,
        @param({
            name: 'search',
            in: 'query',
            description: 'Search by Venue name',
            schema: { type: 'string', minimum: 2 },
        })
        search: string,
        @param({
            name: 'country',
            in: 'query',
            description: 'Comma separated list of Country',
            schema: { type: 'string', minimum: 2 },
        })
        country: string,
        @param({
            name: 'state',
            in: 'query',
            description: 'Comma separated list of State',
            schema: { type: 'string', minimum: 1 },
        })
        state: string,
        @param({
            name: 'getAlarms',
            in: 'query',
            description: 'Set true to return list of Orgs having alarms',
            schema: { type: 'boolean', default: false }
        })
        getAlarms: Boolean,
        @param({
            name: 'viewType',
            in: 'query',
            description: 'View type',
            schema: { type: 'string', enum: ['Network', 'Business', 'Deployment'], default: 'Network' },
        })
        viewType: string,
        @param({
            name: 'columns',
            in: 'query',
            description: 'Comma seperated list of Columns [Operations, Country, Infrastructure, Venues, State, Live Sites, Proposed Amt, Proposed Subscription, Alarms, Org Address, Design Sites, Deployment Sites, Tasks, CreatedAt, Notes]',
            schema: { type: 'string' },
        })
        columns: string,
        @param({
            name: 'onlyMSP',
            in: 'query',
            description: 'Include only top MSPs',
            schema: { type: 'boolean', default: false }
        }) onlyMSP: boolean
    ): Promise<any | null> {
        try {
            search = search ? search.trim().toLowerCase() : search
            country = country ? country.trim().toUpperCase() : '';
            state = state ? state.trim() : '';
            columns = columns ? columns.toLowerCase().trim().replace(/\s+/g, '') : '';

            const orgRes = await this.organizationRepository.findOne({where: { orgId: orgId, isActive: true }});
            if (!orgRes) {
                this.error(`getOrgList: orgID: ${orgId} Error: ${ErrorMessage.ORGANIZATION_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.ORGANIZATION_NOT_FOUND,
                    ErrorCode.ORGANIZATION_NOT_FOUND,
                )
            }

            const orgType = orgRes?.orgTypeId
            const viewOrgId = this.currentUser?.sessionId

            const orgViewRes = await this.organizationRepository.findOne({where: { orgId: viewOrgId, isActive: true }});
            if (!orgViewRes) {
                this.error(`getOrgList: viewOrgId: ${orgId} Error: ${ErrorMessage.ORGANIZATION_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.ORGANIZATION_NOT_FOUND,
                    ErrorCode.ORGANIZATION_NOT_FOUND,
                )
            }
            const isShasta = orgType == 1 ? true : false
            const isMSPView = orgViewRes?.orgTypeId == 1 || orgViewRes?.orgTypeId == 2 ? true : false
            viewType = viewType ? viewType == 'Deployment' ? 'Network' : viewType : 'Network'
        
            // Validating organization access
            const validateOrg = await this.orgUtil.verifyParent(orgId);

            let searchQuery = ''

            if(search) { 
                if (search?.includes('\'')) {
                    search = search.replace(/'/g, "''");
                }

                if (getAlarms) {
                    searchQuery = 
                    `
                    and (
                        name ilike '%${search}%'
                    )
                    `
                } else {
                    searchQuery = 
                    `
                    and (
                        display_name ilike '%${search}%'
                        ${columns?.includes('notes') ? `or notes ilike '%${search}%'` : ''}
                    )
                    `
                }
            }

            let countryFilterQuery = ''
            if(country) {
                const countryFilterArray = await Util.toArray(country, false)
                countryFilterQuery = `and ${getAlarms ? `country` : `org.country`} in (${countryFilterArray.map((it:any) => `'${it}'`).join(',')})`
            }

            let stateFilterQuery = ''
            if(state) {
                const stateFilterArray = await Util.toArray(state, true)
                stateFilterQuery = `and state in (${stateFilterArray.map((it:any) => it).join(',')})`
            }

            let needSites = ''
            let alertJoin = '(alert.org_id = org.org_id)'
            let infraJoin = '(infra.org_id = org.org_id)'

            if (isMSPView) {
                needSites = `and venue_type = 1`
                // alertJoin = '(alert.venue_id = venue.venue_id or alert.venue_id = ANY(venue.children))'
                // infraJoin = '(infra.venue_id = venue.venue_id or infra.venue_id = ANY(venue.children))'
            }
            
            let mspFilterQuery = ''
            if (onlyMSP) {
                mspFilterQuery = `and org_type_id = 2 and array_length(parent_path, 1) = 1`
            }

            // Alarm Venue Count
            if(getAlarms) {
                let getAlarmQuery = 
                `
                with alert as (
                    select id, org_id, venue_id, affected_venues, alert_impact, alert_type from alerts where alert_status = 'open'
                ),
                org_venue_list as (
                    select ${isShasta ? `children` : `array_append(children, org_id)`} as org_id from "Organization" where org_id = ${orgId}
                ),
                site_view as (
                    select venue_id, children from public."Venue" where org_id in (select unnest(org_id) from org_venue_list) 
                    ${needSites} 
                    ${searchQuery}
                    ${countryFilterQuery}
                    ${stateFilterQuery}
                )
                    select 
                    count(distinct site_view.venue_id) filter (where alert_type = 'alarm' and (alert_impact = 1 or alert_impact = 2))::integer "All",
                    count(distinct site_view.venue_id) filter (where alert_type = 'alarm' and alert_impact = 1)::integer "Major",
                    count(distinct site_view.venue_id) filter (where alert_type = 'alarm' and alert_impact = 2)::integer "Critical"
                    from alert join 
                    site_view on (${isMSPView ? 'alert.venue_id = site_view.venue_id or alert.venue_id = any(site_view.children)' : 'alert.venue_id = site_view.venue_id'})
                
                    `

                //console.log(`\n${getAlarmQuery}\n`)

                let result = await this.DataSource.execute(getAlarmQuery)
                return {
                    "All": result[0]?.['All'],
                    "Major": result[0]?.['Major'],
                    "Critical": result[0]?.['Critical']
                }
            } else {    // Org list venue count
                if(viewType == 'Network') {
                    let query =
                    `
                    with alert as (
                        select id, org_id, venue_id, affected_venues, alert_impact, alert_type from alerts where alert_status = 'open'
                    ),
                    org_list as (
                        select children as org_id from "Organization" where org_id = ${orgId} and is_active = true
                    ),
                    orgdata as (
                    select
                        (select
                            bool_or(case
                            when alert_type = 'alarm' then true
                            else false
                            end) as alarm_status
                        ) as alarm,
                        count (case when infra.real_infra = true then 1 end) :: integer as totalinfras,
                        count (case when infra.status = 'disconnected' and infra.real_infra = true and infra.enabled = true then 1 end) :: integer as offlineinfras,
                        count (case when infra.status = 'connected' and infra.real_infra = true and infra.enabled = true then 1 end) :: integer as onlineinfras,
                        count(org.*) :: integer as totalorgs
                    from public."Organization" org
                    left join
                        (select * from public."Infrastructure" where is_active = true) infra
                        on ${infraJoin}
                    left join alert
                        on ${alertJoin}
                    where org.is_active = true and org.org_id in (select unnest(org_id) from org_list) 
                    ${mspFilterQuery}
                    ${searchQuery}
                    ${countryFilterQuery}
                    ${stateFilterQuery}
                    group by org.org_id
                    )
                    select
                        count(case when alarm is true then 1 end)::integer as "Issues",
                        count(case when totalinfras > 0 and onlineinfras = 0 and offlineinfras > 0 then 1 end):: integer as "Offline",
                        count(*)::int as "All"
                    from orgdata
                    `   
       
                    let result = await this.DataSource.execute(query)
                    return {
                        "All": result[0]?.['All'],
                        "Issues": result[0]?.['Issues'],
                        "Offline": result[0]?.['Offline']
                    } 
                }
                else {
                    let query = 
                    `
                     with  org_list as (
                       select children as org_id from "Organization" where org_id = ${orgId} and is_active = true
                    )
                    select 
                    count(org.org_id) filter (where is_active = true)::double precision as "All",
                    count(org.org_id) filter (where org.state = 1 and is_active = true)::double precision as "Disabled",
                    count(org.org_id) filter (where org.state = 2 and is_active = true)::double precision as "Live",
                    count(org.org_id) filter (where org.state = 3 and is_active = true)::double precision as "Onboarding",
                    count(org.org_id) filter (where org.state = 4 and is_active = true)::double precision as "Opportunity"
                    from "Organization" org where org_id in (select unnest(org_id) from org_list)
                    ${mspFilterQuery}
                    ${searchQuery}
                    ${countryFilterQuery}

                    `
                    
                    let result = await this.DataSource.execute(query)
                    return {
                        "All": result[0]?.['All'],
                        "Disabled": result[0]?.['Disabled'],
                        "Live": result[0]?.['Live'],
                        "Onboarding": result[0]?.['Onboarding'],
                        "Opportunity": result[0]?.['Opportunity']
                    } 
                }
                
            }
        }
        catch (error: any) {
            this.error(` getOrgList: Error: `,error)
            Util.throwInternalError(error)
        }   
    }

    @authenticate({
        strategy: "custom-auth",
        options: { scopes: ["discrepancies"] },
    })
    @get('/organization/{id}/orglist-billing', {
        summary: 'Get organization list with billing data (internal)',
        description: `Returns a flexible organization list with billing and subscription information for the specified MSP, using custom authentication for internal microservice access.

**Purpose:**
- Provide organization list for billing microservice integration
- Support internal service-to-service communication with custom authentication
- Enable billing discrepancy analysis and subscription management
- Proxy to main organization list endpoint with billing context

**Key Validations:**
- Custom authentication with \`discrepancies\` scope required
- All validations from main \`/orglist\` endpoint apply
- Organization must exist and be active
- User must have access to the organization

**Path Parameters:**
- \`id\` (number, required): Parent organization ID (typically MSP)

**Query Parameters:**
- Same parameters as \`GET /organization/{id}/orglist\` endpoint:
- \`offset\` (number): Pagination offset
- \`limit\` (number): Number of records to return
- \`viewType\` (string): View type - Network, Business, Deployment
- \`timezoneOffset\` (string): User's timezone offset
- \`columns\` (string): Comma-separated column list including Proposed Amt, Proposed Subscription
- \`filter\` (string): Filter preset
- \`order\` (string): Sort order
- \`orderBy\` (string): Sort field
- \`search\` (string): Search by organization or venue name
- \`country\` (string): Comma-separated country codes
- \`state\` (string): Comma-separated state IDs
- \`getAlarms\` (boolean): Return organizations with alarms only
- \`response\` (string): Response format
- \`exportData\` (boolean): Data export format
- \`orderOrgs\` (string): Custom organization ordering
- \`onlyMSP\` (boolean): Return only MSP organizations
- \`getCurrentOrg\` (boolean): Include current organization
- \`venueIds\` (string): Comma-separated venue IDs

**Response:**
- Returns similar response format as \`GET /organization/{id}/orglist\` endpoint with billing details
- Response structure depends on \`response\` parameter (Tree, Flat, Orgs, Firmware)
- Includes billing and subscription data when relevant columns selected

**Behavior:**
- Acts as a proxy to the main \`getOrgs\` method
- Uses custom authentication strategy for internal service access
- Required for billing microservice to retrieve organization data
- Supports all features and behaviors of main organization list endpoint
- Column selection enables fetching billing-specific data (Proposed Amt, Proposed Subscription)

**Error Responses:**
- \`401\`: Unauthorized - invalid or missing custom authentication
- \`404\`: Organization not found
- \`403\`: Access denied to organization
- \`500\`: Internal server error`,
        responses: {
            '200': {
                description: 'get org list for billing',
                content: {
                    'application/json': {
                        schema: {
                            title: 'OrganizationVenues',
                            description: 'Org Children data for organization',
                            type: 'object'
                        },
                    },
                }
            }
        }
    })
    async getOrgsInternal(
        @param({
            name: 'id',
            in: 'path',
            description: 'orgId',
            required: true,
            schema: { type: 'integer', minimum: 1 },
        })
        orgId: number,
        @param(offsetProperty) offset: number,
        @param(limitProperty) limit: number,
        @param({
            name: 'viewType',
            in: 'query',
            description: 'View type',
            schema: { type: 'string', enum: ['Network', 'Business', 'Deployment'], default: 'Network' },
        })
        viewType: string,
        @param({
            name: 'timezoneOffset',
            in: 'query',
            description: 'Timezone offset of user',
            schema: { type: 'string' }
        })
        timezoneOffset: string,
        @param({
            name: 'columns',
            in: 'query',
            description: 'Comma seperated list of Columns [Operations, Country, Infrastructure, Venues, State, Live Sites, Proposed Amt, Proposed Subscription, Alarms, Org Address, Design Sites, Deployment Sites, Tasks]',
            schema: { type: 'string' },
        })
        columns: string,
        @param({
            name: 'filter',
            in: 'query',
            description: 'Filter by',
            schema: { type: 'string', enum: ['All', 'Critical', 'Major', 'Issues', 'Offline', 'Opportunity', 'Onboarding', 'Live', 'Disabled'], default: 'All' },
        })
        filter: string,
        @param({
            name: 'order',
            in: 'query',
            description: 'Sorting order',
            schema: { type: 'string', enum: ['DESC', 'ASC'] },
        })
        order: string,
        @param({
            name: 'orderBy',
            in: 'query',
            description: 'Sorting order',
            schema: { type: 'string', enum: ['Name', 'Venues', 'Infrastructure', 'Country', 'Live Sites', 'State', 'Alarms', 'Deployment Sites', 'Design Sites', 'UpTime'] }
        })
        orderBy: string,
        @param({
            name: 'search',
            in: 'query',
            description: 'Search by Org/Venue name',
            schema: { type: 'string', minimum: 2 },
        })
        search: string,
        @param({
            name: 'country',
            in: 'query',
            description: 'Comma separated list of Country',
            schema: { type: 'string', minimum: 2 },
        })
        country: string,
        @param({
            name: 'state',
            in: 'query',
            description: 'Comma separated list of State',
            schema: { type: 'string', minimum: 1 },
        })
        state: string,
        @param({
            name: 'getAlarms',
            in: 'query',
            description: 'Set true to return list of Orgs having alarms',
            schema: { type: 'boolean', default: false }
        })
        getAlarms: Boolean,
        @param({
            name: 'response',
            in: 'query',
            description: 'Response type of list, whether the list will be as tree view or flat view',
            schema: { type: 'string', enum: ['Tree', 'Flat', 'Orgs', 'Firmware'], default: 'Tree' },
        }) response: string,
        @param(exportQueryProperty) exportData: boolean,
        @param({
            name: 'orderOrgs',
            in: 'query',
            description: 'org ids must be comma seperated',
            schema: {type: 'string'}
        })
        orderOrgs: string,
        @param({
            name: 'onlyMSP',
            in: 'query',
            description: 'Return only MSPs in Flat view',
            schema: { type: 'boolean', default: false }
        }) onlyMSP: string,
        @param({
            name: 'getCurrentOrg',
            in: 'query',
            description: 'Mark it true to include current org in the response',
            schema: { type: 'boolean', default: false }
        }) getCurrentOrg: boolean,
        @param({
            name: 'venueIds',
            in: 'query', 
            description: 'List of Venue Ids',
            schema: { type: 'string' }
        })
        venueIds: string,
    ): Promise<any | null> {
        return this.getOrgs(orgId, offset, limit, viewType, timezoneOffset, columns, filter, order, orderBy, search, country, state, getAlarms, response, exportData, orderOrgs, onlyMSP, getCurrentOrg, venueIds);
    }

    @authenticate({
        strategy: 'auth0-jwt',
        options: { scopes: [PERMISSION.INFRA.VIEW, PERMISSION.VENUE.VIEW] }
    })
    @post('/organization/{id}/sync-client-count', {
        summary: 'Sync clients count for organizations, venues, and infrastructure',
        description: `Returns the real-time wireless connected clients count for the specified organizations, venues, and infrastructure devices under the given organization.

**Purpose:**
- Provides a lightweight endpoint for syncing client counts without fetching the entire list
- Designed to be polled by the UI every minute for up-to-date client statistics
- Supports rollup of clients for parent organizations and venues
- Verifies user access to the parent organization

**Path Parameters:**
- \`id\`: (number, required): Parent organization ID

**Request Body:**
- \`orgIds\`: Array of organization IDs to fetch client counts for
- \`venueIds\`: Array of venue IDs to fetch client counts for
- \`infraIds\`: Array of infrastructure IDs to fetch client counts for

**Response:**
- \`orgClientsCount\`: Object mapping org_id to connected wireless clients count
- \`venueClientsCount\`: Object mapping venue_id to connected wireless clients count
- \`infraClientsCount\`: Object mapping infra_id to connected clients count (null for non-connected infras, 0 for connected infras with no clients)

**Rollup Behavior:**
- Parent organizations (org_type_id = 2) include clients from all child organizations
- Parent venues (venue_type = 1) include clients from all child venues
- Infrastructure counts are direct connected clients only (status = 'connected')

**Use Cases:**
- Dashboard live client count updates
- Real-time monitoring displays
- Client count refresh without full data reload

**Error Responses:**
- \`401\`: Unauthorized - invalid or missing authentication
- \`404\`: Organization not found
- \`403\`: Access denied to organization
- \`500\`: Internal server error`,
        responses: {
            '200': {
                description: 'Clients count retrieved successfully',
                content: {
                    'application/json': {
                        schema: {
                            type: 'object',
                            properties: {
                                orgClientsCount: {
                                    type: 'object',
                                    additionalProperties: { type: 'integer' },
                                    description: 'Map of org_id to clients count'
                                },
                                venueClientsCount: {
                                    type: 'object',
                                    additionalProperties: { type: 'integer' },
                                    description: 'Map of venue_id to clients count'
                                },
                                infraClientsCount: {
                                    type: 'object',
                                    additionalProperties: {
                                        type: 'integer',
                                        nullable: true
                                    },
                                    description: 'Map of infra_id to clients count (null for not connected infras)'
                                }
                            }
                        }
                    }
                }
            }
        }
    })
    @tags("APIs")
    async syncClientCount(
        @param.path.number('id', {
            description: 'Organization ID',
            required: true
        })
        orgId: number,
        @requestBody({
            description: 'IDs of organizations, venues, and infrastructure to fetch client counts for',
            required: true,
            content: {
                'application/json': {
                    schema: {
                        type: 'object',
                        properties: {
                            orgIds: {
                                type: 'array',
                                items: { type: 'integer' },
                                description: 'Array of organization IDs',
                                example: [1, 2, 3]
                            },
                            venueIds: {
                                type: 'array',
                                items: { type: 'integer' },
                                description: 'Array of venue IDs',
                                example: [10, 20, 30]
                            },
                            infraIds: {
                                type: 'array',
                                items: { type: 'integer' },
                                description: 'Array of infrastructure IDs',
                                example: [5, 6, 7]
                            }
                        }
                    }
                }
            }
        })
        body: {
            orgIds?: number[];
            venueIds?: number[];
            infraIds?: number[];
        }
    ): Promise<any | null> {
        try {
            // Verify organization exists and is active
            const orgRes = await this.organizationRepository.findOne({
                where: { orgId: orgId, isActive: true }
            });
            
            if (!orgRes) {
                this.error(`syncClientCount: orgId: ${orgId} Error: ${ErrorMessage.ORGANIZATION_NOT_FOUND}`);
                Util.throwCustomError(
                    404,
                    ErrorMessage.ORGANIZATION_NOT_FOUND,
                    ErrorCode.ORGANIZATION_NOT_FOUND,
                );
            }

            // Verify parent access
            await this.orgUtil.verifyParent(orgId);

            const { orgIds = [], venueIds = [], infraIds = [] } = body;

            // Fetch MAC addresses for infra IDs (only online infras)
            let infraMacMapping: Record<string, number> = {};
            let infraMacAddresses: string[] = [];

            if (infraIds.length > 0) {
                const infraDevices = await this.infrastructureRepository.find({
                    where: {
                        infraItemId: { inq: infraIds },
                        isActive: true
                    },
                    fields: ['infraItemId', 'macAddress', 'status']
                });

                // Filter for only online infras (connected only)
                // Create mapping: macAddress -> infraItemId
                infraDevices.forEach(infra => {
                    if (infra.macAddress && infra.status === 'connected') {
                        infraMacMapping[infra.macAddress] = infra.infraItemId!;
                        infraMacAddresses.push(infra.macAddress);
                    }
                });
            }

            // Fetch clients count for all three types in parallel
            const [orgClientsCountResult, venueClientsCountResult, infraClientsByMac] = await Promise.all([
                orgIds.length > 0 
                    ? this.graphService.getClientsCountForOrgs(orgIds)
                    : Promise.resolve({} as Record<number, number>),
                venueIds.length > 0 
                    ? this.graphService.getClientsCountForVenues(venueIds)
                    : Promise.resolve({} as Record<number, number>),
                infraMacAddresses.length > 0 
                    ? this.graphService.getClientsCountForInfras(
                        infraMacAddresses.map(macAddress => ({ macAddress }))
                    )
                    : Promise.resolve({} as Record<string, number>)
            ]);

            // Initialize all requested org IDs with 0, then overlay actual counts
            const orgClientsCount: Record<number, number> = {};
            orgIds.forEach(id => {
                orgClientsCount[id] = orgClientsCountResult[id] ?? 0;
            });

            // Initialize all requested venue IDs with 0, then overlay actual counts
            const venueClientsCount: Record<number, number> = {};
            venueIds.forEach(id => {
                venueClientsCount[id] = venueClientsCountResult[id] ?? 0;
            });

            // Map infra clients count from MAC address back to infra_id
            // Initialize all requested infra IDs with null
            const infraClientsCount: Record<number, number | null> = {};
            infraIds.forEach(id => {
                infraClientsCount[id] = null;
            });
            // Set connected infra IDs to 0 (those in infraMacMapping)
            Object.values(infraMacMapping).forEach(infraId => {
                infraClientsCount[infraId] = 0;
            });
            // Overlay actual counts for connected infras
            Object.entries(infraClientsByMac).forEach(([macAddress, count]) => {
                const infraId = infraMacMapping[macAddress];
                if (infraId) {
                    infraClientsCount[infraId] = count as number;
                }
            });

            this.info(`syncClientCount: Successfully fetched clients count for ${orgIds.length} orgs, ${venueIds.length} venues, ${infraIds.length} infras`);

            return {
                orgClientsCount,
                venueClientsCount,
                infraClientsCount
            };
        } catch (error: any) {
            this.error(`syncClientCount: Error fetching clients count: `, error);
            Util.throwInternalError(error);
        }
    }
}