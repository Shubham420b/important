import { authenticate, AuthenticationBindings } from "@loopback/authentication"
import { inject } from "@loopback/core"
import { repository } from "@loopback/repository"
import { get, param, Request, response, RestBindings, tags } from '@loopback/rest';
import PromisePool from "@supercharge/promise-pool/dist";
import { integer } from "aws-sdk/clients/cloudfront";
import { graphTableSingleDaySuffix, freqOneDay } from "../../constants";
import { DbDataSource } from "../../datasources"
import { venueStateMapping } from "../../global";
import { BaseLogger } from "../../logging"
import { orgIdsQueryProperty, countryQueryProperty, operationsQueryProperty, firmwareVersionQueryProperty, currentStatusQueryProperty, infraCategoryPathProperty, infraTypeQueryProperty, infraStatusQueryProperty, tasksQueryProperty, exportQueryProperty, venuestateQueryProperty } from "../../models";
import { InfrastructureRepository, VenueRepository, OrganizationRepository } from "../../repositories"
import { OrgUtility, VenueFunctions } from "../../services"
import { offsetProperty, limitProperty } from "./telemetry.userdevices.controller";
import moment from "moment";
import { GraphService } from "../../services/graph.service";
import { APIClient, APIClientBindings } from "../../components";

export class TelemetryVenueChildController extends BaseLogger {
    constructor(
        @repository(InfrastructureRepository) public infrastructureRepository: InfrastructureRepository,
        @repository(VenueRepository) public venueRepository: VenueRepository,
        @repository(OrganizationRepository) public organizationRepository: OrganizationRepository,
        @inject(RestBindings.Http.REQUEST) protected req: Request,
        @inject('datasources.db') private DataSource: DbDataSource,
        @inject('services.org-service') private orgUtil: OrgUtility,
        @inject(APIClientBindings.CLIENT) private apiClient: APIClient,
        @inject("services.graph-service") private graphService: GraphService,
        @inject("services.venue-functions") private venueFunctions: VenueFunctions,
        @inject(AuthenticationBindings.CURRENT_USER, { optional: true }) private currentUser: IdentityContext,
    ) {
        currentUser = currentUser || {}
        super({method: currentUser.method, identifier:`${currentUser.tokenType} user:${currentUser?.identityId || 'unknown'}`, url: currentUser.url, os: currentUser.os, browser: currentUser.browser})
    }
    @authenticate({
        strategy: 'auth0-jwt',
        options: { scopes: [PERMISSION.VENUE.VIEW], checkForVenue: true }
    })
    @get('/venues/{id}/children/count', {
        summary: 'Get filtered child venue counts',
        description: `Returns aggregated counts of child venues (sub-venues) under the specified parent venue with optional infrastructure status breakdown and filtering support.

**Purpose:**
- Retrieve child venue count metrics for hierarchical navigation
- Support filtering to provide counts matching specific search/filter criteria
- Enable infrastructure status breakdown (online/offline/issues) when parent venue included
- Provide counts for child venue list navigation and filtering

**Key Validations:**
- Parent venue must exist and be active
- User must have access to the venue's organization
- User must have venue-level access permissions for the specific venue
- Search input sanitized (SQL-escaped)

**Path Parameters:**
- \`id\` (number, required): Parent venue ID

**Query Parameters:**
- \`search\` (string, optional): Search filter by child venue name
- \`includeCurrentVenue\` (boolean, optional): Include parent venue in counts with infrastructure breakdown (default: \`false\`)
- \`country\` (string, optional): Comma-separated country codes filter (case-insensitive)
- \`firmwareVersion\` (string, optional): Comma-separated firmware versions filter (queries firmware microservice)
- \`state\` (string, optional): Comma-separated venue state codes filter
- \`operations\` (string, optional): Comma-separated operations filter (\`ticket\`, \`alarm\`, \`firmware\`)

**Response:**
- When \`includeCurrentVenue=false\` (default): Returns object with \`all\` property
  - \`all\` (number): Total count of child venues matching filters
- When \`includeCurrentVenue=true\`: Returns object with infrastructure status breakdown:
  - \`all\` (number): Total count of child venues matching filters
  - \`offline\` (number): Count of child venues where all infrastructure is offline
  - \`online\` (number): Count of child venues with at least one online infrastructure or no infrastructure
  - \`issues\` (number): Count of child venues with open alarm alerts

**Behavior:**
- Venue access validated through \`verifyVenueLevel\` check
- Queries child venues where parent venue ID is in \`parent_path\` array
- When \`includeCurrentVenue=false\`: simple count of matching child venues
- When \`includeCurrentVenue=true\`: includes infrastructure and alerts data
  - Joins with \`Infrastructure\` table for status counts
  - Joins with \`alerts\` table for alarm counts
  - Offline: \`totalinfras > 0\` and \`onlineinfras = 0\` and \`offlineinfras > 0\`
  - Online: \`totalinfras = 0\` or \`totalrealinfras = 0\` or \`onlineinfras > 0\`
  - Issues: venues with \`alarm\` count > 0
  - Infrastructure rollup includes child venues using \`children\` array
  - Only counts enabled infrastructure (\`enabled = true\`)
- Search performs case-insensitive search on child venue names
- Country filter applies uppercase comparison
- Operations filter checks alerts table:
  - \`ticket\` → \`alert_type = 'ticket'\`
  - \`alarm\` → \`alert_type = 'alarm'\`
  - \`firmware\` → \`alert_type = 'notification'\`
  - Checks venue ID in \`affected_venues\` array or direct venue match
- Firmware filter queries firmware microservice for venue-version mapping
  - Returns zero counts if no venues match firmware versions
- All filters applied via SQL WHERE and HAVING clauses

**Error Responses:**
- \`404\`: Parent venue not found
- \`403\`: Access denied to organization or venue
- \`500\`: Internal server error or microservice communication failure`,
        responses: {
            '200': {
                description: 'get venue children count',
                content: {
                    'application/json': {
                        schema: {
                            title: 'VenueChildren',
                            description: 'Venue children count',
                            type: 'object',
                            properties: {
                                all: { type: 'number' }
                            }
                        },
                    },
                }
            }
        }
    })
    @tags("APIs")
    async getVenueChildrenCount(
        @param({
            name: 'id',
            in: 'path',
            description: 'venueId',
            required: true,
            schema: { type: 'integer', minimum: 1 },
        })
        id: number,
        @param({
            name: 'search',
            in: 'query',
            description: 'Search by venue name',
            schema: { type: 'string', minimum: 2 },
        })
        search: string,
        @param({
            name: 'includeCurrentVenue',
            in: 'query',
            description: 'Include current venue in the list',
            schema: { type: 'boolean', default: false }
        })
        includeCurrentVenue: boolean,
        @param(countryQueryProperty) country: string,
        @param(firmwareVersionQueryProperty) firmwareVersion: string,
        @param(venuestateQueryProperty) state: string,
        @param(operationsQueryProperty) operations: string
    ): Promise<any | null> {
        try {

            var searchQuery = '';

            const venueRes: any = await this.venueRepository.findOne({ where: { venueId: id, isActive: true }, fields: ['venueId', 'orgId'] });
            if (!venueRes) {
                this.error(`Error: ${ErrorMessage.VENUE_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.VENUE_NOT_FOUND,
                    ErrorCode.VENUE_NOT_FOUND,
                )
            }

            const validateOrg = await this.orgUtil.verifyParent(venueRes.orgId);

            this.orgUtil.verifyVenueLevel({ sessionId: venueRes.orgId, venueId: id });

            const viewFieldsList: Set<string> = new Set(['venue.venue_id', 'name']);

            let venueFilter: Set<string> = new Set([`where ${id} = any(parent_path) and venue.is_active = true`]);
            let venueHavingFilter: Set<string> = new Set();

            if (search) {
                if (search?.includes('\'')) {
                    search = search.replace(/'/g, "''");
                }
                const searchFilter: string[] = [];
                searchFilter.push(`name ilike '%${search}%'`)
                searchQuery = `and (${searchFilter.join(' or ')})`
            }

            let mainQuery = ''
            var requiredCountry: any = Util.toArray(country, false)
            if (requiredCountry?.length) {
                venueFilter.add(`venue.country in(${requiredCountry.map((it: any) => `UPPER('${it}')`).join(',')})`);
            }

            var requiredState: any = Util.toArray(state, false)
            if (requiredState?.length) {
                venueFilter.add(requiredState.length ? `venue.state in(${requiredState.join()})` : '')
            }

            var requiredOperations: any = Util.toArray(operations, false)
            requiredOperations = requiredOperations
            .reduce((acc: string[], it: string) => {
                switch (it) {
                    case 'ticket':
                        acc.push("'ticket'")
                        break;
                    case 'alarm':
                        acc.push("'alarm'")
                        break;
                    case 'firmware':
                        acc.push("'notification'")
                        break;
                }
                return acc;
            }, [])
            if (requiredOperations?.length) {
                venueHavingFilter.add(` count(alert.id) filter (where
                    (alert.venue_id = venue.venue_id or alert.venue_id = any(venue.children) or venue.venue_id = any(alert.affected_venues) or ((venue.children) && (alert.affected_venues))) 
                     and alert.alert_type in(${requiredOperations.join(',')})) > 0`)
            }

            var requiredVersion: any = Util.toArray(firmwareVersion, false)
            if (requiredVersion?.length) {
                var orgArray = [] as any;
                orgArray?.push(venueRes?.orgId);
                const versionfilter = await this.apiClient.interMicroServiceCall({method: 'GET', url: `${process.env.FIRMWARE_URL}/firmware/upgrade/org/${venueRes?.orgId}/venues?firmwareVersion=${requiredVersion.join(',')}&&orgs=${orgArray?.join(',')}`});
                const venuewithVersions = versionfilter?.data ? versionfilter?.data : []
                if (venuewithVersions?.length == 0) {
                    return {"all": 0, "offline": 0, "online": 0, "issues": 0}
                }
                if (venuewithVersions?.length != 0) {
                    venueFilter.add(` venue.venue_id in(${venuewithVersions.join()})`)
                }
            }

            const havingQuery = venueHavingFilter.size ? `having ${Array.from(venueHavingFilter).join(' and ')}` : '';

            if (includeCurrentVenue) {
                viewFieldsList.add (`count(distinct infra.infra_item_id) :: integer as totalinfras,
	                count(case when infra.real_infra = true then 1 end) :: integer as totalrealinfras,
                    count (case
                    when infra.status = 'disconnected' and infra.real_infra = true and enabled = true
                    then 1
                    end) :: integer as offlineinfras,
                    count (case
                    when infra.status = 'connected' and infra.real_infra = true and enabled = true
                    then 1
                    end) :: integer as onlineinfras,
	            count(alert.id) filter (where alert.alert_type = 'alarm') as alarm`)

                mainQuery = `   
                with result as (
                select
                ${Array.from(viewFieldsList).join(', ')}
                from "Venue" venue
	            left join "Infrastructure" infra on ((venue.venue_id = infra.venue_id or infra.venue_id = any(venue.children)) and infra.is_active = true)
                left join (select id, alert_type, venue_id, affected_venues, alert_impact from alerts where alert_status = 'open') alert
                on (alert.venue_id = venue.venue_id or alert.venue_id = any(venue.children) or venue.venue_id = any(alert.affected_venues) or ((venue.children) && (alert.affected_venues)))
                ${Array.from(venueFilter).join(' and ')} ${searchQuery}
	            group by venue.venue_id
                ${havingQuery}
                )
                select count(*)::int as all,
			    count(case when totalinfras > 0 and onlineinfras = 0 and offlineinfras > 0 then 1 end):: integer as "offline",
			    count(case when totalinfras = 0 or totalrealinfras = 0 or onlineinfras > 0 then 1 end):: integer as "online",
			    count(case when alarm > 0 then 1 end):: integer as "issues"
			    from result`
            } else {
                mainQuery = `
                with result as (
                select 	
                ${Array.from(viewFieldsList).join(', ')}
                from "Venue" venue
                where ${id} = any(parent_path) and venue.is_active = true
                ${searchQuery}
                )
                select count(*)::int as all from result
                `
            }
            //console.log(mainQuery);
            const res = await this.DataSource.execute(mainQuery);

            return res[0];
        } catch (error: any) {
            this.error(`Error: `,error)
            Util.throwInternalError(error)
        }
    }

    @authenticate({
        strategy: 'auth0-jwt',
        options: { scopes: [PERMISSION.VENUE.VIEW], checkForVenue: true }
    })
    @get('/venues/{id}/children', {
        summary: 'Get hierarchical child venue list with enrichment',
        description: `Returns a paginated, filterable list of child venues under the specified parent venue with extensive enrichment from microservices, hierarchical tree building, and multi-view mode support.

**Purpose:**
- Retrieve child venues list for hierarchical navigation and management
- Support multi-view modes (Network/Business/Deployment) with different data requirements
- Enable data grid operations: pagination, sorting, searching, column selection, filtering
- Provide enriched data from multiple microservices (tickets, firmware, quotes, traffic, clients, connectivity, reboot trends, temperature)
- Build hierarchical tree structures when filters applied
- Support alarm zone visualization with color-coded severity
- Enable state-based sorting for workflow prioritization

**Key Validations:**
- Parent venue must exist and be active
- User must have access to the venue's organization
- User must have venue-level access permissions for the specific venue
- Search input sanitized (SQL-escaped)
- Column names validated against allowed list

**Path Parameters:**
- \`id\` (number, required): Parent venue ID

**Query Parameters:**
- \`offset\` (number, optional): Pagination offset (default: \`0\`)
- \`limit\` (number, optional): Page size (default: \`10\`, minimum: \`1\`)
- \`viewType\` (string, optional): View mode (\`Network\`, \`Business\`, \`Deployment\`; default: \`Network\`)
- \`timezoneOffset\` (string, optional): User's timezone offset for date formatting
- \`columns\` (string, optional): Comma-separated column list (options: Operations, Infrastructure, Traffic, Clients, Firmware, Country, State, In-Service, Cost, Proposed, VenueAddress, Proposal Count, Tasks, MAC Address, UpTime, Statistics, Room, Speedtest, Private IP, Public IP, AP Profile, Switch Profile, RF Profile, Radio 2G, Radio 5G, Radio 6G, Alarms, Connectivity, MaxUptime, PeakTemperature, RebootTrend, Notes, CreatedAt)
- \`search\` (string, optional): Search by child venue name or notes (Business view)
- \`filter\` (string, optional): Pre-defined filter (\`All\`, \`Issues\`, \`Offline\`, \`Design\`, \`Deployment\`, \`Live\`, \`Disabled\`, \`Online\`, \`Not Initialized\`, \`No Photos\`, \`Not Installed\`, \`Not Validated\`, \`Pending Tasks\`, \`Completed\`; default: \`All\`)
- \`order\` (string, optional): Sorting order (\`DESC\` or \`ASC\`; default: \`ASC\`)
- \`orderBy\` (string, optional): Sorting column (Name, State, Room, Country, In-Service, Infrastructure, Status, UpTime, Private IP, Public IP, AP Profile, Switch Profile, RF Profile, Alarms, CreatedAt, MaxUptime, Firmware; default: \`venue_id\`)
- \`stateSorting\` (boolean, optional): Enable view-specific state priority sorting (default: \`false\`)
- \`getAlarms\` (boolean, optional): Enable alarm zone visualization mode, forces \`filter=Issues\` (default: \`false\`)
- \`includeCurrentVenue\` (boolean, optional): Include parent venue in results with hierarchy building (default: \`false\`)
- \`exportData\` (boolean, optional): Enable export mode (no pagination, returns all matching)
- \`country\` (string, optional): Comma-separated country codes filter
- \`firmwareVersion\` (string, optional): Comma-separated firmware versions filter (queries firmware microservice)
- \`state\` (string, optional): Comma-separated venue state codes filter
- \`operations\` (string, optional): Comma-separated operations filter (\`ticket\`, \`alarm\`, \`firmware\`)

**Response:**
- When \`includeCurrentVenue=false\`: Returns flat array of child venue objects
- When \`includeCurrentVenue=true\`: Returns hierarchical array with nested \`children\` arrays
- Common venue properties: venueId, venueName, orgId, venueType, leafNode, parentVenueId, parentPath
- \`zone\` property (Network/Deployment views, or \`getAlarms=true\`):
  - \`RED_ZONE\`: Critical alarms (impact = 2)
  - \`ORANGE_ZONE\`: Major alarms (impact = 1)
  - \`YELLOW_ZONE\`: Minor alarms (impact = 0)
  - \`GREEN_ZONE\`: No alarms
- View-specific properties:
  - Network view: apCount, switchCount, offlineAP, offlineSwitch, zone
  - Business view: state, country, inService, cost, quoted, proposalCount
  - Deployment view: apCount, switchCount, offlineAP, offlineSwitch, pendingTasks, totalTasks, zone
- Column-based conditional properties:
  - Infrastructure: totalInfras, onlineInfras
  - Operations: optTicketCount, optAlarmCount, optScheduleCount
  - Alarms: criticalAlarms, majorAlarms, minorAlarms, criticalAlarmVenues, majorAlarmVenues, minorAlarmVenues
  - Firmware: firmwareVersion, previousVersion, firmwareStatus, firmwareCount, scheduleId, scheduleDate, scheduleSnoozed, defaultSchedule, venueTimezone
  - Traffic: uplink, downlink (from graph service)
  - Clients: clients array (from graph service)
  - Connectivity: connectivity object with 7-day data and percentageOverallConnected
  - RebootTrend: rebootTrend array with 7-day data
  - PeakTemperature: peak_temperature value
  - UpTime/MaxUptime: uptimeReported, max_uptime, realInfras flag
  - Notes: venueNotes
  - CreatedAt: createdAt timestamp
- \`highlighted\` flag when filters/search applied

**Behavior:**
- Venue access validated through \`verifyVenueLevel\` check
- When \`getAlarms=true\`: forces \`filter='Issues'\` and includes alarm zone visualization
  - \`leafNode\` logic: false if child venues have critical/major alarms, else true
- Query behavior:
  - \`includeCurrentVenue=false\`: queries \`parent_venue_id = {id}\` for direct children
  - \`includeCurrentVenue=true\`: queries \`{id} = any(parent_path)\` for all descendants plus parent
- Network and Deployment views:
  - Join with \`Infrastructure\` for counts and status
  - Join with \`alerts\` for alarm/ticket/notification counts
  - Infrastructure rollup includes child venues using \`children\` array
  - Zone color-coding based on alarm impact levels
- Filter behaviors:
  - \`Issues\`: venues with open alarms (\`alarm\` count > 0)
  - \`Offline\`: venues where all enabled infrastructure offline
  - \`Online\`: venues with at least one online infrastructure or no enabled infrastructure
  - \`Pending Tasks\`, \`Completed\`, task-specific filters apply to infrastructure
  - State filters: \`Design\` (state=2), \`Deployment\` (state=1), \`Live\` (state=4), \`Disabled\` (state=3)
- State sorting (when \`stateSorting=true\`):
  - Network view: Live→Design→Deployment→Disabled
  - Deployment view: Deployment→Design→Live→Disabled
  - Applied before \`orderBy\` parameter
- Firmware sorting: when \`orderBy=Firmware\`, queries firmware microservice for version-based sort order
- Hierarchy building (when \`includeCurrentVenue=true\` with filters/search):
  - Includes parent venues to complete hierarchy using \`parentPath\` arrays
  - Marks matching venues with \`highlighted=true\`
  - Non-matching parents included for tree structure with \`highlighted=false\`
- Parallel microservice enrichment:
  - Ticket counts from support microservice (when applicable)
  - Firmware versions from firmware microservice
  - Quotes, costs, proposals from billing microservice
  - Traffic trends from graph service (current timestamp)
  - Client counts from graph service (current timestamp)
  - Connectivity data from graph service (7-day historical)
  - Reboot trends from graph service (7-day historical)
  - Peak temperature from graph service
- Sorting:
  - \`In-Service\`, \`CreatedAt\`: reverses ASC/DESC order (newest first by default)
  - \`UpTime\`, \`MaxUptime\`: sorts by \`realInfras\` flag first (venues with real infrastructure prioritized)
  - \`Alarms\`: sorts by critical count, then major count
- Export mode (\`exportData=true\`): removes pagination for full dataset export
- Column selection controls which fields returned and microservice calls made
- Connectivity calculation: averages 7-day percentageConnected across all data points

**Error Responses:**
- \`404\`: Parent venue not found
- \`403\`: Access denied to organization or venue
- \`500\`: Internal server error or microservice communication failure`,
        responses: {
            '200': {
                description: 'get venues for organization',
                content: {
                    'application/json': {
                        schema: {
                            title: 'OrganizationVenues',
                            description: 'Venue data for organization',
                            type: 'object'
                        },
                    },
                }
            }
        }
    })
    @tags("APIs")
    async getChildVenues(
        @param({
            name: 'id',
            in: 'path',
            description: 'venueId',
            required: true,
            schema: { type: 'integer', minimum: 1 },
        })
        id: number,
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
            description: 'List of columns with comma seperated [Operations, Infrastructure, Traffic, Clients, Firmware, Country, State, In-Service, Cost, Proposed, VenueAddress, Proposal Count, Tasks,MAC Address, Operations, UpTime, Statistics, Room, Speedtest, Private IP, Public IP, AP Profile, Switch Profile, RF Profile, Radio 2G, Radio 5G, Radio 6G, Alarms, Connectivity, UpTime, CreatedAt, MaxUptime, PeakTemperature, RebootTrend, Notes]',
            schema: { type: 'string' },
        })
        columns: string,
        @param({
            name: 'search',
            in: 'query',
            description: 'Search by infra name, infra status, tasks, room, notes',
            schema: { type: 'string', minimum: 2 },
        })
        search: string,
        @param({
            name: 'filter',
            in: 'query',
            description: 'Filter by',
            schema: { type: 'string', enum: ['All', 'Issues', 'Offline', 'Design', 'Deployment', 'Live', 'Disabled', 'Online', 'Not Initialized', 'No Photos', 'Not Installed', 'Not Validated', 'Pending Tasks', 'Completed'], default: 'All' },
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
            description: 'Sorting key',
            schema: { type: 'string', enum: ['Name', 'State', 'Room', 'Country', 'In-Service', 'Infrastructure', 'Status', 'UpTime', 'Private IP', 'Public IP', 'AP Profile', 'Switch Profile', 'RF Profile', 'Alarms', 'CreatedAt', 'MaxUptime','Firmware'] },
        })
        orderBy: string,
        @param({
            name: 'stateSorting',
            in: 'query',
            description: 'Enable state sorting for venues. Primary sorting will be based on views, then on orderBy parameter',
            schema: { type: 'boolean', default: false},
        })
        stateSorting: boolean,
        @param({
            name: 'getAlarms',
            in: 'query',
            description: 'Set to true if zone has to be returned',
            schema: { type: 'boolean', default: false},
        })
        getAlarms: boolean,
        @param({
            name: 'includeCurrentVenue',
            in: 'query',
            description: 'Include current venue in the list',
            schema: { type: 'boolean', default: false }
        })
        includeCurrentVenue: boolean,
        @param(exportQueryProperty) exportData: boolean,
        @param(countryQueryProperty) country: string,
        @param(firmwareVersionQueryProperty) firmwareVersion: string,
        @param(venuestateQueryProperty) state: string,
        @param(operationsQueryProperty) operations: string,
    ): Promise<any | null> {
        try {
            offset = offset ? offset : offsetProperty.schema.default;
            limit = limit ? limit : limitProperty.schema.default;
            orderBy = orderBy ? orderBy : 'venue_id';
            order = order ? order : 'ASC';
            filter = filter ? filter.trim() : 'All';
            getAlarms = getAlarms ? getAlarms : false;
            if(getAlarms == true) { filter = 'Issues'};
            var stateSortingQuery = '';
            var searchQuery = '';

            const venueRes: any = await this.venueRepository.findOne({ where: { venueId: id, isActive: true }, fields: ['venueId', 'orgId'] });
            if (!venueRes) {
                this.error(`Error: ${ErrorMessage.VENUE_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.VENUE_NOT_FOUND,
                    ErrorCode.VENUE_NOT_FOUND,
                )
            }

            const validateOrg = await this.orgUtil.verifyParent(venueRes.orgId);

            this.orgUtil.verifyVenueLevel({ sessionId: venueRes.orgId, venueId: id });

            var leafNode = `leaf_node`
            //leaf node value for alarm dashboard
            if(getAlarms == true) {
                leafNode = `case when (count(distinct alert.id) filter (where (alert.alert_impact = 2 or alert.alert_impact = 1) and alert.alert_type = 'alarm' and alert.venue_id = any(venue.children)))::integer > 0 then false else true end as leaf_node`
            }

            const viewFieldsList: Set<string> = new Set(['venue.venue_id', 'venue.org_id', 'name', 'venue_type', `${leafNode}`, 'parent_venue_id', 'parent_path']);
            const returnFieldList: Set<string> = new Set(['venue_id as "venueId"', 'org_id as "orgId"', 'name as "venueName"', 'venue_type as "venueType"', 'leaf_node as "leafNode"', 'parent_venue_id as "parentVenueId"', 'parent_path as "parentPath"']);

            const sortingFieldList: Map<string, string> = new Map();
            sortingFieldList.set('Name', 'lower(name)');

            var viewInfraJoin: string = ""
            var viewOptJoin: string = ""
            var viewGroupBy: string = ""
            let venueFilter: Set<string> = new Set(['where venue.is_active = true']);
            let venueHavingFilter: Set<string> = new Set();

            const offsetLimit = `offset ${offset} limit ${limit}`;
            //returnFieldList.add('true as highlighted')

            if(viewType == 'Network' || viewType == 'Deployment' || getAlarms == true) {
                viewFieldsList.add(`case when count(distinct alert.id) filter (where alert.alert_impact = 2 and alert.alert_type = 'alarm')::integer > 0 then '${CONSTANT.ALARM_ZONE.RED_ZONE}' else case when count(distinct alert.id) filter (where alert.alert_impact = 1 and alert.alert_type = 'alarm')::integer > 0 then '${CONSTANT.ALARM_ZONE.ORANGE_ZONE}' else case when count(distinct alert.id) filter (where alert.alert_impact = 0 and alert.alert_type = 'alarm')::integer > 0 then '${CONSTANT.ALARM_ZONE.YELLOW_ZONE}' else '${CONSTANT.ALARM_ZONE.GREEN_ZONE}' end end end zone`);
                returnFieldList.add(`zone`);
                
                viewOptJoin = `left join (select id, alert_type, venue_id, affected_venues, alert_impact from alerts where alert_status = 'open') alert 
                on (alert.venue_id = venue.venue_id or alert.venue_id = any(venue.children) or venue.venue_id = any(alert.affected_venues) or ((venue.children) && (alert.affected_venues)))`;
                viewGroupBy = "group by venue.venue_id"
            }

            if (viewType == 'Network' || viewType == 'Deployment') {
                viewFieldsList.add("count(distinct infra.infra_item_id) filter (where infra.status = 'disconnected' and infra.infra_category = 1)::integer as offlineap")
                viewFieldsList.add("count(distinct infra.infra_item_id) filter (where infra.status = 'disconnected' and infra.infra_category = 2)::integer as offlineswitch")
                viewFieldsList.add("count(distinct infra.infra_item_id) filter (where infra.real_infra = true)::integer as realinfra")
                viewFieldsList.add('count(distinct infra.infra_item_id) filter (where infra.infra_category = 1)::integer as ap_count')
                viewFieldsList.add('count(distinct infra.infra_item_id) filter (where infra.infra_category = 2)::integer as switch_count')

                returnFieldList.add('ap_count as "apCount"')
                returnFieldList.add('switch_count as "switchCount"')
                returnFieldList.add('offlineap as "offlineAP"')
                returnFieldList.add('offlineswitch as "offlineSwitch"')

                viewInfraJoin = `left join "Infrastructure" infra on ((venue.venue_id = infra.venue_id or infra.venue_id = any(venue.children)) and infra.is_active = true)`
                
                viewOptJoin = `left join (select id, alert_type, venue_id, affected_venues, alert_impact from alerts where alert_status = 'open') alert 
                on (alert.venue_id = venue.venue_id or alert.venue_id = any(venue.children) or venue.venue_id = any(alert.affected_venues) or ((venue.children) && (alert.affected_venues)))`
                
                viewGroupBy = "group by venue.venue_id"

            }

            if (columns?.includes('Notes')) {
                viewFieldsList.add('venue.venue_notes')
                returnFieldList.add('venue_notes as "venueNotes"')
            }

            if (columns) {
                if (columns?.includes('State')) {
                    viewFieldsList.add('state');
                    returnFieldList.add('state');
                    sortingFieldList.set("State", 'state');
                    
                    if (stateSorting == true) {
                        if (viewType == 'Network') {
                            stateSortingQuery = `case when state = 4 then 0 when state = 2 then 1 when state = 1 then 2 when state = 3 then 3 else 4 end`
                        } else if (viewType == 'Business') {
                            stateSortingQuery = ``
                        } else if (viewType == 'Deployment') {
                            stateSortingQuery = `case when state = 1 then 0 when state = 2 then 1 when state = 4 then 2 when state = 3 then 3 else 4 end`
                        }
                    }
                }
                if (columns?.includes('Country')) {
                    viewFieldsList.add('venue.country');
                    returnFieldList.add('country');
                    sortingFieldList.set("Country", 'country');
                }
                if (columns?.includes('In-Service')) {
                    viewFieldsList.add('venue.created_at')
                    returnFieldList.add('created_at as "inService"')
                    sortingFieldList.set("In-Service", 'created_at');
                }
                if (columns?.includes('CreatedAt')) {
                    viewFieldsList.add('venue.created_at as "createdAt"')
                    returnFieldList.add('"createdAt"')
                    sortingFieldList.set("CreatedAt", '"createdAt"');
                }
                if (columns?.includes('VenueAddress')) {
                    viewFieldsList.add('venue_address')
                    returnFieldList.add('venue_address as "venueAddress"')
                }
                if (columns?.includes('Infrastructure')) {
                    viewFieldsList.add("count(distinct infra.infra_item_id) filter (where infra.status = 'connected')::integer as onlineinfras")
                    viewFieldsList.add("count(distinct infra.infra_item_id)::integer as totalinfras")
                    viewFieldsList.add('count(distinct infra.infra_item_id) filter (where infra.infra_category = 1)::integer as ap_count')
                    viewFieldsList.add('count(distinct infra.infra_item_id) filter (where infra.infra_category = 2)::integer as switch_count')

                    returnFieldList.add('ap_count as "apCount"')
                    returnFieldList.add('switch_count as "switchCount"')
                    returnFieldList.add('totalinfras as "totalInfras"')
                    returnFieldList.add('onlineinfras as "onlineInfras"')

                    viewInfraJoin = `left join "Infrastructure" infra on ((venue.venue_id = infra.venue_id or infra.venue_id = any(venue.children)) and infra.is_active = true)`
                    viewGroupBy = "group by venue.venue_id"
                    sortingFieldList.set("Infrastructure", '(ap_count+switch_count)')
                }

                if (columns?.includes('Operations')) {
                    viewFieldsList.add("count(distinct alert.id) filter (where alert.alert_type = 'ticket')::integer as ticket")
                    viewFieldsList.add("count(distinct alert.id) filter (where alert.alert_type = 'alarm')::integer as alarm")
                    viewFieldsList.add("count(distinct alert.id) filter (where alert.alert_type = 'notification')::integer as notification")

                    returnFieldList.add('ticket as "optTicketCount"')
                    returnFieldList.add('alarm as "optAlarmCount"')
                    returnFieldList.add('notification as "optScheduleCount"')

                    viewOptJoin = `left join (select id, alert_type, venue_id, affected_venues, alert_impact from alerts where alert_status = 'open') alert 
                    on (alert.venue_id = venue.venue_id or alert.venue_id = any(venue.children) or venue.venue_id = any(alert.affected_venues) or ((venue.children) && (alert.affected_venues)))`
                    viewGroupBy = "group by venue.venue_id"
                }

                if (columns?.includes('Alarms')) {
                    viewFieldsList.add("count(distinct alert.id) filter (where alert.alert_type = 'alarm' and alert.alert_impact = 2)::integer as criticalalarm")
                    viewFieldsList.add("count(distinct alert.id) filter (where alert.alert_type = 'alarm' and alert.alert_impact = 1)::integer as majoralarm")
                    viewFieldsList.add("count(distinct alert.id) filter (where alert.alert_type = 'alarm' and alert.alert_impact = 0)::integer as minoralarm")

                    viewFieldsList.add("array_agg(distinct alert.venue_id) filter(where alert_impact = 2 and alert_type = 'alarm')::int[] as criticalalarmvenues")
                    viewFieldsList.add("array_agg(distinct alert.venue_id) filter(where alert_impact = 1 and alert_type = 'alarm')::int[] as majoralarmvenues")
                    viewFieldsList.add("array_agg(distinct alert.venue_id) filter(where alert_impact = 0 and alert_type = 'alarm')::int[] as minoralarmvenues")

                    returnFieldList.add('criticalalarm as "criticalAlarms"')
                    returnFieldList.add('majoralarm as "majorAlarms"')
                    returnFieldList.add('minoralarm as "minorAlarms"')

                    returnFieldList.add('criticalalarmvenues as "criticalAlarmVenues"')
                    returnFieldList.add('majoralarmvenues as "majorAlarmVenues"')
                    returnFieldList.add('minoralarmvenues as "minorAlarmVenues"')

                    viewOptJoin = `left join (select id, alert_type, venue_id, affected_venues, alert_impact from alerts where alert_status = 'open') alert 
                    on (alert.venue_id = venue.venue_id or alert.venue_id = any(venue.children) or venue.venue_id = any(alert.affected_venues) or ((venue.children) && (alert.affected_venues)))`
                    viewGroupBy = "group by venue.venue_id"
                    sortingFieldList.set("Alarms", `"criticalAlarms" ${order}, "majorAlarms"`)
                }

                if (columns?.includes('Tasks')) {
                    viewFieldsList.add("(count(distinct infra_item_id) filter (where infra.installed = false)+count(distinct infra_item_id) filter (where infra.photos = false)+count(distinct infra_item_id) filter (where infra.initialized = false)+count(distinct infra_item_id) filter (where infra.validated = false))::integer as pendingtasks")
                    viewFieldsList.add("(count(distinct infra_item_id) filter (where infra.installed is not null)+count(distinct infra_item_id) filter (where infra.photos is not null)+count(distinct infra_item_id) filter (where infra.initialized is not null)+count(distinct infra_item_id) filter (where infra.validated is not null))::integer as totaltasks")
                    viewInfraJoin = `left join "Infrastructure" infra on ((venue.venue_id = infra.venue_id or infra.venue_id = any(venue.children)) and infra.is_active = true)`
                    viewGroupBy = "group by venue.venue_id"
                    
                    returnFieldList.add(`pendingtasks as "pendingTasks"`)
                    returnFieldList.add(`totaltasks as "totalTasks"`)
                }
                
                if (columns?.includes('UpTime')) {
                    viewFieldsList.add(`coalesce(round(avg(uptime_reported::numeric) filter (where status = 'connected' and enabled = true) ,0)::double precision,0) as uptime_reported`);
                    viewFieldsList.add(`bool_or(real_infra) as real_infras`);

                    returnFieldList.add('uptime_reported as "uptimeReported"');
                    returnFieldList.add('real_infras as "realInfras"');

                    sortingFieldList.set("UpTime", 'real_infras desc nulls last, uptime_reported');

                    viewInfraJoin = `left join "Infrastructure" infra on ((venue.venue_id = infra.venue_id or infra.venue_id = any(venue.children)) and infra.is_active = true)`
                    viewGroupBy = "group by venue.venue_id"
                }

                if (columns?.includes('MaxUptime')) {
                    viewFieldsList.add(`coalesce(max(uptime_reported::int) filter (where status = 'connected' and enabled = true) ,0) as max_uptime`);
                    viewFieldsList.add(`bool_or(real_infra) as real_infras`);

                    returnFieldList.add('max_uptime as "max_uptime"');
                    returnFieldList.add('real_infras as "realInfras"');

                    sortingFieldList.set("MaxUptime", 'real_infras desc nulls last, max_uptime');

                    viewInfraJoin = `left join "Infrastructure" infra on ((venue.venue_id = infra.venue_id or infra.venue_id = any(venue.children)) and infra.is_active = true)`
                    viewGroupBy = "group by venue.venue_id"
                }
            }


            // if (this.currentUser.permissionId == id && this.currentUser.allVenues == false && this.currentUser.orgTypeId != 2) {
            //     var venueList = this.orgUtil.allowedVenues(id);
            //     orglistQuery = `  org_list as (select unnest(children) as org_id from "Organization" where org_id = ${id} and is_active = true),`
            //     if (venueList.length == 0) {
            //         orgQuery = `and (venue.org_id in (select org_id from org_list))`
            //     } else {
            //         allowedvenuesQuery = `or venue.venue_id in (${venueList.join()})`
            //         orgQuery = `and ((venue.org_id in (select org_id from org_list) and venue.venue_type = 1) ${allowedvenuesQuery} )`
            //         venueTypeQuery = ''
            //     }
            // }


            const _orderKeyValue = sortingFieldList.get(orderBy);
            if (_orderKeyValue) {
                if (orderBy == 'In-Service' || orderBy == 'CreatedAt') {
                    if (order == 'ASC') order = 'DESC'; else if (order == 'DESC') order = 'ASC';
                }
                if(orderBy == 'State') {
                    stateSortingQuery = '';
                }
                orderBy = _orderKeyValue;
            } else if (orderBy == 'Firmware' && columns?.includes('Firmware')) {
                let venueFwOrder = await this.apiClient.interMicroServiceCall({ method: 'GET', url: `${process.env.FIRMWARE_URL}/firmware/version/sort?venueId=${id}&order=${order}` });
                if (venueFwOrder?.data?.length) {
                    const fwOrderList = venueFwOrder.data;
                    orderBy = `case when venue_id = any(ARRAY[${fwOrderList}]) then 0 else 1 end,array_position(ARRAY[${fwOrderList}], venue_id) nulls last`;
                    order = ''
                } else {
                    orderBy = 'venue_id';
                }
            } else {
                orderBy = 'venue_id';
            }

            if (search) {
                if (search?.includes('\'')) {
                    search = search.replace(/'/g, "''");
                }
                const searchFilter: string[] = [];
                searchFilter.push(`name ilike '%${search}%'`)
                if (viewType == 'Business') {
                    searchFilter.push(` venue_notes ilike '%${search}%'`)
                }
                searchQuery = `and (${searchFilter.join(' or ')})`
            }

            if(filter == "Issues") {
                venueHavingFilter.add(`count(alert.id) filter (where alert.alert_type = 'alarm') > 0`)
            } else if (filter == "Offline") {
                venueHavingFilter.add(`(count(distinct infra_item_id) filter(where real_infra = true and enabled = true) > 0 
                                    and 
                                    count(distinct infra_item_id) filter(where status = 'connected' and enabled = true) = 0
                                    and
                                    count(distinct infra_item_id) filter(where status = 'disconnected' and enabled = true) > 0)`)
            } else if (filter == "Online") {
                venueHavingFilter.add(`(count(distinct infra_item_id) filter(where real_infra = true and enabled = true) = 0 
                                    or 
                                    count(distinct infra_item_id) = 0 
                                    or 
                                    count(distinct infra_item_id) filter(where status = 'connected' and enabled = true) > 0)`)
            }

            var requiredCountry: any = Util.toArray(country, false)
            if (requiredCountry?.length) {
                venueFilter.add(`venue.country in(${requiredCountry.map((it: any) => `UPPER('${it}')`).join(',')})`);
            }

            var requiredState: any = Util.toArray(state, false)
            if (requiredState?.length) {
                venueFilter.add(requiredState.length ? `venue.state in(${requiredState.join()})` : '')
            }

            var requiredOperations: any = Util.toArray(operations, false)
            requiredOperations = requiredOperations
            .reduce((acc: string[], it: string) => {
                switch (it) {
                    case 'ticket':
                        acc.push("'ticket'")
                        break;
                    case 'alarm':
                        acc.push("'alarm'")
                        break;
                    case 'firmware':
                        acc.push("'notification'")
                        break;
                }
                return acc;
            }, [])
            if (requiredOperations?.length) {
                venueHavingFilter.add(` count(alert.id) filter (where
                    (alert.venue_id = venue.venue_id or alert.venue_id = any(venue.children) or venue.venue_id = any(alert.affected_venues) or ((venue.children) && (alert.affected_venues))) 
                     and alert.alert_type in(${requiredOperations.join(',')})) > 0`)
            }

            var requiredVersion: any = Util.toArray(firmwareVersion, false)
            if (requiredVersion?.length) {
                var orgArray = [] as any;
                orgArray?.push(venueRes?.orgId);
                const versionfilter = await this.apiClient.interMicroServiceCall({method: 'GET', url: `${process.env.FIRMWARE_URL}/firmware/upgrade/org/${venueRes?.orgId}/venues?firmwareVersion=${requiredVersion.join(',')}&&orgs=${orgArray?.join(',')}`});
                const venuewithVersions = versionfilter?.data ? versionfilter?.data : []
                if (venuewithVersions?.length == 0) {
                    return []
                }
                if (venuewithVersions?.length != 0) {
                    venueFilter.add(`venue.venue_id in(${venuewithVersions.join()})`)
                }
            }

            const havingQuery = venueHavingFilter.size ? `having ${Array.from(venueHavingFilter).join(' and ')}` : '';
            let mainQuery = '';
            if (includeCurrentVenue) {
               
                if (search || filter != 'All' || country || firmwareVersion || state || operations || exportData == true) {
                    returnFieldList.add('highlighted');
                    venueFilter.add(`(${id} = any(parent_path))`)
                } else {
                    venueFilter.add(`(parent_venue_id = ${id} or venue.venue_id = ${id})`)
                }

                mainQuery = `
                with result as (
                select 	
                ${Array.from(viewFieldsList).join(', ')}
                from "Venue" venue 
                ${viewInfraJoin}
                ${viewOptJoin}
                ${Array.from(venueFilter).join(' and ')}
                ${searchQuery}
                ${viewGroupBy}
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
                    select ${Array.from(viewFieldsList).join(', ')}
                from "Venue" venue
                ${viewInfraJoin}
                ${viewOptJoin}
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
                order by len asc${stateSortingQuery ? ', ' + stateSortingQuery : ''}, ${orderBy} ${order}
                )
                select ${Array.from(returnFieldList).join(', ')} from combined_list
                ${offsetLimit}
                `
            } else {
                venueFilter.add(`parent_venue_id = ${id}`)
                mainQuery = `
                with result as (
                select 	
                ${Array.from(viewFieldsList).join(', ')}
                from "Venue" venue 
                ${viewInfraJoin}
                ${viewOptJoin}
                ${Array.from(venueFilter).join(' and ')}
                ${searchQuery}
                ${viewGroupBy}
                ${havingQuery}
                )
                select ${Array.from(returnFieldList).join(', ')} from result
                order by ${stateSortingQuery ? stateSortingQuery + ', ' : ''}${orderBy} ${order}
                ${offsetLimit}
                `
            }

            //console.log(mainQuery);
            let res = await this.DataSource.execute(mainQuery);

            if (res?.length > 0) {
                var firmwareData;
                var ticketData;
                var quoteData;
                var ticket = false, firmware = false, cost = false, quoted = false, proposals = false, traffic = false, clients = false, connectivity = false, rebootTrend = false, peakTemperature = false;
                var quoteColumns = [] as any;
                var venueIds = [] as any;
                let startDate = '';
                let endDate = '';
                let startDateReboot = '';
                let endDateReboot = '';

                for (let i = 0; i < res?.length; i++) {
                    venueIds.push(res[i]['venueId']);
                }

                if (columns?.includes('Firmware')) {
                    if (venueIds?.length > 0) {
                        firmware = true;
                    }
                }

                if (this.currentUser?.level! < 3 && (viewType == 'Network' || viewType == 'Deployment')) {
                    if (venueIds?.length > 0) {
                        ticket = true;
                    }
                }

                if (columns?.includes('Cost')) {
                    cost = true;
                    quoteColumns.push('cost');
                }

                if (columns?.includes('Proposal Count')) {
                    proposals = true;
                    quoteColumns.push('proposal');
                    quoteColumns.push('childrenProposal');
                }

                if (columns?.includes('Proposed')) {
                    quoted = true;
                    quoteColumns.push('proposed');
                }
                if (columns?.includes('Traffic')) {
                    traffic = true;
                }

                if (columns?.includes('Clients')) {
                    clients = true;
                }
                if (columns?.includes('Connectivity')) {
                    connectivity = true;
    
                    let result = Util.getDatesWithDaysGap(parseInt(timezoneOffset), 7)
                    startDate = result.startDate
                    endDate = result.endDate
                }
                if (columns?.includes('RebootTrend')) {
                    rebootTrend = true;

                    let result = Util.getDatesWithDaysGap(parseInt(timezoneOffset), 7, true)
                    startDateReboot = result.startDate
                    endDateReboot = result.endDate
                }
                if (columns?.includes('PeakTemperature')) {
                    peakTemperature = true;
                }

                const isShastaAdmin = this.currentUser.isShastaAdmin ? this.currentUser.isShastaAdmin : false;

                let [ticketRes, firmwareRes, quoteRes, trafficRes, clientRes, connectivityRes, rebootTrendRes, peakTemperatureRes]: any = await Promise.all([
                    ticket ? this.apiClient.interMicroServiceCall({method: 'GET', url: `${process.env.SUPPORT_URL}/ticket/venuelist/count?venueIds=${venueIds.join(',')}`}) : Promise.resolve({ data: null, error: null }),
                    firmware ? this.apiClient.interMicroServiceCall({method: 'GET', url: `${process.env.FIRMWARE_URL}/firmware/upgrade/version/list?venueIds=${venueIds.join(',')}`}) : Promise.resolve({ data: null, error: null }),
                    cost || quoted || proposals ? this.apiClient.interMicroServiceCall({method: 'GET',url: `${process.env.BILLING_URL}/venues/proposal/count?venueIds=${venueIds?.join(',')}&proposalFilter=${quoteColumns?.join(',')}`}) : Promise.resolve({ data: null, error: null }),
                    traffic ? this.graphService.getTrafficForVenues(venueIds, new Date().toISOString(), new Date().toISOString(), timezoneOffset) : Promise.resolve({}),
                    clients ? this.graphService.getClientsForVenues(venueIds, new Date().toISOString(), new Date().toISOString(), timezoneOffset) : Promise.resolve({}),
                    connectivity ? this.graphService.getCloudConnectivityForVenues(venueIds, startDate, endDate, timezoneOffset) : Promise.resolve({}),
                    rebootTrend ? this.graphService.getRebootTrendForVenues(venueIds, startDateReboot, endDateReboot, timezoneOffset, isShastaAdmin) : Promise.resolve({}),
                    peakTemperature ? this.graphService.getPeakTemperature(venueIds) : Promise.resolve({}),
                ]);

                if (ticketRes && ticketRes?.error) {
                    this.error(`Error in fetching ticket data: ${ticketRes?.error}`);
                } else if (ticketRes && ticketRes?.data) {
                    ticketData = ticketRes?.data;
                }

                if (firmwareRes && firmwareRes?.error) {
                    this.error(`Error in fetching firmware data: ${firmwareRes?.error}`);
                } else if (firmwareRes && firmwareRes?.data) {
                    firmwareData = firmwareRes?.data;
                }

                if (quoteRes && quoteRes?.error) {
                    this.error(`Error in fetching quotes data: ${quoteRes?.error}`);
                } else if (quoteRes && quoteRes?.data) {
                    quoteData = quoteRes?.data;
                }

                res = await this.fetchData(res, id, columns, viewType, timezoneOffset, firmwareData, ticketData, quoteData, trafficRes, clientRes, connectivityRes, rebootTrendRes, peakTemperatureRes);
            }

            if (includeCurrentVenue) {
                let root = [] as any;
                res = this.venueFunctions.buildVenueHierarchy(res, root);
            }

            return res;
        } catch (error: any) {
            this.error(`Error: `,error)
            Util.throwInternalError(error)
        }
    }
    async fetchData(data: any, id: number, columns: string, viewType: string, timezoneOffset: string, firmwareRes: any, ticketRes: any, quoteRes: any, trafficRes: any, clientRes: any, connectivityRes: any, rebootTrendRes: any, peakTemperatureRes: any) {
        const { results, errors } = await PromisePool.withConcurrency(data?.length)
            .for(data)
            .process(async (venue: any) => {
                var venueArray = [] as any;
                venueArray.push(venue?.venueId);

                const venueIds = venueArray.join(',')
                let startDate: any = new Date().toISOString();
                let endDate: any = new Date().toISOString();
                var traffic = false;
                var clients = false;
                var quoted = false;
                var cost = false;
                var proposals = false;

                if (columns?.includes('Cost')) {
                    cost = true;
                }

                if (columns?.includes('Proposal Count')) {
                    proposals = true;
                }

                if (columns?.includes('Proposed')) {
                    quoted = true;
                }

                if (columns?.includes('Traffic')) {
                    traffic = true;
                }

                if (columns?.includes('Clients')) {
                    clients = true;
                }

                if (columns?.includes('Connectivity')) {
                    venue["connectivity"] = {};
                    venue["connectivity"]["data"] = connectivityRes[venue?.venueId] || [];
                    let overallConnected = 0
                    let length = venue["connectivity"]["data"].length
                    for(let i = 0; i < length; i++) {
                        overallConnected += venue["connectivity"]["data"][i]["percentageConnected"]
                    }
                    venue["connectivity"]["percentageOverallConnected"] = length > 0 ? Math.round(overallConnected / length) : 0;
                }

                if (columns?.includes('RebootTrend')) {
                    venue["rebootTrend"] = rebootTrendRes[venue?.venueId] || [];
                }

                if (columns?.includes('PeakTemperature')) {
                    const _peakTemperatureRes = peakTemperatureRes[venue?.venueId];
                    if (_peakTemperatureRes) {
                        venue['peak_temperature'] = _peakTemperatureRes[0]
                    }
                }

                if (traffic) {
                    const _trafficRes = trafficRes[venue?.venueId];
                    if (_trafficRes && _trafficRes?.length == 2) {
                        venue['uplink'] = _trafficRes[0]
                        venue['downlink'] = _trafficRes[1]
                    }
                }

                if (clients) {
                    venue["clients"] = clientRes[venue?.venueId] || [];
                }

                if (ticketRes) {
                    for (let i = 0; i < ticketRes?.length; i++) {
                        if (ticketRes[i]?.venueId == venue.venueId) {
                            venue['tickets'] = ticketRes[i]?.tickets;
                        }
                    }
                }

                if (firmwareRes) {
                    for (let i = 0; i < firmwareRes?.length; i++) {
                        if (firmwareRes[i]?.venueId == venue.venueId) {
                            venue['firmwareVersion'] = firmwareRes[i]?.firmwareVersion;
                            venue['previousVersion'] = firmwareRes[i]?.previousVersion;
                            venue['firmwareStatus'] = firmwareRes[i]?.firmwareStatus;
                            venue['firmwareCount'] = firmwareRes[i]?.firmwareCount;
                            venue['scheduleId'] = firmwareRes[i]?.scheduleId;
                            venue['scheduleDate'] = firmwareRes[i]?.scheduleDate;
                            venue['scheduleSnoozed'] = firmwareRes[i]?.scheduleSnoozed;
                            venue['defaultSchedule'] = firmwareRes[i]?.defaultSchedule;	
                            venue['venueTimezone'] = firmwareRes[i]?.venueTimezone;
                        }
                    }
                }

                if (quoteRes) {
                    for (let i = 0; i < quoteRes?.length; i++) {
                        if (quoteRes[i]?.venueId == venue.venueId) {
                            if (cost) {
                                venue['cost'] = quoteRes[i]?.cost;
                            }
                            if (quoted) {
                                venue['quoted'] = quoteRes[i]?.proposed;
                            }
                            if (proposals) {
                                venue['proposalCount'] = quoteRes[i]?.proposal;
                            }
                        }
                    }
                }

            })

        return data;
    }

}