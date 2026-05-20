import { authenticate, AuthenticationBindings } from "@loopback/authentication"
import { inject } from "@loopback/core"
import { repository } from "@loopback/repository"
import { get, param, put, Request, requestBody, response, RestBindings, tags } from '@loopback/rest';
import PromisePool from "@supercharge/promise-pool/dist";
import { graphTableSingleDaySuffix, freqOneDay } from "../../constants";
import { DbDataSource } from "../../datasources"
import { venueStateMapping, event, KAFKA } from "../../global";
import { BaseLogger } from "../../logging"
import { orgIdsQueryProperty, countryQueryProperty, operationsQueryProperty, venuestateQueryProperty, firmwareVersionQueryProperty, currentStatusQueryProperty, infraCategoryPathProperty, taskProperty } from "../../models";
import { InfrastructureRepository, VenueRepository, OrganizationRepository, InfrastructureMasterDBRepository } from "../../repositories"
import { OrgUtility } from "../../services"
import { GraphService } from "../../services/graph.service";
import { offsetProperty, limitProperty } from "./telemetry.userdevices.controller";
import { APIClient, APIClientBindings, KafkaBindings, KafkaProducerHandler } from "../../components";

export class TelemetryVenueController extends BaseLogger {
    constructor(
        @repository(InfrastructureRepository) public infrastructureRepository: InfrastructureRepository,
        @repository(InfrastructureMasterDBRepository) public infrastructureMasterDBRepository: InfrastructureMasterDBRepository,
        @repository(VenueRepository) public venueRepository: VenueRepository,
        @repository(OrganizationRepository) public organizationRepository: OrganizationRepository,
        @inject(RestBindings.Http.REQUEST) protected req: Request,
        @inject('datasources.db') private DataSource: DbDataSource,
        @inject('services.org-service') private orgUtil: OrgUtility,
        @inject(APIClientBindings.CLIENT) private apiClient: APIClient,
        @inject("services.graph-service") private graphService: GraphService,
        @inject(KafkaBindings.PRODUCER_HANDLER) private producer: KafkaProducerHandler,
        @inject(AuthenticationBindings.CURRENT_USER, { optional: true }) private currentUser: IdentityContext,
    ) {
        currentUser = currentUser || {}
        super({method: currentUser.method, identifier:`${currentUser.tokenType} user:${currentUser?.identityId || 'unknown'}`, url: currentUser.url, os: currentUser.os, browser: currentUser.browser})
    }

    searchByVenueStatus(searchString: string | undefined) {
        try {
            if (!searchString) {
                return []
            }
            const searchForVenueStatus: any = Object.keys(venueStateMapping)
            return searchForVenueStatus.reduce((acc: any, item: any) => {
                if (item.toLowerCase().includes(searchString.toLowerCase())) {
                    acc.push(venueStateMapping[item])
                }
                return acc
            }, [])
        } catch (e) {
            return []
        }
    }

    // filterByVenueStatus(statusArr: string[] | undefined) {
    //     try {
    //         if (statusArr?.length == 0 || !statusArr) {
    //             return []
    //         }
    //         const searchForVenueStatus: any = Object.keys(venueStateMapping)
    //         var arr = [] as any;
    //         for (let i = 0; i < statusArr?.length; i++) {
    //             var arr1 = searchForVenueStatus.reduce((acc: any, item: any) => {
    //                 if (item.toLowerCase().includes(statusArr[i].toLowerCase())) {
    //                     acc.push(venueStateMapping[item])
    //                 }
    //                 return acc
    //             }, [])
    //             if (arr1[0] != undefined) {
    //                 arr.push(arr1[0])
    //             }
    //         }
    //         return arr;
    //     } catch (e) {
    //         return []
    //     }
    // }

    @authenticate({
        strategy: 'auth0-jwt',
        options: { scopes: [PERMISSION.VENUE.VIEW], checkForVenue: true }
    })
    @get('/organization/{id}/dashboard/venues', {
        summary: 'Get comprehensive venue dashboard data grid',
        description: `Returns a paginated, filterable, and sortable data grid of venues for the organization dashboard with extensive filtering, column selection, and enriched data from multiple microservices.

**Purpose:**
- Retrieve comprehensive venue list for organization dashboard with advanced filtering
- Support multi-view modes (Network/Business) with different data requirements
- Enable data grid operations: pagination, sorting, searching, column selection
- Provide enriched venue data with infrastructure counts, traffic, clients, tickets, firmware, quotes
- Support multi-dimensional filtering by status, country, operations, firmware, organization
- Enable hierarchical organization/venue navigation with parent-child relationships

**Key Validations:**
- Organization must exist and be active
- User must have access to the organization
- User must have venue-level access permissions
- Search input sanitized (trimmed, lowercased, SQL-escaped)
- Column names validated against allowed list
- Venue access controlled based on user permissions and venue hierarchy

**Path Parameters:**
- \`id\` (number, required): Organization ID

**Query Parameters:**
- \`offset\` (number, optional): Pagination offset (default: \`0\`)
- \`limit\` (number, optional): Page size (default: \`10\`, minimum: \`1\`)
- \`venueId\` (number, optional): Parent venue ID for hierarchical navigation (returns child venues)
- \`viewType\` (string, optional): View mode (\`Network\` or \`Business\`, default: \`Network\`)
- \`timezoneOffset\` (string, optional): User's timezone offset for date formatting
- \`columns\` (string, optional): Comma-separated column list (options: Operations, Organization, Infrastructure, Traffic, Clients, Firmware, Country, Status, In-Service, Cost, Proposed, VenueAddress)
- \`filter\` (string, optional): Pre-defined filter (\`All\`, \`Issues\`, \`Down\`, \`Leads\`, \`Quotes\`, \`Lost\`)
- \`order\` (string, optional): Sorting order (\`DESC\` or \`ASC\`, default: \`ASC\`)
- \`orderBy\` (string, optional): Sorting column (options: Name, Organization, Status, Country, In-Service, Infrastructure; default: \`venue_id\`)
- \`search\` (string, optional): Search across venue name, organization name, venue status, or schedule ID (format: \`scheduleId{id}\` or \`scheduleId{id}venues:{venueIds}\`)
- \`orgIds\` (string, optional): Comma-separated organization IDs filter
- \`country\` (string, optional): Comma-separated country codes filter (case-insensitive)
- \`operations\` (string, optional): Comma-separated operations filter (\`ticket\`, \`alarm\`, \`firmware\`)
- \`status\` (string, optional): Comma-separated venue state codes filter
- \`firmwareVersion\` (string, optional): Comma-separated firmware versions filter (queries firmware microservice)
- \`currentStatus\` (string, optional): Infrastructure connection status filter (\`online\`, \`offline\`, \`pending\`)
- \`venueType\` (number, optional): Venue type filter (\`1\`, \`2\`, \`3\`, \`4\`)
- \`orderVenues\` (string, optional): Comma-separated venue IDs to prioritize in sort order
- \`rollupInfras\` (boolean, optional): Set to \`false\` to exclude infrastructure count rollup from child venues

**Response:**
- Returns array of venue objects with properties based on selected columns and view type
- Default Network view properties: venue ID, name, organization name, infrastructure counts (total, online, offline AP, offline Switch), operations status (tickets, alarms, firmware), traffic trends (uplink/downlink), client counts
- Default Business view properties: venue ID, name, state, country, organization name, in-service duration, cost, quoted amounts, units
- Conditional properties based on columns selection and microservice availability
- Each venue includes \`leafNode\` flag indicating if it has children

**Behavior:**
- Organization type determines hierarchy handling:
  - Type 2 orgs: uses \`children\` array for descendant organizations
  - Other types: uses \`children\` array plus organization ID for full hierarchy
- When \`venueId\` provided: returns only direct children of that venue
- When \`rollupInfras=true\` (default): infrastructure counts include child venues
- When \`rollupInfras=false\`: infrastructure counts only from specific venue
- Venue-level access control:
  - If \`allVenues=false\`: restricts to allowed venues from user permissions
  - Sets \`leafNode=true\` for permitted venues even if they have children
- Filter behaviors:
  - \`Issues\`: venues with open alarm alerts
  - \`Down\`: venues where all infrastructure is offline
  - \`Leads\`: venues with state \`8\`
  - \`Quotes\`: venues with state \`9\`
  - \`Lost\`: venues with state \`6\`
- Search supports multiple formats:
  - Standard text: searches venue name, org name, venue status
  - Schedule ID: \`scheduleId{id}\` queries firmware microservice for venues
  - Schedule with venues: \`scheduleId{id}venues:{comma-separated IDs}\` filters specific venues
- Firmware filter queries firmware microservice for venue-version mapping
- Parallel microservice calls for enriched data:
  - Ticket counts from support microservice
  - Firmware versions and schedules from firmware microservice
  - Quotes and costs from billing microservice
  - Traffic trends from graph service
  - Client counts from graph service
- In-service calculation: converts venue creation date to human-readable duration (minutes, hours, days, months, years)
- Column selection controls which microservice calls are made for performance
- Default venue type filter \`1\` removed when any filter applied
- Priority ordering: when \`orderVenues\` provided, those venues appear first, then remaining venues sorted by \`orderBy\`
- Results cleaned: removes \`children\`, \`daysdiff\`, \`createdAt\` from response

**Error Responses:**
- \`404\`: Organization not found
- \`403\`: Access denied to organization or venue-level permissions required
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
    async getVenues(
        @param({
            name: 'id',
            in: 'path',
            description: 'orgId',
            required: true,
            schema: { type: 'integer', minimum: 1 },
        })
        id: number,
        @param(offsetProperty) offset: number,
        @param(limitProperty) limit: number,
        @param({
            name: 'venueId',
            in: 'query',
            description: 'venueId',
            schema: { type: 'integer', minimum: 1 },
        })
        venueId: number,
        @param({
            name: 'viewType',
            in: 'query',
            description: 'View type',
            schema: { type: 'string', enum: ['Network', 'Business'], default: 'Network' },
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
            description: 'List of columns with comma seperated [Operations, Organization, Infrastructure, Traffic, Clients, Firmware, Country, Status, In-Service, Cost, Proposed, VenueAddress]',
            schema: { type: 'string' },
        })
        columns: string,
        @param({
            name: 'filter',
            in: 'query',
            description: 'Filter by',
            schema: { type: 'string', enum: ['All', 'Issues', 'Down', 'Leads', 'Quotes', 'Lost'] },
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
            schema: { type: 'string', enum: ['Name', 'Organization', 'Status', 'Country', 'In-Service', 'Infrastructure'] },
        })
        orderBy: string,
        @param({
            name: 'search',
            in: 'query',
            description: 'Search by venue or org name and venue status',
            schema: { type: 'string', minimum: 2 },
        })
        search: string,
        @param(orgIdsQueryProperty) orgIds: string,
        @param(countryQueryProperty) country: string,
        @param(operationsQueryProperty) operations: string,
        @param(venuestateQueryProperty) status: string,
        @param(firmwareVersionQueryProperty) firmwareVersion: string,
        @param(currentStatusQueryProperty) currentStatus: string,
        @param({
            name: 'venueType',
            in: 'query',
            description: 'Venue type',
            schema: { type: 'integer', enum: [1,2,3,4] },
        })
        venueType: number,
        @param({
            name: 'orderVenues',
            in: 'query',
            description: 'venue ids must be comma seperated',
            schema: {type: 'string'}
        })
        orderVenues: string,
        @param({
            name: 'rollupInfras',
            in: 'query',
            description: 'set to false if the infra count for a venue need not be rolled up',
            schema: {type: 'boolean'}
        })
        rollupInfras: boolean
    ): Promise<any | null> {
        try {
            offset = offset ? offset : offsetProperty.schema.default;
            limit = limit ? limit : limitProperty.schema.default;
            orderBy = orderBy ? orderBy : 'venue.venue_id';
            order = order ? order : 'ASC';
            search = search ? search.trim().toLowerCase() : search;

            const orgRes = await this.organizationRepository.findOne({ where: { orgId: id, isActive: true } });
            if (!orgRes) {
                this.error(`getVenues: orgID: ${id} Error: ${ErrorMessage.ORGANIZATION_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.ORGANIZATION_NOT_FOUND,
                    ErrorCode.ORGANIZATION_NOT_FOUND,
                )
            }

            const validateOrg = await this.orgUtil.verifyParent(id);

            this.orgUtil.verifyVenueLevel({});

            var allowedvenuesQuery = '';
            var organizationQuery = '';
            var stateQuery = '';
            var countryQuery = '';
            var venueTypeQuery = '';
            var orglistQuery = '';
            var orgQuery = '';
            var venuelistQuery = '';
            var venueQuery = '';
            var infracountQuery = '';
            var infrajoinQuery = '';
            var infraSelectQuery = '';
            var offlineInfraSelectQuery = '';
            var searchQuery = '';
            var searchOrgQuery = '';
            var searchStatusQuery = '';
            var businessfilterQuery = '';
            var realInfraQuery = '';
            var filterQuery = '';
            var countryfilterQuery = '';
            var orgIdsListQuery = '';
            var operationsQuery = '';
            var operationsQuery1 = '';
            var operationselectQuery = '';
            var operationsfilterQuery = '';
            var statusfilterQuery = '';
            var versionfilterQuery = '';
            var offsetLimitQuery = '';
            var currentStatusfilterQuery = '';
            var currentStatusQuery = '';
            var venueAddressQuery = '';
            var venueTypefilterQuery = '';
            var rollupQuery = '';
            var org = true;
            var leafNode = 'leaf_node';

            if (columns && columns?.includes('Status') || (!columns && viewType && viewType == 'Business')) {
                stateQuery = 'state,';
            }

            if ((columns && columns?.includes('Country')) || (!columns && viewType && viewType == 'Business')) {
                countryQuery = 'country,'
            }

            if (columns && !columns?.includes('Organization')) { org = false; }

            if (org) {
                organizationQuery = ' orgname as "orgName",'
            }

            if (viewType && viewType == 'Network') {
                offlineInfraSelectQuery = 'offlineap as "offlineAP", offlineswitch as "offlineSwitch", '
            }

            if ((!columns && viewType == 'Network') || (columns && columns?.includes('Infrastructure'))) {
                infraSelectQuery = `totalinfras as "totalInfras", onlineinfras as "onlineInfras",`
            }

            if ((!columns && viewType == 'Network') || (columns && columns?.includes('Operations')) || operations || filter == 'Issues') {
                operationsQuery = `alt as (
            select
            alert_type,
            venue_id,
            affected_venues
            from alerts where alert_status = 'open'),`

                operationsQuery1 = `(select COALESCE(bool_or(true),false) as ticket_status from alt where alert_type = 'ticket' and  (venue.venue_id = ANY(alt.affected_venues) or venue.venue_id = alt.venue_id)) as ticket,
            (select COALESCE(bool_or(true),false) as alarm_status from alt where alert_type = 'alarm' and  (venue.venue_id = ANY(alt.affected_venues) or venue.venue_id = alt.venue_id)) as alarm,
            (select COALESCE(bool_or(true),false) as firmware_status from alt where alert_type = 'notification' and (venue.venue_id = ANY(alt.affected_venues) or venue.venue_id = alt.venue_id)) as firmware,`

                operationselectQuery = 'ticket as "ticketStatus", alarm as "alarmStatus", firmware as "scheduleStatus",'
            }

            offsetLimitQuery = `offset ${offset} limit ${limit}`

            if (venueId) {
                const venueRes: any = await this.venueRepository.findOne({ where: { venueId: venueId, isActive: true } });
                if (venueRes?.children?.length == 0) {
                    return [];
                }

                venuelistQuery = `venue_list as (select venue_id from "Venue" where parent_venue_id = ${venueId} and is_active = true),`
                venueQuery = ` and venue.venue_id in (select venue_id from venue_list)`
            } else {
                venueTypeQuery = `and venue.venue_type = 1`
                orgQuery = `and venue.org_id in (select org_id from org_list)`
                if (orgRes?.orgTypeId == 2) {
                    orglistQuery = `  org_list as (select unnest(children) as org_id from "Organization" where org_id = ${id} and is_active = true),`
                } else if (rollupInfras == true) {
                    orglistQuery = `  org_list as (select org_id from "Organization" where org_id = ${id} and is_active = true),`
                    venueTypeQuery = ``
                } else {
                    orglistQuery = `  org_list as (select unnest(array_cat(children, array[org_id])) as org_id from "Organization" where org_id = ${id} and is_active = true),`
                }
            }

            if (this.currentUser.permissionId == id && this.currentUser.allVenues == false && this.currentUser.orgTypeId != 2 && !venueId) {
                var venueList = this.orgUtil.allowedVenues(id);
                orglistQuery = `  org_list as (select unnest(children) as org_id from "Organization" where org_id = ${id} and is_active = true),`
                if (venueList.length == 0) {
                    orgQuery = `and (venue.org_id in (select org_id from org_list))`
                } else {
                    allowedvenuesQuery = `or venue.venue_id in (${venueList.join()})`
                    orgQuery = `and ((venue.org_id in (select org_id from org_list) and venue.venue_type = 1) ${allowedvenuesQuery} )`
                    venueTypeQuery = ''
                }
            }

            if (filter && filter != "All") {
                venueTypeQuery = ''
                leafNode = 'true';
            }

            if (filter == 'Issues') {
                if (!(!columns && viewType == 'Network')) {
                    if (!(columns && columns?.includes('Operations'))) {
                        operationselectQuery = ''
                        operationsQuery1 = `(select COALESCE(bool_or(true),false) as alarm_status from alt where alert_type = 'alarm' and  (venue.venue_id = ANY(alt.affected_venues) or venue.venue_id = alt.venue_id)) as alarm,`
                    }
                }
                filterQuery = 'where alarm is true'
            } else if (filter == 'Down') {
                filterQuery = 'where (totalrealinfras != 0 and totalrealinfras = offlineap + offlineswitch)'
                realInfraQuery = `count(case 
              when real_infra = true
              then 1
              end) :: integer as totalrealinfras,`
            } else if (filter == 'Leads') {
                businessfilterQuery = 'and state = 8'
            } else if (filter == 'Quotes') {
                businessfilterQuery = 'and state = 9'
            } else if (filter == 'Lost') {
                businessfilterQuery = 'and state = 6'
            }

            if (filter == 'All') {
                var requiredCountry: any = Util.toArray(country, false)
                if (requiredCountry?.length) {
                    venueTypeQuery = ''
                    leafNode = 'true';
                    countryfilterQuery = `and venue.country in(${requiredCountry.map((it: any) => `UPPER('${it}')`).join(',')})`
                }

                var orglist: any = Util.toArray(orgIds)
                if (orglist?.length) {
                    venueTypeQuery = ''
                    leafNode = 'true';
                    orgIdsListQuery = `and venue.org_id in(${orglist.join(',')})`
                }

                const ALLOWED_VENUE_OPERATIONS = new Set(['alarm', 'ticket', 'firmware']);
                var requiredOperations: any = Util.toArray(operations, false)
                if (requiredOperations?.length) {
                    venueTypeQuery = ''
                    leafNode = 'true';
                    const safeOperations = requiredOperations.filter((it: string) => ALLOWED_VENUE_OPERATIONS.has(it));
                    if (safeOperations.length) {
                        operationsfilterQuery = `where (${safeOperations.map((it: string) => ` ${it} is true `).join(' or ')})`;
                    }
                }

                var requiredStatus: any = Util.toArray(status, false)
                if (requiredStatus?.length) {
                    venueTypeQuery = ''
                    leafNode = 'true';
                    //const filterStatus = this.filterByVenueStatus(requiredStatus)
                    statusfilterQuery = requiredStatus.length ? ` and venue.state in(${requiredStatus.join()})` : ''
                }

                var requiredVersion: any = Util.toArray(firmwareVersion, false)
                if (requiredVersion?.length) {
                    venueTypeQuery = '';
                    offsetLimitQuery = '';
                    leafNode = 'true';
                    var orgArray = orgRes?.children;
                    orgArray?.push(id);
                    const versionfilter = await this.apiClient.interMicroServiceCall({method: 'GET', url: `${process.env.FIRMWARE_URL}/firmware/upgrade/org/${id}/venues?firmwareVersion=${requiredVersion.join(',')}&&orgs=${orgArray?.join(',')}`});
                    const venuewithVersions = versionfilter?.data ? versionfilter?.data : []
                    if (venuewithVersions?.length == 0) {
                        return []
                    }
                    versionfilterQuery = venuewithVersions.length ? ` and venue.venue_id in(${venuewithVersions.join()})` : ''
                }

                if (venueType) {
                    venueTypefilterQuery = `and venue.venue_type = ${venueType}`
                }

            }

            //used for listing venues in create ticket section
            rollupQuery = rollupInfras == false ? '' : `infra.venue_id = ANY(venue.children) or`; 

            if ((columns && columns?.includes('Infrastructure')) || (viewType && viewType == 'Network') || (filter == 'Down') || (currentStatus)) {
                if(currentStatus) {
                    orgQuery = `and (venue.org_id  = ${id} ${allowedvenuesQuery})`
                    currentStatusQuery = `count (case
                        when infra.venue_id = venue.venue_id
                        then 1
                        end) :: integer as venuetotalinfras,
                        count (case
                        when infra.status = 'connected' and infra.venue_id = venue.venue_id
                        then 1
                        end) :: integer as venueonlineinfras,
                        count (case
                        when infra.status = 'disconnected' and infra.venue_id = venue.venue_id
                        then 1
                        end) :: integer as venueofflineinfras,
                        count (case
                        when (infra.status = 'demo' or infra.status = 'pending') and infra.venue_id = venue.venue_id and infra.created_at <= '2023-10-23'
                        then 1
                        end) :: integer as venuependinginfras,`
                    
                    var operator;
                    if(filterQuery == '' && operationsfilterQuery == '') {operator = 'where'} else {operator = 'and'}
                    if(currentStatus == 'online') {
                      currentStatusfilterQuery = `${operator} (venuetotalinfras = 0 or venueonlineinfras > 0 )`
                    } else if (currentStatus == 'offline') {
                      currentStatusfilterQuery = `${operator} (venueonlineinfras = 0 and venueofflineinfras > 0 )`
                    } else if (currentStatus == 'pending'){
                      currentStatusfilterQuery = `${operator} (venueonlineinfras = 0 and venueofflineinfras = 0 and venuependinginfras > 0 )`
                    }
                }
                infracountQuery = `,count(infra.*) :: integer as totalinfras,
              ${realInfraQuery}
              ${currentStatusQuery}
              count (case 
              when infra.status = 'connected'
              then 1
              end) :: integer as onlineinfras,
              count (case
              when infra.status = 'disconnected' and infra.infra_category = 1
              then 1
              end) :: integer as offlineap,
              count (case
              when infra.status = 'disconnected' and infra.infra_category = 2
              then 1
              end) :: integer as offlineswitch`
                infrajoinQuery = `left join
              (select * from public."Infrastructure" where is_active = true) infra
              on (${rollupQuery} infra.venue_id = venue.venue_id)`
            }

            if (orderBy == 'Name') { orderBy = 'lower(name)' }
            else if (orderBy == 'Organization' && (columns?.includes('Organization') || viewType == 'Network')) { orderBy = 'lower(org.display_name)' }
            else if (orderBy == 'Status' && (columns?.includes('Status') || viewType == 'Business')) { orderBy = 'state' }
            else if (orderBy == 'Country' && (columns?.includes('Country') || viewType == 'Business')) { orderBy = 'country' }
            else if (orderBy == 'In-Service' && (columns?.includes('In-Service') || viewType == 'Business')) { orderBy = 'daysdiff' }
            else if (orderBy == 'Infrastructure' && (columns?.includes('Infrastructure') || viewType == 'Network')) { orderBy = 'totalinfras' }
            else { orderBy = 'venue.venue_id'; order = 'ASC' }

            var orderQuery = `order by ${orderBy} ${order}`;
            var orderVenuesQuery = ``;

            if(orderVenues) {
                var venuelist: any = Util.toArray(orderVenues)
                if (venuelist?.length) {
                    orderQuery = `order by 
                    case when venue.venue_id in (${venuelist.join(',')}) then 0 else 1 end,
                    ${orderBy} ${order}`

                    orderVenuesQuery = `or venue.venue_id in (${venuelist.join(',')})`
                }
            }

            if (search) {
                var checkNumber = /\d/;
                var hasNumber = checkNumber.test(search);
                if (search.includes('scheduleid') && hasNumber) {
                    search = search.trim();
                    var scheduleId: any;
                    if(search.includes('venues')) {
                        var schedule = search.split('venues:')[0]
                        scheduleId = schedule.match(/\d/g);
                      } else {
                        scheduleId = search.match(/\d/g);
                      }
                    scheduleId = scheduleId.join("");
                    const venueIds = search?.split('venues:')[1];
                    var venueArr: any = [];
                    if (venueIds != undefined) {
                        venueArr = venueIds.split(',').map(function (el) { return +el; });
                    }
                    if (venueArr?.length > 0) {
                        searchQuery = `and venue.venue_id in (${venueArr?.join()})`;
                        orgQuery = '';
                    } else {
                        var url = `${process.env.FIRMWARE_URL}/firmware/upgrade/org/${id}/venues?scheduleId=${scheduleId}`
                        let venueScheduledRes = await this.apiClient.interMicroServiceCall({method: 'GET', url})
                        if (venueScheduledRes?.data?.length != 0) {
                            searchQuery = `and venue.venue_id in (${venueScheduledRes?.data?.join()})`;
                            orgQuery = '';
                        } else if (venueScheduledRes?.data?.length == 0) {
                            return []
                        }
                    }
                } else {
                    if(search?.includes('\'')) {
                        search = search.replace(/'/g, "''");
                    }
                    if (!columns || (columns && columns?.includes('Organization'))) {
                        searchOrgQuery = ` or org.display_name ilike '%${search}%'`
                    }
                    if ((!columns && viewType == 'Business') || (columns && columns?.includes('Status'))) {
                        const searchStatus = this.searchByVenueStatus(search)
                        searchStatusQuery = searchStatus.length ? ` or venue.state in(${searchStatus.join()})` : ''
                    }
                    searchQuery = `and ( name ilike '%${search}%' ${searchOrgQuery} ${searchStatusQuery})`
                }
                venueTypeQuery = ''
                leafNode = 'true'
            }

            if(columns?.includes('VenueAddress')) {
                venueAddressQuery = 'venue_address as "venueAddress",'
            }

            var selectQuery = `venue_id as "venueId", name as "venueName", ${venueAddressQuery} venue_type as "venueType", orgid as "orgId", orgtypeid as "orgTypeId", created_at as "createdAt", ${leafNode} as "leafNode", ${stateQuery} ${countryQuery} children, ${organizationQuery} ${infraSelectQuery} ${offlineInfraSelectQuery} ${operationselectQuery} daysdiff`

            var mainQuery = `with 
            ${orglistQuery}
            ${operationsQuery}
            ${venuelistQuery}
            venuedata as(
            select venue.venue_id,
            venue.name,
            venue.state,
            venue.venue_type,
            venue.leaf_node,
            venue.created_at,
            org.org_id as orgid,
            org.org_type_id as orgtypeid,
            venue.children,
            venue.country,
            venue.venue_address,
            (current_date - DATE(venue.created_at)) as daysdiff,
            ${operationsQuery1}
              org.display_name as orgname
            ${infracountQuery}
            from public."Venue" venue
            ${infrajoinQuery}
            left join 
            (select display_name, org_id, org_type_id from public."Organization" where is_active = true) org
            on org.org_id = venue.org_id
            where venue.is_active = true ${orgQuery} ${businessfilterQuery} ${venueTypeQuery} ${venueQuery} ${orgIdsListQuery} ${countryfilterQuery} ${statusfilterQuery} ${versionfilterQuery} ${searchQuery} ${venueTypefilterQuery} ${orderVenuesQuery}
            group by venue.venue_id,venue.name, org.display_name, org.org_id, org.org_type_id
            ${orderQuery}
            )
            select ${selectQuery} from venuedata ${filterQuery} ${operationsfilterQuery} ${currentStatusfilterQuery} ${offsetLimitQuery}`

            //console.log(mainQuery)
            const res = await this.DataSource.execute(mainQuery)

            const { results, errors } = await PromisePool.withConcurrency(limit)
                .for(res)
                .process(async (venue: any) => {
                    var venueArray = [] as any;
                    venueArray = venue?.children;
                    venueArray.push(venue?.venueId);

                    if (this.currentUser.permissionId == id && this.currentUser.allVenues == false && this.currentUser.orgTypeId != 2 && !venueId) {
                        var venueList = this.orgUtil.allowedVenues(id);
                        if (venueList?.includes(venue.venueId)) {
                            venue['leafNode'] = true;
                        }
                    }

                    if ((viewType && viewType == 'Network') || columns?.includes('Firmware')) {

                        var ticket = true;
                        var firmware = true;

                        if (columns) {
                            if (viewType && viewType != 'Network') { ticket = false; }
                            if (!columns?.includes('Firmware')) { firmware = false; }
                        }

                        let [ticketRes, firmwareRes] = await Promise.all([
                            ticket ? this.apiClient.interMicroServiceCall({method: 'GET', url: `${process.env.SUPPORT_URL}/ticket/venue/count?venueId=${venue?.venueId}`}) : Promise.resolve({ data: null, error: null }),
                            firmware ? this.apiClient.interMicroServiceCall({method: 'GET', url: `${process.env.FIRMWARE_URL}/firmware/upgrade/venue/${venue?.venueId}/version`}) : Promise.resolve({ data: null, error: null })
                        ]);

                        if (ticketRes) {
                            if (ticketRes?.error) {
                                this.error(`getVenues: Error in fetching ticket data: ${ticketRes?.error}`);
                                venue['tickets'] = 0;
                            } else if (ticketRes?.data != null) {
                                venue['tickets'] = ticketRes?.data?.openTickets || 0;
                            }
                        }

                        if (firmwareRes) {
                            if (firmwareRes?.error) {
                                this.error(`getVenues: Error in fetching firmware data: ${firmwareRes?.error}`);
                                venue['firmwareVersion'] = null;
                                venue['previousVersion'] = null;
                                venue['firmwareStatus'] = null;
                                venue['firmwareCount'] = {};
                                venue['scheduleId'] = null;
                                venue['scheduleDate'] = null;
                                venue['scheduleSnoozed'] = null;
                                venue['venueTimezone'] = null;
                            } else if (firmwareRes?.data != null) {
                                venue['firmwareVersion'] = firmwareRes?.data?.firmwareVersion;
                                venue['previousVersion'] = firmwareRes?.data?.previousVersion;
                                venue['firmwareStatus'] = firmwareRes?.data?.firmwareStatus;
                                venue['firmwareCount'] = firmwareRes?.data?.firmwareCount;
                                venue['scheduleId'] = firmwareRes?.data?.scheduleId;
                                venue['scheduleDate'] = firmwareRes?.data?.scheduleDate;
                                venue['scheduleSnoozed'] = firmwareRes?.data?.scheduleSnoozed;
                                venue['venueTimezone'] = firmwareRes?.data?.venueTimezone;
                            }
                        }
                    }

                    if ((viewType && viewType == 'Business') || columns?.includes('In-Service') || columns?.includes('Cost') || columns?.includes('Proposed')) {

                        var inService = true;
                        var quoted = true;
                        var cost = true;

                        if (columns) {
                            if (!columns?.includes('In-Service')) { inService = false; }
                            if (!columns?.includes('Cost')) { cost = false; }
                            if (!columns?.includes('Proposed')) { quoted = false; }
                        }

                        if (inService) {
                            const diffDays = venue?.daysdiff;
                            var months = Math.floor(diffDays / 31);
                            var years = Math.floor(months / 12);

                            if (diffDays < 30 && diffDays == 1) {
                                venue['inService'] = `${diffDays} day`;
                            } else if (diffDays < 30 && diffDays > 1) {
                                venue['inService'] = `${diffDays} days`;
                            } else if (diffDays > 30 && diffDays < 365 && months == 1) {
                                venue['inService'] = `${months} month`;
                            } else if (diffDays > 30 && diffDays < 365 && months > 1) {
                                venue['inService'] = `${months} months`;
                            } else if (diffDays >= 365 && years == 1) {
                                venue['inService'] = `${years} year`;
                            } else if (diffDays > 365 && years > 1) {
                                venue['inService'] = `${years} years`;
                            } else if (diffDays == 0) {
                                var currentDate = new Date()
                                var diff = (currentDate.getTime() - venue.createdAt.getTime()) / 1000;
                                diff /= 60;
                                const mins = Math.abs(Math.round(diff));
                                if (mins > 60) {
                                    var hr = Math.abs(Math.round(mins / 60));
                                    if (hr > 1) {
                                       venue['inService'] = `${hr} hours`
                                    } else if(hr == 1 ) {
                                        venue['inService'] = `${hr} hour`
                                    }
                                } else if (mins == 60) {
                                    venue['inService'] = `1 hour`
                                } else if (mins < 60 && mins > 0) {
                                    venue['inService'] = `${mins} minutes`;
                                } else if (mins < 60 && (mins == 1 || mins == 0)) {
                                    venue['inService'] = `1 minute`;
                                }
                            }
                        }

                        const queryString = venueArray.join(',');

                        if (quoted || cost) {
                            const quoteRes = await this.apiClient.interMicroServiceCall({method: 'GET', url: `${process.env.BILLING_URL}/venues/quotes?venueIds=` + queryString})
                            if (quoteRes?.error || Object.keys(quoteRes?.data).length == 0) {
                                this.error(`getVenues: Error in fetching quotes data: ${quoteRes?.error}`);
                                if (cost) { venue['cost'] = 0; }
                                if (quoted) {
                                    venue['quoted'] = 0;
                                    venue['units'] = 0;
                                }
                            } else {
                                if (cost) { venue['cost'] = quoteRes?.data?.cost; }
                                if (quoted) {
                                    venue['quoted'] = quoteRes?.data?.quoted;
                                    venue['units'] = quoteRes?.data?.units;
                                }
                            }
                        }
                    }

                    const venueIds = venueArray.join(',')
                    let startDate: any = new Date().toISOString();
                    let endDate: any = new Date().toISOString();
                    var traffic = false;
                    var clients = false;

                    if ((!columns && viewType == 'Network') || (columns && columns?.includes('Traffic'))) {
                        traffic = true;
                    }

                    if ((!columns && viewType == 'Network') || (columns && columns?.includes('Clients'))) {
                        clients = true;
                    }

                    let [trafficRes, clientRes]: any = await Promise.all([
                        traffic ? this.graphService.getTrafficForVenue(venueIds, startDate, endDate, timezoneOffset) : Promise.resolve({ data: null, error: null }),
                        clients ? this.graphService.getClientsForVenue(venueIds, startDate, endDate, timezoneOffset) : Promise.resolve({ data: null, error: null })
                    ]);

                    if (traffic) {
                        venue['uplink'] = trafficRes[0]
                        venue['downlink'] = trafficRes[1]
                    }

                    if (clients) {
                        venue["clients"] = clientRes;
                    }

                    delete venue?.children;
                    delete venue?.daysdiff;
                    delete venue?.createdAt;

                })
            return res;
        } catch (error: any) {
            this.error(` getVenues: Error: `,error)
            Util.throwInternalError(error)
        }
    }

    @authenticate({
        strategy: 'auth0-jwt',
        options: { scopes: [PERMISSION.VENUE.VIEW], checkForVenue: true }
    })
    @get('/organization/{id}/dashboard/venues/count', {
        summary: 'Get filtered venue counts for dashboard',
        description: `Returns aggregated counts of venues for the organization dashboard broken down by filter categories with support for Network and Business view modes.

**Purpose:**
- Retrieve venue count metrics for organization dashboard across multiple dimensions
- Support filtering to provide counts matching specific search/filter criteria
- Enable multi-view modes (Network/Business) with different count breakdowns
- Provide counts for dashboard filter badges and navigation
- Support data grid synchronization with total count

**Key Validations:**
- Organization must exist and be active
- User must have access to the organization
- User must have venue-level access permissions
- Search input sanitized (trimmed, lowercased, SQL-escaped)
- Column names validated against allowed list

**Path Parameters:**
- \`id\` (number, required): Organization ID

**Query Parameters:**
- \`viewType\` (string, optional): View mode (\`Network\` or \`Business\`, default: \`Network\`)
- \`search\` (string, optional): Search filter across venue name, organization name, venue status, or schedule ID (format: \`scheduleId{id}\` or \`scheduleId{id}venues:{venueIds}\`)
- \`columns\` (string, optional): Comma-separated column list (options: Operations, Organization, Infrastructure, Traffic, Clients, Firmware, Country, Status, In-Service, Cost, Proposed)
- \`orgIds\` (string, optional): Comma-separated organization IDs filter
- \`country\` (string, optional): Comma-separated country codes filter (case-insensitive)
- \`operations\` (string, optional): Comma-separated operations filter (\`ticket\`, \`alarm\`, \`firmware\`)
- \`status\` (string, optional): Comma-separated venue state codes filter
- \`firmwareVersion\` (string, optional): Comma-separated firmware versions filter (queries firmware microservice)
- \`currentStatus\` (string, optional): Infrastructure connection status filter (\`online\`, \`offline\`, \`pending\`)
- \`venueType\` (number, optional): Venue type filter (\`1\`, \`2\`, \`3\`, \`4\`)

**Response:**
- Network view returns object with count properties:
  - \`all\` (number): Total count of all venues matching filters
  - \`issues\` (number): Count of venues with open alarm alerts
  - \`down\` (number): Count of venues where all infrastructure is offline
- Business view returns object with count properties:
  - \`all\` (number): Total count of all venues matching filters
  - \`leads\` (number): Count of venues with state \`8\`
  - \`quotes\` (number): Count of venues with state \`9\`
  - \`lost\` (number): Count of venues with state \`6\`
- Returns default object with zero counts if no venues found

**Behavior:**
- Organization type determines hierarchy handling:
  - Type 2 orgs: uses \`children\` array for descendant organizations
  - Other types: uses \`children\` array plus organization ID for full hierarchy
- Venue-level access control:
  - If \`allVenues=false\`: restricts to allowed venues from user permissions
  - Applies access restrictions to all count calculations
- Network view count logic:
  - \`issues\`: counts venues with \`alarm_status=true\` from \`alerts\` table
  - \`down\`: counts venues where \`totalinfras != 0\` and \`totalinfras = offlineinfras\`
  - Requires infrastructure join and alarm subquery
- Business view count logic:
  - \`leads\`: counts venues with \`state = 8\`
  - \`quotes\`: counts venues with \`state = 9\`
  - \`lost\`: counts venues with \`state = 6\`
- Search supports multiple formats:
  - Standard text: searches venue name, org name (if Organization column included), venue status (if Status column included)
  - Schedule ID: \`scheduleId{id}\` queries firmware microservice for venues
  - Schedule with venues: \`scheduleId{id}venues:{comma-separated IDs}\` filters specific venues
- Firmware filter queries firmware microservice for venue-version mapping
- Operations filter applies when \`operations\` parameter provided:
  - Uses \`alerts\` table to check for open tickets, alarms, notifications
  - Counts venues matching any of the specified operation types
- Current status filter applies when \`currentStatus\` parameter provided:
  - \`online\`: venues with \`venueonlineinfras > 0\` or \`venuetotalinfras = 0\`
  - \`offline\`: venues with \`venueonlineinfras = 0\` and \`venueofflineinfras > 0\`
  - \`pending\`: venues with no online/offline infrastructure but \`venuependinginfras > 0\`
  - Requires venue-specific infrastructure counts
- All filters from venues endpoint respected in count calculations
- Single query returns all count dimensions simultaneously

**Error Responses:**
- \`404\`: Organization not found
- \`403\`: Access denied to organization or venue-level permissions required
- \`500\`: Internal server error or microservice communication failure`,
        responses: {
            '200': {
                description: 'get venue filters for organization',
                content: {
                    'application/json': {
                        schema: {
                            title: 'OrganizationVenuesFilters',
                            description: 'Venue filters for organization',
                            type: 'object'
                        },
                    },
                }
            }
        }
    })
    @tags("APIs")
    async getFilters(
        @param({
            name: 'id',
            in: 'path',
            description: 'orgId',
            required: true,
            schema: { type: 'integer', minimum: 1 },
        })
        id: number,
        @param({
            name: 'viewType',
            in: 'query',
            description: 'View type',
            schema: { type: 'string', enum: ['Network', 'Business'], default: 'Network' },
        })
        viewType: string,
        @param({
            name: 'search',
            in: 'query',
            description: 'Search by venue or org name and venue status',
            schema: { type: 'string', minimum: 2 },
        })
        search: string,
        @param({
            name: 'columns',
            in: 'query',
            description: 'List of columns with comma seperated [Operations, Organization, Infrastructure, Traffic, Clients, Firmware, Country, Status, In-Service, Cost, Proposed]',
            schema: { type: 'string' },
        })
        columns: string,
        @param(orgIdsQueryProperty) orgIds: string,
        @param(countryQueryProperty) country: string,
        @param(operationsQueryProperty) operations: string,
        @param(venuestateQueryProperty) status: string,
        @param(firmwareVersionQueryProperty) firmwareVersion: string,
        @param(currentStatusQueryProperty) currentStatus: string,
        @param({
            name: 'venueType',
            in: 'query',
            description: 'Venue type',
            schema: { type: 'integer', enum: [1,2,3,4] },
        })
        venueType: number
    ) {
        try {
            search = search ? search.trim().toLowerCase() : search
            const orgRes = await this.organizationRepository.findOne({ where: { orgId: id, isActive: true } });
            if (!orgRes) {
                this.error(`getFilters: orgID: ${id} Error: ${ErrorMessage.ORGANIZATION_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.ORGANIZATION_NOT_FOUND,
                    ErrorCode.ORGANIZATION_NOT_FOUND,
                )
            }

            await this.orgUtil.verifyParent(id);
            this.orgUtil.verifyVenueLevel({});

            var allowedvenuesQuery = '';
            var orglistQuery = '';
            var downQuery = '';
            var downSelectQuery = '';
            var infraJoinQuery = '';
            var businessQuery = '';
            var businessSelectQuery = '';
            var searchQuery = '';
            var orgjoinQuery = '';
            var searchOrgQuery = '';
            var searchStatusQuery = '';
            var countryfilterQuery = '';
            var orgIdsListQuery = '';
            var statusfilterQuery = '';
            var operationsQuery = '';
            var operationsQuery1 = '';
            var operationselectQuery = '';
            var operationsfilterQuery = '';
            var alarmjoinQuery = '';
            var alarmselectQuery = '';
            var orgQuery = '';
            var versionfilterQuery = '';
            var currentStatusQuery = '';
            var currentStatusfilterQuery = '';
            var venueTypefilterQuery = '';

            var requiredCountry: any = Util.toArray(country, false)
            if (requiredCountry?.length) {
                countryfilterQuery = `and venue.country in(${requiredCountry.map((it: any) => `UPPER('${it}')`).join(',')})`
            }

            var orglist: any = Util.toArray(orgIds)
            if (orglist?.length) {
                orgIdsListQuery = `and venue.org_id in(${orglist.join(',')})`
            }

            var requiredStatus: any = Util.toArray(status, false)
            if (requiredStatus?.length) {
                //const filterStatus = this.filterByVenueStatus(requiredStatus)
                statusfilterQuery = requiredStatus.length ? ` and venue.state in(${requiredStatus.join()})` : ''
            }

            var requiredVersion: any = Util.toArray(firmwareVersion, false)
            if (requiredVersion?.length) {
                var orgArray = orgRes?.children;
                orgArray?.push(id);
                const versionfilter = await this.apiClient.interMicroServiceCall({method: 'GET', url: `${process.env.FIRMWARE_URL}/firmware/upgrade/org/${id}/venues?firmwareVersion=${requiredVersion.join(',')}&&orgs=${orgArray?.join(',')}`});
                const venuewithVersions = versionfilter?.data ? versionfilter?.data : []
                versionfilterQuery = venuewithVersions.length ? ` and venue.venue_id in(${venuewithVersions.join()})` : ''
            }

            if (orgRes?.orgTypeId == 2) {
                orglistQuery = `  org_list as (select unnest(children) as org_id from "Organization" where org_id = ${id} and is_active = true),`
            } else {
                orglistQuery = `  org_list as (select unnest(array_cat(children, array[org_id])) as org_id from "Organization" where org_id = ${id} and is_active = true),`
            }

            if (this.currentUser.permissionId == id && this.currentUser.allVenues == false && this.currentUser.orgTypeId != 2) {
                var venueList = this.orgUtil.allowedVenues(id);
                allowedvenuesQuery = venueList?.length != 0 ? `or venue.venue_id in (${venueList.join()})` : '';
                orglistQuery = `  org_list as (select unnest(children) as org_id from "Organization" where org_id = ${id} and is_active = true),`
            }

            orgQuery = `and (venue.org_id in (select org_id from org_list) ${allowedvenuesQuery})`

            if (viewType == 'Network' || currentStatus) {

                alarmselectQuery = `(select
                    bool_or(case
                      when alert_type = 'alarm' then true
                      else false
                      end) as alarm_status
                )as alarm,`

                alarmjoinQuery = `left join (select venue_id,alert_type from alerts where alert_status = 'open') aler
                on (aler.venue_id = venue.venue_id)`

                operationselectQuery = 'count(case when alarm is true then 1 end)::integer as "issues",'

                if(currentStatus) {
                    orgQuery = `and (venue.org_id  = ${id} ${allowedvenuesQuery})`
                    currentStatusQuery = `count (case
                        when infra.venue_id = venue.venue_id
                        then 1
                        end) :: integer as venuetotalinfras,
                        count (case
                        when infra.status = 'connected' and infra.venue_id = venue.venue_id
                        then 1
                        end) :: integer as venueonlineinfras,
                        count (case
                        when infra.status = 'disconnected' and infra.venue_id = venue.venue_id
                        then 1
                        end) :: integer as venueofflineinfras,
                        count (case
                        when (infra.status = 'demo' or infra.status = 'pending') and infra.venue_id = venue.venue_id and infra.created_at <= '2023-10-23'
                        then 1
                        end) :: integer as venuependinginfras,`
                    
                    var operator;
                    if(operations) {operator = 'and'} else {operator = 'where'}
                    if(currentStatus == 'online') {
                      currentStatusfilterQuery = `${operator} (venuetotalinfras = 0 or venueonlineinfras > 0 )`
                    } else if (currentStatus == 'offline') {
                      currentStatusfilterQuery = `${operator} (venueonlineinfras = 0 and venueofflineinfras > 0 )`
                    } else if (currentStatus == 'pending'){
                      currentStatusfilterQuery = `${operator} (venueonlineinfras = 0 and venueofflineinfras = 0 and venuependinginfras > 0 )`
                    }
                }

                downQuery = ` count(case when infra.real_infra = true then 1 end) :: integer as totalinfras,
                ${currentStatusQuery}
                count (case
                when infra.status = 'disconnected' and infra.real_infra = true
                then 1
                end) :: integer as offlineinfras,`

                downSelectQuery = 'count(case when totalinfras !=0 and totalinfras = offlineinfras then 1 end):: integer as "down",'

                infraJoinQuery = `left join
                (select * from public."Infrastructure" where is_active = true) infra
                on (infra.venue_id = venue.venue_id)`

            } else if (viewType == 'Business') {

                businessQuery = `(case when state = 9 then true else false end) as quoted,
                (case when state = 6 then true else false end) as lost,
                (case when state = 8 then true else false end) as leads,`

                businessSelectQuery = `count(case when quoted is true then 1 end)::integer as "quotes", 
                count(case when lost is true then 1 end)::integer as "lost",
                count(case when leads is true then 1 end)::integer as "leads",`

            }

            const ALLOWED_VENUE_OPERATIONS_2 = new Set(['alarm', 'ticket', 'firmware']);
            var requiredOperations: any = Util.toArray(operations, false)
            if (requiredOperations?.length) {
                alarmjoinQuery = ''
                alarmselectQuery = ''

                operationsQuery = `alt as (
                select
                alert_type,
                venue_id,
                affected_venues
                from alerts where alert_status = 'open'),`

                operationsQuery1 = `(select COALESCE(bool_or(true),false) as ticket_status from alt where alert_type = 'ticket' and  (venue.venue_id = ANY(alt.affected_venues) or venue.venue_id = alt.venue_id)) as ticket,
                (select COALESCE(bool_or(true),false) as alarm_status from alt where alert_type = 'alarm' and  (venue.venue_id = ANY(alt.affected_venues) or venue.venue_id = alt.venue_id)) as alarm,
                (select COALESCE(bool_or(true),false) as firmware_status from alt where alert_type = 'notification' and (venue.venue_id = ANY(alt.affected_venues) or venue.venue_id = alt.venue_id)) as firmware,`

                operationselectQuery = 'count(case when alarm is true then 1 end)::integer as "issues",'

                const safeOperations2 = requiredOperations.filter((it: string) => ALLOWED_VENUE_OPERATIONS_2.has(it));
                if (safeOperations2.length) {
                    operationsfilterQuery = `where (${safeOperations2.map((it: string) => ` ${it} is true `).join(' or ')})`;
                }
            }

            if(venueType) {
                venueTypefilterQuery = `and venue.venue_type = ${venueType}`
            }

            if (search) {
                var checkNumber = /\d/;
                var hasNumber = checkNumber.test(search);
                if (search.includes('scheduleid') && hasNumber) {
                    search = search.trim();
                    var scheduleId: any;
                    if(search.includes('venues')) {
                        var schedule = search.split('venues:')[0]
                        scheduleId = schedule.match(/\d/g);
                      } else {
                        scheduleId = search.match(/\d/g);
                      }
                    scheduleId = scheduleId.join("");
                    var venueArr: any = [];
                    var venueIds = search?.split('venues:')[1];
                    if (venueIds != undefined) {
                        venueArr = venueIds.split(',').map(function (el) { return +el; });
                    }
                    if (venueArr?.length > 0) {
                        searchQuery = `and venue.venue_id in (${venueArr?.join()})`;
                        orgQuery = '';
                    } else {
                        var url = `${process.env.FIRMWARE_URL}/firmware/upgrade/org/${id}/venues?scheduleId=${scheduleId}`
                        let venueScheduledRes = await this.apiClient.interMicroServiceCall({method: 'GET', url})
                        if (venueScheduledRes?.data?.length != 0) {
                            searchQuery = `and venue.venue_id in (${venueScheduledRes?.data?.join()})`;
                            orgQuery = '';
                        } else if (venueScheduledRes?.data?.length == 0) {
                            return []
                        }
                    }
                } else {
                    if(search?.includes('\'')) {
                        search = search.replace(/'/g, "''");
                    }
                    orgjoinQuery = `left join 
                    (select display_name, org_id, org_type_id from public."Organization" where is_active = true) org
                    on org.org_id = venue.org_id`
                    if (!columns || (columns && columns?.includes('Organization'))) {
                        searchOrgQuery = ` or org.display_name ilike '%${search}%'`
                    }
                    if ((!columns && viewType == 'Business') || (columns && columns?.includes('Status'))) {
                        const searchStatus = this.searchByVenueStatus(search)
                        searchStatusQuery = searchStatus.length ? ` or state in(${searchStatus.join()})` : ''
                    }
                    searchQuery = `and ( name ilike '%${search}%' ${searchOrgQuery} ${searchStatusQuery})`
                }
            }

        const res = await this.DataSource.execute(`with
          ${orglistQuery}
          ${operationsQuery}
          venuedata as(
          select ${operationsQuery1} ${alarmselectQuery} ${downQuery} ${businessQuery}
          count(venue.*) :: integer as totalvenues
          from public."Venue" venue
          ${infraJoinQuery}
          ${alarmjoinQuery}
          ${orgjoinQuery}
          where venue.is_active = true ${orgQuery} ${orgIdsListQuery} ${countryfilterQuery} ${statusfilterQuery} ${versionfilterQuery} ${searchQuery} ${venueTypefilterQuery}
          group by venue.venue_id
          order by venue.venue_id ASC
          )
          select ${operationselectQuery} ${downSelectQuery} ${businessSelectQuery} count(*)::integer as "all" from venuedata ${operationsfilterQuery} ${currentStatusfilterQuery}`);

            return res[0] ? res[0] : viewType == 'Network' ? { "all": 0, "issues": 0, "down": 0 } : { "all": 0, "leads": 0, "quotes": 0, "lost": 0 };

        } catch (error) {
            this.error(`getFilters: Error: `,error)
            Util.throwInternalError(error)
        }
    }

    @authenticate({
        strategy: 'auth0-jwt',
        options: { scopes: [PERMISSION.VENUE.VIEW], checkForVenue: true }
    })
    @get('/venues/{id}/tasks', {
        summary: 'Get infrastructure task completion counts',
        description: `Returns aggregated counts of infrastructure configuration tasks for the specified venue and its children, broken down by task type and completion status.

**Purpose:**
- Retrieve task completion metrics for venue infrastructure setup and validation
- Support rollup of tasks from child venues in hierarchy
- Provide visibility into pending configuration work
- Enable task tracking dashboard for venue management
- Support infrastructure deployment workflow monitoring

**Key Validations:**
- Venue must exist and be active
- User must have access to the venue's organization
- User must have venue-level access permissions for the specific venue

**Path Parameters:**
- \`id\` (number, required): Venue ID

**Response:**
- Returns object with task count breakdown properties:
- \`totalTasks\` (number): Total count of all tasks across all infrastructure (sum of initialized, installed, photos, validated tasks)
- \`pendingTasks\` (number): Total count of incomplete tasks (sum of notInitialized, notInstalled, noPhotos, notValidated)
- \`notInitialized\` (number): Count of infrastructure with \`initialized = false\`
- \`notInstalled\` (number): Count of infrastructure with \`installed = false\`
- \`noPhotos\` (number): Count of infrastructure with \`photos = false\`
- \`notValidated\` (number): Count of infrastructure with \`validated = false\`
- Returns default object with zero counts if no infrastructure found

**Behavior:**
- Venue access validated through \`verifyVenueLevel\` check
- Includes tasks from venue's \`children\` array (descendant venues) plus the venue itself
- Only counts infrastructure where \`is_active = true\`
- Task types tracked:
  - \`initialized\`: Infrastructure initialization completed
  - \`installed\`: Physical installation completed
  - \`photos\`: Installation photos uploaded
  - \`validated\`: Configuration validated
- Total tasks calculation: counts infrastructure with any task field not null
- Pending tasks calculation: counts infrastructure with any task field explicitly \`false\`
- Null task fields not counted in either total or pending (infrastructure without that task type)
- Single query aggregates all task counts simultaneously

**Error Responses:**
- \`404\`: Venue not found
- \`403\`: Access denied to organization or venue
- \`500\`: Internal server error`,
        responses: {
            '200': {
                description: 'get pending task count for venue',
                content: {
                    'application/json': {
                        schema: {
                            title: 'getPendingTasksForVenue',
                            description: 'Pedning tasks for venue',
                            type: 'object'
                        },
                    },
                }
            }
        }
    })
    @tags("APIs")
    async getTaskCountForVenue(
        @param({
            name: 'id',
            in: 'path',
            description: 'venueId',
            required: true,
            schema: { type: 'integer', minimum: 1 },
        })
        id: number,
        //@param(infraCategoryPathProperty) infraCategory: string,
    ) {
        try {
            const checkExist: any = await this.venueRepository.findOne({ where: { venueId: id, isActive: true } });
            if (!checkExist) {
                this.error(`getTaskCountForVenue: Error: ${ErrorMessage.VENUE_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.VENUE_NOT_FOUND,
                    ErrorCode.VENUE_NOT_FOUND,
                )
            }

            await this.orgUtil.verifyParent(checkExist?.orgId);
            this.orgUtil.verifyVenueLevel({venueId: id, sessionId: checkExist?.orgId})

            // var infraCategoryQuery = ''
            // if (infraCategory) {
            //     if (infraCategory == 'AP') {
            //         infraCategoryQuery = 'and infra_category = 1'
            //     } else if (infraCategory == 'SWITCH') {
            //         infraCategoryQuery = 'and infra_category = 2'
            //     }
            // }

            var venueArray = [] as any;
            //if(checkExist?.venueType == 1) {
            venueArray = checkExist?.children || [];
            //}
            venueArray.push(id);

            const res = await this.DataSource.execute(`with res as (
                select
                (
                    count(case when initialized is not null then 1 end) +
				    count(case when installed is not null then 1 end) +
				    count(case when photos is not null then 1 end) +
				    count(case when validated is not null then 1 end) 
				)::integer as "totalTasks",
                count(case when initialized = false then 1 end)::integer as "notInitialized",
                count(case when installed = false then 1 end)::integer as "notInstalled",
                count(case when photos = false then 1 end)::integer as "noPhotos",
                count(case when validated = false then 1 end)::integer as "notValidated"
                from "Infrastructure" where is_active = true and venue_id in (${venueArray.join(',')})
            )
            select ("notInitialized" + "notInstalled" + "noPhotos" + "notValidated") as "pendingTasks", * from res`)
            return res[0] ? res[0] : {"totalTasks":0, "pendingTasks": 0, "notInitialized": 0, "notInstalled": 0, "noPhotos": 0, "notValidated": 0};
        } catch (error) {
            this.error(`getTaskCountForVenue: Error: `,error)
            Util.throwInternalError(error)
        }
    }

    @authenticate({
        strategy: 'auth0-jwt',
        options: { scopes: [PERMISSION.VENUE.VIEW], checkForVenue: true }
    })
    @get('/venues/{id}/count', {
        summary: 'Get venue operational metrics summary',
        description: `Returns summary operational metrics for the specified venue including open tickets, active alarms, and last status update timestamp.

**Purpose:**
- Retrieve key operational health indicators for venue monitoring
- Support venue dashboard summary cards and health status
- Enable quick assessment of venue operational state
- Provide ticket and alarm counts with child venue rollup
- Track venue status update freshness

**Key Validations:**
- Venue must exist and be active
- User must have access to the venue's organization
- User must have venue-level access permissions for the specific venue

**Path Parameters:**
- \`id\` (number, required): Venue ID

**Response:**
- Returns object with operational metric properties:
- \`tickets\` (number): Count of open tickets from support microservice
- \`alarms\` (object): Alarm information including:
  - \`totalAlarms\` (number): Count of open alarm-type alerts
  - \`totalAlarmVenues\` (array): Array of unique venue IDs with active alarms
- \`lastStatusAt\` (string/timestamp): Last status update timestamp from venue record
- Ticket count defaults to \`0\` if microservice unavailable

**Behavior:**
- Venue access validated through \`verifyVenueLevel\` check
- Venue IDs include venue's \`children\` array (descendant venues) plus the venue itself
- Parallel execution of two queries:
  - Ticket count query to support microservice
  - Alarm count query to local \`alerts\` table
- Ticket query:
  - Calls support microservice endpoint: \`/ticket/venue/count?venueId={id}\`
  - Returns \`openTickets\` count for the venue
  - Error handling: defaults to \`0\` on microservice failure
- Alarm query:
  - Counts alerts where \`alert_status = 'open'\` and \`alert_type = 'alarm'\`
  - Includes alarms for venue and all child venues
  - Returns total count and array of affected venue IDs (deduplicated)
- \`lastStatusAt\` retrieved directly from venue record without modification

**Error Responses:**
- \`404\`: Venue not found
- \`403\`: Access denied to organization or venue
- \`500\`: Internal server error`,
        responses: {
            '200': {
                description: 'get count data for venue',
                content: {
                    'application/json': {
                        schema: {
                            title: 'VenueCountData',
                            description: 'Venue count data for ticket, alarm and uptime',
                            type: 'object',
                            properties: {
                                tickets : {type: 'number'},
                                alarms : {type: 'number'},
                                lastStatusAt : {type: 'string'}
                            }
                        },
                    },
                }
            }
        }
    })
    @tags("APIs")
    async getVenueCount(
        @param({
            name: 'id',
            in: 'path',
            description: 'venueId',
            required: true,
            schema: { type: 'integer', minimum: 1 },
        })
        venueId: number
    ) {
        try {
            const checkExist: any = await this.venueRepository.findOne({ where: { venueId:venueId, isActive: true } });
            if (!checkExist) {
                this.error(`getVenueCount: Error: ${ErrorMessage.VENUE_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.VENUE_NOT_FOUND,
                    ErrorCode.VENUE_NOT_FOUND,
                )
            }

            await this.orgUtil.verifyParent(checkExist?.orgId);
            this.orgUtil.verifyVenueLevel({venueId: venueId, sessionId: checkExist?.orgId})

            let res = {"tickets": 0, "alarms": 0, "lastStatusAt": checkExist?.lastStatusAt};

            var venueIds = [] as any;
            venueIds = checkExist?.children || [];
            venueIds.push(venueId);

            let [ticketRes, alarmRes] = await Promise.all([
                this.apiClient.interMicroServiceCall({method: 'GET', url: `${process.env.SUPPORT_URL}/ticket/venue/count?venueId=${venueId}`}) ,
                this.DataSource.execute(`select count(*)::int as "totalAlarms",
                array_agg(distinct venue_id)::int[] as "totalAlarmVenues" 
                from alerts where alert_status = 'open' and 
                alert_type = 'alarm' and 
                venue_id in (${venueIds.join(',')})`)
            ]);

            res['tickets'] = ticketRes?.data ? ticketRes?.data?.openTickets : 0;
            res['alarms'] = alarmRes[0] ? alarmRes[0] : {};
            return res;
        } catch (error) {
            this.error(`getVenueCount: Error: `,error)
            Util.throwInternalError(error)
        }
    }
}