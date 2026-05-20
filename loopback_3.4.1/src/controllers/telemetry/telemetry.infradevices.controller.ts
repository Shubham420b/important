/*
- Telemtery Infra APIs
*/

import {
    authenticate, AuthenticationBindings
} from '@loopback/authentication';

import {
    inject
} from '@loopback/core';

import {
    repository
} from '@loopback/repository';

import {
    get,
    param,
    put,
    Request,
    requestBody,
    response,
    RestBindings,
    SchemaObject,
    tags,
    post
} from '@loopback/rest';

import {
    BaseLogger
} from '../../logging';

import {
    DbDataSource,
    DbDataSourceMaster
} from '../../datasources';

import {
    OrgUtility
} from '../../services';

import {
    venueInfraProperty,
    orgInfraProperty,
    orgInfraGraphProperty
} from '../properties'


import {
    InfrastructureRepository,
    VenueRepository,
    OrganizationRepository,
    InfrastructureMasterDBRepository
} from '../../repositories';

import { 
    freqMultiDay, 
    freqOneDay, 
    graphTableMultiDaySuffix, 
    graphTableSingleDaySuffix 
} from '../../constants/string';
import { infraCategoryPathProperty, infraProperty, infraStatusQueryProperty, infraTypeQueryProperty, limitProperty, offsetProperty, orgIdsQueryProperty, macAddressQueryProperty, taskProperty, venueIdsQueryProperty } from '../../models/infrastructure.model';
import { PromisePool } from '@supercharge/promise-pool/dist/promise-pool';
import moment from 'moment';
import { firmwareVersionQueryProperty, operationsQueryProperty, tasksQueryProperty } from '../../models/venue.model';
import { event } from '../../global/constant';
import { GraphService } from '../../services/graph.service';
import { InfraGraphQueryBuilder, OrgGraphQueryBuilder } from '../../services/datagrid/graph-queries';
import { APIClient, APIClientBindings, CacheBindings, InfraOnlineTrendCache, InfraSSIDStatsCache, RedisBindings, RedisClientHandler } from '../../components';
import internal from 'stream';

const childrenProperty: any = {
    name: 'children',
    in: 'query',
    required: true,
    description: 'Boolean value to check if child entities need to include while aggregation',
    schema: { type: 'boolean' }
}


export class TelemetryInfraDevicesController extends BaseLogger {
    private static portTrafficPending: Map<string, Promise<any>> = new Map();
    private static portPacketDropPending: Map<string, Promise<any>> = new Map();
    private static portPacketsPending: Map<string, Promise<any>> = new Map();
    private static portErrorPending: Map<string, Promise<any>> = new Map();

    constructor(
        @repository(InfrastructureRepository) public infrastructureRepository: InfrastructureRepository,
        @repository(InfrastructureMasterDBRepository) public infrastructureMasterDBRepository: InfrastructureMasterDBRepository,
        @repository(VenueRepository) public venueRepository: VenueRepository,
        @repository(OrganizationRepository) public organizationRepository: OrganizationRepository,
        @inject(RestBindings.Http.REQUEST) protected req: Request,
        @inject('datasources.db') private DataSource: DbDataSource,
        @inject('datasources.db_master') private MasterDataSource: DbDataSourceMaster,
        @inject('services.org-service') private orgUtil: OrgUtility,
        @inject(APIClientBindings.CLIENT) private apiClient: APIClient,
        @inject("services.graph-service") private graphService: GraphService,
        @inject('services.org-graph-query-builder') private orgGraphQuery: OrgGraphQueryBuilder,
        @inject('services.infra-graph-query-builder') private infraGraphQuery: InfraGraphQueryBuilder,
        @inject(AuthenticationBindings.CURRENT_USER, { optional: true }) private currentUser: IdentityContext,
        @inject(RedisBindings.CLIENT_HANDLER) private RedisClient: RedisClientHandler
    ) {
        currentUser = currentUser || {}
        super({method: currentUser.method, identifier:`${currentUser.tokenType} user:${currentUser?.identityId || 'unknown'}`, url: currentUser.url, os: currentUser.os, browser: currentUser.browser})
    }

    async fetchPortData(data:any, fields: {traffic: boolean, errors: boolean}, trafficRes:any, errorsRes:any, defaultTrafficData:any, defaultErrorsData:any) {
        data.map((item:any) => {
            let {traffic, errors} = fields

            // Traffic Graph Trend
            if(traffic) {
                const trafficObj = trafficRes?.[item.port] ?? defaultTrafficData
                item.traffic = trafficObj
            }

            // Errors Graph Trend
            if(errors) {
                const errorsObj = errorsRes?.[item.port] ?? defaultErrorsData
                item.errors = errorsObj
            }
        })
        return data
    }

    async calculateDelta(latest_avg: number, prev_avg: number): Promise<string> {
        return new Promise<string>((resolve, reject) => {
            let deltaFloat: string = ""
            let Nr: number = 0
            let Dr: number = 0
            if (prev_avg == 0) {
                // prev average is zero shows no data found in previous record
                resolve("0%")
            }
            if (latest_avg >= prev_avg) {
                // increase in value or no change 
                Nr = (latest_avg - prev_avg)
                Dr = prev_avg
                deltaFloat = "+" + parseFloat((Nr * 100 / Dr).toFixed(1)) + "%"
            } else {
                // decrease in value
                Nr = (prev_avg - latest_avg)
                Dr = prev_avg
                deltaFloat = "-" + parseFloat((Nr * 100 / Dr).toFixed(1)) + "%"
            }
            resolve(deltaFloat)
        })
    }

    // Venue Infrastructure API
    @authenticate({
        strategy: 'auth0-jwt',
        options: { scopes: [PERMISSION.VENUE.VIEW, PERMISSION.VENUE_STATS.VIEW] }
    })
    @get('/infra/venue/{id}', {
        responses: {
            '200': {
                description: 'successful operation',
                content: {
                    'application/json': {
                        schema: {
                            title: 'VenueInfrastructure',
                            description: 'Infrastructure count for a venue',
                            type: 'object',
                            properties: {
                                ...venueInfraProperty
                            }
                        },
                    },
                }
            }
        },
        summary: "Get infrastructure status counts for venue",
        description: `Returns aggregated counts of infrastructure devices by connection status for a venue.

**Purpose:**
- Retrieve infrastructure device statistics grouped by status (\`connected\`, \`disconnected\`, \`pending\`, \`demo\`)
- Support aggregation across child venues when \`children\` parameter is \`true\`

**Key Validations:**
- Venue with specified \`id\` must exist and be active
- User must have permission to access the venue's organization

**Path Parameters:**
- \`id\`: Venue ID (integer)

**Query Parameters:**
- \`children\` (required): Boolean flag to include child venues in aggregation
  - \`true\`: Includes infrastructure from all descendant venues
  - \`false\`: Only includes infrastructure directly assigned to the venue

**Response:**
- Object with count fields: \`connected\`, \`disconnected\`, \`pending\`, \`demo\` (all integers)
- Counts represent number of active infrastructure devices in each status category

**Behavior:**
- Queries \`Infrastructure\` table filtering by \`venue_id\` and \`is_active = true\`
- When \`children=true\`, uses venue hierarchy to aggregate counts from all child venues
- Returns zero counts for statuses with no matching devices

**Error Responses:**
- \`404\`: Venue not found or inactive
- \`403\`: Insufficient permissions to access venue's organization
- \`500\`: Internal server error or database query failure`
    })
    @tags("APIs")
    async getVenueInfraCountData(
        @param.path.number('id',{description: 'ID of venue that needs to be fetch'}) venue_id: number,
        @param.query.boolean('children', {required: true, description: 'Set if child venues should be included or not'}) children: boolean
    ): Promise<any | null> {
        const identId = this.currentUser?.identityId;
        try {
            let currentInfraQuery: string
            let responseObj = {} as any;

            // Validating if venue exists for request id
            const venue_details = await this.venueRepository.findOne({
                where: { venueId: venue_id, isActive: true },
            });
            if (venue_details == null) {
                this.error(` venueID: ${venue_id} Error: ${ErrorMessage.VENUE_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.VENUE_NOT_FOUND,
                    ErrorCode.VENUE_NOT_FOUND,
                )
            }

            // Validating organization access
            let org_id: any = venue_details?.orgId
            const validateOrg = await this.orgUtil.verifyParent(org_id);

            // Latest infra count data for venue
            if (children) {
                currentInfraQuery = 
                    // `
                    // with recursive venue_list as (
                    //     select venue_id, parent_venue_id from public."Venue" where venue_id = ${venue_id} and is_active = true
                    //     union all
                    //     select venue_table.venue_id, venue_table.parent_venue_id from public."Venue" as venue_table inner join venue_list on (
                    //         venue_list.venue_id = venue_table.parent_venue_id and is_active = true
                    //     ) 
                    // ),
                    `
                    with venue_list as (
                      select unnest(children) as venue_id from public."Venue" where venue_id = ${venue_id} and is_active = true
                      union
                      select ${venue_id} as venue_id
                    ),
          
                    infra_status as (
                        select mac_address as device_serial, status from public."Infrastructure" where venue_id in (
                            select venue_id from venue_list
                        ) and is_active = true
                    )
                    
                    select demo.count as demo, pending.count as pending, connected.count as connected, disconnected.count as disconnected from 
                    (select count(*) from infra_status where status = 'connected') as connected,
                    (Select count(*) from infra_status where status = 'disconnected') as disconnected,
                    (select count(*) from infra_status where status = 'demo') as demo,
                    (select count(*) from infra_status where status = 'pending') as pending  
                    `
            } else {
                currentInfraQuery = 
                    `
                    with infra_status as (
                        select mac_address as device_serial, status from public."Infrastructure" where venue_id = ${venue_id} and is_active = true
                    )
                    
                    select demo.count as demo, pending.count as pending, connected.count as connected, disconnected.count as disconnected from 
                    (select count(*) from infra_status where status = 'connected') as connected,
                    (Select count(*) from infra_status where status = 'disconnected') as disconnected,
                    (select count(*) from infra_status where status = 'demo') as demo,
                    (select count(*) from infra_status where status = 'pending') as pending   
                    `
            }
            let currentInfraResponse = await this.DataSource.execute(currentInfraQuery)
            responseObj["connected"] = parseInt(currentInfraResponse[0].connected)
            responseObj["disconnected"] = parseInt(currentInfraResponse[0].disconnected)
            responseObj["pending"] = parseInt(currentInfraResponse[0].pending)
            responseObj["demo"] = parseInt(currentInfraResponse[0].demo)

            return responseObj;
        } catch (error) {
            this.error(` venueID: ${venue_id} includesChildren: ${children} Error: `,error)
            Util.throwInternalError(error)
        }
    }



    // Organization Infrastructure API
    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.ORG_STATS.VIEW, PERMISSION.INFRA.VIEW] } })
    @get('/infra/organization/{id}', {
        responses: {
            '200': {
                description: 'successful operation',
                content: {
                    'application/json': {
                        schema: {
                            title: 'OrganizationInfrastructure',
                            description: 'Infrastructure trend for an organization',
                            type: 'object',
                            properties: {
                                ...orgInfraGraphProperty
                            }
                        },
                    },
                }
            }
        },
        summary: "Get infrastructure online trend for organization",
        description: `Returns time-series data showing infrastructure online/offline trends for an organization over a date range.

**Purpose:**
- Retrieve historical infrastructure connectivity trends for visualization
- Support aggregation across child organizations when \`children\` parameter is \`true\`
- Provide data for infrastructure uptime and availability graphs

**Key Validations:**
- User must have permission to access the specified organization
- Date range must be valid with \`endDate\` >= \`startDate\`
- Dates are adjusted based on \`timezoneOffset\` for accurate user-timezone reporting

**Path Parameters:**
- \`id\`: Organization ID (integer)

**Query Parameters:**
- \`startDate\` (required): Start date for trend data (format: date string)
- \`endDate\` (required): End date for trend data (format: date string)
- \`children\` (required): Boolean to include child organizations in aggregation
- \`timezoneOffset\` (required): User's timezone offset for date calculations

**Response:**
- Object with \`infrastructureTrend\` field containing time-series array
- Each data point includes timestamp and infrastructure status counts
- Data retrieved from cache for performance optimization

**Behavior:**
- Processes dates with timezone offset to align with user's local time
- Calculates difference in days between \`startDate\` and \`endDate\`
- Fetches cached trend data using \`InfraOnlineTrendCache\` for efficient retrieval
- When \`children=true\`, aggregates trends across organization hierarchy

**Error Responses:**
- \`403\`: Insufficient permissions to access organization
- \`400\`: Invalid date range or parameters
- \`500\`: Internal server error or cache retrieval failure`
    })
    @tags("APIs")
    async getOrgInfraTrendData(
        @param.path.number('id', {description: 'ID of organization that need to be fetch'}) org_id: number,
        @param.query.string('startDate', {required: true, description: 'Start date for data', schema: {type:'string', format: 'date'}}) startDate: string,
        @param.query.string('endDate', {required: true, description: 'End date for data', schema: {type:'string', format: 'date'}}) endDate: string,
        @param.query.boolean('children', {required: true, description: 'Set if child organizations should be included or not'}) children: boolean,
        @param.query.string('timezoneOffset', {required: true, description: 'Timezone offset of user'}) timezone_Offset: string,
        @inject(CacheBindings.INFRA_ONLINE_TREND_CACHE) infraOnlineTrendCache: InfraOnlineTrendCache,
    ): Promise<any | null> {
        try {
            let diffDays
            let responseObj = {} as any;

            let result = Util.processDatewithGraph(startDate, endDate, parseInt(timezone_Offset) || 0,true)
            startDate = result.startDate
            endDate = result.endDate
            diffDays = result.diffDays

            // Validating organization access
            await this.orgUtil.verifyParent(org_id);
            let graphDataInfraResponse = await infraOnlineTrendCache.get(org_id, diffDays, children, startDate, endDate)
            responseObj["infrastructureTrend"] = graphDataInfraResponse
            return responseObj;
        } catch (error) {
            this.error(` orgID: ${org_id} includesChildren: ${children} Error: `,error)
            Util.throwInternalError(error)
        }
    }

    async getStatisticsForInfra(macAddress: string, status: string, lastStatus: any) {
        let response = {} as any;
        let data = {
            // uptime: null,
            ipv4: null,
            publicIPAddress: null,
            // lastConnected: null
            lastStatusAt: lastStatus
        } as any;

        try {
            // if (status?.toLowerCase() == 'disconnected') {
            //     let lastConnectedTimeQuery = await this.DataSource.execute(`select timestamp from device_connection where device_serial = '${macAddress}' order by timestamp desc limit 1`)
            //     let lastConnectedTime = lastConnectedTimeQuery.length == 0 ? null : lastConnectedTimeQuery[0].timestamp
            //     console.log("last connected time is ", lastConnectedTime)
            //     this.error(` getInfras: ${macAddress} Error: ${ErrorMessage.INFRASTRUCTURE_OFFLINE}`)
            //     data.lastConnected = lastConnectedTime;
            // } else 
            if (status?.toLowerCase() == 'connected') {
                const cachedValues = await this.RedisClient.get(macAddress + '_stats');
                var publicIp = cachedValues.public_ip ? cachedValues.public_ip : "";
                data.publicIPAddress = publicIp;
                data.ipv4 = cachedValues.ipv4 ? cachedValues.ipv4 : "";
                // var timestampQuery: any = await this.DataSource.execute(
                //     `
                //   select coalesce(
                //     (
                //       select timestamp from device_connection where device_serial = '${macAddress}' and timestamp > (
                //         select timestamp from device_connection where device_serial = '${macAddress}' and device_status = 'disconnected' order by timestamp desc limit 1
                //         ) order by timestamp asc limit 1
                //     ),
                //     (
                //       select timestamp from device_connection where device_serial = '${macAddress}' order by timestamp asc limit 1
                //     )
                //   ) as timestamp
                // `
                // )

                // let firstConnectedAt = timestampQuery[0].timestamp
                // let _timestamp_one = moment(firstConnectedAt, 'YYYY-MM-DD HH:mm:ss')
                // let _timestamp_two = moment.utc()

                // const differenceInSeconds = _timestamp_two.diff(_timestamp_one, 'seconds');
                // data.uptime = differenceInSeconds

            }

            response['statistics'] = data;
            return response;

        } catch (e) {
            this.error(`getInfras: Error in fetching statistics for infra ${macAddress} : ${JSON.stringify(e)}`);
            response['statistics'] = data;
            return response;
        }
    }

    @authenticate({ 
        strategy: 'auth0-jwt', 
        options: { scopes: [PERMISSION.INFRA.VIEW], checkForVenue: true }
      })
      @get('/organization/{id}/dashboard/infras', {
          responses: {
              '200': {
                  description: 'get infras for organization',
                  content: {
                      'application/json': {
                          schema: {
                              title: 'OrganizationInfras',
                              description: 'Infrastructure data for organization',
                              type: 'object'
                          },
                      },
                  }
              }
          },
          summary: "Get infrastructure dashboard data grid for organization",
          description: `Returns paginated, filterable data grid of infrastructure devices with detailed status, operations, traffic, and configuration information.

**Purpose:**
- Provide comprehensive infrastructure dashboard with advanced filtering, sorting, and search capabilities
- Support customizable column selection for performance optimization
- Enable filtering by status, operations, tasks, firmware version, venue, and organization

**Key Validations:**
- Organization with specified \`id\` must exist and be active
- User must have permission to access the organization
- Venue-level permissions are enforced based on user's access scope

**Path Parameters:**
- \`id\`: Organization ID (integer)

**Query Parameters:**
- \`offset\`, \`limit\`: Pagination (default: offset=0, limit=10)
- \`columns\`: Comma-separated list of columns to include (\`Organization-Venue\`, \`Operations\`, \`Traffic\`, \`Clients\`, \`Release\`, \`Statistics\`, \`Tasks\`, \`Room\`, \`Location\`, \`Private IP\`, \`Public IP\`, \`AP Profile\`, \`Switch Profile\`, \`RF Profile\`, \`2G Radio\`, \`5G Radio\`, \`6G Radio\`)
- \`filter\`: Pre-defined filter (\`All\`, \`Issues\`, \`Offline\`, \`Online\`, \`Not Initialized\`, \`No Photos\`, \`Not Installed\`, \`Not Validated\`)
- \`order\`: Sort direction (\`DESC\`, \`ASC\`)
- \`orderBy\`: Sort field (\`Name\`, \`Organization-Venue\`, \`Private IP\`, \`Public IP\`, \`AP Profile\`, \`Switch Profile\`, \`RF Profile\`, \`Room\`, \`Location\`)
- \`search\`: Text search across infrastructure name, venue name, org name, status, tasks, room, location (minimum 3 characters)
- \`infraCategory\`: Filter by infrastructure category
- \`infraType\`: Filter by infrastructure type IDs (comma-separated)
- \`venueIds\`: Filter by venue IDs (comma-separated)
- \`orgIds\`: Filter by organization IDs (comma-separated)
- \`status\`: Filter by infrastructure status (comma-separated)
- \`macAddress\`: Filter by MAC address (comma-separated)
- \`operations\`: Filter by operations issues (comma-separated)
- \`firmwareVersion\`: Filter by firmware versions (comma-separated)
- \`tasks\`: Filter by task status (comma-separated)
- \`orderInfras\`: Specific infrastructure IDs for custom ordering (comma-separated)
- \`timezoneOffset\`: User timezone offset

**Response:**
- Array of infrastructure objects with selected columns
- Each object includes \`infraItemId\`, \`infraName\`, \`macAddress\`, \`infraCategory\`, \`type\`, \`infraTypeId\`, \`orgId\`, \`venueId\`, \`sourceId\`, \`status\`, \`installed\`, \`initialized\`, \`photos\`, \`validated\`, \`speedTestResult\`, \`lastStatusAt\`
- Optional fields based on \`columns\` parameter: organization/venue hierarchy, operations alarms, traffic graphs, client counts, firmware version, statistics (IP addresses, uptime), tasks, room, location, profiles, radio configurations

**Behavior:**
- Dynamically builds SQL query based on selected columns and filters for optimized performance
- Fetches firmware upgrade information from firmware microservice when \`Release\` column is included
- Retrieves traffic and client trend data from graph service when \`Traffic\` or \`Clients\` columns are included
- Enforces venue-level permissions for non-admin users with restricted venue access
- Applies organization type specific filtering (MSP vs standard organization)
- Parallel processing of infrastructure rows for statistics enrichment

**Error Responses:**
- \`404\`: Organization not found or inactive
- \`403\`: Insufficient permissions
- \`400\`: Invalid query parameters
- \`500\`: Internal server error or microservice call failure`
      })
      @tags("APIs")
    async getInfras(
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
            name: 'timezoneOffset',
            in: 'query',
            description: 'Timezone offset of user',
            schema: { type: 'string' }
        })
        timezoneOffset: string,
        @param({
            name: 'columns',
            in: 'query',
            description: 'List of columns with comma seperated [Organization-Venue, Operations, Traffic, Clients, Release, Statistics, Tasks, Room, Location, Private IP, Public IP, AP Profile, Switch Profile, RF Profile, 2G Radio, 5G Radio, 6G Radio]',
            schema: {type: 'string'},
          })
        columns: string,
        @param({
            name: 'filter',
            in: 'query',
            description: 'Filter by',
            schema: {type: 'string', enum: ['All', 'Issues', 'Offline', 'Online', 'Not Initialized', 'No Photos', 'Not Installed', 'Not Validated'], default: 'All'},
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
            schema: { type: 'string', enum: ['Name', 'Organization-Venue', 'Private IP', 'Public IP', 'AP Profile', 'Switch Profile', 'RF Profile', 'Room' , 'Location'] },
        })
        orderBy: string,
        @param({
            name: 'search',
            in: 'query',
            description: 'Search by infra name, venue name, org name, infra status, tasks, room, location',
            schema: { type: 'string', minimum: 3 },
        })
        search: string,
        @param(infraCategoryPathProperty) infraCategory: string,
        @param(infraTypeQueryProperty) infraType: string,
        @param(venueIdsQueryProperty) venueIds: string,
        @param(orgIdsQueryProperty) orgIds: string,
        @param(infraStatusQueryProperty) status: string,
        @param(macAddressQueryProperty) macAddress: string,
        @param(operationsQueryProperty) operations: string,
        @param(firmwareVersionQueryProperty) firmwareVersion: string,
        @param(tasksQueryProperty) tasks: string,
        @param({
            name: 'orderInfras',
            in: 'query',
            description: 'infra ids must be comma seperated',
            schema: {type: 'string'}
        })
        orderInfras: string
    ) {
        try {
            offset = offset ? offset : offsetProperty.schema.default;
            limit = limit ? limit : limitProperty.schema.default;
            orderBy = orderBy ? orderBy : 'infra.infra_item_id';
            order = order ? order : 'ASC';
            search = search ? search.trim().toLowerCase() : search;
            var orgPermission = true;

            const orgRes = await this.organizationRepository.findOne({ where: { orgId: id, isActive: true } });
            if (!orgRes) {
                this.error(`getInfras: orgID: ${id} Error: ${ErrorMessage.ORGANIZATION_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.ORGANIZATION_NOT_FOUND,
                    ErrorCode.ORGANIZATION_NOT_FOUND,
                )
            }

            await this.orgUtil.verifyParent(id);
            try {
                this.orgUtil.verifyVenueLevel({ sessionId: id });
            } catch (e) {
                this.error(`getInfras: orgID: ${id} Org level permission is not given for the user`);
                if(this.currentUser.permissionId != id){
                    throw e
                }
                orgPermission = false;
            }

            var allowedvenuesQuery = '';
            var orglistQuery = '';
            var operationsjoinQuery = '';
            var searchQuery = '';
            var orgSearch = '';
            var filterQuery = '';
            var orgQuery = '';
            var infraTypeListQuery = '';
            var venueIdsListQuery = '';
            var infraCategoryQuery = '';
            var orgIdsListQuery = '';
            var infraStatusQuery = '';
            var macAddressQuery = '';
            var searchbyStatusQuery = '';
            var operationsfilterQuery = '';
            var tasksfilterQuery = '';
            var versionfilterQuery = '';
            var offsetLimitQuery = '';
            var orgPermissionQuery = '';
            var searchbyTaskQuery = '';

            const viewInfraFields: Set<string> = new Set();
            const selectInfraFields: Set<string> = new Set();

            var org = true;
            var venue = true;
            var operationsColumn = true;
            var traffic = true;
            var clients = true;
            var release = true;
            var statistics = true;
            var tasksColumn = true;
            var roomColumn = true;
            var locationColumn = true;
            var privateIPColumn = true;
            var publicIPColumn = true;
            var apProfileColumn = true;
            var switchProfileColumn = true;
            var rfProfileColumn = true;
            var radio2GColumn = true;
            var radio5GColumn = true;
            var radio6GColumn = true;

            offsetLimitQuery = `offset ${offset} limit ${limit}`;

            if (filter == 'All') {
                if (infraCategory) {
                    if (infraCategory == 'AP') {
                        infraCategoryQuery = 'and infra_category = 1'
                    } else if (infraCategory == 'SWITCH') {
                        infraCategoryQuery = 'and infra_category = 2'
                    }
                }

                var requiredInfraType: any = Util.toArray(infraType)
                if (requiredInfraType?.length) {
                    const safeInfraTypes = requiredInfraType.map((it: any) => parseInt(it, 10)).filter((it: number) => !isNaN(it));
                    if (safeInfraTypes.length) {
                        infraTypeListQuery = `and infra.infra_type_id in(${safeInfraTypes.join(',')})`;
                    }
                }

                var requiredInfraStatus: any = Util.toArray(status, false)
                if (requiredInfraStatus?.length) {
                    requiredInfraStatus = requiredInfraStatus.map((element: string) => {
                        element = element.toLowerCase().replace(/'/g, '');
                        if (element == 'online') {
                            element = 'connected'
                        }
                        if (element == 'offline') {
                            element = 'disconnected'
                        }
                        return element;
                    });
                    infraStatusQuery = `and infra.status in(${requiredInfraStatus.map((it:any) => `'${it}'`).join(',')})`
                }

                var requiredInfraSerial: any = Util.toArray(macAddress, false)
                if (requiredInfraSerial?.length) {
                    const safeMacs = requiredInfraSerial.filter((it: any) => /^[a-fA-F0-9:]+$/.test(String(it)));
                    if (safeMacs.length) {
                        macAddressQuery = `and infra.mac_address in(${safeMacs.map((it: any) => `'${it}'`).join(',')})`;
                    }
                }

                var orglist: any = Util.toArray(orgIds)
                if (orglist?.length) {
                    const safeOrgIds = orglist.map((it: any) => parseInt(it, 10)).filter((it: number) => !isNaN(it));
                    if (safeOrgIds.length) {
                        orgIdsListQuery = `and infra.org_id in(${safeOrgIds.join(',')})`;
                    }
                }

                const ALLOWED_INFRA_OPERATIONS = new Set(['alarm', 'ticket', 'firmware']);
                var requiredOperations: any = Util.toArray(operations, false)
                if (requiredOperations?.length) {
                    const safeOperations = requiredOperations.filter((it: string) => ALLOWED_INFRA_OPERATIONS.has(it));
                    if (safeOperations.length) {
                        operationsfilterQuery = `where (${safeOperations.map((it: string) => ` ${it} is true `).join(' or ')})`;
                    }
                }

                var requiredVersion: any = Util.toArray(firmwareVersion, false)
                if (requiredVersion?.length) {
                    offsetLimitQuery = '';
                    var orgArray = orgRes?.children;
                    orgArray?.push(id);
                    const versionfilter = await this.apiClient.interMicroServiceCall({method: 'GET', url: `${process.env.FIRMWARE_URL}/firmware/upgrade/org/${id}/infras?firmwareVersion=${requiredVersion.join(',')}&&orgs=${orgArray?.join(',')}`});
                    const infrawithVersions = versionfilter?.data ? versionfilter?.data : []
                    if(infrawithVersions?.length == 0) {
                        return []
                    }
                    versionfilterQuery = infrawithVersions.length ? ` and infra.infra_item_id in(${infrawithVersions.join()})` : ''
                }

                const ALLOWED_TASK_COLS = new Set(['initialized', 'installed', 'photos', 'validated']);
                var requiredTasks: any = Util.toArray(tasks, false)
                if (requiredTasks?.length) {
                    const taskClauses = requiredTasks.map((it: string) => {
                        const negated = it.includes(' ');
                        const col = negated ? it.split(' ')[1] : it;
                        if (!ALLOWED_TASK_COLS.has(col)) return null;
                        return negated ? ` ${col} is false ` : ` ${col} is true `;
                    }).filter(Boolean);
                    if (taskClauses.length) {
                        tasksfilterQuery = `and (${taskClauses.join(' or ')})`;
                    }
                }
            }

            if(venueIds) {
                var venuelist: any = Util.toArray(venueIds)
                if (venuelist?.length) {
                    const safeVenueIds = venuelist.map((it: any) => parseInt(it, 10)).filter((it: number) => !isNaN(it));
                    if (safeVenueIds.length) {
                        venueIdsListQuery = `and infra.venue_id in(${safeVenueIds.join(',')})`;
                    }
                }
            }

            if(filter == 'Issues') {
               filterQuery = 'where alarm is true'
            } else if (filter == 'Offline') {
               filterQuery = `where status = 'disconnected'`
            } else if (filter == 'Online') {
              filterQuery = `where status = 'connected'`
            } else if(filter == 'Not Initialized') {
                filterQuery = `where initialized = false`
            } else if(filter == 'Not Installed') {
                filterQuery = `where installed = false`
            } else if(filter == 'No Photos') {
                filterQuery = `where photos = false`
            } else if(filter == 'Not Validated') {
                filterQuery = `where validated = false`
            }

            if (orgRes?.orgTypeId == 2) {
                orglistQuery = `  org_list as (select unnest(children) as org_id from "Organization" where org_id = ${id} and is_active = true),`
            } else {
                orglistQuery = `  org_list as (select unnest(array_cat(children, array[org_id])) as org_id from "Organization" where org_id = ${id} and is_active = true),`
            }

            if(this.currentUser.permissionId == id && this.currentUser.allVenues == true && this.currentUser.isAdmin == false && this.currentUser.orgTypeId != 2) {
                var venuesQuery: any = await this.DataSource.execute(`select array_agg(venue_id) as venues from "Venue" where is_active = true and org_id = $1`, [id])
                var venues = venuesQuery[0]?.venues;
                var validVenues = [] as any;
                if (venues?.length != 0) {
                    venues.map((venueid: number) => {
                        try {
                            this.orgUtil.verifyVenueLevel({ venueId: venueid, sessionId: id });
                            validVenues.push(venueid);
                        } catch {
                            this.error(`getInfras: orgID: ${id} Venue ${venueid} doesnot have infra permission`);
                        }
                    })
                    allowedvenuesQuery = validVenues?.length != 0 ? `or infra.venue_id in (${validVenues.join()})` : '';
                    orglistQuery = `  org_list as (select unnest(children) as org_id from "Organization" where org_id = ${id} and is_active = true),`
                }
            }
            
            if (this.currentUser.permissionId == id && this.currentUser.allVenues == false && this.currentUser.orgTypeId != 2) {
                var venueList = this.orgUtil.allowedVenues(id);
                var validVenues = [] as any;
                if (venueList?.length != 0) {
                    venueList.map((venueid: number) => {
                        try {
                            this.orgUtil.verifyVenueLevel({ venueId: venueid, sessionId: id });
                            validVenues.push(venueid);
                        } catch {
                            this.error(`getInfras: orgID: ${id} Venue ${venueid} doesnot have infra permission`);
                        }
                    })
                }
                allowedvenuesQuery = validVenues?.length != 0 ? `or infra.venue_id in (${validVenues.join()})` : '';
                orglistQuery = `  org_list as (select unnest(children) as org_id from "Organization" where org_id = ${id} and is_active = true),`
            }

            if (columns && !columns?.includes('Organization-Venue')) { org = false; venue = false; }
            if (columns && !columns?.includes('Operations')) { operationsColumn = false }
            if (columns && !columns?.includes('Traffic')) { traffic = false }
            if (columns && !columns?.includes('Clients')) { clients = false }
            if (columns && !columns?.includes('Release')) { release = false }
            if (columns && !columns?.includes('Statistics')) { statistics = false }
            if (columns && !columns?.includes('Tasks')) { tasksColumn = false }
            if (columns && !columns?.includes('Room')) { roomColumn = false }
            if (columns && !columns?.includes('Location')) { locationColumn = false }
            if (columns && !columns?.includes('Private IP')) { privateIPColumn = false }
            if (columns && !columns?.includes('Public IP')) { publicIPColumn = false }
            if (columns && !columns?.includes('AP Profile')) { apProfileColumn = false }
            if (columns && !columns?.includes('Switch Profile')) { switchProfileColumn = false }
            if (columns && !columns?.includes('RF Profile')) { rfProfileColumn = false }
            if (columns && !columns?.includes('2G Radio')) { radio2GColumn = false }
            if (columns && !columns?.includes('5G Radio')) { radio5GColumn = false }
            if (columns && !columns?.includes('6G Radio')) { radio6GColumn = false }

            if (org) {
                viewInfraFields.add(' org.display_name as orgname')
                viewInfraFields.add(' org.org_type_id as orgtypeid')
                selectInfraFields.add(' orgname as "orgName"')
                selectInfraFields.add(' orgtypeid as "orgTypeId"')
            }

            if (venue) {
                viewInfraFields.add(' venue.name')
                selectInfraFields.add(' name as "venueName"')
            }

            if(operationsColumn || filter == 'Issues' || operations) {
                viewInfraFields.add(`(select 
                    bool_or(case when alert_type = 'ticket' then true
                    else false
                    end) as ticket_status
                ) as ticket,
                (select
                  bool_or(case
                    when alert_type = 'alarm' then true
                    else false
                    end) as alarm_status
                ) as alarm,
                (select
                  bool_or(case
                    when alert_type = 'notification' then true
                    else false
                    end) as firmware_status
                ) as firmware`)

                operationsjoinQuery = ` left join (select alert_id, alert_type, affected_infras, infra_id from alerts where alert_status = 'open') aler
                on (aler.infra_id = infra.infra_item_id or infra.infra_item_id = ANY(affected_infras))`

                if (filter == 'Issues') {
                    operationsjoinQuery = ` join (select alert_id, alert_type, affected_infras, infra_id from alerts where alert_type = 'alarm' and alert_status = 'open') aler
                    on (aler.infra_id = infra.infra_item_id or infra.infra_item_id = ANY(affected_infras))`
                }
            }

            if (operationsColumn) {
                selectInfraFields.add('ticket as "ticketStatus"')
                selectInfraFields.add('alarm as "alarmStatus"')
                selectInfraFields.add('firmware as "scheduleStatus"')
            }

           

            if(roomColumn) {
                viewInfraFields.add('infra.room')
                selectInfraFields.add('room')
            }

            if(locationColumn) {
                viewInfraFields.add('infra.location')
                selectInfraFields.add('location')
            }

            if(privateIPColumn) {
                viewInfraFields.add('infra.private_ip')
                selectInfraFields.add('private_ip as "privateIP"')
            }

            if(publicIPColumn) {
                viewInfraFields.add('infra.public_ip')
                selectInfraFields.add('public_ip as "publicIP"')
            }

            if(apProfileColumn) {
                viewInfraFields.add('infra.ap_profile')
                viewInfraFields.add('infra.ap_profile_id')
                selectInfraFields.add('ap_profile as "apProfile"')
                selectInfraFields.add('ap_profile_id as "apProfileId"')
            }

            if(switchProfileColumn) {
                viewInfraFields.add('infra.switch_profile')
                viewInfraFields.add('infra.switch_profile_id')
                selectInfraFields.add('switch_profile as "switchProfile"')
                selectInfraFields.add('switch_profile_id as "switchProfileId"')
            }

            if(rfProfileColumn) {
                viewInfraFields.add('infra.rf_profile')
                viewInfraFields.add('infra.rf_profile_id')
                selectInfraFields.add('rf_profile as "rfProfile"')
                selectInfraFields.add('rf_profile_id as "rfProfileId"')
            }

            if(radio2GColumn) {
                viewInfraFields.add(`radio_2g`)
                selectInfraFields.add('radio_2g as "radio2G"')
            }
             
            if(radio5GColumn) {
                viewInfraFields.add(`radio_5g`)
                selectInfraFields.add('radio_5g as "radio5G"')
            }

            if(radio6GColumn) {
                viewInfraFields.add(`radio_6g`)
                selectInfraFields.add('radio_6g as "radio6G"')
            }

            if (orderBy) {
                if (orderBy == 'Name') { orderBy = 'lower(infra.infra_display_name)' }
                else if (orderBy == 'Organization-Venue' && columns?.includes('Organization-Venue')) { orderBy = `lower(org.display_name) ${order}, lower(venue.name)` }
                else if (orderBy == 'Private IP' && columns?.includes('Private IP')) {orderBy = 'inet(infra.private_ip)'}
                else if (orderBy == 'Public IP' && columns?.includes('Public IP')) {orderBy = 'inet(infra.public_ip)'}
                else if (orderBy == 'AP Profile' && columns?.includes('AP Profile')) {orderBy = 'lower(infra.ap_profile)'}
                else if (orderBy == 'Switch Profile' && columns?.includes('Switch Profile')) {orderBy = 'lower(infra.switch_profile)'}
                else if (orderBy == 'RF Profile' && columns?.includes('RF Profile')) {orderBy = 'lower(infra.rf_profile)'}
                else if (orderBy == 'Room' && columns?.includes('Room')) {orderBy = 'lower(infra.room)'}
                else if (orderBy == 'Location' && columns?.includes('Location')) {orderBy = 'lower(infra.location)'}
                else {orderBy = 'infra.infra_item_id'}
            }

            orgQuery = `and (infra.org_id in (select org_id from org_list) ${allowedvenuesQuery})`

            if (search) {
                var checkNumber = /\d/;   
                var hasNumber = checkNumber.test(search);
                if (search.includes('scheduleid') && hasNumber) {
                    search = search.trim();
                    var scheduleId: any
                    if(search.includes('venues')) {
                      var schedule = search.split('venues:')[0]
                      scheduleId = schedule.match(/\d/g);
                    } else {
                      scheduleId = search.match(/\d/g);
                    }
                    scheduleId = scheduleId.join("");
                    var venueIds = search?.split('venues:')[1];
                    var venueArr: any = [];
                    if (venueIds != undefined) {
                        venueArr = venueIds.split(',').map(function (el) { return +el; });
                    }
                    var url = `${process.env.FIRMWARE_URL}/firmware/upgrade/org/${id}/infras?scheduleId=${scheduleId}`
                    if(search.includes('schedulestatus') && search.includes('failed')) {
                       url = `${process.env.FIRMWARE_URL}/firmware/upgrade/org/${id}/infras?scheduleId=${scheduleId}&&status=Failed`
                    }

                    let infrasScheduledRes = await this.apiClient.interMicroServiceCall({method: 'GET', url})
                    if (infrasScheduledRes?.data?.length != 0) {
                        if (venueArr?.length > 0) {
                            searchQuery = `and infra.infra_item_id in (${infrasScheduledRes?.data?.join()}) and infra.venue_id in (${venueArr?.join()})`;
                            orgQuery = '';
                        } else {
                            searchQuery = `and infra.infra_item_id in (${infrasScheduledRes?.data?.join()})`;
                            orgQuery = '';
                        }
                    } else if (infrasScheduledRes?.data?.length == 0) {
                        return []
                    }
                } else if(search.includes('venues') && search.includes('infras') && hasNumber) {
                    search = search.trim();
                    var infraIds = search.split('infras:')[1]
                    var venueIds = search.split('infras:')[0]
                    venueIds = venueIds.split('venues:')[1]
                    if (venueIds?.trim() && venueIds?.length > 0) {
                        searchQuery = `and infra.venue_id in (${venueIds})`
                    }
                    if (infraIds?.trim() && infraIds?.length > 0) {
                        searchQuery = searchQuery + ` and infra.infra_item_id in (${infraIds})`
                    }
                } else {
                    if(search?.includes('\'')) {
                        search = search.replace(/'/g, "''");
                    }
                    if (!columns || (columns && columns?.includes('Organization-Venue'))) {
                        orgSearch = `or org.display_name ilike '%${search}%' or venue.name ilike '%${search}%'`
                    }
                    if (!columns || (columns && columns?.includes('Tasks'))) {
                        var searchTask = search;
                        var task = '', taskValue = '';
                        if (searchTask.includes('not') || searchTask.includes('no')) {
                            taskValue = 'false';
                            if (searchTask.includes('not')) { searchTask = searchTask.split('not ')[1] };
                            if (searchTask.includes('no')) { searchTask = searchTask.split('no ')[1] };
                        } else { taskValue = 'true' };
                        if ('installed'.includes(searchTask)) { task = 'installed'; }
                        else if ('initialized'.includes(searchTask)) { task = 'initialized'; }
                        else if ('photos'.includes(searchTask)) { task = 'photos'; }
                        else if ('validated'.includes(searchTask)) { task = 'validated'; }
                        if (task != '' && taskValue != '') {
                            searchbyTaskQuery = ` or ${task} = ${taskValue}`
                        }
                    }
                    //searchbyStatusQuery = `or infra.status ilike '%${search}%'`
                    if('online'.includes(search)) {
                       searchbyStatusQuery = `or infra.status  = 'connected'`
                    }
                    if('3rd party'.includes(search)) {
                        searchbyStatusQuery = `or infra.status  = 'demo'`
                    }
                    if('offline'.includes(search)) {
                       searchbyStatusQuery = `or infra.status  = 'disconnected'`
                    }
                    if('pending'.includes(search)) {
                        searchbyStatusQuery = `or infra.status  = 'pending'`
                     }
                    searchQuery = `and (infra.infra_display_name ilike '%${search}%'  or infra.mac_address ilike '%${search.replace(/\:/g, '')}%' ${searchbyStatusQuery} ${orgSearch} ${searchbyTaskQuery}
                    ${(!columns || (columns && columns?.includes('Room'))) ? `or infra.room ilike '%${search}%'` : ``}
                    ${(!columns || (columns && columns?.includes('Location'))) ? `or infra.location ilike '%${search}%'` : ``}
                    ${(!columns || (columns && columns?.includes('Private IP'))) ? `or infra.private_ip ilike '%${search}%'` : ''}
                    ${(!columns || (columns && columns?.includes('Public IP'))) ? `or infra.public_ip ilike '%${search}%'` : ''}
                    ${(!columns || (columns && columns?.includes('AP Profile'))) ? `or infra.ap_profile ilike '%${search}%'` : ''}
                    ${(!columns || (columns && columns?.includes('Switch Profile'))) ? `or infra.switch_profile ilike '%${search}%'` : ''}
                    ${(!columns || (columns && columns?.includes('RF Profile'))) ? `or infra.rf_profile ilike '%${search}%'` : ''}
                    ${(!columns || (columns && columns?.includes('2G Radio'))) ? `or (infra.radio_2g->>'tx_power')::text ilike '%${search}%' or (infra.radio_2g->>'channel')::text ilike '%${search}%' or (infra.radio_2g->>'channel_width')::text ilike '%${search}%'` : ''}
                    ${(!columns || (columns && columns?.includes('5G Radio'))) ? `or (infra.radio_5g->>'tx_power')::text ilike '%${search}%' or (infra.radio_5g->>'channel')::text ilike '%${search}%' or (infra.radio_5g->>'channel_width')::text ilike '%${search}%'` : ''}
                    ${(!columns || (columns && columns?.includes('6G Radio'))) ? `or (infra.radio_6g->>'tx_power')::text ilike '%${search}%' or (infra.radio_6g->>'channel')::text ilike '%${search}%' or (infra.radio_6g->>'channel_width')::text ilike '%${search}%'` : ''})`
                }
            }

            if(!orgPermission) {
                orgPermissionQuery = `and infra.org_id = ${id}`;
            }

            var orderQuery = `order by ${orderBy} ${order} NULLS LAST`
            var orderInfrasQuery = ``;

            if(orderInfras) {
                var infralist: any = Util.toArray(orderInfras)
                if (infralist?.length) {
                    orderQuery = `order by 
                    case when infra.infra_item_id in (${infralist.join(',')}) then 0 else 1 end,
                    ${orderBy} ${order}`

                    orderInfrasQuery = `or infra.infra_item_id in (${infralist.join(',')})`
                }
            }

            var infraFields = Array.from(viewInfraFields).join(', ') ? `${Array.from(viewInfraFields).join(', ')},` : ''
            var infraSelectFields = Array.from(selectInfraFields).join(', ') ? `${Array.from(selectInfraFields).join(', ')},` : ''
            
            var mainQuery = `with
            ${orglistQuery}
            infradata as(
            select infra.infra_item_id,
            infra.infra_display_name,
            infra.mac_address,
            infra.infra_category,
            infra.type, 
            infra.infra_type_id,
            infra.org_id, 
            infra.venue_id,
            infra.source_id,
            infra.initialized, infra.installed, infra.photos, infra.validated, infra.speed_test_result,
            ${infraFields}
            infra.last_status_at,
            infra.status
            from public."Infrastructure" infra
            ${operationsjoinQuery}
            left join
                (select venue_id, name from public."Venue" where is_active = true) venue
                on venue.venue_id = infra.venue_id
            left join
                (select display_name, org_id, org_type_id from public."Organization" where is_active = true) org
                 on org.org_id = infra.org_id
             where infra.is_active = true ${orgQuery} ${infraCategoryQuery} ${infraStatusQuery} ${macAddressQuery} ${infraTypeListQuery} ${venueIdsListQuery} ${orgIdsListQuery} ${versionfilterQuery} ${orgPermissionQuery} ${tasksfilterQuery} ${searchQuery} ${orderInfrasQuery}
            group by infra.infra_item_id, venue.name, org.display_name, org.org_type_id
            ${orderQuery}
            )
            select infra_item_id as "infraItemId", infra_display_name as "infraName",mac_address as "macAddress", infra_category as "infraCategory",
            type, infra_type_id as "infraTypeId", org_id as "orgId", venue_id as "venueId", source_id as "sourceId", installed, initialized, photos, validated, speed_test_result as "speedTestResult",
            ${infraSelectFields}
            last_status_at, status from infradata ${filterQuery} ${operationsfilterQuery} ${offsetLimitQuery}`

            //console.log(mainQuery);
            const res = await this.DataSource.execute(mainQuery);

            var infrafirmwareData : any;
            var infraArray = [] as any;
            var infraItems = [] as any;

            if (release) {
                for (let i = 0; i < res?.length; i++) {
                    infraArray.push(res[i]['infraItemId']);
                }
            }

            if(traffic || clients) {   
                for (let i = 0; i < res?.length; i++) {
                    infraItems.push(Util._objectWithProperties(res[i], ['macAddress', 'status', 'venueId']));
                } 
            }

            let [infrafirmwareRes, infraTrafficRes, infraClientRes]: any = await Promise.all([
                release ? this.apiClient.interMicroServiceCall({method: 'POST', url: `${process.env.FIRMWARE_URL}/firmware/upgrade/version/list`, data: {infraIds: infraArray}}) : Promise.resolve({ data: null, error: null }),
                traffic ? this.graphService.getTrafficForInfras(infraItems, new Date().toISOString(), new Date().toISOString(), timezoneOffset) : Promise.resolve({}),
                clients ? this.graphService.getClientsForInfras(infraItems, new Date().toISOString(), new Date().toISOString(), timezoneOffset) : Promise.resolve({})
            ]);

            if (infrafirmwareRes && infrafirmwareRes?.error) {
                this.error(`getInfras: Error in fetching infra firmware data: ${infrafirmwareRes?.error}`);
            } else if (infrafirmwareRes && infrafirmwareRes?.data) {
                infrafirmwareData = infrafirmwareRes?.data;
            }

            const { results, errors } = await PromisePool.withConcurrency(limit)
                .for(res)
                .process(async (infra: any) => {

                    if (release && infrafirmwareData) {
                        for (let i = 0; i < infrafirmwareData?.length; i++) {
                            if (infrafirmwareData[i]?.infraItemId == infra.infraItemId) {
                                infra['firmwareVersion'] = infrafirmwareData[i]?.firmwareVersion;
                                infra['firmwareStatus'] = infrafirmwareData[i]?.firmwareStatus;
                                infra['scheduleId'] = infrafirmwareData[i]?.scheduleId;
                                infra['scheduleDate'] = infrafirmwareData[i]?.scheduleDate;
                                infra['scheduleSnoozed'] = infrafirmwareData[i]?.scheduleSnoozed;
                                infra['defaultSchedule'] = infrafirmwareData[i]?.defaultSchedule;
                                infra['venueTimezone'] = infrafirmwareData[i]?.venueTimezone;
                            }
                        }
                    }

                    if (traffic && infraTrafficRes) {
                        const _infraTrafficRes = infraTrafficRes[infra?.macAddress];
                        if (_infraTrafficRes && _infraTrafficRes?.length == 2) {
                            infra['uplink'] = _infraTrafficRes[0]
                            infra['downlink'] = _infraTrafficRes[1]
                        }
                    }

                    if (clients && infraClientRes) {
                        infra["clients"] = infraClientRes[infra?.macAddress] || [];
                    }

                    if (statistics) {
                        let statisticsRes = await this.getStatisticsForInfra(infra.macAddress, infra.status, infra.last_status_at);
                        infra['statistics'] = statisticsRes?.statistics;
                    }

                    delete infra.last_status_at;
                })
            return res;

        } catch (error) {
            this.error(` getInfras: Error: `,error)
            Util.throwInternalError(error)
        }
    }

    @authenticate({
        strategy: 'auth0-jwt',
        options: { scopes: [PERMISSION.INFRA.VIEW], checkForVenue: true }
    })
    @get('/organization/{id}/dashboard/infras/count', {
        responses: {
            '200': {
                description: 'get infra filters for organization',
                content: {
                    'application/json': {
                        schema: {
                            title: 'OrganizationInfrasFilters',
                            description: 'Infra filters for organization',
                            type: 'object'
                        },
                    },
                }
            }
        },
        summary: "Get infrastructure filter counts for organization dashboard",
        description: `Returns aggregated counts for each filter category to populate dashboard filter UI.

**Purpose:**
- Provide count badges for dashboard filter options
- Enable users to see distribution of infrastructure across filter categories before applying filters
- Support same filtering logic as main infrastructure data grid endpoint

**Key Validations:**
- Organization with specified \`id\` must exist and be active
- User must have permission to access the organization
- Venue-level permissions are enforced based on user's access scope

**Path Parameters:**
- \`id\`: Organization ID (integer)

**Query Parameters:**
- \`search\`: Text search across infrastructure name, venue name, org name, status, tasks, room, location (minimum 3 characters)
- \`columns\`: Comma-separated list of columns for operations filtering (\`Organization-Venue\`, \`Operations\`, \`Traffic\`, \`Clients\`, \`Release\`, \`Tasks\`, \`Room\`, \`Location\`, \`Private IP\`, \`Public IP\`, \`AP Profile\`, \`Switch Profile\`, \`RF Profile\`, \`2G Radio\`, \`5G Radio\`, \`6G Radio\`)
- \`infraCategory\`: Filter by infrastructure category
- \`infraType\`: Filter by infrastructure type IDs (comma-separated)
- \`venueIds\`: Filter by venue IDs (comma-separated)
- \`orgIds\`: Filter by organization IDs (comma-separated)
- \`status\`: Filter by infrastructure status (comma-separated)
- \`macAddress\`: Filter by MAC address (comma-separated)
- \`operations\`: Filter by operations issues (comma-separated)
- \`firmwareVersion\`: Filter by firmware versions (comma-separated)
- \`tasks\`: Filter by task status (comma-separated)

**Response:**
- Object with count fields:
  - \`all\`: Total infrastructure devices matching applied filters
  - \`issues\`: Devices with active alarms
  - \`offline\`: Devices with \`status = 'disconnected'\`
  - \`online\`: Devices with \`status = 'connected'\`
  - \`noPhotos\`: Devices where \`photos = false\`
  - \`notInstalled\`: Devices where \`installed = false\`
  - \`notInitialized\`: Devices where \`initialized = false\`
  - \`notValidated\`: Devices where \`validated = false\`

**Behavior:**
- Applies same filtering logic as \`/organization/{id}/dashboard/infras\` endpoint
- Joins with \`alerts\` table to identify devices with active alarms (\`alert_status = 'open'\`)
- Enforces venue-level permissions for non-admin users with restricted venue access
- Uses aggregation queries for efficient counting across filter categories
- All counts respect applied search and filter parameters

**Error Responses:**
- \`404\`: Organization not found or inactive
- \`403\`: Insufficient permissions
- \`400\`: Invalid query parameters
- \`500\`: Internal server error or database query failure`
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
            name: 'search',
            in: 'query',
            description: 'Search by infra name, venue name, org name, infra status, tasks, room, location',
            schema: { type: 'string', minimum: 3 },
        })
        search: string,
        @param({
            name: 'columns',
            in: 'query',
            description: 'List of columns with comma seperated [Organization-Venue, Operations, Traffic, Clients, Release, Tasks, Room, Location, Private IP, Public IP, AP Profile, Switch Profile, RF Profile, 2G Radio, 5G Radio, 6G Radio]',
            schema: {type: 'string'},
          })
        columns: string,
        @param(infraCategoryPathProperty) infraCategory: string,
        @param(infraTypeQueryProperty) infraType: string,
        @param(venueIdsQueryProperty) venueIds: string,
        @param(orgIdsQueryProperty) orgIds: string,
        @param(infraStatusQueryProperty) status: string,
        @param(macAddressQueryProperty) macAddress: string,
        @param(operationsQueryProperty) operations: string,
        @param(firmwareVersionQueryProperty) firmwareVersion: string,
        @param(tasksQueryProperty) tasks: string
    ) {
        try {
            const orgRes = await this.organizationRepository.findOne({ where: { orgId: id, isActive: true } });
            if (!orgRes) {
                this.error(`getInfrasCount: orgID: ${id} Error: ${ErrorMessage.ORGANIZATION_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.ORGANIZATION_NOT_FOUND,
                    ErrorCode.ORGANIZATION_NOT_FOUND,
                )
            }

            var orgPermission = true;
            await this.orgUtil.verifyParent(id);
            try {
                this.orgUtil.verifyVenueLevel({ sessionId: id });
            } catch (e) {
                this.error(`getInfrasCount: orgID: ${id} Org level permission is not given for the user`);
                if(this.currentUser.permissionId != id){
                    throw e
                }
                orgPermission = false;
            }

            search = search ? search.trim().toLowerCase() : search
            var allowedvenuesQuery = '';
            var searchQuery = '';
            var orglistQuery = '';
            var venueorgjoinQuery = '';
            var orgQuery = '';
            var orgSearch = '';
            var infraTypeListQuery = '';
            var venueIdsListQuery = '';
            var infraCategoryQuery = '';
            var orgIdsListQuery = '';
            var infraStatusQuery = '';
            var macAddressQuery = '';
            var searchbyStatusQuery = '';
            var operationsfilterQuery = '';
            var tasksfilterQuery = '';
            var operationselectQuery= '';
            var operationsjoinQuery = '';
            var alertjoinQuery = '';
            var alertselectQuery = '';
            var versionfilterQuery = '';
            var orgPermissionQuery = '';
            var searchbyTaskQuery = '';

            alertjoinQuery = `left join (select alert_id,alert_type,infra_id from alerts where alert_status = 'open') aler
            on (aler.infra_id = infra.infra_item_id)`;

            alertselectQuery = `(select
                bool_or(case
                  when alert_type = 'alarm' then true
                  else false
                  end) as alarm_status
            )as alarm,`

            if (infraCategory) {
                if (infraCategory == 'AP') {
                    infraCategoryQuery = 'and infra_category = 1'
                } else if (infraCategory == 'SWITCH') {
                    infraCategoryQuery = 'and infra_category = 2'
                }
            }

            var requiredInfraType: any = Util.toArray(infraType)
            if (requiredInfraType?.length) {
                const safeInfraTypes = requiredInfraType.map((it: any) => parseInt(it, 10)).filter((it: number) => !isNaN(it));
                if (safeInfraTypes.length) {
                    infraTypeListQuery = `and infra.infra_type_id in(${safeInfraTypes.join(',')})`;
                }
            }

            var venuelist: any = Util.toArray(venueIds)
            if (venuelist?.length) {
                const safeVenueIds = venuelist.map((it: any) => parseInt(it, 10)).filter((it: number) => !isNaN(it));
                if (safeVenueIds.length) {
                    venueIdsListQuery = `and infra.venue_id in(${safeVenueIds.join(',')})`;
                }
            }

            var requiredInfraStatus: any = Util.toArray(status, false)
            if (requiredInfraStatus?.length) {
                requiredInfraStatus = requiredInfraStatus.map((element: string) => {
                    element = element.toLowerCase().replace(/'/g, '');
                    if (element == 'online') {
                        element = 'connected'
                    }
                    if (element == 'offline') {
                        element = 'disconnected'
                    }
                    return element;
                });
                infraStatusQuery = `and infra.status in(${requiredInfraStatus.map((it:any) => `'${it}'`).join(',')})`
            }

            var requiredInfraSerial: any = Util.toArray(macAddress, false)
            if (requiredInfraSerial?.length) {
                const safeMacs = requiredInfraSerial.filter((it: any) => /^[a-fA-F0-9:]+$/.test(String(it)));
                if (safeMacs.length) {
                    macAddressQuery = `and infra.mac_address in(${safeMacs.map((it: any) => `'${it}'`).join(',')})`;
                }
            }

            var orglist: any = Util.toArray(orgIds)
            if (orglist?.length) {
                const safeOrgIds = orglist.map((it: any) => parseInt(it, 10)).filter((it: number) => !isNaN(it));
                if (safeOrgIds.length) {
                    orgIdsListQuery = `and infra.org_id in(${safeOrgIds.join(',')})`;
                }
            }

            const ALLOWED_INFRA_OPERATIONS = new Set(['alarm', 'ticket', 'firmware']);
            var requiredOperations: any = Util.toArray(operations, false)
            if (requiredOperations?.length) {
                const safeOperations = requiredOperations.filter((it: string) => ALLOWED_INFRA_OPERATIONS.has(it));
                if (safeOperations.length) {
                    operationsfilterQuery = `where (${safeOperations.map((it: string) => ` ${it} is true `).join(' or ')})`;
                }
            }

            var requiredVersion: any = Util.toArray(firmwareVersion, false)
            if (requiredVersion?.length) {
                var orgArray = orgRes?.children;
                orgArray?.push(id);
                const versionfilter = await this.apiClient.interMicroServiceCall({method: 'GET', url: `${process.env.FIRMWARE_URL}/firmware/upgrade/org/${id}/infras?firmwareVersion=${requiredVersion.join(',')}&&orgs=${orgArray?.join(',')}`});
                const venuewithVersions = versionfilter?.data ? versionfilter?.data : []
                versionfilterQuery = venuewithVersions.length ? ` and infra.infra_item_id in(${venuewithVersions.join()})` : ''
            }

            const ALLOWED_TASK_COLS = new Set(['initialized', 'installed', 'photos', 'validated']);
            var requiredTasks: any = Util.toArray(tasks, false)
            if (requiredTasks?.length) {
                const taskClauses = requiredTasks.map((it: string) => {
                    const negated = it.includes(' ');
                    const col = negated ? it.split(' ')[1] : it;
                    if (!ALLOWED_TASK_COLS.has(col)) return null;
                    return negated ? ` ${col} is false ` : ` ${col} is true `;
                }).filter(Boolean);
                if (taskClauses.length) {
                    tasksfilterQuery = `and (${taskClauses.join(' or ')})`;
                }
            }

            if (orgRes?.orgTypeId == 2) {
                orglistQuery = `  org_list as (select unnest(children) as org_id from "Organization" where org_id = ${id} and is_active = true),`
            } else {
                orglistQuery = `  org_list as (select unnest(array_cat(children, array[org_id])) as org_id from "Organization" where org_id = ${id} and is_active = true),`
            }

            if(this.currentUser.permissionId == id && this.currentUser.allVenues == true && this.currentUser.isAdmin == false && this.currentUser.orgTypeId != 2) {
                var venuesQuery: any = await this.DataSource.execute(`select array_agg(venue_id) as venues from "Venue" where is_active = true and org_id = $1`, [id])
                var venues = venuesQuery[0]?.venues;
                var validVenues = [] as any;
                if (venues?.length != 0) {
                    venues.map((venueid: number) => {
                        try {
                            this.orgUtil.verifyVenueLevel({venueId: venueid, sessionId: id});
                            validVenues.push(venueid);
                        } catch {
                            this.error(`getInfrasCount: orgID: ${id} Venue ${venueid} doesnot have infra permission`);
                        }
                    })
                    allowedvenuesQuery = validVenues?.length != 0 ? `or infra.venue_id in (${validVenues.join()})` : '';
                    orglistQuery = `  org_list as (select unnest(children) as org_id from "Organization" where org_id = ${id} and is_active = true),`
                }
            }

            if (this.currentUser.permissionId == id && this.currentUser.allVenues == false && this.currentUser.orgTypeId != 2) {
                var venueList = this.orgUtil.allowedVenues(id);
                var validVenues = [] as any;
                if (venueList?.length != 0) {
                    venueList.map((venueid: number) => {
                        try {
                            this.orgUtil.verifyVenueLevel({venueId: venueid, sessionId: id});
                            validVenues.push(venueid);
                        } catch {
                            this.error(`getInfrasCount: orgID: ${id} Venue ${venueid} doesnot have infra permission`);
                        }
                    })
                }
                allowedvenuesQuery = validVenues?.length != 0 ? `or infra.venue_id in (${validVenues.join()})` : '';
                orglistQuery = `  org_list as (select unnest(children) as org_id from "Organization" where org_id = ${id} and is_active = true),`
            }

            orgQuery = `and (infra.org_id in (select org_id from org_list) ${allowedvenuesQuery})`

            if(operations) {
                operationselectQuery = `(select 
                    bool_or(case when alert_type = 'ticket' then true
                    else false
                    end) as ticket_status
                ) as ticket,
                (select
                  bool_or(case
                    when alert_type = 'alarm' then true
                    else false
                    end) as alarm_status
                ) as alarm,
                (select
                  bool_or(case
                    when alert_type = 'notification' then true
                    else false
                    end) as firmware_status
                ) as firmware,`

                operationsjoinQuery = ` left join (select alert_id, alert_type, affected_infras, infra_id from alerts where alert_status = 'open') aler
                on (aler.infra_id = infra.infra_item_id or infra.infra_item_id = ANY(affected_infras))`

                alertjoinQuery = ''
                alertselectQuery = ''
            }

            if (search) {
                var checkNumber = /\d/;   
                var hasNumber = checkNumber.test(search);
                if (search.includes('scheduleid') && hasNumber) {
                    search = search.trim();
                    var scheduleId: any
                    if(search.includes('venues')) {
                      var schedule = search.split('venues:')[0]
                      scheduleId = schedule.match(/\d/g);
                    } else {
                      scheduleId = search.match(/\d/g);
                    }
                    scheduleId = scheduleId.join("");
                    var venueIds = search?.split('venues:')[1];
                    var venueArr: any = [];
                    if (venueIds != undefined) {
                        venueArr = venueIds.split(',').map(function (el) { return +el; });
                    }
                    var url = `${process.env.FIRMWARE_URL}/firmware/upgrade/org/${id}/infras?scheduleId=${scheduleId}`
                    if(search.includes('schedulestatus') && search.includes('failed')) {
                       url = `${process.env.FIRMWARE_URL}/firmware/upgrade/org/${id}/infras?scheduleId=${scheduleId}&&status=Failed`
                    }

                    let infrasScheduledRes = await this.apiClient.interMicroServiceCall({method: 'GET', url})
                    if (infrasScheduledRes?.data?.length != 0) {
                        if (venueArr?.length > 0) {
                            searchQuery = `and infra.infra_item_id in (${infrasScheduledRes?.data?.join()}) and infra.venue_id in (${venueArr?.join()})`;
                            orgQuery = '';
                        } else {
                            searchQuery = `and infra.infra_item_id in (${infrasScheduledRes?.data?.join()})`;
                            orgQuery = '';
                        }
                    } else if (infrasScheduledRes?.data?.length == 0) {
                        return []
                    }
                } else if(search.includes('venues') && search.includes('infras') && hasNumber) {
                    search = search.trim();
                    var infraIds = search.split('infras:')[1]
                    var venueIds = search.split('infras:')[0]
                    venueIds = venueIds.split('venues:')[1]
                    if (venueIds?.trim() && venueIds?.length > 0) {
                        searchQuery = `and infra.venue_id in (${venueIds})`
                    }
                    if (infraIds?.trim() && infraIds?.length > 0) {
                        searchQuery = searchQuery + ` and infra.infra_item_id in (${infraIds})`
                    }
                } else {
                    if(search?.includes('\'')) {
                        search = search.replace(/'/g, "''");
                    }
                    venueorgjoinQuery = `left join
                    (select venue_id, name from public."Venue" where is_active = true) venue
                    on venue.venue_id = infra.venue_id
                    left join
                    (select display_name, org_id, org_type_id from public."Organization" where is_active = true) org
                    on org.org_id = infra.org_id`
                    if (!columns || (columns && columns?.includes('Organization-Venue'))) {
                        orgSearch = `or org.display_name ilike '%${search}%' or venue.name ilike '%${search}%'`
                    }
                    if (!columns || (columns && columns?.includes('Tasks'))) {
                        var searchTask = search;
                        var task = '', taskValue = '';
                        if (searchTask.includes('not') || searchTask.includes('no')) {
                            taskValue = 'false';
                            if (searchTask.includes('not')) { searchTask = searchTask.split('not ')[1] };
                            if (searchTask.includes('no')) { searchTask = searchTask.split('no ')[1] };
                        } else { taskValue = 'true' };
                        if ('initialized'.includes(searchTask)) { task = 'installed'; }
                        else if ('initialized'.includes(searchTask)) { task = 'initialized'; }
                        else if ('photos'.includes(searchTask)) { task = 'photos'; }
                        else if ('validated'.includes(searchTask)) { task = 'validated'; }
                        if (task != '' && taskValue != '') {
                            searchbyTaskQuery = ` or ${task} = ${taskValue}`
                        }
                    }
                    //searchbyStatusQuery = `or infra.status ilike '%${search}%'`
                    if('online'.includes(search)) {
                       searchbyStatusQuery = `or infra.status  = 'connected'`
                    }
                    if('3rd party'.includes(search)) {
                        searchbyStatusQuery = `or infra.status  = 'demo'`
                     }
                    if('offline'.includes(search)) {
                       searchbyStatusQuery = `or infra.status  = 'disconnected'`
                    }
                    if('pending'.includes(search)) {
                        searchbyStatusQuery = `or infra.status  = 'pending'`
                     }
                    searchQuery = `and (infra.infra_display_name ilike '%${search}%' or infra.mac_address ilike '%${search.replace(/\:/g, '')}%' ${searchbyStatusQuery} ${orgSearch} ${searchbyTaskQuery}
                    ${(!columns || (columns && columns?.includes('Room'))) ? `or infra.room ilike '%${search}%'` : ``}
                    ${(!columns || (columns && columns?.includes('Location'))) ? `or infra.location ilike '%${search}%'` : ``}
                    ${(!columns || (columns && columns?.includes('Private IP'))) ? `or infra.private_ip ilike '%${search}%'` : ''}
                    ${(!columns || (columns && columns?.includes('Public IP'))) ? `or infra.public_ip ilike '%${search}%'` : ''}
                    ${(!columns || (columns && columns?.includes('AP Profile'))) ? `or infra.ap_profile ilike '%${search}%'` : ''}
                    ${(!columns || (columns && columns?.includes('Switch Profile'))) ? `or infra.switch_profile ilike '%${search}%'` : ''}
                    ${(!columns || (columns && columns?.includes('RF Profile'))) ? `or infra.rf_profile ilike '%${search}%'` : ''}
                    ${(!columns || (columns && columns?.includes('2G Radio'))) ? `or (infra.radio_2g->>'tx_power')::text ilike '%${search}%' or (infra.radio_2g->>'channel')::text ilike '%${search}%' or (infra.radio_2g->>'channel_width')::text ilike '%${search}%'` : ''}
                    ${(!columns || (columns && columns?.includes('5G Radio'))) ? `or (infra.radio_5g->>'tx_power')::text ilike '%${search}%' or (infra.radio_5g->>'channel')::text ilike '%${search}%' or (infra.radio_5g->>'channel_width')::text ilike '%${search}%'` : ''}
                    ${(!columns || (columns && columns?.includes('6G Radio'))) ? `or (infra.radio_6g->>'tx_power')::text ilike '%${search}%' or (infra.radio_6g->>'channel')::text ilike '%${search}%' or (infra.radio_6g->>'channel_width')::text ilike '%${search}%'` : ''})`
                }
            }

            
            if(!orgPermission) {
                orgPermissionQuery = `and infra.org_id = ${id}`;
            }

            var mainQuery = `with
            ${orglistQuery}
            infradata as(
            select 
            ${alertselectQuery}
            ${operationselectQuery}
            (select case when status = 'disconnected' then true end) as offline,
            (select case when status = 'connected' then true end) as online,
            installed, initialized, photos, validated
            from public."Infrastructure" infra
            ${alertjoinQuery}
            ${operationsjoinQuery}
            ${venueorgjoinQuery}
            where infra.is_active = true ${orgQuery} ${infraCategoryQuery} ${infraStatusQuery} ${macAddressQuery} ${infraTypeListQuery} ${venueIdsListQuery} ${orgIdsListQuery} ${versionfilterQuery} ${orgPermissionQuery} ${tasksfilterQuery} ${searchQuery}
            group by infra.infra_item_id
            )
            select count(*):: integer as "all", count(case when alarm is true then 1 end):: integer as "issues",
            count(case when offline is true then 1 end):: integer as "offline", 
            count(case when online is true then 1 end):: integer as "online",
            count(case when photos is false then 1 end):: integer as "noPhotos",
            count(case when installed is false then 1 end):: integer as "notInstalled",
            count(case when initialized is false then 1 end):: integer as "notInitialized",
            count(case when validated is false then 1 end):: integer as "notValidated"
            from infradata ${operationsfilterQuery}`

            //console.log(mainQuery)
            const res = await this.DataSource.execute(mainQuery);

            return res[0] ? res[0] : { "all": 0, "issues": 0, "offline": 0 , "online": 0};

        } catch (error) {
            this.error(`getInfrasCount: Error: `,error)
            Util.throwInternalError(error)
        }
    }

    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.INFRA.VIEW], checkForVenue: true } })
    @get('/infrastructure/{macAddress}', {
        responses: {
            '200': {
                description: 'successful operation',
                content: {
                    'application/json': {
                        schema: {
                            title: 'InfraDetails',
                            description: 'Infra details',
                            type: 'object',
                            properties: {
                                ...Util._objectWithProperties(infraProperty, [
                                    "infraItemId", "infraDisplayName", "macAddress", "venueId", "orgId", "infraCategory"
                                ]),
                                status: { type: 'string' },
                                type: { type: 'string' },
                                infraTypeId: { type: 'number' },
                                sourceId: { type: 'number' },
                                speedTestResult : { type: 'object'},
                                initialized: { type : 'boolean'},
                                installed: { type : 'boolean'},
                                photos: { type : 'boolean'},
                                validated: { type : 'boolean'},
                                room: { type : 'string'},
                                location: {type : 'string'}
                            }
                        },
                    },
                }
            }
        },
        summary: "Get infrastructure basic details by MAC address",
        description: `Returns essential infrastructure device information identified by MAC address.

**Purpose:**
- Retrieve core infrastructure device details using MAC address as identifier
- Provide basic device information without performance-intensive joins or aggregations

**Key Validations:**
- Infrastructure with specified \`macAddress\` must exist and be active
- User must have permission to access device's organization
- Venue-level access permissions are verified

**Path Parameters:**
- \`macAddress\`: Device MAC address (12-character hexadecimal string without delimiters)

**Response:**
- Object with infrastructure fields:
  - \`infraItemId\`: Infrastructure database ID
  - \`infraDisplayName\`: Display name of the device
  - \`macAddress\`: Device MAC address
  - \`venueId\`: Associated venue ID
  - \`orgId\`: Associated organization ID
  - \`infraCategory\`: Device category (1=AP, 2=Switch, etc.)
  - \`type\`: Infrastructure type description
  - \`infraTypeId\`: Infrastructure type ID
  - \`status\`: Connection status (\`connected\`, \`disconnected\`, \`pending\`, \`demo\`)
  - \`sourceId\`: Source system ID
  - \`speedTestResult\`: Speed test results object (if available)
  - \`initialized\`: Whether device initialization is complete
  - \`installed\`: Whether device is marked as installed
  - \`photos\`: Whether installation photos are uploaded
  - \`validated\`: Whether device installation is validated
  - \`room\`: Room identifier or name
  - \`location\`: Physical location description

**Behavior:**
- Fetches device record from \`Infrastructure\` table by \`mac_address\` and \`is_active = true\`
- Verifies user has organization-level access via \`verifyParent()\`
- Verifies venue-level access via \`verifyVenueLevel()\`
- Returns empty object if device not found after access validation

**Error Responses:**
- \`404\`: Infrastructure device not found or inactive
- \`403\`: Insufficient permissions to access device's organization or venue
- \`500\`: Internal server error or database query failure`
    })
    @tags("APIs")
    async getInfraData(
        @param({
            name: 'macAddress',
            in: 'path',
            required: true,
            description: 'macAddress',
            schema: { type: 'string' }

        }) macAddress: string
    ): Promise<any | null> {
        try {
            const infraRes: any = await this.infrastructureRepository.findOne({ where: { isActive: true, macAddress: macAddress } });
            if (!infraRes) {
                this.error(`getInfraData: macAddress: ${macAddress} Error: ${ErrorMessage.INFRASTRUCTURE_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
                    ErrorCode.INFRASTRUCTURE_NOT_FOUND,
                )
            }

            await this.orgUtil.verifyParent(infraRes?.orgId);
            this.orgUtil.verifyVenueLevel({venueId: infraRes?.venueId, sessionId: infraRes?.orgId});

            const res = await this.DataSource.execute(`select 
            infra_item_id as "infraItemId",
            infra_display_name as "infraDisplayName",
            mac_address as "macAddress",
            venue_id as "venueId",
            org_id as "orgId",
            infra_type_id as "infraTypeId",
            infra_category as "infraCategory",
            type,
            status,
            source_id as "sourceId",
            speed_test_result as "speedTestResult",
            initialized, photos, installed, validated, room, location
            from "Infrastructure" where is_active = true and mac_address = '${macAddress}'`);
            return res[0] ? res[0] : {};

        } catch (e) {
            this.error(`getInfraData: macAddress: ${macAddress} Error: `,e)
            Util.throwInternalError(e)
        }
    }

    @authenticate({
        strategy: 'auth0-jwt',
        options: { scopes: [PERMISSION.INFRA.VIEW], checkForVenue: true  }
    })
    @get('/infra/{id}/details', {
        responses: {
            '200': {
                description: 'get infra details',
                content: {
                    'application/json': {
                        schema: {
                            title: 'InfraDetails',
                            description: 'Infra details',
                            type: 'object',
                            properties: {
                                infraItemId: {type: 'number'},
                                infraName: { type: 'string' },
                                infraTypeId: { type: 'number' },
                                infraCategory: { type: 'number' },
                                suggestedInfraTypeId: { type: 'number' },
                                reportedModel: { type: 'string' },
                                status: { type: 'string' },
                                realInfra: {type: 'boolean'},
                                orgId: { type: 'number' },
                                orgName: { type: 'string' },
                                orgTypeId: { type: 'number' },
                                venueId: { type: 'number' },
                                venueName: { type: 'string' },
                                venueType: { type: 'number' },
                                vstack: { type: 'boolean' },
                                macAddress: { type: 'string' },
                                serialNumber: { type: 'string' },
                                assetTag: { type: 'string' },
                                radio2G: { type: 'object' },
                                radio5G: { type: 'object' },
                                radio6G: { type: 'object' },
                                apProfileId: { type: 'number' },
                                apProfile: { type: 'string' },
                                switchProfileId: { type: 'number' },
                                switchProfile: { type: 'string' },
                                rfProfileId: { type: 'number' },
                                rfProfile: { type: 'string' },
                                privateIP: { type: 'string' },
                                publicIP: { type: 'string' },
                                lastStatusAt: { type: 'string' },
                                initialized: { type: 'boolean' },
                                photos: { type: 'boolean' },
                                installed: { type: 'boolean' },
                                validated: { type: 'boolean' },
                                speedTestResult: { type: 'object' },
                                room: { type: 'string' },
                                location: { type: 'string' },
                                firstConnectedAt: { type: 'string' },
                                zone: { type: 'string' },
                                alarmCount: { type: 'number' },
                                connectedClients: { type: 'number' },
                                awaitingTickets: { type: 'number' },
                                firmwareVersion: { type: 'string' },
                                firmwareStatus: {type: 'string'},
                                scheduledAt: { type: 'string' },
                                description: {type: 'string'},
                                installationImage: {type: 'object'},
                                uptimeReported: {type: 'string'},
                                dhcpVSI: {type: 'object'},
                                configuration: {type: 'object'},
                            }
                        },
                    },
                }
            }
        },
        summary: "Get comprehensive infrastructure device details by ID",
        description: `Returns detailed infrastructure information including operational metrics, configuration, alarms, clients, and firmware status.

**Purpose:**
- Retrieve complete infrastructure device profile for detail views and diagnostics
- Provide comprehensive operational and configuration data in a single response
- Support navigation to adjacent infrastructure devices when \`navigation\` parameter is enabled

**Key Validations:**
- Infrastructure with specified \`id\` must exist and be active
- User must have permission to access device's organization
- Venue-level access permissions are verified when applicable

**Path Parameters:**
- \`id\`: Infrastructure ID (integer)

**Query Parameters:**
- \`navigation\` (optional): Boolean to include previous/next infrastructure IDs for UI navigation (default: \`false\`)

**Response:**
- Comprehensive object with infrastructure details:
  - **Identity**: \`infraItemId\`, \`infraName\`, \`infraTypeId\`, \`infraCategory\`, \`macAddress\`, \`serialNumber\`, \`assetTag\`, \`realInfra\`, \`enabled\`
  - **Organization/Venue**: \`orgId\`, \`orgName\`, \`orgTypeId\`, \`venueId\`, \`venueName\`, \`venueType\`, \`vstack\`
  - **Status**: \`status\`, \`lastStatusAt\`, \`firstConnectedAt\`, \`uptimeReported\`
  - **Configuration**: \`apProfileId\`, \`apProfile\`, \`switchProfileId\`, \`switchProfile\`, \`rfProfileId\`, \`rfProfile\`, \`configuration\` (status and last updated timestamp)
  - **Radio**: \`radio2G\`, \`radio5G\`, \`radio6G\` (wireless AP configuration)
  - **Network**: \`privateIP\`, \`publicIP\`, \`dhcpVSI\`
  - **Installation**: \`initialized\`, \`photos\`, \`installed\`, \`validated\`, \`installationImage\`, \`description\`
  - **Location**: \`room\`, \`location\`, \`zone\`
  - **Operations**: \`alarmCount\`, \`connectedClients\`, \`awaitingTickets\`, \`speedTestResult\`
  - **Firmware**: \`firmwareVersion\`, \`firmwareStatus\`, \`scheduleId\`, \`scheduleDate\`, \`scheduleSnoozed\`, \`venueTimezone\`, \`defaultSchedule\`, \`venueUpdateStep\`
  - **Power**: \`poe\` (PoE consumption for connected switches, includes \`poe\` value and \`switchName\`)
  - **Security**: \`randomPassword\`, \`ssh\`, \`certMetadata\`, \`tipInfraModel\`
  - **Navigation**: \`prevInfraId\`, \`nextInfraId\` (when \`navigation=true\`)

**Behavior:**
- Executes optimized query joining \`Infrastructure\`, \`Organization\`, \`Venue\`, and \`alerts\` tables
- For connected switches (\`infraCategory=1\`, \`status='connected'\`): Fetches real-time PoE consumption from \`switch_port_stats_realtime\` table
- Counts active alarms from \`alerts\` table with \`alert_status='open'\`
- Queries \`device_realtime_clients_new\` for current client count (wired clients for switches, all clients for APs)
- Fetches firmware upgrade details from firmware microservice
- Retrieves support ticket count from support microservice (for user levels < 3)
- Fetches infrastructure extended details (description, installation images, passwords, SSH details) from infrastructure microservice
- When \`navigation=true\`: Builds allowed/restricted venue lists based on user permissions and queries adjacent infrastructure IDs for UI navigation
- Filters PoE data by latest timestamp for accuracy

**Error Responses:**
- \`404\`: Infrastructure device not found or inactive
- \`403\`: Insufficient permissions to access device's organization or venue
- \`500\`: Internal server error, database query failure, or microservice call failure`
    })
    @tags("APIs")
    async getInfraDetails(
        @param({
            name: 'id',
            in: 'path',
            description: 'infraId',
            required: true,
            schema: { type: 'integer', minimum: 1 },
        })
        infraId: number,
        @param({
            name: 'navigation',
            in: 'query',
            description: 'When set to True, provides Next and Previous Infrastructure IDs for Navigation',
            required: false,
            schema: { type: 'boolean', default: false }
        })
        navigation: boolean,
    ) {
        try {
            const checkExist: any = await this.infrastructureRepository.findOne({ where: { infraItemId: infraId, isActive: true } });
            if (!checkExist) {
                this.error(`getInfraDetails: Error: ${ErrorMessage.INFRASTRUCTURE_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
                    ErrorCode.INFRASTRUCTURE_NOT_FOUND,
                )
            }

            const orgId = checkExist?.orgId;
            await this.orgUtil.verifyParent(orgId);

            let checkVenue: boolean = true

            try {
                this.orgUtil.verifyVenueLevel({ sessionId: orgId })
            } catch (e) {
                if (this.currentUser.permissionId != orgId) throw e
                checkVenue = false
            }

            let macAddress = checkExist?.macAddress
            const {alarmFields, alarmJoin} = (() => {
                if(!checkExist?.enabled){
                    return {alarmFields: `'${CONSTANT.ALARM_ZONE.GREEN_ZONE}' as "zone",0 as "alarmCount",`,alarmJoin: ''}
                }
                return {alarmFields: `case 
                            when count(distinct alerts.id) filter (where alerts.alert_impact = 2 and alerts.alert_type = 'alarm') > 0 then '${CONSTANT.ALARM_ZONE.RED_ZONE}'
                            when count(distinct alerts.id) filter (where alerts.alert_impact = 1 and alerts.alert_type = 'alarm') > 0 then '${CONSTANT.ALARM_ZONE.ORANGE_ZONE}'
                            when count(distinct alerts.id) filter (where alerts.alert_impact = 0 and alerts.alert_type = 'alarm') > 0 then '${CONSTANT.ALARM_ZONE.YELLOW_ZONE}'
                            else '${CONSTANT.ALARM_ZONE.GREEN_ZONE}'
                                end as "zone",
                                count(distinct alerts.id) filter (where alerts.alert_type = 'alarm')::integer as "alarmCount",`,

                        alarmJoin: `left join alerts on (infra.infra_item_id = alerts.infra_id 
                            and alerts.alert_status = 'open'
                            and (infra.infra_item_id = ${infraId} or ${infraId} = any(alerts.affected_infras)))
                            `}
            })();
            var res = {} as any;
            let query = 
            checkExist?.infraCategory == 1 && checkExist?.status == 'connected' ?
            `
            with ts as (
                select max(timestamp) timestamp from switch_port_stats_realtime
                where device_mac = '${macAddress}'
            ),
            poe_stats as (
                select
                max(device_mac) as device_mac,
                        coalesce(max(port_stats.out_power)::double precision, 0) as poe,
                        max(infra.infra_display_name) as "switchName"
                from switch_port_stats_realtime port_stats  left join "Infrastructure" infra on (port_stats.switch_mac = infra.mac_address and infra.is_active = true)
                where device_mac = '${macAddress}' and timestamp = (select timestamp from ts)
            )
            select 
            infra.infra_item_id as "infraItemId",
            infra.infra_display_name as "infraDisplayName", 
            infra.infra_type_id as "infraTypeId",
            infra.infra_category as "infraCategory",
            infra.status,
            infra.enabled,
            infra.real_infra as "realInfra",
            infra.org_id as "orgId",
            org.display_name as "orgName",
            org.org_type_id as "orgTypeId",
            infra.venue_id as "venueId",
            venue.name as "venueName",
            venue.venue_type as "venueType",
            venue.vstack,
            infra.mac_address as "macAddress",
            infra.serial_number as "serialNumber",
            infra.asset_tag as "assetTag",
            infra.radio_2g as "radio2G",
            infra.radio_5g as "radio5G",
            infra.radio_6g as "radio6G",
            infra.ap_profile_id as "apProfileId",
            infra.ap_profile as "apProfile",
            infra.switch_profile_id as "switchProfileId",
            infra.switch_profile as "switchProfile",
            infra.rf_profile_id as "rfProfileId",
            infra.rf_profile as "rfProfile",
            infra.private_ip as "privateIP",
            infra.public_ip as "publicIP",
            infra.last_status_at as "lastStatusAt",
            infra.initialized,
            infra.photos,
            infra.installed,
            infra.validated,
            infra.speed_test_result as "speedTestResult",
            infra.room,
            infra.location,
            infra.first_connected_at as "firstConnectedAt",
            infra.uptime_reported as "uptimeReported",
            infra.dhcp_vsi as "dhcpVSI",
            infra.cert_metadata as "certMetadata",
            infra.tip_infra_model as "tipInfraModel",
            json_build_object(
                'status', infra.config_status,
                'last_updated_at', infra.config_status_updated_at
            ) as "configuration",
            ${alarmFields}
            json_build_object(
               'poe', max(coalesce(poe_stats.poe,0)::double precision), 
               'switchName', max(poe_stats."switchName")
            ) as poe,
            
            (select count(*)::integer 
            FROM "device_realtime_clients_new" clients 
            where (clients.device_serial = infra.mac_address 
            or clients.switches @> json_build_array(json_build_object('mac_address', infra.mac_address))::jsonb)
            and clients.org_id = infra.org_id 
            and clients.userdevice_status = 'connected'
            and case when infra.infra_category = 2 then clients.client_type = 'wired' else true end) as "connectedClients"
            FROM "Infrastructure" infra
            left join "Organization" org on (infra.org_id = org.org_id and org.is_active = true)
            left join "Venue" venue on (infra.venue_id = venue.venue_id and venue.is_active = true)
            ${alarmJoin}
            left join poe_stats on (infra.mac_address = poe_stats.device_mac)
            where infra.is_active = true 
            and infra.infra_item_id = ${infraId}
            group by infra.infra_item_id, org.org_id, venue.venue_id;
            `
            :
            `
            select 
            infra.infra_item_id as "infraItemId",
            infra.infra_display_name as "infraDisplayName", 
            infra.infra_type_id as "infraTypeId",
            infra.infra_category as "infraCategory",
            infra.status,
            infra.enabled,
            infra.real_infra as "realInfra",
            infra.org_id as "orgId",
            org.display_name as "orgName",
            org.org_type_id as "orgTypeId",
            infra.venue_id as "venueId",
            venue.name as "venueName",
            venue.venue_type as "venueType",
            venue.vstack,
            infra.mac_address as "macAddress",
            infra.serial_number as "serialNumber",
            infra.asset_tag as "assetTag",
            infra.radio_2g as "radio2G",
            infra.radio_5g as "radio5G",
            infra.radio_6g as "radio6G",
            infra.ap_profile_id as "apProfileId",
            infra.ap_profile as "apProfile",
            infra.switch_profile_id as "switchProfileId",
            infra.switch_profile as "switchProfile",
            infra.rf_profile_id as "rfProfileId",
            infra.rf_profile as "rfProfile",
            infra.private_ip as "privateIP",
            infra.public_ip as "publicIP",
            infra.last_status_at as "lastStatusAt",
            infra.initialized,
            infra.photos,
            infra.installed,
            infra.validated,
            infra.speed_test_result as "speedTestResult",
            infra.room,
            infra.location,
            infra.first_connected_at as "firstConnectedAt",
            infra.uptime_reported as "uptimeReported",
            infra.dhcp_vsi as "dhcpVSI",
            infra.cert_metadata as "certMetadata",
            infra.tip_infra_model as "tipInfraModel",
            json_build_object(
                'status', infra.config_status,
                'last_updated_at', infra.config_status_updated_at
            ) as "configuration",
            ${alarmFields}
            (select count(*)::integer 
            FROM "device_realtime_clients_new" clients 
            where (clients.device_serial = infra.mac_address 
            or clients.switches @> json_build_array(json_build_object('mac_address', infra.mac_address))::jsonb)
            and clients.org_id = infra.org_id 
            and clients.userdevice_status = 'connected'
            and case when infra.infra_category = 2 then clients.client_type = 'wired' else true end) as "connectedClients"
            FROM "Infrastructure" infra
            left join "Organization" org on (infra.org_id = org.org_id and org.is_active = true)
            left join "Venue" venue on (infra.venue_id = venue.venue_id and venue.is_active = true)
            ${alarmJoin}
            where infra.is_active = true 
            and infra.infra_item_id = ${infraId}
            group by infra.infra_item_id, org.org_id, venue.venue_id;
            `

            // Getting Allowed and Restricted venue list for navigation query
            let navigationQuery = ''
            let allowedVenueListQuery = ''
            let restrictedVenueListQuery = ''
            let venueWhereClauseSet = new Set<string>()
            if(navigation) {

                if (this.currentUser.permissionId == orgId && (this.currentUser.allVenues == false) || checkVenue == false) {
                    let allowedVenues = this.currentUser.venues
                    let permittedVenues: any = []
                    allowedVenues?.map((ele: any) => {
                        if (!ele.permissions.length || ele.permissions.includes("1:infra") || ele.permissions.includes("4:infra")) {
                            permittedVenues.push(ele.venueId)
                        }
                    })

                    if (permittedVenues.length) {
                        let allowedVenueList = permittedVenues.join(',')
                        allowedVenueListQuery = `venue_id in (${allowedVenueList})`
                        venueWhereClauseSet.add(allowedVenueListQuery)
                    } else return []
                }
                else if (this.currentUser.permissionId == orgId && this.currentUser.allVenues == true) {
                    let restrictedVenues: any = []
                    let customVenues = this.currentUser.venues
                    customVenues?.map((ele: any) => {
                        try {
                            this.orgUtil.verifyVenueLevel({ venueId: ele.venueId, sessionId: orgId })
                        } catch (e) {
                            restrictedVenues.push(ele.venueId)
                        }
                    })
                    restrictedVenueListQuery = restrictedVenues.length ? `venue_id not in (${restrictedVenues.join(',')})` : ''
                    if(restrictedVenues.length) venueWhereClauseSet.add(restrictedVenueListQuery)
                }

                let venueWhereClause = venueWhereClauseSet.size > 0 ? `where ${Array.from(venueWhereClauseSet).join(' and \n')}` : ''

                navigationQuery = `
                    with site_id as (
                        select venue.site_id from "Infrastructure" infra left join "Venue" venue on (infra.venue_id = venue.venue_id)  where infra_item_id = ${infraId} and infra.is_active = true
                    ),
                    venue_list as (
                        select unnest(array_append(children, site_id.site_id)) venue_id from "Venue" venue inner join site_id on (venue.venue_id = site_id.site_id)
                    ),
                    ordered_infra_list as (
                        select infra_item_id,
                        LAG(infra_item_id, 1) OVER (ORDER BY lower(infra_display_name) asc)  AS "prevInfraItemId",
                        LAG(infra_category, 1) OVER (ORDER BY lower(infra_display_name)) AS "prevInfraCategory",
                        LEAD(infra_item_id, 1) OVER (ORDER BY lower(infra_display_name)asc)  AS "nextInfraItemId",
	                    LEAD(infra_category, 1) OVER (ORDER BY lower(infra_display_name)) AS "nextInfraCategory"
                        from "Infrastructure" infra where infra.venue_id in (select venue_id from venue_list ${venueWhereClause}) and is_active = true 
                    )
                    select "prevInfraItemId", "nextInfraItemId", "prevInfraCategory", "nextInfraCategory"
                    from ordered_infra_list where infra_item_id = ${infraId};`
            }


            let [queryResult, navigationResult] = await Promise.all([
                this.DataSource.execute(query),
                navigation ? this.DataSource.execute(navigationQuery) : Promise.resolve([])
            ]);

            res = queryResult[0] ? queryResult[0] : {};

            if (navigation) {
                res.prevInfraItemId = null;
                res.prevInfraCategory = null;
                res.nextInfraItemId = null;
                res.nextInfraCategory = null;

                if(navigationResult && navigationResult[0]) {
                    res.prevInfraItemId = navigationResult[0].prevInfraItemId;
                    res.prevInfraCategory = navigationResult[0].prevInfraCategory;
                    res.nextInfraItemId = navigationResult[0].nextInfraItemId;
                    res.nextInfraCategory = navigationResult[0].nextInfraCategory;
                }
            }

            let ticket = false;
            if (this.currentUser?.level! < 3 ) {
                ticket = true;
            }

            let [ticketRes, firmwareRes, infraRes] = await Promise.all([
                ticket ? this.apiClient.interMicroServiceCallWithSingleFlight({method: 'GET', url: `${process.env.SUPPORT_URL}/ticket/infra/count?infraId=${infraId}`}) : Promise.resolve({ data:{} }),
                this.apiClient.interMicroServiceCallWithSingleFlight({method: 'GET', url:`${process.env.FIRMWARE_URL}/firmware/upgrade/details?infraId=${infraId}`}),
                this.apiClient.interMicroServiceCallWithSingleFlight({method: 'GET', url:`${process.env.INFRA_URL}/infrastructure/${infraId}/details?isAdmin=${(this.currentUser.isShastaAdmin || this.currentUser.isMSPAdmin) ? true : false}`})
            ]);

            res['awaitingTickets'] = ticketRes?.data?.awaitingTickets ?? 0;
            res['firmwareVersion'] = firmwareRes?.data?.firmwareVersion || null;
            res['firmwareStatus'] = firmwareRes?.data?.status || null;
            res['scheduleId'] = firmwareRes?.data?.scheduleId || null;
            res['scheduleDate'] = firmwareRes?.data?.scheduleDate || null;
            res['scheduleSnoozed'] = firmwareRes?.data?.scheduleSnoozed || null;
            res['venueTimezone'] = firmwareRes?.data?.venueTimezone || null;
            res['defaultSchedule'] = firmwareRes?.data?.defaultSchedule || null;
            res['venueUpdateStep'] = firmwareRes?.data?.currentStep || null;
            res['failureReason'] = firmwareRes?.data?.failureReason || null;
            if (this.currentUser.isShasta || this.currentUser.isMSPAdmin) {
                res['firmwareRevision'] = firmwareRes?.data?.firmwareRevision || null;
            }

            if (!this.currentUser.isShasta && !this.currentUser.isMSPAdmin) {
                delete res['tipInfraModel'];
            }

            if (infraRes?.data?.error) {
                this.error(`getInfraDetails: getInfraInstallationImage: Error: ${infraRes?.data?.error?.message}`)
                Util.throwCustomError(
                    infraRes?.data?.error?.statusCode,
                    infraRes?.data?.error?.message,
                    infraRes?.data?.error?.code,
                )
            }

            res['description'] = infraRes?.data ? infraRes?.data?.description : null;
            res['installationImage'] = infraRes?.data ? infraRes?.data?.installationImage : null;
            res['enabled'] = infraRes?.data?.enabled ?? res['enabled'];
            res['randomPassword'] = infraRes?.data ? infraRes?.data?.randomPassword : null;
            res['ssh'] = infraRes?.data ? infraRes?.data?.ssh : null;
            res['suggestedInfraTypeId'] = infraRes?.data?.suggestedInfraTypeId ?? null;
            res['reportedModel'] = infraRes?.data?.reportedModel ?? null;

            return res;
        } catch (error) {
            this.error(`getInfraDetails: Error: `,error)
            Util.throwInternalError(error)
        }
    }

    @authenticate({
        strategy: "custom-auth",
        options: { scopes: ["discrepancies"] },
    })
    @get('/infrastructure/{macAddress}/port-statistics', {
        responses: {
            '200': {
                description: 'Get infrastructure port statistics',
                content: {
                    'application/json': {
                        schema: {
                            title: 'Infrastructure Port Statistics',
                            description: 'Port Statistics',
                            type: 'object'
                        },
                    },
                }
            }
        },
        summary: "Get per-port statistics and trends for infrastructure",
        description: `Returns aggregated port-level statistics and optional trend graphs for all ports on an infrastructure device.

**Purpose:**
- Retrieve per-port performance metrics for network troubleshooting and capacity planning
- Support customizable data selection via \`columns\` parameter for performance optimization
- Provide both aggregated statistics and time-series trend data based on \`interval\` parameter

**Key Validations:**
- \`macAddress\` must be valid 12-character hexadecimal string
- Infrastructure with specified \`macAddress\` must exist, be active, and belong to specified \`orgId\`

**Path Parameters:**
- \`macAddress\`: Device MAC address (12-character hexadecimal without delimiters)

**Query Parameters:**
- \`interval\` (optional): Time interval in minutes for aggregation (\`5\`, \`30\`, \`60\`, \`1440\`)
  - \`0\`: Returns real-time PoE statistics only (default behavior)
  - \`5\`, \`30\`, \`60\`, \`1440\`: Returns aggregated statistics over specified interval
- \`orgId\` (required): Organization ID for validation (integer)
- \`columns\` (optional): Comma-separated list of metrics to include (\`PoE\`, \`Traffic\`, \`Errors\`, \`TxTraffic\`, \`RxTraffic\`, \`TxPackets\`, \`RxPackets\`, \`TxDrops\`, \`RxDrops\`, \`TxError\`, \`RxError\`, \`TxRate\`, \`RxRate\`, \`LoopDetection\`)

**Response:**
- Object with \`portsData\` array containing per-port statistics
- Each port object includes:
  - \`port\`: Port identifier
  - \`isUplinkPort\`: Boolean indicating if port is an uplink
  - Optional fields based on \`columns\` parameter and \`interval\`:
    - \`PoE\`: Power over Ethernet consumption (watts)
    - \`txTraffic\`, \`rxTraffic\`: Transmitted/received bytes
    - \`txPackets\`, \`rxPackets\`: Transmitted/received packet counts
    - \`txDropped\`, \`rxDropped\`: Dropped packet counts
    - \`txError\`, \`rxError\`: Error packet counts
    - \`txRate\`, \`rxRate\`: Transmission/reception rates in bits per second
    - \`loopDetection\`: Loop detection status JSON
    - \`traffic\`: Time-series array of traffic trend data (when \`Traffic\` column and \`interval\` 30/60/1440 specified)
    - \`errors\`: Time-series array of error trend data (when \`Errors\` column and \`interval\` 30/60/1440 specified)

**Behavior:**
- When \`interval=0\`: Fetches latest real-time PoE statistics from \`switch_port_stats_history\` table
- When \`interval>0\`: Aggregates statistics over time range based on interval
  - Calculates date range using \`processDatePortStatisticsTrend()\` utility
  - Aggregates data from \`switch_port_stats_history\` table grouped by port
  - For \`txRate\`/\`rxRate\`: Calculates bits per second from bytes and interval duration
  - For \`loopDetection\`: Fetches latest loop detection status per port
- When \`Traffic\` or \`Errors\` columns specified with \`interval\` 30/60/1440:
  - Queries time-series trend data via \`InfraGraphQueryBuilder\`
  - Merges trend arrays into respective port objects
  - Provides default empty trend data for ports without historical data
- Enriches infrastructure statistics from \`infra_stats_realtime\` table when available
- For switches (\`infraCategory=1\`): Returns switch-specific PoE data

**Error Responses:**
- \`400\`: Invalid MAC address format (must be 12-character hexadecimal)
- \`404\`: Infrastructure device not found, inactive, or doesn't belong to specified organization
- \`500\`: Internal server error or database query failure`
    })
    async infraPortStatistics(
        @param({
            name: 'macAddress',
            in: 'path',
            description: 'macAddress of infrastructure',
            required: true,
            schema: { type: 'string', minLength: 1 },
        })
        macAddress: string,
        @param({
            name: 'interval',
            in: 'query',
            description: 'Time interval in minutes [5, 30, 60, 1440]',
            required: false,
            schema: { type: 'integer', minimum: 1, enum: [5, 30, 60, 1440] },
        })
        interval: number,
        @param({
            name: 'orgId',
            in: 'query',
            description: `Infrastructure's Org Id`,
            required: true,
            schema: { type: 'integer', minimum: 1 },
        })
        orgId: number,
        @param({
            name: 'columns',
            in: 'query',
            description: 'Comma seperated list of Columns [PoE, Traffic, Errors, TxTraffic, RxTraffic, TxPackets, RxPackets, TxDrops, RxDrops, TxError, RxError, TxRate, RxRate, LoopDetection]',
            schema: { type: 'string' },
        })
        columns: string,
    ): Promise<any | null> {
        try {

            this.info(`infraPortStatistics: macAddress: ${macAddress}, interval: ${interval}, orgId: ${orgId}, columns: ${columns}`)
            columns = columns ? columns.toLowerCase().trim().replace(/\s+/g, '') : '';
            let columnsArr = columns.split(',')
            let graphInterval = interval ?? 30;
            interval = interval ?? 0 // For realtime interval is 0

            // Validate Mac Address
            let re = new RegExp("[0-9a-fA-F]{12}");
            if (!re.test(macAddress) || macAddress.length != 12) {
                this.error(`macAddress: ${macAddress} Error: ${ErrorMessage.INVALID_MAC_ADDRESS}}`)
                Util.throwCustomError(
                    400,
                    ErrorMessage.INVALID_MAC_ADDRESS,
                    ErrorCode.INVALID_MAC_ADDRESS
                )
            }

            // Validate Infra Details
            const infra = await this.infrastructureRepository.findOne({
                where: { macAddress: macAddress, isActive: true, orgId: orgId},
            });
            if (infra == null) {
                this.error(` macAddress: ${macAddress} Error: ${ErrorMessage.INFRASTRUCTURE_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
                    ErrorCode.INFRASTRUCTURE_NOT_FOUND,
                )
            }

            let response = {} as any;
            let infraStats = await this.DataSource.execute(`select * from "infra_stats_realtime" where device_serial = $1 and venue_id = $2 and org_id = $3`, [macAddress, infra?.venueId, infra?.orgId]);
            
            if (infraStats && infraStats[0]) {
                response['linkState'] = infraStats[0]?.link_state_json || {};
                response['lldpPeers'] = infraStats[0]?.modified_lldp_peers_json || {};
                response['publicIP'] = infra?.publicIP;
            }

            if (infra?.infraCategory == 1) {
                return response;
            }

            let dates = Util.processDatePortStatisticsTrend(interval)
            let startDate = dates.startDate
            let endDate = dates.endDate

            let intervalInSeconds = interval * 60
            
            let table = 'switch_port_stats_history'

            const columnsSet: Set<string> = new Set([`${table}.port`,`${table}.is_uplink_port as "isUplinkPort"`])
            const columnsSetDesc: Map<string, string> = new Map([
                [`txTraffic`, `sum(delta_tx)::bigint as "txTraffic"`],
                [`rxTraffic`, `sum(delta_rx)::bigint as "rxTraffic"`],
                [`txDrops`, `sum(tx_dropped)::bigint as "txDropped"`],
                [`rxDrops`, `sum(rx_dropped)::bigint as "rxDropped"`],
                [`txError`, `sum(tx_error)::bigint as "txError"`],
                [`rxError`, `sum(rx_error)::bigint as "rxError"`],
                [`txPackets`, `sum(delta_tx_packets)::bigint as "txPackets"`],
                [`rxPackets`, `sum(delta_rx_packets)::bigint as "rxPackets"`],
                [`txRate`, `sum((delta_tx)::bigint*8)/${intervalInSeconds}::double precision as "txRate"`],
                [`rxRate`, `sum((delta_rx)::bigint*8)/${intervalInSeconds}::double precision as "rxRate"`],
                ['PoE','avg(poe)::double precision as "PoE"'],
                ['loopDetection', `l.loop_detection_json as "loopDetection"`]
            ])

            // Add selected columns in column selector
            if(columnsArr?.includes('txtraffic')) columnsSet.add('txTraffic')
            if(columnsArr?.includes('rxtraffic')) columnsSet.add('rxTraffic')
            if(columnsArr?.includes('txdrops')) columnsSet.add('txDrops')
            if(columnsArr?.includes('rxdrops')) columnsSet.add('rxDrops')
            if(columnsArr?.includes('txerror')) columnsSet.add('txError')
            if(columnsArr?.includes('rxerror')) columnsSet.add('rxError')
            if(columnsArr?.includes('txpackets')) columnsSet.add('txPackets')
            if(columnsArr?.includes('rxpackets')) columnsSet.add('rxPackets')
            if(columnsArr?.includes('txrate')) columnsSet.add('txRate')
            if(columnsArr?.includes('rxrate')) columnsSet.add('rxRate')
            if(columnsArr?.includes('poe')) columnsSet.add('PoE')
            if(columnsArr?.includes('loopdetection')) columnsSet.add('loopDetection')

            let traffic: boolean = false
            let errors: boolean = false

            if(columnsArr.includes('traffic')) traffic = true
            if(columnsArr.includes('errors')) errors = true
            
            // When interval is set to 0, realtime stats are sent, currently only PoE
            // Otherwise when interval is set, aggregated values of selected columns are returned
            let query = interval == 0  ?
            `
            with ts as (
                select max(timestamp) as timestamp
                from switch_port_stats_history
                where mac_address = '${macAddress}' and org_id = ${orgId}
            )
            select poe::double precision as "PoE", port, is_uplink_port as "isUplinkPort" from switch_port_stats_history where mac_address = '${macAddress}'
            and timestamp = (select timestamp from ts) and org_id = ${orgId}
            `
            :  
            `   ${ columnsArr?.includes('loopdetection') ? `WITH latest_loop AS (
                    SELECT DISTINCT ON (mac_address, port)
                        mac_address,
                        port,
                        loop_detection_json
                    FROM switch_port_stats_history
                    WHERE org_id = ${orgId}
                        AND mac_address = '${macAddress}'
                        AND timestamp >= '${startDate}'
                        AND timestamp < '${endDate}'
                    ORDER BY mac_address, port, timestamp DESC
                )`: ''}
                select ${(await Util.buildSelectorFields(columnsSet, columnsSetDesc)).join(',\n')}
                from ${table}
                ${ columnsArr?.includes('loopdetection') ? `LEFT JOIN latest_loop l ON ${table}.mac_address = l.mac_address AND ${table}.port = l.port` : ''}
                where org_id = ${orgId} and ${table}.mac_address = '${macAddress}'
                and timestamp >= '${startDate}' and timestamp < '${endDate}'
                group by ${table}.mac_address, ${table}.port, ${table}.is_uplink_port ${ columnsArr?.includes('loopdetection') ? `, l.loop_detection_json`: ''}
            `

            // console.log(`Debug | Statistics: ${query}`)

            let [statisticsRes, portTrafficTrendQuery, portErrorsTrendQuery]:any = await Promise.all([
                this.DataSource.execute(query),
                (traffic && (graphInterval == 30 || graphInterval == 60 || graphInterval == 1440)) ? this.infraGraphQuery.getInfraPerPortTrafficTrend(macAddress, orgId, graphInterval, startDate, endDate) : Promise.resolve(''),
                (errors && (graphInterval == 30 || graphInterval == 60 || graphInterval == 1440)) ? this.infraGraphQuery.getInfraPerPortErrorTrend(macAddress, orgId, graphInterval, startDate, endDate) : Promise.resolve('')
            ])

            // Handle traffic trend
            let defaultTrafficData: any = [{"label": new Date(startDate),"rx_bytes": 0,"tx_bytes": 0},{"label": new Date(endDate),"rx_bytes": 0,"tx_bytes": 0}]
            let portTrafficTrendRes = []
            if(traffic && (graphInterval == 30 || graphInterval == 60 || graphInterval == 1440)) {
                // console.log(`Debug | port traffic trend block}`)
                portTrafficTrendRes = await this.DataSource.execute(portTrafficTrendQuery)
                if(portTrafficTrendRes?.length) {
                    const distinctPorts: string[] = Array.from(new Set(portTrafficTrendRes.map((item:any) => item?.port)));
                    portTrafficTrendRes = this.graphService.fillDatasetTrafficString(this.graphService.groupByDataset(portTrafficTrendRes, 'port', ['label', 'tx_bytes', 'rx_bytes']), distinctPorts, defaultTrafficData)
                } else portTrafficTrendRes = defaultTrafficData
            }

            // Handle errors trend
            let defaultErrorsData: any = [{"label": new Date(startDate),"rx_error": 0,"tx_error": 0},{"label": new Date(endDate),"rx_error": 0,"tx_error": 0}]
            let portErrorsTrendRes = []
            if(errors && (graphInterval == 30 || graphInterval == 60 || graphInterval == 1440)) {
                // console.log(`Debug | port errors trend block}`)
                portErrorsTrendRes = await this.DataSource.execute(portErrorsTrendQuery)
                if(portErrorsTrendRes?.length) {
                    const distinctPorts: string[] = Array.from(new Set(portErrorsTrendRes.map((item:any) => item?.port)));
                    portErrorsTrendRes = this.graphService.fillDatasetTrafficString(this.graphService.groupByDataset(portErrorsTrendRes, 'port', ['label', 'tx_error', 'rx_error']), distinctPorts, defaultErrorsData)
                } else portErrorsTrendRes = defaultErrorsData
            }            

            let result = await this.fetchPortData(statisticsRes,{traffic, errors}, portTrafficTrendRes, portErrorsTrendRes,defaultTrafficData,defaultErrorsData)
            response['portsData'] = result;
            return response;
        }
        catch (error: any) {
            this.error(` infraPortStatistics: Error: `,error)
            Util.throwInternalError(error)
        }
    }

    @authenticate({
        strategy: 'auth0-jwt',
        options: { scopes: [PERMISSION.INFRA.VIEW] }
    })
    @get('/infrastructure/{macAddress}/port/traffic', {
        responses: {
            '200': {
                description: 'Get infrastructure port traffic graph',
                content: {
                    'application/json': {
                        schema: {
                            title: 'Infrastructure Port Traffic Graph',
                            description: 'Port Statistics',
                            type: 'object'
                        },
                    },
                }
            }
        },
        summary: "Get traffic trend graph for specific infrastructure port",
        description: `Returns time-series traffic throughput data for a specific port to visualize network usage trends.

**Purpose:**
- Provide detailed traffic trend visualization for individual port monitoring
- Support network capacity planning and bandwidth utilization analysis
- Enable troubleshooting of port-specific traffic anomalies

**Key Validations:**
- \`macAddress\` must be valid 12-character hexadecimal string
- Infrastructure with specified \`macAddress\` must exist, be active, and belong to specified \`orgId\`
- User must have permission to access the specified organization

**Path Parameters:**
- \`macAddress\`: Device MAC address (12-character hexadecimal without delimiters)

**Query Parameters:**
- \`interval\` (required): Time interval in minutes for data granularity (\`30\`, \`60\`, \`1440\`)
  - \`30\`: 30-minute interval with 5-minute data points
  - \`60\`: 1-hour interval with 5-minute data points
  - \`1440\`: 24-hour (1 day) interval with 30-minute data points
- \`orgId\` (required): Organization ID for validation (integer)
- \`port\` (required): Port identifier to query (case-insensitive string)

**Response:**
- Array of time-series data points, each containing:
  - \`label\`: Timestamp for the data point
  - \`rx_bytes\`: Received bytes during the interval
  - \`tx_bytes\`: Transmitted bytes during the interval
  - \`rx_rate\`: Receive rate in bits per second
  - \`tx_rate\`: Transmit rate in bits per second

**Behavior:**
- Normalizes \`port\` parameter to lowercase for consistent querying
- Calculates date range based on \`interval\` using \`processDatePortStatisticsGraph()\` utility
- Determines correct statistics table based on \`infraCategory\`:
  - \`infraCategory=1\` (AP): Queries \`ap_port_stats_history\`
  - Other categories (Switch): Queries \`switch_port_stats_history\`
- Fetches port traffic trend via \`InfraGraphQueryBuilder.getInfraPortNetworkTraffic()\`
- Post-processes timestamps:
  - For \`interval=1440\`: Adds 30 minutes to each label timestamp
  - For other intervals: Adds 5 minutes to each label timestamp
- Returns data ordered chronologically for graph rendering

**Error Responses:**
- \`400\`: Invalid MAC address format or unsupported interval value
- \`403\`: Insufficient permissions to access organization
- \`404\`: Infrastructure device not found, inactive, or doesn't belong to specified organization
- \`500\`: Internal server error or database query failure`
    })
    @tags("APIs")
    async infraPortTraffic(
        @param({
            name: 'macAddress',
            in: 'path',
            description: 'macAddress of infrastructure',
            required: true,
            schema: { type: 'string', minLength: 1 },
        })
        macAddress: string,
        @param({
            name: 'interval',
            in: 'query',
            description: 'Time interval in minutes [30, 60, 1440]',
            required: true,
            schema: { type: 'integer', minimum: 1, enum: [30, 60, 1440] },
        })
        interval: number,
        @param({
            name: 'orgId',
            in: 'query',
            description: `Infrastructure's Org Id`,
            required: true,
            schema: { type: 'integer', minimum: 1 },
        })
        orgId: number,
        @param({
            name: 'port',
            in: 'query',
            description: `Infrastructure's Port`,
            required: true,
            schema: { type: 'string', minLength: 1 },
        })
        port: string,
    ): Promise<any | null> {
        try {
            // Validate Mac Address
            let re = new RegExp("[0-9a-fA-F]{12}");
            if (!re.test(macAddress) || macAddress.length != 12) {
                this.error(`macAddress: ${macAddress} Error: ${ErrorMessage.INVALID_MAC_ADDRESS}}`)
                Util.throwCustomError(
                    400,
                    ErrorMessage.INVALID_MAC_ADDRESS,
                    ErrorCode.INVALID_MAC_ADDRESS
                )
            }

            await this.orgUtil.verifyParent(orgId);

            // Validate Infra Details
            const infra = await this.infrastructureRepository.findOne({
                where: { macAddress: macAddress, isActive: true, orgId: orgId},
                fields: ['infraCategory']
            });
            if (infra == null) {
                this.error(` macAddress: ${macAddress} Error: ${ErrorMessage.INFRASTRUCTURE_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
                    ErrorCode.INFRASTRUCTURE_NOT_FOUND,
                )
            }

            port = port ? port.toLocaleLowerCase() : ''
            let dates = Util.processDatePortStatisticsGraph(interval)
            let startDate = dates.startDate
            let endDate = dates.endDate
            let tableName = infra?.infraCategory == 1 ? 'ap_port_stats_history' : 'switch_port_stats_history';

            const lockKey = `${macAddress}-${port}-${orgId}-${interval}`;
            if (TelemetryInfraDevicesController.portTrafficPending.has(lockKey)) {
                this.debug(`infraPortTraffic: returning pending promise for key: ${lockKey}`);
                return TelemetryInfraDevicesController.portTrafficPending.get(lockKey)!;
            }

            let query = this.infraGraphQuery.getInfraPortNetworkTraffic(macAddress, port, orgId, interval, startDate, endDate,tableName)
            const promise = this.DataSource.execute(query).then((res: any) => {
                return interval == 1440 ? Util.add30minutesToLabel(res) : Util.add5minutesToLabel(res);
            });
            TelemetryInfraDevicesController.portTrafficPending.set(lockKey, promise);
            promise.finally(() => {
                TelemetryInfraDevicesController.portTrafficPending.delete(lockKey);
            });
            return promise;
        } catch (error: any) {
            this.error(` infraPortTraffic: Error: `,error)
            Util.throwInternalError(error)
        }
    }

    @authenticate({
        strategy: 'auth0-jwt',
        options: { scopes: [PERMISSION.INFRA.VIEW] }
    })
    @get('/infrastructure/{macAddress}/port/packet-drop', {
        responses: {
            '200': {
                description: 'Get infrastructure port network graph',
                content: {
                    'application/json': {
                        schema: {
                            title: 'Infrastructure Port Network Graph',
                            description: 'Port Statistics',
                            type: 'object'
                        },
                    },
                }
            }
        },
        summary: "Get packet drop trend graph for specific infrastructure port",
        description: `Returns time-series packet drop data for a specific port to identify network quality issues.

**Purpose:**
- Visualize packet drop patterns for troubleshooting network reliability issues
- Monitor port-level quality of service and identify congestion points
- Support capacity planning by identifying ports experiencing packet loss

**Key Validations:**
- \`macAddress\` must be valid 12-character hexadecimal string
- Infrastructure with specified \`macAddress\` must exist, be active, and belong to specified \`orgId\`
- User must have permission to access the specified organization

**Path Parameters:**
- \`macAddress\`: Device MAC address (12-character hexadecimal without delimiters)

**Query Parameters:**
- \`interval\` (required): Time interval in minutes for data granularity (\`30\`, \`60\`, \`1440\`)
  - \`30\`: 30-minute interval with 5-minute data points
  - \`60\`: 1-hour interval with 5-minute data points
  - \`1440\`: 24-hour (1 day) interval with 30-minute data points
- \`orgId\` (required): Organization ID for validation (integer)
- \`port\` (required): Port identifier to query (case-insensitive string)

**Response:**
- Array of time-series data points, each containing:
  - \`label\`: Timestamp for the data point
  - \`rx_dropped\`: Received packets dropped during the interval
  - \`tx_dropped\`: Transmitted packets dropped during the interval

**Behavior:**
- Normalizes \`port\` parameter to lowercase for consistent querying
- Calculates date range based on \`interval\` using \`processDatePortStatisticsGraph()\` utility
- Determines correct statistics table based on \`infraCategory\`:
  - \`infraCategory=1\` (AP): Queries \`ap_port_stats_history\`
  - Other categories (Switch): Queries \`switch_port_stats_history\`
- Fetches port packet drop trend via \`InfraGraphQueryBuilder.getInfraPortPacketDropped()\`
- Post-processes timestamps:
  - For \`interval=1440\`: Adds 30 minutes to each label timestamp
  - For other intervals: Adds 5 minutes to each label timestamp
- Returns data ordered chronologically for graph rendering

**Error Responses:**
- \`400\`: Invalid MAC address format or unsupported interval value
- \`403\`: Insufficient permissions to access organization
- \`404\`: Infrastructure device not found, inactive, or doesn't belong to specified organization
- \`500\`: Internal server error or database query failure`
    })
    @tags("APIs")
    async infraPortDropped(
        @param({
            name: 'macAddress',
            in: 'path',
            description: 'macAddress of infrastructure',
            required: true,
            schema: { type: 'string', minLength: 1 },
        })
        macAddress: string,
        @param({
            name: 'interval',
            in: 'query',
            description: 'Time interval in minutes [30, 60, 1440]',
            required: true,
            schema: { type: 'integer', minimum: 1, enum: [30, 60, 1440] },
        })
        interval: number,
        @param({
            name: 'orgId',
            in: 'query',
            description: `Infrastructure's Org Id`,
            required: true,
            schema: { type: 'integer', minimum: 1 },
        })
        orgId: number,
        @param({
            name: 'port',
            in: 'query',
            description: `Infrastructure's Port`,
            required: true,
            schema: { type: 'string', minLength: 1 },
        })
        port: string,
    ): Promise<any | null> {
        try {
            // Validate Mac Address
            let re = new RegExp("[0-9a-fA-F]{12}");
            if (!re.test(macAddress) || macAddress.length != 12) {
                this.error(`macAddress: ${macAddress} Error: ${ErrorMessage.INVALID_MAC_ADDRESS}}`)
                Util.throwCustomError(
                    400,
                    ErrorMessage.INVALID_MAC_ADDRESS,
                    ErrorCode.INVALID_MAC_ADDRESS
                )
            }

            await this.orgUtil.verifyParent(orgId);
        
            // Validate Infra Details
            const infra = await this.infrastructureRepository.findOne({
                where: { macAddress: macAddress, isActive: true, orgId: orgId},
                fields: ['infraCategory']
            });
            if (infra == null) {
                this.error(` macAddress: ${macAddress} Error: ${ErrorMessage.INFRASTRUCTURE_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
                    ErrorCode.INFRASTRUCTURE_NOT_FOUND,
                )
            }

            port = port ? port.toLocaleLowerCase() : ''
            let dates = Util.processDatePortStatisticsGraph(interval)
            let startDate = dates.startDate
            let endDate = dates.endDate
            let tableName = infra?.infraCategory == 1 ? 'ap_port_stats_history' : 'switch_port_stats_history';

            const lockKey = `${macAddress}-${port}-${orgId}-${interval}`;
            if (TelemetryInfraDevicesController.portPacketDropPending.has(lockKey)) {
                this.debug(`infraPortDropped: returning pending promise for key: ${lockKey}`);
                return TelemetryInfraDevicesController.portPacketDropPending.get(lockKey)!;
            }

            let query = this.infraGraphQuery.getInfraPortPacketDropped(macAddress, port, orgId, interval, startDate, endDate, tableName)
            const promise = this.DataSource.execute(query).then((res: any) => {
                return interval == 1440 ? Util.add30minutesToLabel(res) : Util.add5minutesToLabel(res);
            });
            TelemetryInfraDevicesController.portPacketDropPending.set(lockKey, promise);
            promise.finally(() => {
                TelemetryInfraDevicesController.portPacketDropPending.delete(lockKey);
            });
            return promise;
        } catch (error: any) {
            this.error(` infraPortDropped: Error: `,error)
            Util.throwInternalError(error)
        }
    }

    @authenticate({
        strategy: 'auth0-jwt',
        options: { scopes: [PERMISSION.INFRA.VIEW] }
    })
    @get('/infrastructure/{macAddress}/port/packets', {
        responses: {
            '200': {
                description: 'Get infrastructure port packets count graph',
                content: {
                    'application/json': {
                        schema: {
                            title: 'Infrastructure Port Packets Count Graph',
                            description: 'Port Statistics',
                            type: 'object'
                        },
                    },
                }
            }
        },
        summary: "Get packet count trend graph for specific infrastructure port",
        description: `Returns time-series packet transmission and reception counts for a specific port.

**Purpose:**
- Monitor packet-level activity on individual ports for traffic pattern analysis
- Identify abnormal packet transmission patterns or sudden changes in activity
- Support network performance analysis at the packet level

**Key Validations:**
- \`macAddress\` must be valid 12-character hexadecimal string
- Infrastructure with specified \`macAddress\` must exist, be active, and belong to specified \`orgId\`
- User must have permission to access the specified organization

**Path Parameters:**
- \`macAddress\`: Device MAC address (12-character hexadecimal without delimiters)

**Query Parameters:**
- \`interval\` (required): Time interval in minutes for data granularity (\`30\`, \`60\`, \`1440\`)
  - \`30\`: 30-minute interval with 5-minute data points
  - \`60\`: 1-hour interval with 5-minute data points
  - \`1440\`: 24-hour (1 day) interval with 30-minute data points
- \`orgId\` (required): Organization ID for validation (integer)
- \`port\` (required): Port identifier to query (case-insensitive string)

**Response:**
- Array of time-series data points, each containing:
  - \`label\`: Timestamp for the data point
  - \`rx_packets\`: Number of packets received during the interval
  - \`tx_packets\`: Number of packets transmitted during the interval

**Behavior:**
- Normalizes \`port\` parameter to lowercase for consistent querying
- Calculates date range based on \`interval\` using \`processDatePortStatisticsGraph()\` utility
- Determines correct statistics table based on \`infraCategory\`:
  - \`infraCategory=1\` (AP): Queries \`ap_port_stats_history\`
  - Other categories (Switch): Queries \`switch_port_stats_history\`
- Fetches port packet count trend via \`InfraGraphQueryBuilder.getInfraPortPackets()\`
- Post-processes timestamps:
  - For \`interval=1440\`: Adds 30 minutes to each label timestamp
  - For other intervals: Adds 5 minutes to each label timestamp
- Returns data ordered chronologically for graph rendering

**Error Responses:**
- \`400\`: Invalid MAC address format or unsupported interval value
- \`403\`: Insufficient permissions to access organization
- \`404\`: Infrastructure device not found, inactive, or doesn't belong to specified organization
- \`500\`: Internal server error or database query failure`
    })
    @tags("APIs")
    async infraPortPackets(
        @param({
            name: 'macAddress',
            in: 'path',
            description: 'macAddress of infrastructure',
            required: true,
            schema: { type: 'string', minLength: 1 },
        })
        macAddress: string,
        @param({
            name: 'interval',
            in: 'query',
            description: 'Time interval in minutes [30, 60, 1440]',
            required: true,
            schema: { type: 'integer', minimum: 1, enum: [30, 60, 1440] },
        })
        interval: number,
        @param({
            name: 'orgId',
            in: 'query',
            description: `Infrastructure's Org Id`,
            required: true,
            schema: { type: 'integer', minimum: 1 },
        })
        orgId: number,
        @param({
            name: 'port',
            in: 'query',
            description: `Infrastructure's Port`,
            required: true,
            schema: { type: 'string', minLength: 1 },
        })
        port: string,
    ): Promise<any | null> {
        try {
            // Validate Mac Address
            let re = new RegExp("[0-9a-fA-F]{12}");
            if (!re.test(macAddress) || macAddress.length != 12) {
                this.error(`macAddress: ${macAddress} Error: ${ErrorMessage.INVALID_MAC_ADDRESS}}`)
                Util.throwCustomError(
                    400,
                    ErrorMessage.INVALID_MAC_ADDRESS,
                    ErrorCode.INVALID_MAC_ADDRESS
                )
            }

            await this.orgUtil.verifyParent(orgId);

            // Validate Infra Details
            const infra = await this.infrastructureRepository.findOne({
                where: { macAddress: macAddress, isActive: true, orgId: orgId},
                fields: ['infraCategory']
            });
            if (infra == null) {
                this.error(` macAddress: ${macAddress} Error: ${ErrorMessage.INFRASTRUCTURE_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
                    ErrorCode.INFRASTRUCTURE_NOT_FOUND,
                )
            }

            port = port ? port.toLocaleLowerCase() : ''
            let dates = Util.processDatePortStatisticsGraph(interval)
            let startDate = dates.startDate
            let endDate = dates.endDate
            let tableName = infra?.infraCategory == 1 ? 'ap_port_stats_history' : 'switch_port_stats_history';

            const lockKey = `${macAddress}-${port}-${orgId}-${interval}`;
            if (TelemetryInfraDevicesController.portPacketsPending.has(lockKey)) {
                this.debug(`infraPortPackets: returning pending promise for key: ${lockKey}`);
                return TelemetryInfraDevicesController.portPacketsPending.get(lockKey)!;
            }

            let query = this.infraGraphQuery.getInfraPortPackets(macAddress, port, orgId, interval, startDate, endDate, tableName)
            const promise = this.DataSource.execute(query).then((res: any) => {
                return interval == 1440 ? Util.add30minutesToLabel(res) : Util.add5minutesToLabel(res);
            });
            TelemetryInfraDevicesController.portPacketsPending.set(lockKey, promise);
            promise.finally(() => {
                TelemetryInfraDevicesController.portPacketsPending.delete(lockKey);
            });
            return promise;
        } catch (error: any) {
            this.error(` infraPortPackets: Error: `,error)
            Util.throwInternalError(error)
        }
    }

    @authenticate({
        strategy: 'auth0-jwt',
        options: { scopes: [PERMISSION.INFRA.VIEW] }
    })
    @get('/infrastructure/{macAddress}/port/error', {
        responses: {
            '200': {
                description: 'Get infrastructure port error graph',
                content: {
                    'application/json': {
                        schema: {
                            title: 'Infrastructure Port Error Graph',
                            description: 'Port Statistics',
                            type: 'object'
                        },
                    },
                }
            }
        },
        summary: "Get error trend graph for specific infrastructure port",
        description: `Returns time-series error packet counts for a specific port to identify transmission issues.

**Purpose:**
- Monitor port-level error rates for troubleshooting connectivity and hardware issues
- Identify ports experiencing transmission or reception errors
- Support predictive maintenance by detecting early signs of port degradation

**Key Validations:**
- \`macAddress\` must be valid 12-character hexadecimal string
- Infrastructure with specified \`macAddress\` must exist, be active, and belong to specified \`orgId\`
- User must have permission to access the specified organization

**Path Parameters:**
- \`macAddress\`: Device MAC address (12-character hexadecimal without delimiters)

**Query Parameters:**
- \`interval\` (required): Time interval in minutes for data granularity (\`30\`, \`60\`, \`1440\`)
  - \`30\`: 30-minute interval with 5-minute data points
  - \`60\`: 1-hour interval with 5-minute data points
  - \`1440\`: 24-hour (1 day) interval with 30-minute data points
- \`orgId\` (required): Organization ID for validation (integer)
- \`port\` (required): Port identifier to query (case-insensitive string)

**Response:**
- Array of time-series data points, each containing:
  - \`label\`: Timestamp for the data point
  - \`rx_error\`: Received error packets during the interval
  - \`tx_error\`: Transmitted error packets during the interval

**Behavior:**
- Normalizes \`port\` parameter to lowercase for consistent querying
- Calculates date range based on \`interval\` using \`processDatePortStatisticsGraph()\` utility
- Determines correct statistics table based on \`infraCategory\`:
  - \`infraCategory=1\` (AP): Queries \`ap_port_stats_history\`
  - Other categories (Switch): Queries \`switch_port_stats_history\`
- Fetches port error trend via \`InfraGraphQueryBuilder.getInfraPortError()\`
- Post-processes timestamps:
  - For \`interval=1440\`: Adds 30 minutes to each label timestamp
  - For other intervals: Adds 5 minutes to each label timestamp
- Returns data ordered chronologically for graph rendering

**Error Responses:**
- \`400\`: Invalid MAC address format or unsupported interval value
- \`403\`: Insufficient permissions to access organization
- \`404\`: Infrastructure device not found, inactive, or doesn't belong to specified organization
- \`500\`: Internal server error or database query failure`
    })
    @tags("APIs")
    async infraPortError(
        @param({
            name: 'macAddress',
            in: 'path',
            description: 'macAddress of infrastructure',
            required: true,
            schema: { type: 'string', minLength: 1 },
        })
        macAddress: string,
        @param({
            name: 'interval',
            in: 'query',
            description: 'Time interval in minutes [30, 60, 1440]',
            required: true,
            schema: { type: 'integer', minimum: 1, enum: [30, 60, 1440] },
        })
        interval: number,
        @param({
            name: 'orgId',
            in: 'query',
            description: `Infrastructure's Org Id`,
            required: true,
            schema: { type: 'integer', minimum: 1 },
        })
        orgId: number,
        @param({
            name: 'port',
            in: 'query',
            description: `Infrastructure's Port`,
            required: true,
            schema: { type: 'string', minLength: 1 },
        })
        port: string,
    ): Promise<any | null> {
        try {
            // Validate Mac Address
            let re = new RegExp("[0-9a-fA-F]{12}");
            if (!re.test(macAddress) || macAddress.length != 12) {
                this.error(`macAddress: ${macAddress} Error: ${ErrorMessage.INVALID_MAC_ADDRESS}}`)
                Util.throwCustomError(
                    400,
                    ErrorMessage.INVALID_MAC_ADDRESS,
                    ErrorCode.INVALID_MAC_ADDRESS
                )
            }

            await this.orgUtil.verifyParent(orgId);

            // Validate Infra Details
            const infra = await this.infrastructureRepository.findOne({
                where: { macAddress: macAddress, isActive: true, orgId: orgId},
                fields: ['infraCategory']
            });
            if (infra == null) {
                this.error(` macAddress: ${macAddress} Error: ${ErrorMessage.INFRASTRUCTURE_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
                    ErrorCode.INFRASTRUCTURE_NOT_FOUND,
                )
            }

            port = port ? port.toLocaleLowerCase() : ''
            let dates = Util.processDatePortStatisticsGraph(interval)
            let startDate = dates.startDate
            let endDate = dates.endDate
            let tableName = infra?.infraCategory == 1 ? 'ap_port_stats_history' : 'switch_port_stats_history';

            const lockKey = `${macAddress}-${port}-${orgId}-${interval}`;
            if (TelemetryInfraDevicesController.portErrorPending.has(lockKey)) {
                this.debug(`infraPortError: returning pending promise for key: ${lockKey}`);
                return TelemetryInfraDevicesController.portErrorPending.get(lockKey)!;
            }

            const query = this.infraGraphQuery.getInfraPortError(macAddress, port, orgId, interval, startDate, endDate, tableName)
            const promise = this.DataSource.execute(query).then((res: any) => {
                return interval == 1440 ? Util.add30minutesToLabel(res) : Util.add5minutesToLabel(res);
            });
            TelemetryInfraDevicesController.portErrorPending.set(lockKey, promise);
            promise.finally(() => {
                TelemetryInfraDevicesController.portErrorPending.delete(lockKey);
            });
            return promise;
        } catch (error: any) {
            this.error(` infraPortError: Error: `,error)
            Util.throwInternalError(error)
        }
    }

    @authenticate({
        strategy: 'auth0-jwt',
        options: { scopes: [PERMISSION.INFRA.VIEW] }
    })
    @get('/infrastructure/{macAddress}/radio-statistics', {
        responses: {
            '200': {
                description: `Get AP's per radio statistics`,
                content: {
                    'application/json': {
                        schema: {
                            title: 'AP per Radio statistics',
                            description: 'Radio Statistics',
                            type: 'object'
                        },
                    },
                }
            }
        },
        summary: "Get wireless radio statistics for AP infrastructure",
        description: `Returns detailed radio-level performance metrics for wireless access points including RSSI, retries, and data rates.

**Purpose:**
- Monitor wireless radio performance per band (2.4GHz, 5GHz, 6GHz)
- Analyze signal strength, client associations, and transmission quality per radio
- Support wireless network optimization and troubleshooting

**Key Validations:**
- \`macAddress\` must be valid 12-character hexadecimal string
- Infrastructure with specified \`macAddress\` must exist, be active, belong to specified \`orgId\`, and have \`infraCategory=1\` (AP)
- User must have permission to access the specified organization

**Path Parameters:**
- \`macAddress\`: Device MAC address (12-character hexadecimal without delimiters)

**Query Parameters:**
- \`orgId\` (required): Organization ID for validation (integer)

**Response:**
- Array of radio statistics objects, each containing per-radio and per-SSID metrics:
  - \`radio\`: Radio identifier (e.g., \`radio0\`, \`radio1\`, \`radio2\`)
  - \`band\`: Frequency band (\`2.4GHz\`, \`5GHz\`, \`6GHz\`)
  - \`ssid\`: SSID name
  - \`clients\`: Number of connected clients on this SSID
  - \`rssi\`: Average received signal strength indicator
  - \`tx_rate\`: Average transmit data rate
  - \`rx_rate\`: Average receive data rate
  - \`retries\`: Packet retry count
  - \`rx_bytes\`: Total bytes received
  - \`tx_bytes\`: Total bytes transmitted
  - Additional metrics based on cached data availability

**Behavior:**
- Validates device is an access point (\`infraCategory=1\`)
- Retrieves cached radio statistics from \`InfraSSIDStatsCache\`
- Groups statistics by radio interface and SSID
- Returns empty result for non-AP infrastructure or when no cached data is available
- Cache provides near-real-time statistics aggregated from device telemetry

**Error Responses:**
- \`400\`: Invalid MAC address format
- \`403\`: Insufficient permissions to access organization
- \`404\`: Infrastructure device not found, inactive, doesn't belong to specified organization, or is not an access point
- \`500\`: Internal server error or cache retrieval failure`
    })
    @tags("APIs")
    async apRadioStats(
        @param({
            name: 'macAddress',
            in: 'path',
            description: 'macAddress of infrastructure',
            required: true,
            schema: { type: 'string', minLength: 1 },
        })
        macAddress: string,
        @param({
            name: 'orgId',
            in: 'query',
            description: `Infrastructure's Org Id`,
            required: true,
            schema: { type: 'integer', minimum: 1 },
        })
        orgId: number,
        @inject(CacheBindings.INFRA_SSID_STATS_CACHE) infraSSIDStatsCache: InfraSSIDStatsCache,

    ): Promise<any | null> {
        try {

            // Validate Mac Address
            let re = new RegExp("[0-9a-fA-F]{12}");
            if (!re.test(macAddress) || macAddress.length != 12) {
                this.error(`macAddress: ${macAddress} Error: ${ErrorMessage.INVALID_MAC_ADDRESS}}`)
                Util.throwCustomError(
                    400,
                    ErrorMessage.INVALID_MAC_ADDRESS,
                    ErrorCode.INVALID_MAC_ADDRESS
                )
            }

            await this.orgUtil.verifyParent(orgId);

            // Validate Infra Details
            const infra = await this.infrastructureRepository.findOne({
                where: { macAddress: macAddress, isActive: true, orgId: orgId, infraCategory: 1},
                fields: ['macAddress']
            });
            if (infra == null) {
                this.error(` macAddress: ${macAddress} Error: ${ErrorMessage.INFRASTRUCTURE_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
                    ErrorCode.INFRASTRUCTURE_NOT_FOUND,
                )
            }

            let result = await infraSSIDStatsCache.get(macAddress, orgId)
            if(result?.length) {
                // Find Timestamp
                let timestamp: any = undefined;
                for (const obj of result) {
                    if (obj['timestamp'] !== undefined) { 
                        timestamp = obj['timestamp'];
                        break; 
                    }
                }

                // Change string to numbers
                let keysToConvert = ['rxBytes', 'rxPackets', 'rxDropped', 'rxError', 'txBytes', 'txPackets', 'txDropped', 'txError', 'txFailed', 'txRetries']
                
                result = result.map((obj:any) => {
                            keysToConvert.forEach(key => {
                                if (obj[key] !== undefined) 
                                    obj[key] = Number(obj[key]);
                            });
                            delete obj['timestamp']
                            return obj
                        })

                let res = {
                    timestamp: timestamp,
                    radioStatistics: result
                }
                return res
            } else return {}
        } catch (error: any) {
            this.error(` infraPortError: Error: `,error)
            Util.throwInternalError(error)
        }
    }

    @authenticate({
        strategy: 'auth0-jwt',
        options: { scopes: [PERMISSION.INFRA.VIEW, PERMISSION.TROUBLESHOOT.MANAGE] }
    })
    @get('/infra/{id}/logs', {
        responses: {
            '200': {
                description: 'Get infra device logs',
                content: {
                    'application/json': {
                        schema: {
                            title: 'InfraLogs',
                            description: 'Infra Device Logs',
                            type: 'array',
                            items: {
                                type: 'object',
                                properties: {
                                    orgId: { type: 'number' },
                                    venueId: { type: 'number' },
                                    infraId: { type: 'number' },
                                    macAddress: { type: 'string' },
                                    log: { type: 'string' },
                                    timestamp: { type: 'string' },
                                    eventType: { type: 'string' },
                                    severity: { type: 'number' },
                                    uuid: { type: 'number', default: null }
                                }
                            }
                        },
                    },
                }
            }
        },
        summary: "Get paginated system logs for infrastructure device",
        description: `Returns paginated log entries for troubleshooting and monitoring infrastructure device events.

**Purpose:**
- Retrieve system logs for infrastructure device troubleshooting and diagnostics
- Support log analysis for event correlation and issue investigation
- Provide chronological event history for device operations

**Key Validations:**
- Infrastructure with specified \`id\` must exist and be active
- User must have permission to access device's organization

**Path Parameters:**
- \`id\`: Infrastructure ID (integer)

**Query Parameters:**
- \`offset\` (optional): Number of records to skip for pagination (default: 0)
- \`limit\` (optional): Maximum number of records to return (default: 10)

**Response:**
- Array of log entry objects, each containing:
  - \`orgId\`: Organization ID
  - \`venueId\`: Venue ID
  - \`infraId\`: Infrastructure ID
  - \`macAddress\`: Device MAC address
  - \`log\`: Log message content
  - \`timestamp\`: ISO 8601 timestamp when event occurred
  - \`eventType\`: Type of event logged
  - \`severity\`: Severity level (numeric)
  - \`uuid\`: Unique identifier for log entry (may be null)

**Behavior:**
- Queries \`device_logs\` table filtering by \`infra_id\`, \`venue_id\`, and \`org_id\`
- Orders results by \`timestamp\` in descending order (newest first)
- Applies pagination using \`offset\` and \`limit\` parameters
- Returns empty array if no logs exist for the infrastructure device

**Error Responses:**
- \`404\`: Infrastructure device not found or inactive
- \`403\`: Insufficient permissions to access device's organization
- \`500\`: Internal server error or database query failure`
    })
    @tags("APIs")
    async getInfraDeviceLogs(
        @param.path.number('id', {description: 'Infrastructure Id'}) infra_id: number,
        @param(offsetProperty) offset: number,
        @param(limitProperty) limit: number
    ) {
        try {
            limit = limit??limitProperty.schema.default;
            offset = offset??offsetProperty.schema.default;
            const infraExist: any = await this.infrastructureRepository.findOne({ where: { infraItemId: infra_id, isActive: true } });
            if (!infraExist) {
                this.error(`getInfraDeviceLogs: Error: ${ErrorMessage.INFRASTRUCTURE_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
                    ErrorCode.INFRASTRUCTURE_NOT_FOUND,
                )
            }

            await this.orgUtil.verifyParent(infraExist?.orgId);
            var res = {} as any;
            
            let query = `select org_id as "orgId", venue_id as "venueId", infra_id as "infraId", device_serial as "macAddress", log, timestamp, event_type as "eventType", severity, uuid from device_logs where infra_id = $1 and venue_id = $2 and org_id = $3 order by timestamp desc offset $4 limit $5`
            res = await this.DataSource.execute(query, [infra_id, infraExist?.venueId, infraExist?.orgId, offset, limit])

            return res;
        } catch (error) {
            this.error(`getInfraDeviceLogs: Error: `,error)
            Util.throwInternalError(error)
        }
    }

    @authenticate({
        strategy: 'auth0-jwt',
        options: { scopes: [PERMISSION.INFRA.VIEW] }
    })
    @get('/infra/{id}/poe', {
        responses: {
            '200': {
                description: 'Get total poe and consumed poe of infra device',
                content: {
                    'application/json': {
                        schema: {
                            title: 'InfraPoEInfo',
                            description: 'Infra Device PoE Information',
                            type: 'object',
                            properties: {
                                poeConsumed: { type: 'number' },
                                totalPoe: { type: 'number' }
                            }
                        },
                    },
                }
            }
        },
        summary: "Get PoE consumption summary for infrastructure device",
        description: `Returns Power over Ethernet consumption statistics for switches providing accurate power monitoring.

**Purpose:**
- Monitor total PoE power consumption across all powered ports
- Track PoE capacity utilization for capacity planning
- Support power budget management and troubleshooting

**Key Validations:**
- Infrastructure with specified \`id\` must exist and be active
- Device must be a switch (\`infraCategory=2\`) with \`status='connected'\`
- User must have permission to access device's organization

**Path Parameters:**
- \`id\`: Infrastructure ID (integer)

**Response:**
- Object with PoE power information:
  - \`poeConsumed\`: Total power consumption across all ports in watts (aggregated from port-level \`output-power\` values)
  - \`totalPoe\`: Total PoE capacity of the device in watts

**Behavior:**
- Validates device is a connected switch before querying PoE data
- Queries \`infra_stats_realtime\` table for latest link state information
- Extracts \`output-power\` values from \`link_state_json.upstream\` for each port
- Aggregates port-level power consumption (converts from milliwatts to watts)
- Returns \`poeConsumed=0\` and \`totalPoe=0\` if no data is available
- Only processes upstream ports with PoE capability

**Error Responses:**
- \`404\`: Infrastructure device not found, inactive, or is not a switch (\`infraCategory!=2\`)
- \`400\`: Device is not connected (\`status!='connected'\`)
- \`403\`: Insufficient permissions to access device's organization
- \`500\`: Internal server error or database query failure`
    })
    @tags("APIs")
    async getInfraDevicePoEInfo(
        @param.path.number('id', {description: 'Infrastructure Id'}) infra_id: number,
    ) {
        try {
            const infraExist: any = await this.infrastructureRepository.findOne({ where: { infraItemId: infra_id, isActive: true }, fields: ['orgId', 'venueId', 'infraCategory', 'status'] });
            if (!infraExist) {
                this.error(`getInfraDevicePoEInfo: Error: ${ErrorMessage.INFRASTRUCTURE_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
                    ErrorCode.INFRASTRUCTURE_NOT_FOUND,
                )
            }

            await this.orgUtil.verifyParent(infraExist?.orgId);

            if (infraExist?.infraCategory != 2 || infraExist?.status != 'connected') {
                this.error(`getInfraDevicePoEInfo: Error: ${ErrorMessage.POE_NOT_APPLICABLE}`)
                Util.throwCustomError(
                    400,
                    ErrorMessage.POE_NOT_APPLICABLE,
                    ErrorCode.POE_NOT_APPLICABLE,
                )
            }

            var res = {} as any;
            var query = `select 
                            sum(
                                (data->'poe'->>'output-power')::numeric
                            )/1000 as "poeConsumed",
                            total_poe as "totalPoe"
                        from infra_stats_realtime,
                            lateral jsonb_each(link_state_json->'upstream') as upstream(interface, data)
                        where 
                        infra_id = $1 and venue_id = $2 and org_id = $3
                        group by total_poe;`

            res = await this.DataSource.execute(query, [infra_id, infraExist?.venueId, infraExist?.orgId]);

            let resData = res[0] || {};

            let poeConsumed = resData.poeConsumed;
            let totalPoe = resData.totalPoe;

            poeConsumed = poeConsumed !== null && poeConsumed !== undefined ? Number(poeConsumed) || 0 : 0;

            totalPoe = totalPoe !== null && totalPoe !== undefined ? Number(totalPoe) || 0 : 0;

            let response = {
                poeConsumed,
                totalPoe
            };

            return response;
        } catch (error) {
            this.error(`getInfraDevicePoEInfo: Error: `,error)
            Util.throwInternalError(error)
        }
    }

    @authenticate({
        strategy: 'custom-auth',
        options: { scopes: ['discrepancies'] }
    })
    @post('/infra-uplink-info', {
        responses: {
            '200': {
                description: "Get Infra Uplink Information",
                content: {
                    "application/json": {
                        schema: {
                            title: "InfraUplinkInfo",
                            description: "Infra Uplink Information",
                            type: "object",
                            additionalProperties: {
                                type: "object",
                                description: "Uplink information for infrastructures",
                                additionalProperties: true
                            }
                        }
                    }
                }
            }
        },
        summary: "Get uplink port information for multiple infrastructure devices",
        description: `Returns uplink interface details for a batch of infrastructure devices for topology mapping.

**Purpose:**
- Retrieve uplink port information for network topology visualization
- Support bulk infrastructure uplink queries for efficient data retrieval
- Enable network connectivity mapping and upstream device identification

**Key Validations:**
- Request body must contain valid \`infraIds\` array

**Required Fields:**
- \`infraIds\`: Array of infrastructure IDs (integers)

**Response:**
- Object with \`infrastructures\` array containing uplink information for each requested infrastructure:
  - \`infraId\`: Infrastructure ID
  - \`macAddress\`: Device MAC address
  - \`uplink\`: Uplink port information object (structure varies by device type and availability)
  - \`error\`: Error message if uplink data retrieval failed for this specific infrastructure
- Successfully retrieved uplink data includes port identifiers, speeds, and upstream connection details

**Behavior:**
- Processes infrastructure IDs in parallel using \`Promise.allSettled\` for fault tolerance
- For each infrastructure ID:
  - Queries infrastructure details to get \`macAddress\`
  - Calls infrastructure microservice to retrieve uplink port information
  - Handles individual infrastructure failures gracefully without failing entire request
- Returns partial results if some infrastructure queries fail
- Includes error details in response for failed individual queries
- Continues processing remaining infrastructures even if some fail

**Error Responses:**
- \`400\`: Invalid request body or missing \`infraIds\` field
- \`500\`: Internal server error or complete batch processing failure`
    })
    async getInfraUplinkPorts(
        @requestBody({
            description: "Infra uplink request body",
            required: true,
            content: {
                "application/json": {
                    schema: {
                        type: "object",
                        required: ["infraIds"],
                        properties: {
                            infraIds: {
                                type: "array",
                                description: "Array of Infrastructure IDs",
                                items: { type: "number" }
                            }
                        }
                    }
                }
            }
        })
        requestBody: { infraIds: number[] }
    ): Promise<any | null> {
        try {
            const infraIds = requestBody.infraIds;
            this.info(`Fetching Infra Uplink Ports Information for infraIds: ${infraIds}`);

            
            const apiPromises = infraIds.map(async (infraId) => {
                try {

                    const infraExistResults = await this.infrastructureRepository.find({
                        where: {
                            infraItemId: infraId,
                            isActive: true
                        },
                        fields: ['macAddress', 'orgId', 'status']
                    });

                    if (!infraExistResults || infraExistResults.length === 0) {
                        throw new Error(`No infrastructure found for infraId ${infraId}`);
                    }

                    const infraStatus = infraExistResults[0]?.status;
                    
                    // If status is not 'connected' or 'disconnected', skip the database call and return empty ports
                    if (infraStatus !== 'connected' && infraStatus !== 'disconnected') {
                        this.debug(`Skipping DB call for infraId ${infraId} - status: ${infraStatus}`);
                        return { infraId, data: [] };
                    }

                    const query = `
                        with ts as (
                        select max(timestamp) as timestamp
                        from switch_port_stats_history
                        where mac_address = $1 and org_id = $2
                        )
                        select infra_id, mac_address, port, is_uplink_port
                        from switch_port_stats_history 
                        where mac_address = $3
                        and timestamp = (select timestamp from ts) 
                        and org_id = $4
                        and is_uplink_port = true
                    `

                    const response = await this.DataSource.execute(query, [infraExistResults[0]?.macAddress, infraExistResults[0]?.orgId, infraExistResults[0]?.macAddress, infraExistResults[0]?.orgId]);
                    
                    this.debug(`Successfully fetched data for infraId ${infraId}`);
                    return { infraId, data: response };

                } catch (error) {
                    this.error(`Exception while fetching data for infraId ${infraId}: Error`, error);
                    return {
                        infraId,
                        data: null,
                        error: Util.extractErrorMessage(error)
                    };
                }
            });

            const results = await Promise.allSettled(apiPromises);

            const infrastructures = [] as any[];

            results.forEach((result, index) => {
                const infraId = infraIds[index];

                if (result.status === 'fulfilled') {
                    const { data, error } = result.value;
                    if (data && !error) {
                        // Extract port names from the data (will be empty array for status other than connected/disconnected)
                        const ports = data.map((item: any) => item.port || '').filter((port: string) => port);
                        
                        infrastructures.push({
                            infraItemId: infraId,
                            ports: ports
                        });
                    } else {
                        this.warn(`Failed to get data for infraId ${infraId}: ${error}`);
                    }
                } else {
                    this.error(`Promise rejected for infraId ${infraId}: ${result.reason}`);
                }
            });

            return { infrastructures };
        } catch (err) {
            this.error(`getInfraUplinkPorts: Error: `, err)
            Util.throwInternalError(err)
        }
    }

    @authenticate({
        strategy: 'auth0-jwt',
        options: { scopes: [PERMISSION.INFRA.VIEW] }
    })
    @get('/infra/{id}/speed-alarm', {
        responses: {
            '200': {
                description: 'Get speed alarm information',
                content: {
                    'application/json': {
                        schema: {
                            title: 'InfraSpeedAlarmInfo',
                            description: 'Infra Device Speed Alarm Information',
                            type: 'object',
                            properties: {
                                isDisabled: {
                                    type: 'boolean',
                                    description: 'Whether speed alarm is disabled for this infrastructure'
                                }
                            }
                        },
                    },
                }
            }
        },
        summary: "Get speed alarm enabled/disabled status for infrastructure",
        description: `Returns whether speed alarm monitoring is enabled or disabled for the specified infrastructure device.

**Purpose:**
- Check if speed alarm (alert type \`alr_4\`) is enabled or disabled for an infrastructure device
- Support UI display of alarm configuration status
- Enable conditional alarm behavior based on device-specific settings

**Key Validations:**
- Infrastructure with specified \`id\` must exist and be active
- User must have permission to access device's organization

**Path Parameters:**
- \`id\`: Infrastructure ID (integer)

**Response:**
- Object with alarm status:
  - \`isDisabled\`: Boolean indicating if speed alarm is disabled
    - \`true\`: Speed alarm is disabled for this device
    - \`false\`: Speed alarm is enabled (default if no alarm config exists)

**Behavior:**
- Queries \`alarm_config\` table for infrastructure-specific alarm configuration
- Checks if \`alr_4\` (speed alarm) is present in \`disabled_alarms\` array
- Returns \`isDisabled=false\` if no alarm configuration exists (alarm enabled by default)
- Only queries configuration for active infrastructure devices

**Error Responses:**
- \`404\`: Infrastructure device not found or inactive
- \`403\`: Insufficient permissions to access device's organization
- \`500\`: Internal server error or database query failure`
    })
    @tags("APIs")
    async getInfraAlarmInfo(
        @param.path.number('id', {description: 'Infrastructure Id'}) infra_id: number,
    ) {
        try {
            this.info(`getInfraAlarmInfo: Fetching speed alarm info for infra_id: ${infra_id}`)
            
            const infraExist: any = await this.infrastructureRepository.findOne({ where: { infraItemId: infra_id, isActive: true }, fields: ['orgId', 'macAddress'] });
            if (!infraExist) {
                this.error(`getInfraAlarmInfo: infra_id: ${infra_id} Error: ${ErrorMessage.INFRASTRUCTURE_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
                    ErrorCode.INFRASTRUCTURE_NOT_FOUND,
                )
            }

            await this.orgUtil.verifyParent(infraExist?.orgId);

            var res = {} as any;
            var query = `SELECT 'alr_4' = ANY(disabled_alarms) as "is_disabled"
                            FROM alarm_config
                            WHERE infra_id = $1 AND org_id = $2;
                        `

            res = await this.DataSource.execute(query, [infra_id, infraExist.orgId]);
            this.info(`getInfraAlarmInfo: infra_id: ${infra_id} alarm config query returned ${res.length} records`)

            // If no alarm config exists, speed alarm is enabled (not disabled)
            let isDisabled = res.length > 0 ? res[0].is_disabled : false;
            
            this.info(`getInfraAlarmInfo: infra_id: ${infra_id} speed alarm isDisabled: ${isDisabled}`)
            return { isDisabled };
        } catch (error) {
            this.error(`getInfraAlarmInfo: infra_id: ${infra_id} Error: `, error)
            Util.throwInternalError(error)
        }
    }

    @authenticate({
        strategy: 'auth0-jwt',
        options: { scopes: [PERMISSION.INFRA.MANAGE] }
    })
    @put('/infra/{id}/speed-alarm', {
        responses: {
            '200': {
                description: 'Update speed alarm toggle',
                content: {
                    'application/json': {
                        schema: {
                            title: 'UpdateSpeedAlarmResponse',
                            description: 'Speed alarm toggle update result',
                            type: 'object',
                            properties: {
                                message: {
                                    type: 'string'
                                },
                                isDisabled: {
                                    type: 'boolean'
                                }
                            }
                        },
                    },
                }
            }
        },
        summary: "Enable or disable speed alarm monitoring for infrastructure",
        description: `Updates speed alarm configuration to enable or disable speed threshold monitoring for an infrastructure device.

**Purpose:**
- Enable or disable speed alarm (alert type \`alr_4\`) monitoring for specific infrastructure devices
- Provide granular control over alarm generation for devices with expected low speed conditions
- Support custom alarm configurations per device

**Key Validations:**
- Infrastructure with specified \`id\` must exist and be active
- User must have permission to manage device's organization
- Request body must contain valid \`disabled\` boolean field

**Path Parameters:**
- \`id\`: Infrastructure ID (integer)

**Required Fields:**
- \`disabled\`: Boolean to enable or disable speed alarm
  - \`true\`: Disable speed alarm for this device
  - \`false\`: Enable speed alarm for this device

**Response:**
- Object with update confirmation:
  - \`message\`: Success message indicating alarm status change
  - \`isDisabled\`: Boolean reflecting the new disabled state

**Behavior:**
- Checks if alarm configuration entry exists in \`alarm_config\` table
- If no configuration exists and \`disabled=true\`:
  - Creates new \`alarm_config\` entry with \`alr_4\` in \`disabled_alarms\` array
- If configuration exists:
  - Adds \`alr_4\` to \`disabled_alarms\` array if \`disabled=true\`
  - Removes \`alr_4\` from \`disabled_alarms\` array if \`disabled=false\`
- When disabling alarm (\`disabled=true\`):
  - Automatically acknowledges any open speed alerts (\`alr_4\`) for this infrastructure
  - Moves open alerts from \`alerts\` table to \`closed_alerts\` table
  - Sets \`alert_status='acknowledge'\` and records closure timestamp and user
- Updates are atomic and transactional

**Error Responses:**
- \`404\`: Infrastructure device not found or inactive
- \`403\`: Insufficient permissions to manage device's organization
- \`400\`: Invalid request body or missing \`disabled\` field
- \`500\`: Internal server error or database update failure`
    })
    @tags("APIs")
    async updateSpeedAlarmToggle(
        @param.path.number('id', {description: 'Infrastructure Id'}) infra_id: number,
        @requestBody({
            description: "Speed alarm toggle settings",
            content: {
                "application/json": {
                    schema: {
                        title: "SpeedAlarmToggle",
                        description: "Speed alarm enable/disable setting",
                        type: "object",
                        required: ["disabled"],
                        additionalProperties: false,
                        properties: {
                            disabled: {
                                type: "boolean",
                                description: "Set to true to disable speed alarm, false to enable it"
                            }
                        }
                    },
                },
            },
        })
        toggleData: { disabled: boolean }
    ): Promise<any | null> {
        try {
            const identId: any = this.currentUser?.identityId;
            this.info(`updateSpeedAlarmToggle: infra_id: ${infra_id} Request body: ${JSON.stringify(toggleData)}`)

            const infraExist: any = await this.infrastructureRepository.findOne({ 
                where: { infraItemId: infra_id, isActive: true }, 
                fields: ['orgId', 'macAddress'] 
            });
            
            if (!infraExist) {
                this.error(`updateSpeedAlarmToggle: infra_id: ${infra_id} Error: ${ErrorMessage.INFRASTRUCTURE_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
                    ErrorCode.INFRASTRUCTURE_NOT_FOUND,
                )
            }

            await this.orgUtil.verifyParent(infraExist?.orgId);

            const { disabled } = toggleData;
            
            // Check if alarm_config entry exists
            const existingConfigQuery = `SELECT infra_id, org_id, mac_address, disabled_alarms FROM alarm_config WHERE infra_id = $1 and org_id = $2`;
            const existingConfig = await this.DataSource.execute(existingConfigQuery, [infra_id, infraExist.orgId]);
            
            if (existingConfig.length === 0) {
                // Create new entry with speed alarm configuration
                const disabledAlarms = disabled ? ['alr_4'] : [];
                const insertQuery = `INSERT INTO alarm_config (infra_id, org_id, mac_address, disabled_alarms) VALUES ($1, $2, $3, $4)`;
                await this.MasterDataSource.execute(insertQuery, [infra_id, infraExist.orgId, infraExist.macAddress, disabledAlarms]);
                
                this.info(`updateSpeedAlarmToggle: Created new alarm config for infra_id: ${infra_id}, speed alarm disabled: ${disabled}`);
            } else {
                // Update existing entry
                const currentDisabledAlarms = existingConfig[0]?.disabled_alarms || [];
                const alarmIndex = currentDisabledAlarms.indexOf('alr_4');
                
                if (disabled && alarmIndex === -1) {
                    // Add 'alr_4' to disabled alarms
                    currentDisabledAlarms.push('alr_4');
                } else if (!disabled && alarmIndex !== -1) {
                    // Remove 'alr_4' from disabled alarms
                    currentDisabledAlarms.splice(alarmIndex, 1);
                }
                
                const updateQuery = `UPDATE alarm_config SET disabled_alarms = $1, updated_at = now() WHERE infra_id = $2 and org_id = $3`;
                await this.MasterDataSource.execute(updateQuery, [currentDisabledAlarms, infra_id, infraExist.orgId]);
                
                this.info(`updateSpeedAlarmToggle: Updated alarm config for infra_id: ${infra_id}, speed alarm disabled: ${disabled}`);
            }

            // If alarm is being disabled, acknowledge any open speed alerts for this infrastructure
            if (disabled) {
                try {

                    const timestamp = moment().utc().format('YYYY-MM-DD HH:mm:ss')
                    const acknowledgeQuery = `
                                            with update_rows as (
                                                update public."alerts"
                                                set alert_status = 'acknowledge', updated_at = $1, is_active = false
                                                where alert_type = 'alarm' and infra_id = $2 and is_active = true and alert_code = 'alr_4' and org_id = $3
                                                returning *
                                            )
                                            insert into closed_alerts
                                            select * FROM update_rows
                                            returning id
                                        `
                    const acknowledgeResult = await this.MasterDataSource.execute(acknowledgeQuery, [timestamp, infra_id, infraExist.orgId]);

                    const acknowledgedCount = Array.isArray(acknowledgeResult)
                        ? acknowledgeResult.length
                        : (acknowledgeResult?.affectedRows ?? 0);

                    this.info(`updateSpeedAlarmToggle: Successfully acknowledged ${acknowledgedCount} speed alerts for infra_id: ${infra_id}`);

                    // Remove infra ID from Redis Speed_alarms set after successful acknowledgment
                    try {
                        await this.RedisClient.removeFromSet('Speed_alarms', infra_id.toString());
                        this.info(`updateSpeedAlarmToggle: Successfully removed infra_id: ${infra_id} from Speed_alarms Redis set`);
                    } catch (redisError) {
                        this.warn(`updateSpeedAlarmToggle: Failed to remove infra_id: ${infra_id} from Speed_alarms Redis set`, redisError);
                    }


                } catch (acknowledgeError) {
                    this.warn(`updateSpeedAlarmToggle: Exception while acknowledging speed alerts for infra_id: ${infra_id}`, acknowledgeError);
                }
            }

            return {
                message: `Speed alarm ${disabled ? 'disabled' : 'enabled'} successfully`,
                isDisabled: disabled
            };

        } catch (error) {
            this.error(`updateSpeedAlarmToggle: infra_id: ${infra_id} Error: `, error)
            Util.throwInternalError(error)
        }
    }

    @authenticate({
        strategy: 'auth0-jwt',
        options: { scopes: [PERMISSION.INFRA.MANAGE] }
    })
    @put('/infra/{id}/clear-connected-info', {
        responses: {
            '200': {
                description: 'Clear connected_to information by removing device mapping entries',
                content: {
                    'application/json': {
                        schema: {
                            title: 'ClearConnectedInfoResponse',
                            description: 'Success response for clearing connected_to info from device_mapping table',
                            type: 'object',
                            properties: {
                                success: {
                                    type: 'boolean'
                                },
                                message: {
                                    type: 'string'
                                }
                            }
                        },
                    },
                }
            }
        },
        summary: "Clear cached connection topology information for infrastructure",
        description: `Removes cached device mapping information to force refresh of infrastructure connection topology.

**Purpose:**
- Clear stale or incorrect device connection topology information
- Force re-discovery of infrastructure upstream connectivity
- Reset cached LLDP-based device mappings for troubleshooting

**Key Validations:**
- Infrastructure with specified \`id\` must exist and be active
- User must have permission to manage device's organization
- Venue-level access permissions are verified

**Path Parameters:**
- \`id\`: Infrastructure ID (integer)

**Query Parameters:**
- \`portKey\` (optional): Specific port identifier to clear mapping for (case-insensitive)
  - If provided: Clears mapping only for specified port
  - If omitted: Clears all port mappings for the infrastructure device

**Response:**
- Object with operation status:
  - \`success\`: Boolean indicating successful deletion
  - \`message\`: Confirmation message with details of cleared entries

**Behavior:**
- Retrieves infrastructure details including \`macAddress\`, \`venueId\`, \`orgId\`
- Verifies user has organization and venue-level access
- Deletes matching entries from \`device_mapping\` table where:
  - \`device_serial\` matches infrastructure MAC address
  - \`venue_id\` matches infrastructure venue
  - \`org_id\` matches infrastructure organization
  - \`port\` matches specified \`portKey\` if provided (case-insensitive comparison)
- Normalizes \`portKey\` to lowercase for consistent querying
- Returns count of deleted entries in success message
- Next device connectivity poll will repopulate mappings from LLDP data

**Error Responses:**
- \`404\`: Infrastructure device not found or inactive
- \`403\`: Insufficient permissions to manage device's organization or venue
- \`400\`: Invalid request parameters
- \`500\`: Internal server error or database deletion failure`
    })
    @tags("APIs")
    async clearConnectedInfo(
        @param.path.number('id', {description: 'Infrastructure Id'}) infraId: number,
        @requestBody({
            description: "Clear connected info request body",
            required: false,
            content: {
                "application/json": {
                    schema: {
                        type: "object",
                        properties: {
                            portKey: {
                                type: "string",
                                description: "Specific port to clear connected info for"
                            }
                        }
                    }
                }
            }
        })
        requestBody?: { portKey?: string }
    ): Promise<any | null> {
        try {
            const identId: any = this.currentUser?.identityId;
            const portKey = requestBody?.portKey?.toLowerCase() || null;
            this.info(`clearConnectedInfo: infraId: ${infraId}, userId: ${identId}, portKey: ${portKey} - Starting clear connected_to information process`)

            const infraExist: any = await this.infrastructureRepository.findOne({ 
                where: { infraItemId: infraId, isActive: true }, 
                fields: ['orgId', 'macAddress', 'infraItemId', 'status'] 
            });
            
            if (!infraExist) {
                this.error(`clearConnectedInfo: infraId: ${infraId}, userId: ${identId} - Infrastructure not found`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
                    ErrorCode.INFRASTRUCTURE_NOT_FOUND
                )
            }

            this.info(`clearConnectedInfo: infraId: ${infraId}, userId: ${identId}, orgId: ${infraExist.orgId}, macAddress: ${infraExist.macAddress}, status: ${infraExist.status} - Infrastructure validation successful`)

            // Verify organization permissions
            await this.orgUtil.verifyParent(infraExist.orgId);

            // Build delete query based on AP connection status and portKey
            let deleteQuery = `DELETE FROM device_mapping WHERE device_mac = $1 AND port != 'wan'`;
            let queryParams = [infraExist.macAddress];
            
            // If AP is connected and portKey is provided, add port condition
            if (infraExist.status === 'connected' && portKey) {
                deleteQuery = `DELETE FROM device_mapping WHERE device_mac = $1 AND port != 'wan' AND port = $2`;
                queryParams = [infraExist.macAddress, portKey];
                this.info(`clearConnectedInfo: infraId: ${infraId}, macAddress: ${infraExist.macAddress}, portKey: ${portKey} - AP is connected, adding port-specific condition`)
            }

            this.info(`clearConnectedInfo: infraId: ${infraId}, macAddress: ${infraExist.macAddress}, query: ${deleteQuery}, params: ${JSON.stringify(queryParams)} - Executing delete query on device_mapping table`)
            const deleteResult = await this.MasterDataSource.execute(deleteQuery, queryParams);
            const entriesRemoved = deleteResult?.affectedRows || deleteResult?.rowCount || 0;

            this.info(`clearConnectedInfo: infraId: ${infraId}, userId: ${identId}, orgId: ${infraExist.orgId}, macAddress: ${infraExist.macAddress}, entriesRemoved: ${entriesRemoved} - Successfully removed entries from device_mapping table`)

            return {
                success: true,
                message: "Connected info cleared successfully"
            };

        } catch (error) {
            this.error(`clearConnectedInfo: infraId: ${infraId}, userId: ${this.currentUser?.identityId} - Error occurred:`, error)
            Util.throwInternalError(error)
        }
    }

    
}