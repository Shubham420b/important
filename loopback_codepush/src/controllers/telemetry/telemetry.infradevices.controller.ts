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
    @get('/infra/venue/{id}')
    @tags("APIs")
    @response(200, {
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
    )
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
    @get('/infra/organization/{id}')
    @tags("APIs")
    @response(200, {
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
    )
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
      @get('/organization/{id}/dashboard/infras')
      @tags("APIs")
      @response(200, {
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
      )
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
                    infraTypeListQuery = `and infra.infra_type_id in(${requiredInfraType.join(',')})`
                }

                var requiredInfraStatus: any = Util.toArray(status, false)
                if (requiredInfraStatus?.length) {
                    requiredInfraStatus = requiredInfraStatus.map((element: string) => {
                        element = element.toLowerCase();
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
                    macAddressQuery = `and infra.mac_address in(${requiredInfraSerial.map((it:any) => `'${it}'`).join(',')})`
                }

                var orglist: any = Util.toArray(orgIds)
                if (orglist?.length) {
                    orgIdsListQuery = `and infra.org_id in(${orglist.join(',')})`
                }

                var requiredOperations: any = Util.toArray(operations, false)
                if (requiredOperations?.length) {
                    operationsfilterQuery = `where (${requiredOperations.map((it: string) => ` ${it} is true `).join(' or ')})`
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

                var requiredTasks: any = Util.toArray(tasks, false)
                if (requiredTasks?.length) {
                    tasksfilterQuery = `and (
                        ${requiredTasks.map((it: string) => {
                            if(it.includes(" ")) {
                                it = it.split(" ")[1]; return ` ${it} is false `;
                            } else {
                                return ` ${it} is true `;  
                            }
                        }).join(' or ')})`
                }
            }

            if(venueIds) {
                var venuelist: any = Util.toArray(venueIds)
                if (venuelist?.length) {
                    venueIdsListQuery = `and infra.venue_id in(${venuelist.join(',')})`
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
                var venuesQuery: any = await this.DataSource.execute(`select array_agg(venue_id) as venues from "Venue" where is_active = true and org_id = ${id}`)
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
    @get('/organization/{id}/dashboard/infras/count')
    @tags("APIs")
    @response(200, {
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
    )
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
                infraTypeListQuery = `and infra.infra_type_id in(${requiredInfraType.join(',')})`
            }

            var venuelist: any = Util.toArray(venueIds)
            if (venuelist?.length) {
                venueIdsListQuery = `and infra.venue_id in(${venuelist.join(',')})`
            }

            var requiredInfraStatus: any = Util.toArray(status, false)
            if (requiredInfraStatus?.length) {
                requiredInfraStatus = requiredInfraStatus.map((element: string) => {
                    element = element.toLowerCase();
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
                macAddressQuery = `and infra.mac_address in(${requiredInfraSerial.map((it:any) => `'${it}'`).join(',')})`
            }

            var orglist: any = Util.toArray(orgIds)
            if (orglist?.length) {
                orgIdsListQuery = `and infra.org_id in(${orglist.join(',')})`
            }

            var requiredOperations: any = Util.toArray(operations, false)
            if (requiredOperations?.length) {
                operationsfilterQuery = `where (${requiredOperations.map((it: string) => ` ${it} is true `).join(' or ')})`
            }

            var requiredVersion: any = Util.toArray(firmwareVersion, false)
            if (requiredVersion?.length) {
                var orgArray = orgRes?.children;
                orgArray?.push(id);
                const versionfilter = await this.apiClient.interMicroServiceCall({method: 'GET', url: `${process.env.FIRMWARE_URL}/firmware/upgrade/org/${id}/infras?firmwareVersion=${requiredVersion.join(',')}&&orgs=${orgArray?.join(',')}`});
                const venuewithVersions = versionfilter?.data ? versionfilter?.data : []
                versionfilterQuery = venuewithVersions.length ? ` and infra.infra_item_id in(${venuewithVersions.join()})` : ''
            }

            var requiredTasks: any = Util.toArray(tasks, false)
            if (requiredTasks?.length) {
                tasksfilterQuery = `and (
                    ${requiredTasks.map((it: string) => {
                        if(it.includes(" ")) {
                            it = it.split(" ")[1]; return ` ${it} is false `;
                        } else {
                            return ` ${it} is true `;  
                        }
                    }).join(' or ')})`
            }

            if (orgRes?.orgTypeId == 2) {
                orglistQuery = `  org_list as (select unnest(children) as org_id from "Organization" where org_id = ${id} and is_active = true),`
            } else {
                orglistQuery = `  org_list as (select unnest(array_cat(children, array[org_id])) as org_id from "Organization" where org_id = ${id} and is_active = true),`
            }

            if(this.currentUser.permissionId == id && this.currentUser.allVenues == true && this.currentUser.isAdmin == false && this.currentUser.orgTypeId != 2) {
                var venuesQuery: any = await this.DataSource.execute(`select array_agg(venue_id) as venues from "Venue" where is_active = true and org_id = ${id}`)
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
    @get('/infrastructure/{macAddress}')
    @tags("APIs")
    @response(200, {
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
    )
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
    @get('/infra/{id}/details')
    @tags("APIs")
    @response(200, {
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
    )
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
    @get('/infrastructure/{macAddress}/port-statistics')
    @tags("APIs")
    @response(200, {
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
    )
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
            schema: { type: 'integer', minLength: 1, enum: [5, 30, 60, 1440] },
        })
        interval: number,
        @param({
            name: 'orgId',
            in: 'query',
            description: `Infrastructure's Org Id`,
            required: true,
            schema: { type: 'integer', minLength: 1 },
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
            let infraStats = await this.DataSource.execute(`select * from "infra_stats_realtime" where device_serial = '${macAddress}' and venue_id = ${infra?.venueId} and org_id = ${infra?.orgId}`);
            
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
    @get('/infrastructure/{macAddress}/port/traffic')
    @tags("APIs")
    @response(200, {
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
    )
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
            schema: { type: 'integer', minLength: 1, enum: [30, 60, 1440] },
        })
        interval: number,
        @param({
            name: 'orgId',
            in: 'query',
            description: `Infrastructure's Org Id`,
            required: true,
            schema: { type: 'integer', minLength: 1 },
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

            let query = await this.infraGraphQuery.getInfraPortNetworkTraffic(macAddress, port, orgId, interval, startDate, endDate,tableName)
            let res = await this.DataSource.execute(query)
            res = interval == 1440 ? Util.add30minutesToLabel(res) : Util.add5minutesToLabel(res) 
            return res
        } catch (error: any) {
            this.error(` infraPortTraffic: Error: `,error)
            Util.throwInternalError(error)
        }
    }

    @authenticate({
        strategy: 'auth0-jwt',
        options: { scopes: [PERMISSION.INFRA.VIEW] }
    })
    @get('/infrastructure/{macAddress}/port/packet-drop')
    @tags("APIs")
    @response(200, {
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
    )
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
            schema: { type: 'integer', minLength: 1, enum: [30, 60, 1440] },
        })
        interval: number,
        @param({
            name: 'orgId',
            in: 'query',
            description: `Infrastructure's Org Id`,
            required: true,
            schema: { type: 'integer', minLength: 1 },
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

            let query = await this.infraGraphQuery.getInfraPortPacketDropped(macAddress, port, orgId, interval, startDate, endDate, tableName)
            let res = await this.DataSource.execute(query)
            res = interval == 1440 ? Util.add30minutesToLabel(res) : Util.add5minutesToLabel(res) 
            return res
        } catch (error: any) {
            this.error(` infraPortDropped: Error: `,error)
            Util.throwInternalError(error)
        }
    }

    @authenticate({
        strategy: 'auth0-jwt',
        options: { scopes: [PERMISSION.INFRA.VIEW] }
    })
    @get('/infrastructure/{macAddress}/port/packets')
    @tags("APIs")
    @response(200, {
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
    )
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
            schema: { type: 'integer', minLength: 1, enum: [30, 60, 1440] },
        })
        interval: number,
        @param({
            name: 'orgId',
            in: 'query',
            description: `Infrastructure's Org Id`,
            required: true,
            schema: { type: 'integer', minLength: 1 },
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

            let query = await this.infraGraphQuery.getInfraPortPackets(macAddress, port, orgId, interval, startDate, endDate, tableName)
            let res = await this.DataSource.execute(query)
            res = interval == 1440 ? Util.add30minutesToLabel(res) : Util.add5minutesToLabel(res) 
            return res
        } catch (error: any) {
            this.error(` infraPortPackets: Error: `,error)
            Util.throwInternalError(error)
        }
    }

    @authenticate({
        strategy: 'auth0-jwt',
        options: { scopes: [PERMISSION.INFRA.VIEW] }
    })
    @get('/infrastructure/{macAddress}/port/error')
    @tags("APIs")
    @response(200, {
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
    )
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
            schema: { type: 'integer', minLength: 1, enum: [30, 60, 1440] },
        })
        interval: number,
        @param({
            name: 'orgId',
            in: 'query',
            description: `Infrastructure's Org Id`,
            required: true,
            schema: { type: 'integer', minLength: 1 },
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

            let query = await this.infraGraphQuery.getInfraPortError(macAddress, port, orgId, interval, startDate, endDate, tableName)
            let res = await this.DataSource.execute(query)
            res = interval == 1440 ? Util.add30minutesToLabel(res) : Util.add5minutesToLabel(res) 
            return res
        } catch (error: any) {
            this.error(` infraPortError: Error: `,error)
            Util.throwInternalError(error)
        }
    }

    @authenticate({
        strategy: 'auth0-jwt',
        options: { scopes: [PERMISSION.INFRA.VIEW] }
    })
    @get('/infrastructure/{macAddress}/radio-statistics')
    @tags("APIs")
    @response(200, {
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
    )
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
            schema: { type: 'integer', minLength: 1 },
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
    @get('/infra/{id}/logs')
    @tags("APIs")
    @response(200, {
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
    })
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
    @get('/infra/{id}/poe')
    @tags("APIs")
    @response(200, {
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
    })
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
    @post('/infra-uplink-info')
    @response(200, {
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
    @get('/infra/{id}/speed-alarm')
    @tags("APIs")
    @response(200, {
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
    })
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
    @put('/infra/{id}/speed-alarm')
    @tags("APIs")
    @response(200, {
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
    })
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
    @put('/infra/{id}/clear-connected-info')
    @tags("APIs")
    @response(200, {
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
    })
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