/*
- Telemtery Userdevice APIs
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
    del,
    get,
    oas,
    param,
    post,
    put,
    Request,
    requestBody,
    Response,
    response,
    RestBindings,
    tags
} from '@loopback/rest';

import {
    BaseLogger
} from '../../logging';

import {
    DbDataSource,
} from '../../datasources';

import {
    OrgUtility
} from '../../services/validateorg.service';

import {
    deviceUserdeviceProperty,
    orgUserdeviceProperty,
    venueUserdeviceProperty,
    userDeviceDetailsProperty,
    venueUserdeviceCountProperty,
    userDeviceCountProperty,
    venueIdQueryProperty,
    orgIdQueryProperty
} from '../properties'




import {
    InfrastructureRepository,
    VenueRepository,
    OrganizationRepository
} from '../../repositories';


import {
    graphTableSingleDaySuffix,
    freqOneDay,

} from '../../constants/string'

import moment = require('moment');
import { Base64 } from 'js-base64';
import { macQueryProperty, macAddressPathProperty } from '../../models';
import PromisePool from '@supercharge/promise-pool';
import path = require('path');
import { InfraGraphQueryBuilder, OrgGraphQueryBuilder, VenueGraphQueryBuilder } from '../../services/datagrid/graph-queries';
import { AWSBindings, CacheBindings, S3ClientHandler, TipBindings, TipRestAPI, TokenHandler } from '../../components';
import { OrgClientTrendCache } from '../../components/cache/services/org-client-trend-cache.service';
const fetch = require('node-fetch');
const { exec } = require('child_process');
const fs = require('fs');
const archiver = require('archiver');

const searchProperty: any = {
    name: 'search',
    in: 'query',
    required: false,
    description: 'Search by any field',
    schema: { type: 'string' }
}

export const offsetProperty: any = {
    name: 'offset',
    in: 'query',
    description: 'Offset',
    schema: { type: 'integer', minimum: 0, default: 0 }
}

export const limitProperty: any = {
    name: 'limit',
    in: 'query',
    description: 'Limit max',
    schema: { type: 'integer', minimum: 1, default: 10 }
}

const childrenProperty: any = {
    name: 'children',
    in: 'query',
    required: true,
    description: 'Boolean value to check if child entities need to include while aggregation',
    schema: { type: 'boolean' }
}



export const orderByProperty: any = {
    name: 'orderBy',
    in: 'query',
    description: 'Sort data by vendor, ssid, infra_display_name, venue_display_name, band',
    schema: {
        type: 'string',
        default: 'vendor',
        maxLength: 100,
        enum: ['vendor', 'ssid', 'infra_display_name', 'venue_display_name', 'band']
    }
}

export const networkFilterQueryProperty: any = {
    name: 'SSIDs',
    in: 'query',
    required: false,
    description: 'networkType must be comma seperated',
    schema: { type: 'string', maxLength: 100 }
}

export const venueFilterQueryProperty: any = {
    name: 'venueIDs',
    in: 'query',
    required: false,
    description: 'venueType must be comma seperated',
    schema: { type: 'string', maxLength: 100 }
}

export const bandFilterQueryProperty: any = {
    name: 'bandsType',
    in: 'query',
    required: false,
    description: 'BandType must be comma seperated',
    schema: { type: 'string', maxLength: 100 }
}

export class TelemetryUserDevicesController extends BaseLogger {
    constructor(
        @repository(InfrastructureRepository) public infrastructureRepository: InfrastructureRepository,
        @repository(VenueRepository) public venueRepository: VenueRepository,
        @repository(OrganizationRepository) public organizationRepository: OrganizationRepository,
        @inject(RestBindings.Http.REQUEST) protected req: Request,
        @inject('datasources.db') private DataSource: DbDataSource,
        @inject('services.org-service') private orgUtil: OrgUtility,
        @inject(RestBindings.Http.RESPONSE) protected response: Response,
        @inject(CacheBindings.ORG_CLIENT_TREND_CACHE) private orgClientTrendCache: OrgClientTrendCache,
        @inject('services.org-graph-query-builder') private orgGraphQuery: OrgGraphQueryBuilder,
        @inject('services.venue-graph-query-builder') private venueGraphQuery: VenueGraphQueryBuilder,
        @inject('services.infra-graph-query-builder') private infraGraphQuery: InfraGraphQueryBuilder,
        @inject(AuthenticationBindings.CURRENT_USER, { optional: true }) private currentUser: IdentityContext,
    ) {
        currentUser = currentUser || {}
        super({ method: currentUser.method, identifier: `${currentUser.tokenType} user:${currentUser?.identityId || 'unknown'}`, url: currentUser.url, os: currentUser.os, browser: currentUser.browser })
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

    // Infrastructure Userdevice API
    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.INFRA.VIEW, PERMISSION.INFRA_STATS.VIEW] } })
    @get('/userdevice/device/{macAddress}', {
        responses: {
            '200': {
                description: 'successful operation',
                content: {
                    'application/json': {
                        schema: {
                            title: 'InfrastructureUserdevice',
                            description: 'Userdevice trend for an infrastructure',
                            type: 'object',
                            properties: {
                                userdeviceTrend: {
                                    type: 'array',
                                    items: {
                                        type: 'object',
                                        properties: deviceUserdeviceProperty
                                    }
                                },
                                ...userDeviceCountProperty
                            }
                        },
                    },
                }
            }
        },
        summary: "Get client device connection trends by infrastructure MAC",
        description: `Retrieves historical and real-time user device connection trends for a specific infrastructure device.

**Purpose:**
- Fetch client device connection statistics for an access point identified by its \`macAddress\`
- Support both historical trend data and real-time connection counts

**Key Validations:**
- Validates \`macAddress\` format (12-character hexadecimal MAC address)
- Verifies infrastructure exists and is active
- Confirms organization access permissions for the infrastructure

**Query Parameters:**
- \`macAddress\`: MAC address of the access point (12-character hex format)
- \`startDate\`: Start date for historical data (optional, defaults to current date)
- \`endDate\`: End date for historical data (optional, defaults to current date)
- \`timezoneOffset\`: User's timezone offset for date processing
- \`historical_trend\`: Boolean flag - set to \`false\` to retrieve only real-time count, \`true\` for historical trend (default: \`true\`)
- \`realTime\`: Boolean flag for real-time data processing (default: \`false\`)

**Response:**
- Returns \`userdeviceTrend\` array with time-series connection data (empty if \`historical_trend\` is \`false\`)
- Returns \`connected\` object with current counts: \`all\`, \`wired\`, and \`wireless\` client counts
- For offline infrastructure, returns zero counts

**Behavior:**
- Aggregates data in 30-minute buckets for single-day queries
- For real-time queries, adds boundary data points at start and end times
- Automatically handles timezone offset for date calculations

**Error Responses:**
- \`400\`: Invalid MAC address format
- \`404\`: Infrastructure not found or inactive
- \`403\`: Insufficient permissions to access the organization
- \`500\`: Internal server error during data processing`
    })
    @tags("APIs")
    async getInfraUserDeviceCountData(
        @param.path.string('macAddress', { description: 'MAC Address of AP that need to be fetch' }) device_serial: string,
        @param.query.string('startDate', { required: false, description: 'Start date for data', schema: { type: 'string', format: 'date' } }) startDate: string,
        @param.query.string('endDate', { required: false, description: 'End date for data', schema: { type: 'string', format: 'date' } }) endDate: string,
        @param.query.string('timezoneOffset', { required: false, description: 'Timezone offset of user' }) timezone_Offset: string,
        @param.query.string('historical_trend', { required: false, description: 'Boolean to check if only realtime count is required', schema: { type: 'boolean' } }) historical_trend: boolean,
        @param.query.string('realTime', { required: false, description: 'Get realtime data', schema: { type: 'boolean', default: false } }) realTime: boolean,

    ): Promise<any | null> {
        const identId = this.currentUser?.identityId;
        try {
            let diffDays
            let currentUserQuery: string
            let graphDataQuery: any
            let responseObj = {} as any;
            let re = new RegExp("[0-9a-fA-F]{12}");

            if (historical_trend == false) {

            } else {
                historical_trend = true

            }
            let result = Util.processDatewithGraph(startDate || moment().format(), endDate || moment().format(), parseInt(timezone_Offset) || 0, true, realTime)
            startDate = result.startDate
            endDate = result.endDate
            diffDays = result.diffDays

            // Validating device serial
            if (!re.test(device_serial) || device_serial.length != 12) {
                this.error(`macAddress: ${device_serial} Error: ${ErrorMessage.INVALID_MAC_ADDRESS}}`)
                Util.throwCustomError(
                    400,
                    ErrorMessage.INVALID_MAC_ADDRESS,
                    ErrorCode.INVALID_MAC_ADDRESS
                )
            }


            // Validating if infrastructure exists for request device serial
            const infra_details = await this.infrastructureRepository.findOne({
                where: { macAddress: device_serial, isActive: true },
            });
            if (infra_details == null) {
                this.error(` macAddress: ${device_serial} Error: ${ErrorMessage.INFRASTRUCTURE_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
                    ErrorCode.INFRASTRUCTURE_NOT_FOUND,
                )
            }

            // Validating organization access
            let org_id: any = infra_details?.orgId
            let venue_id: any = infra_details?.venueId
            await this.orgUtil.verifyParent(org_id);
            const offlineValues = infra_details?.status == 'connected' ? [] : [{ 'all': 0, 'wireless': 0, 'wired': 0 }];
            // Latest userdevice data for infrastructure
            // currentUserQuery = 
            //     `
            //     with infra as (select mac_address from "Infrastructure" where mac_address = '${device_serial}' and is_active = true and status = 'connected')
            //     select case when ((select count(*) from infra) > 0)
            //     then ( select count(*)::int 
            //                         from device_realtime_clients_new 
            //                         where 
            //                     device_serial in (select mac_address from infra)
            //                     and  userdevice_status = 'connected')
            //     else 
            //         0
            //     end as all,
            //     case when ((select count(*) from infra) > 0)
            //     then ( select count(*)::int 
            //                         from device_realtime_clients_new 
            //                         where 
            //                     device_serial in (select mac_address from infra)
            //                     and  userdevice_status = 'connected' and client_type = 'wired')
            //     else 
            //         0
            //     end as wired,
            //     case when ((select count(*) from infra) > 0)
            //     then ( select count(*)::int 
            //                         from device_realtime_clients_new 
            //                         where 
            //                     device_serial in (select mac_address from infra)
            //                     and  userdevice_status = 'connected' and client_type = 'wireless')
            //     else 
            //         0
            //     end as wireless

            //     `
            currentUserQuery = `
            select count(*) filter (where client_type = 'wireless')::int as wireless,
            count(*) filter (where client_type = 'wired')::int as wired,
            count(*)::int as all
            from device_realtime_clients_new where device_serial = '${device_serial}' and userdevice_status = 'connected'
	  
            `

            if (!historical_trend) {
                let currentInfraResponse = offlineValues?.length ? offlineValues : await this.DataSource.execute(currentUserQuery)
                responseObj["userdeviceTrend"] = []
                responseObj["connected"] = currentInfraResponse[0] ? currentInfraResponse[0] : { "all": 0, "wired": 0, "wirless": 0 }

                return responseObj;
            }

            //let bucket_name = diffDays == 0 ? 'bucket_30_m' : 'bucket_1_d'
            let bucket_name = 'bucket_30_m'

            //let table_name =  diffDays == 0 ? `userdevice_count_${graphTableSingleDaySuffix}_infra` : `userdevice_count_${graphTableMultiDaySuffix}_infra`
            //let frequency =  diffDays == 0 ? freqOneDay : freqMultiDay
            let table_name = `userdevice_count_${graphTableSingleDaySuffix}_infra`
            let frequency = freqOneDay

            let params = { diffDays, frequency, bucket_name, table_name, startDate, endDate, device_serial, timezone_Offset, org_id, venue_id };

            if (diffDays == 0) {  // Fetch bi-hourly aggregated statistics for userdevices connection
                graphDataQuery = realTime ?
                    `
                    select * from( select timestamp as label,count(*)::integer as device_count 
                        from device_connected_clients
                            where   device_serial = '${device_serial}' and org_id = ${org_id} and venue_id = ${venue_id} and
                                    timestamp >= '${startDate}' and timestamp <= '${endDate}' and
                                    userdevice_status = 'connected'
                                    group by timestamp) data order by label

                    `
                    :
                    this.infraGraphQuery.getUserdeviceTrendForInfra(params)
                //console.log(graphDataQuery)

            } else {  // Fetch daily aggregated statistics for userdevices connection
                graphDataQuery = this.infraGraphQuery.getUserdeviceTrendForInfra(params)
            }
            //console.log(currentUserQuery)
            let res = await Promise.all([
                offlineValues?.length ? Promise.resolve(offlineValues) : this.DataSource.execute(currentUserQuery),
                this.DataSource.execute(graphDataQuery)
            ])
            let currentInfraResponse = res[0]
            responseObj["connected"] = currentInfraResponse[0] ? currentInfraResponse[0] : { "all": 0, "wired": 0, "wirless": 0 }

            let graphDataResponse = res[1]
            if (realTime) {
                const firstTime = new Date(startDate)
                const lastTime = new Date(endDate)
                if (!graphDataResponse.length) {
                    graphDataResponse = [{ label: firstTime, device_count: parseInt(currentInfraResponse[0].connected) }, { label: lastTime, device_count: parseInt(currentInfraResponse[0].connected) }]
                } else {

                    const firstValue = graphDataResponse.slice(0, 1)[0]
                    const lastValue = graphDataResponse.slice(-1)[0]

                    if (lastValue.label.getTime() < lastTime.getTime()) {
                        graphDataResponse.push({ label: lastTime, device_count: parseInt(currentInfraResponse[0].connected) })
                    }
                    if (firstValue.label.getTime() > firstTime.getTime()) {
                        graphDataResponse.unshift({ label: firstTime, device_count: 0 })
                    }
                }
            }
            responseObj["userdeviceTrend"] = diffDays == 0 ? Util.add30minutesToLabel(graphDataResponse) : graphDataResponse
            return responseObj;
        } catch (error) {
            this.error(` macAddress: ${device_serial} Error: `, error)
            Util.throwInternalError(error)
        }
    }



    // Venue Userdevice API
    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.VENUE.VIEW, PERMISSION.VENUE_STATS.VIEW] } })
    @get('/userdevice/venue/{id}', {
        responses: {
            '200': {
                description: 'successful operation',
                content: {
                    'application/json': {
                        schema: {
                            title: 'VenueUserdevice',
                            description: 'Userdevice trend for a venue',
                            type: 'object',
                            properties: {
                                userdeviceTrend: {
                                    type: 'array',
                                    items: {
                                        type: 'object',
                                        properties: venueUserdeviceProperty
                                    }
                                },
                                ...userDeviceCountProperty
                            }
                        },
                    },
                }
            }
        },
        summary: "Get client device connection trends for venue",
        description: `Retrieves historical and real-time user device connection trends for a specific venue.

**Purpose:**
- Fetch client device connection statistics aggregated at the venue level
- Support hierarchical queries that optionally include child venues

**Key Validations:**
- Verifies venue exists and is active
- Confirms organization access permissions for the venue's parent organization
- Validates date range parameters

**Path Parameters:**
- \`id\`: Venue ID for which to retrieve user device data

**Required Query Parameters:**
- \`startDate\`: Start date for historical data (ISO date format)
- \`endDate\`: End date for historical data (ISO date format)
- \`children\`: Boolean flag - set to \`true\` to include child venues in aggregation, \`false\` for only the specified venue
- \`timezoneOffset\`: User's timezone offset for date processing

**Optional Query Parameters:**
- \`historical_trend\`: Boolean flag - set to \`false\` to retrieve only real-time count, \`true\` for historical trend (default: \`true\`)

**Response:**
- Returns \`userdeviceTrend\` array with time-series connection data (empty if \`historical_trend\` is \`false\`)
- Returns \`connected\` integer representing current connected client count

**Behavior:**
- When \`children\` is \`true\`, recursively includes all descendant venues in the aggregation
- Aggregates data from all active infrastructure devices at the venue(s)
- Uses 30-minute bucketing for single-day queries

**Error Responses:**
- \`404\`: Venue not found or inactive
- \`403\`: Insufficient permissions to access the organization
- \`500\`: Internal server error during data processing`
    })
    @tags("APIs")
    async getVenueUserDeviceHistoryData(
        @param.path.number('id', { description: 'ID of venue that need to be fetch' }) venue_id: number,
        @param.query.string('startDate', { required: true, description: 'Start date for data', schema: { type: 'string', format: 'date' } }) startDate: string,
        @param.query.string('endDate', { required: true, description: 'End date for data', schema: { type: 'string', format: 'date' } }) endDate: string,
        @param.query.boolean('children', { required: true, description: 'Set if child venues should be included or not' }) children: boolean,
        @param.query.string('timezoneOffset', { required: true, description: 'Timezone offset of user' }) timezone_Offset: string,
        @param.query.string('historical_trend', { required: false, description: 'Boolean to check if only realtime count is required' }) historical_trend: boolean

    ): Promise<any | null> {
        const identId = this.currentUser?.identityId;
        try {
            let diffDays
            let responseObj = {} as any;
            let currentUserQuery: string
            let result = Util.processDatewithGraph(startDate, endDate, parseInt(timezone_Offset) || 0, true)
            startDate = result.startDate
            endDate = result.endDate
            diffDays = result.diffDays

            historical_trend = historical_trend ? historical_trend : true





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

            // Latest userdevice data for venue
            if (children) {
                currentUserQuery =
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
    
                infra as (select mac_address from "Infrastructure" where venue_id in(select venue_id from venue_list) and is_active = true and status = 'connected')

                select case when ((select count(*) from infra) > 0)
                    then ( select count(*) 
                                        from device_realtime_clients_new  
                                        where 
                                    device_serial in (select mac_address from infra)
                                    and  userdevice_status = 'connected')
                    else 
                        0
                end as connected
                `
            } else {
                currentUserQuery =

                    `
                with infra as (select mac_address from "Infrastructure" where venue_id = '${venue_id}' and is_active = true and status = 'connected')

                select case when ((select count(*) from infra) > 0)
                    then ( select count(*) 
                                        from device_realtime_clients_new  
                                        where 
                                    device_serial in (select mac_address from infra)
                                    and  userdevice_status = 'connected')
                    else 
                        0
                end as connected
                `
            }


            if (!historical_trend) {
                let currentInfraResponse = await this.DataSource.execute(currentUserQuery)
                responseObj["userdeviceTrend"] = []
                responseObj["connected"] = parseInt(currentInfraResponse[0].connected)

                return responseObj;
            }

            //let bucket_name = diffDays == 0 ? 'bucket_30_m' : 'bucket_1_d'
            let bucket_name = 'bucket_30_m'

            //let table_name =  diffDays == 0 ? `userdevice_count_${graphTableSingleDaySuffix}_venue` : `userdevice_count_${graphTableMultiDaySuffix}_venue`
            let table_name = `userdevice_count_${graphTableSingleDaySuffix}_venue`

            // let frequency =  diffDays == 0 ? freqOneDay : freqMultiDay
            let frequency = freqOneDay

            let graphDataQuery = this.venueGraphQuery.getUserdeviceTrendForVenue({ diffDays, children, venue_id, frequency, bucket_name, table_name, startDate, endDate, timezone_Offset })

            let res = await Promise.all([
                this.DataSource.execute(currentUserQuery),
                this.DataSource.execute(graphDataQuery)
            ])
            let currentInfraResponse = res[0]
            responseObj["connected"] = parseInt(currentInfraResponse[0].connected)

            let graphDataResponse = res[1]
            responseObj["userdeviceTrend"] = diffDays == 0 ? Util.add30minutesToLabel(graphDataResponse) : graphDataResponse


            return responseObj;
        } catch (error) {
            this.error(` venueID: ${venue_id} includesChildren: ${children} Error: `, error)
            Util.throwInternalError(error)
        }
    }



    // Organization Userdevice API
    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.DEVICE.VIEW], checkForVenue: true } })
    @get('/userdevice/organization/{id}', {
        responses: {
            '200': {
                description: 'successful operation',
                content: {
                    'application/json': {
                        schema: {
                            title: 'OrganizationUserdevice',
                            description: 'Userdevice trend for an organization',
                            type: 'object',
                            properties: {
                                userdeviceTrend: {
                                    type: 'array',
                                    items: {
                                        type: 'object',
                                        properties: orgUserdeviceProperty
                                    }
                                },
                                ...userDeviceCountProperty
                            }
                        },
                    },
                }
            }
        },
        summary: "Get client device connection trends for organization",
        description: `Retrieves historical user device connection trends for a specific organization using cached data.

**Purpose:**
- Fetch client device connection statistics aggregated at the organization level
- Leverage cached trend data for improved performance
- Support hierarchical queries that optionally include child organizations

**Key Validations:**
- Verifies organization exists and is active
- Confirms organization access permissions
- Validates date range parameters

**Path Parameters:**
- \`id\`: Organization ID for which to retrieve user device data

**Required Query Parameters:**
- \`startDate\`: Start date for historical data (ISO date format)
- \`endDate\`: End date for historical data (ISO date format)
- \`children\`: Boolean flag - set to \`true\` to include child organizations in aggregation, \`false\` for only the specified organization
- \`timezoneOffset\`: User's timezone offset for date processing

**Optional Query Parameters:**
- \`historical_trend\`: Boolean flag - set to \`false\` to retrieve only real-time count, \`true\` for historical trend (default: \`true\`)

**Response:**
- Returns \`userdeviceTrend\` array with time-series connection data retrieved from cache

**Behavior:**
- Retrieves data from \`orgClientTrendCache\` for optimized performance
- When \`children\` is \`true\`, includes all descendant organizations in the aggregation
- Automatically handles date range and timezone processing

**Error Responses:**
- \`404\`: Organization not found or inactive
- \`403\`: Insufficient permissions to access the organization or venue-level restrictions apply
- \`500\`: Internal server error during cache retrieval or data processing`
    })
    @tags("APIs")
    async getOrgUserDeviceCountData(
        @param.path.number('id', { description: 'ID of organization that need to be fetch' }) org_id: number,
        @param.query.string('startDate', { required: true, description: 'Start date for data', schema: { type: 'string', format: 'date' } }) startDate: string,
        @param.query.string('endDate', { required: true, description: 'End date for data', schema: { type: 'string', format: 'date' } }) endDate: string,
        @param.query.boolean('children', { required: true, description: 'Set if child organizations should be included or not' }) children: boolean,
        @param.query.string('timezoneOffset', { required: true, description: 'Timezone offset of user' }) timezone_Offset: string,
        @param.query.string('historical_trend', { required: false, description: 'Boolean to check if only realtime count is required' }) historical_trend: boolean

    ): Promise<any | null> {
        const identId = this.currentUser?.identityId;
        try {
            let diffDays
            let currentUserQuery: string
            let responseObj = {} as any;
            let result = Util.processDatewithGraph(startDate, endDate, parseInt(timezone_Offset) || 0, true)
            startDate = result.startDate
            endDate = result.endDate
            diffDays = result.diffDays

            historical_trend = historical_trend ? historical_trend : true



            // Validating if organization exists for request id
            const org_details = await this.organizationRepository.findOne({
                where: { orgId: org_id, isActive: true },
            });
            if (org_details == null) {
                this.error(` orgID: ${org_id} Error: ${ErrorMessage.ORGANIZATION_NOT_FOUND}`)

                Util.throwCustomError(
                    404,
                    ErrorMessage.ORGANIZATION_NOT_FOUND,
                    ErrorCode.ORGANIZATION_NOT_FOUND,
                )
            }

            // Validating organization access
            const validateOrg = await this.orgUtil.verifyParent(org_id);
            let graphDataInfraResponse = await this.orgClientTrendCache.get(org_id, diffDays, children, startDate, endDate)
            responseObj["userdeviceTrend"] = graphDataInfraResponse
            return responseObj;
            // Latest userdevice data for organization
            // if (children) {
            //     currentUserQuery =
            //         // `
            //         //     with recursive org_list as (
            //         //         select org_id, parent_org_id from public."Organization" where org_id = ${org_id} and is_active = true
            //         //         union all
            //         //         select org_table.org_id, org_table.parent_org_id from public."Organization" as org_table inner join org_list on (
            //         //             org_list.org_id = org_table.parent_org_id and is_active = true
            //         //         ) 
            //         //     ),
            //         `
            //         with org_list as (
            //           select unnest(children) as org_id from public."Organization" where org_id = ${org_id} and is_active = true
            //           union
            //           select ${org_id} as org_id
            //         ),
        
            //         infra as (select mac_address from "Infrastructure" where org_id in(select org_id from org_list) and is_active = true and status = 'connected')

            //         select case when ((select count(*) from infra) > 0)
            //             then ( select count(*) 
            //                                 from device_realtime_clients_new  
            //                                 where 
            //                             device_serial in (select mac_address from infra)
            //                             and  userdevice_status = 'connected')
            //             else 
            //                 0
            //         end as connected
            //         `
            // } else {
            //     currentUserQuery =
            //         `
            //     with infra as (select mac_address from "Infrastructure" where org_id = '${org_id}' and is_active = true and status = 'connected')

            //     select case when ((select count(*) from infra) > 0)
            //         then ( select count(*) 
            //                             from device_realtime_clients_new  
            //                             where 
            //                         device_serial in (select mac_address from infra)
            //                         and  userdevice_status = 'connected')
            //         else 
            //             0
            //     end as connected
            //     `
            // }


            // if (!historical_trend) {
            //     let currentInfraResponse = await this.DataSource.execute(currentUserQuery)
            //     responseObj["userdeviceTrend"] = []
            //     responseObj["connected"] = parseInt(currentInfraResponse[0].connected)

            //     return responseObj;
            // }

        //     //let bucket_name = diffDays == 0 ? 'bucket_30_m' : 'bucket_1_d'
        //     let bucket_name = 'bucket_30_m'

        //     //let table_name =  diffDays == 0 ? `userdevice_count_${graphTableSingleDaySuffix}_org` : `userdevice_count_${graphTableMultiDaySuffix}_org`
        //     let table_name = `userdevice_count_${graphTableSingleDaySuffix}_org`
        //     //userdevice_count_30_m_org

        //     //let frequency =  diffDays == 0 ? freqOneDay : freqMultiDay
        //     let frequency = freqOneDay

        //     let graphDataQuery = this.orgGraphQuery.getUserdeviceTrendForOrg({ diffDays, children, org_id, bucket_name, startDate, endDate, frequency, table_name, timezone_Offset })
        //     //console.log(graphDataQuery)
        //     let res = await Promise.all([
        //      //   this.DataSource.execute(currentUserQuery),
        //         this.DataSource.execute(graphDataQuery)
        //     ])
        //    // let currentInfraResponse = res[0]
        //     let graphDataResponse = diffDays == 0 ? Util.add30minutesToLabel(res[0]) : res[0]

           // responseObj["connected"] = parseInt(currentInfraResponse[0].connected)
//            responseObj["userdeviceTrend"] = graphDataResponse;
            return responseObj;
        } catch (error) {
            this.error(` orgID: ${org_id} includesChildren: ${children} Error: `, error)
            Util.throwInternalError(error)
        }
    }


    // Userdevice Details API
    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.DEVICE.VIEW], checkForVenue: true } })
    @get('/userdevice/{mac}', {
        responses: {
            '200': {
                description: 'successful operation',
                content: {
                    'application/json': {
                        schema: {
                            title: 'Userdevice',
                            description: 'Userdevice details for a MAC',
                            type: 'object',
                            properties: {
                                ...userDeviceDetailsProperty
                            }
                        },
                    }
                },
            }
        },
        summary: "Get detailed information for a specific client device",
        description: `Retrieves comprehensive details about a user device identified by its MAC address.

**Purpose:**
- Fetch detailed connection and configuration information for a specific client device
- Provide network diagnostics data including IP addresses, signal strength, and connection metadata

**Key Validations:**
- Validates MAC address format (standard colon-separated format: \`XX:XX:XX:XX:XX:XX\`)
- Verifies venue-level access permissions for the device's associated venue
- Enforces venue restrictions based on user permissions

**Path Parameters:**
- \`mac\`: MAC address of the client device in colon-separated format

**Required Query Parameters:**
- \`org_id\`: Organization ID context for permission validation

**Response:**
- Returns object containing: \`mac\`, \`device_serial\` (connected AP), \`ipv4_address\`, \`ipv6_address\`, \`venue_id\`, \`vendor\`, \`ssid\`, \`channel\`, \`band\`, \`rssi\` (signal strength), \`connected_time\`, \`last_reported_time\`, and \`client_name\` (if available)
- Includes user-defined \`client_name\` from \`userdevice_lookup\` table if previously set

**Behavior:**
- Applies venue-level permission filtering based on user's allowed/restricted venue lists
- If user has specific venue permissions, only returns devices in permitted venues
- If user has all-venues access, excludes devices in explicitly restricted venues
- Returns \`'-'\` for unavailable fields like \`ssid\`, \`channel\`, or \`band\`

**Error Responses:**
- \`400\`: Invalid MAC address format
- \`404\`: MAC address not found or device not in permitted venues
- \`403\`: Insufficient permissions to access the organization or venue
- \`500\`: Internal server error during query execution`
    })
    @tags("APIs")
    async getUserDeviceData(
        @param.path.string('mac', { required: true, description: 'MAC of userdevice that need to be fetch' }) mac: string,
        @param.query.number('org_id', { required: true, description: 'ID of organization' }) org_id: number,
    ): Promise<any | null> {
        const identId = this.currentUser?.identityId;
        try {
            let userDeviceQuery: string
            let responseObj = {} as any;
            let re = new RegExp("^[a-fA-F0-9]{2}(:[a-fA-F0-9]{2}){5}$");

            // Validating MAC address
            if (!re.test(mac.toLowerCase())) {
                this.error(`MAC:  ${mac} Error: ${ErrorMessage.INVALID_MAC_ADDRESS}}`)
                Util.throwCustomError(
                    400,
                    ErrorMessage.INVALID_MAC_ADDRESS,
                    ErrorCode.INVALID_MAC_ADDRESS
                )
            }

            //Validating venue access
            let checkVenue: boolean = true

            try {
                this.orgUtil.verifyVenueLevel({ sessionId: org_id })
            } catch (e) {
                if (this.currentUser.permissionId != org_id) throw e
                checkVenue = false
            }

            let allowedVenueListQuery = ''
            let restrictedVenueListQuery = ''
            //Gathering allowed venue list

            if (this.currentUser.permissionId == org_id && (this.currentUser.allVenues == false) || checkVenue == false) {
                let allowedVenues = this.currentUser.venues
                let permittedVenues: any = []
                allowedVenues?.map((ele: any) => {
                    if (!ele.permissions.length || ele.permissions.includes("1:device") || ele.permissions.includes("4:device")) {
                        permittedVenues.push(ele.venueId)
                    }
                })
                if (permittedVenues.length) {
                    let allowedVenueList = permittedVenues.join(',')
                    allowedVenueListQuery = `and connected_devices.venue_id in (${allowedVenueList})`
                } else return []
            } // Gather restricted venue list
            else if (this.currentUser.permissionId == org_id && this.currentUser.allVenues == true) {
                let restrictedVenues: any = []
                let customVenues = this.currentUser.venues
                customVenues?.map((ele: any) => {
                    try {
                        this.orgUtil.verifyVenueLevel({ venueId: ele.venueId, sessionId: org_id })
                    } catch (e) {
                        restrictedVenues.push(ele.venueId)
                    }
                })
                restrictedVenueListQuery = restrictedVenues.length ? `and connected_devices.venue_id not in (${restrictedVenues.join(',')})` : ''
            }

            // Latest userdevice data for MAC address
            userDeviceQuery =
                `
                select connected_devices.mac, 
                connected_devices.device_serial,
                connected_devices.ipv4_addresses as ipv4_address, 
                connected_devices.ipv6_addresses as ipv6_address, 
                connected_devices.venue_id,
                connected_devices.vendor,
                coalesce(connected_devices.ssid,'-') as ssid, 
                coalesce(connected_devices.channel,'-') as channel, 
                case when connected_devices.band is not null then connected_devices.band else '-' end as band,
                connected_devices.rssi,
                coalesce(connected_devices.connected_time,0) as connected_time,
                connected_devices.timestamp as last_reported_time,
                userdevice_lookup.client_name 
                    from device_realtime_clients_new as connected_devices left join userdevice_lookup on (
                        userdevice_lookup.mac = connected_devices.mac and
                        userdevice_lookup.org_id = ${org_id}
                    )
                where connected_devices.mac = '${mac}' ${allowedVenueListQuery} ${restrictedVenueListQuery}
                `

            let userDeviceResponse = await this.DataSource.execute(userDeviceQuery)

            if (userDeviceResponse[0]?.mac == null) {
                this.error(` Error: ${ErrorMessage.MAC_NOT_FOUND} `)
                Util.throwCustomError(
                    404,
                    ErrorMessage.MAC_NOT_FOUND,
                    ErrorCode.MAC_NOT_FOUND
                )
            }

            responseObj = userDeviceResponse[0]
            return responseObj;
        } catch (error) {
            this.error(` MAC_Address: ${mac} Error: `, error)
            Util.throwInternalError(error)
        }
    }


    //  Venue Userdevice count API
    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.DEVICE.VIEW], checkForVenue: true } })
    @get('/userdevice/venue/{id}/ue-count', {
        responses: {
            '200': {
                description: 'successful operation',
                content: {
                    'application/json': {
                        schema: {
                            title: 'VenueUserdeviceCount',
                            description: 'Userdevice latest count for a venue',
                            type: 'array',
                            items: {
                                type: 'object',
                                properties: venueUserdeviceCountProperty
                            }
                        },
                    },
                }
            }
        },
        summary: "Get current connected client count for venue",
        description: `Retrieves the real-time count of connected client devices at a specific venue.

**Purpose:**
- Fetch the current count of active user equipment (UE) connected to infrastructure at the venue
- Support hierarchical queries that optionally include child venues

**Key Validations:**
- Verifies venue exists and is active
- Confirms organization access permissions for the venue's parent organization
- Validates venue-level access permissions for the specific venue

**Path Parameters:**
- \`id\`: Venue ID for which to retrieve the connected client count

**Required Query Parameters:**
- \`children\`: Boolean flag - set to \`true\` to include child venues in the count, \`false\` for only the specified venue

**Response:**
- Returns object with \`connected_count\` integer representing the total number of currently connected clients
- Count includes only devices connected to active infrastructure with \`status = 'connected'\`

**Behavior:**
- When \`children\` is \`true\`, recursively includes all descendant venues in the count
- Queries real-time client data from \`device_realtime_clients_new\` table
- Only counts clients with \`userdevice_status = 'connected'\`
- Only includes infrastructure devices that are active and online

**Error Responses:**
- \`404\`: Venue not found or inactive
- \`403\`: Insufficient permissions to access the organization or venue
- \`500\`: Internal server error during query execution`
    })
    @tags("APIs")
    async getVenueUserDeviceCountData(
        @param.path.number('id', { description: 'Id of venue that need to be fetch' }) venue_id: number,
        @param.query.boolean('children', { required: true, description: 'Set if child venues should be included or not' }) children: boolean
    ): Promise<any | null> {
        const identId = this.currentUser?.identityId;
        try {
            let userDeviceQuery: string
            let currentUserQuery: string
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

            //Validating venue access
            this.orgUtil.verifyVenueLevel({ venueId: venue_id, sessionId: org_id })

            // Latest userdevice count for venue
            if (children) {
                currentUserQuery =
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
                    infra as (select mac_address from "Infrastructure" where venue_id in(select venue_id from venue_list) and is_active = true and status = 'connected')

                    select case when ((select count(*) from infra) > 0)
                        then ( select count(*) 
                                            from device_realtime_clients_new  
                                            where 
                                        device_serial in (select mac_address from infra)
                                        and  userdevice_status = 'connected')
                        else 
                            0
                    end as connected
                
                    `
            } else {
                currentUserQuery =
                    `
                with infra as (select mac_address from "Infrastructure" where venue_id = ${venue_id} and is_active = true and status = 'connected')

                select case when ((select count(*) from infra) > 0)
                    then ( select count(*) 
                                        from device_realtime_clients_new  
                                        where 
                                    device_serial in (select mac_address from infra)
                                    and  userdevice_status = 'connected')
                    else 
                        0
                end as connected
                `
            }

            let currentInfraResponse = await this.DataSource.execute(currentUserQuery)
            responseObj["connected_count"] = parseInt(currentInfraResponse[0].connected)

            return responseObj;
        } catch (error) {
            this.error(` venueID: ${venue_id} includesChildren: ${children} Error: `, error)
            Util.throwInternalError(error)
        }
    }
}

export class TelemetryUEDebugController extends BaseLogger {
    constructor(
        @repository(InfrastructureRepository) public infrastructureRepository: InfrastructureRepository,
        @repository(VenueRepository) public venueRepository: VenueRepository,
        @repository(OrganizationRepository) public organizationRepository: OrganizationRepository,
        @inject(RestBindings.Http.REQUEST) protected req: Request,
        @inject('datasources.db') private DataSource: DbDataSource,
        @inject('services.org-service') private orgUtil: OrgUtility,
        @inject(RestBindings.Http.RESPONSE) protected response: Response,
        @inject(AWSBindings.S3_HANDLER) protected s3ClientHandler: S3ClientHandler,
        @inject(TipBindings.REST_API) private tipService: TipRestAPI,
        @inject(AuthenticationBindings.CURRENT_USER, { optional: true }) private currentUser: IdentityContext,
    ) {
        currentUser = currentUser || {}
        super({ method: currentUser.method, identifier: `user:${currentUser?.idenityId || 'unknown'} `, url: currentUser.url, os: currentUser.os, browser: currentUser.browser })
    }

    async downloadASBLogs(url: any, token: any, location: any) {

        return new Promise((resolve, reject) => {
            if (typeof location !== 'string' || !/^[\w\-.\/]+$/.test(location)) {
                this.error(`downloadASBLogs: Unsafe or invalid location path: ${location}`);
                resolve({ error: 'Invalid location path', data: null });
                return;
            }
            try {
                new URL(url); // Will throw if invalid
            } catch (e) {
                this.error(`downloadASBLogs: Invalid URL: ${url}`);
                resolve({ error: 'Invalid URL', data: null });
                return;
            }
            if (typeof token !== 'string' || !token.trim()) {
                this.error(`downloadASBLogs: Invalid token`);
                resolve({ error: 'Invalid token', data: null });
                return;
            }
            const command = `curl -k -X "GET" "${url}" -H "accept: */*" -H "Authorization: Bearer ${token}" --output ${location} --create-dirs`;
            //  console.log(command)
            this.info(`downloadASBLogs: ${command}`);

            exec(command, (error: any, stderr: any, stdout: any) => {
                if (error) {
                    this.error(`downloadASBLogs: exec error: ${error}`);
                    resolve({ error: error, data: null })
                    return;
                }
                this.info(`downloadASBLogs: stdout: ${stdout}`);
                this.error(`downloadASBLogs: stderr: ${stderr}`);
                resolve({ error: null, data: { stdout: stdout, stderr: stderr, isExist: fs.existsSync(location) } })
            });
        })

    }

    async zipFolder(path: string, epoch: any) {
        console.log('Folder Path:', path)
        const outputPath = `${path}.tgz`

        if (!fs.existsSync(path)) {
            console.log('Cannot find the path')
            throw new Error('Cannot find the path')
        }
        const outputZipStream = fs.createWriteStream(outputPath);

        // Create a new archiver instance
        const zipArchive = archiver('zip', {
            zlib: { level: 6 } // Compression level (0-9)
        });

        // Pipe the output stream to the archiver
        zipArchive.pipe(outputZipStream);

        // Add the entire folder to the archive
        zipArchive.directory(path, false);

        // Finalize the archive
        zipArchive.finalize();

        // Event handlers
        outputZipStream.on('close', () => {
            console.log('Zip archive created successfully.');
        });

        outputZipStream.on('error', (err: any) => {
            console.error('Error creating zip archive:', err);
        });

        return outputPath
    }

    @authenticate({ strategy: "auth0-jwt", options: { scopes: [PERMISSION.DEVICE.VIEW] } })
    @get("/userdevice/ue-debug/{id}", {
        responses: {
            '200': {
                description: "Execute commands on AP",
                content: {
                    "application/json": {
                        schema: {
                            type: "object",
                            additionalProperties: false,
                            properties: {
                                message: {
                                    type: "string",
                                    default: "Successfully blink LEDs",
                                },
                                status: {
                                    type: "string",
                                    default: "completed",
                                },
                            },
                        },
                    },
                },
            }
        },
        summary: "Get S3 presigned URL for UE debug logs",
        description: `Generates a presigned S3 URL to download debug logs for a specific user equipment (UE) device.

**Purpose:**
- Provide secure access to debug log archives stored in S3
- Enable retrieval of diagnostic data for troubleshooting client device connectivity issues

**Key Validations:**
- Verifies infrastructure device exists and is active by \`macAddress\`
- Validates S3 presigned URL generation succeeds

**Path Parameters:**
- \`id\`: Infrastructure MAC address (\`macAddress\`) of the access point

**Query Parameters:**
- \`mac\`: Client device MAC address for which debug logs were collected

**Response:**
- Returns a presigned S3 URL string that provides temporary access to the debug log archive
- URL format points to S3 object: \`debug-{mac_without_colons}-{macAddress}.tar.gz\`
- Presigned URL has a time-limited validity period

**Behavior:**
- Constructs S3 key using the infrastructure \`macAddress\` and client \`mac\` (with colons removed)
- Uses \`BUCKET\` and \`INFRA_FOLDER\` environment variables for S3 location
- Generates presigned URL using \`getObject\` operation

**Error Responses:**
- \`404\`: Infrastructure not found, inactive, or S3 presigned URL generation failed
- \`500\`: Internal server error during S3 operations`
    })
    @tags("APIs")
    async getS3Path(
        @param(macAddressPathProperty) macAddress: string,
        @param(macQueryProperty) mac: string,
    ): Promise<any> {
        try {
            const response = await this.infrastructureRepository.findOne({
                where: { macAddress: macAddress, isActive: true }
            });
            this.debug(
                `infraRepo FindOne response: ${JSON.stringify(
                    response
                )}`
            );
            if (!response) {
                this.error(
                    `Error: Infrastructure ${macAddress} does not exist`
                );
                this.response.status(404);
                Util.throwCustomError(
                    404,
                    ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
                    ErrorCode.INFRASTRUCTURE_NOT_FOUND
                )
            }
            
            const bucket = process.env.BUCKET || '';

            const presignUrl = await this.s3ClientHandler.getPresignedUrl(bucket, `${process.env.INFRA_FOLDER}/debug-${mac.replace(/:/g, '')}-${macAddress}.tar.gz`, 'getObject')

            if (!presignUrl) {
                this.error(
                    `Error: Invalid S3_URL`
                );
                this.response.status(404);
                Util.throwCustomError(
                    404,
                    ErrorMessage.INVALID_S3_URL,
                    ErrorCode.INVALID_S3_URL
                )
            }
            return presignUrl
        } catch (e) {
            this.error(`Error: `, e)
            Util.throwInternalError(e);
        }
    }

    @authenticate({
        strategy: 'auth0-jwt',
        options: { scopes: [PERMISSION.ORG_STATS.VIEW] }
    })
    @get('/asb-logs', {
        responses: {},
        summary: "Download diagnostic logs from access points",
        description: `Collects and downloads comprehensive diagnostic logs from all online access points at specified venues.

**Purpose:**
- Execute diagnostic script bundle on multiple access points to collect system logs
- Aggregate logs from all specified venues into a single compressed archive
- Provide downloadable bundle for offline analysis and troubleshooting

**Key Validations:**
- Verifies organization exists and is active
- Confirms organization access permissions
- Validates \`venue_ids\` format (comma-separated numeric list)
- Ensures at least one venue is specified
- Verifies at least one infrastructure device is online at the specified venues

**Required Query Parameters:**
- \`org_id\`: Organization ID context for the operation
- \`venue_ids\`: Comma-separated list of venue IDs (e.g., \`123,456,789\`)

**Response:**
- Returns compressed \`.tgz\` file containing diagnostic logs organized by venue and infrastructure
- File structure: \`asblogs_{timestamp}/org_id_{id}/{venue_name}/{mac_address}/asbLogs.tgz\`
- Content-Type: \`application/x-gzip\` / \`application/octet-stream\`
- Downloads immediately as attachment with filename \`asblogs_{timestamp}.tgz\`

**Behavior:**
- Executes diagnostic script bundle on each connected infrastructure device
- Script collects: WiFi status, network device status, interface dump, system logs, UCI configs, and shell command outputs
- Waits 15 seconds for script execution to complete
- Downloads log files from TIP service to temporary directory
- Compresses all logs into single archive and streams to client
- Automatically cleans up temporary files after 10-second delay
- Only processes infrastructure with \`status = 'connected'\` and \`infra_category = 1\`

**Error Responses:**
- \`404\`: Organization not found or inactive
- \`403\`: Invalid venue list format, no venues specified, no online infrastructure found, or insufficient permissions
- \`500\`: Internal server error during script execution, file operations, or archive creation`
    })
    @tags("APIs")
    @oas.response.file()
    async asbLogs(
        @param(orgIdQueryProperty) org_id: number,
        @param(venueIdQueryProperty) venue_ids: string

    ): Promise<any | null> {
        try {

            // Validating if organization exists for request id
            const org_details = await this.organizationRepository.findOne({
                where: { orgId: org_id, isActive: true },
            });

            if (org_details == null) {
                this.error(` orgID: ${org_id} Error: ${ErrorMessage.ORGANIZATION_NOT_FOUND}`)

                Util.throwCustomError(
                    404,
                    ErrorMessage.ORGANIZATION_NOT_FOUND,
                    ErrorCode.ORGANIZATION_NOT_FOUND,
                )
            }

            await this.orgUtil.verifyParent(org_id);

            function delay(milliseconds: any) {
                return new Promise(resolve => {
                    setTimeout(resolve, milliseconds);
                });
            }

            const regex = new RegExp(/^[0-9,]+$/g)
            if (!regex.test(venue_ids)) {
                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_VENUE_LIST_FORMAT,
                    ErrorCode.INVALID_VENUE_LIST_FORMAT
                )
            }

            const reqVenues = Util.toArray(venue_ids)
            if (reqVenues.length == 0) {
                Util.throwCustomError(
                    403,
                    ErrorMessage.VENUE_LIST_NOT_FOUND,
                    ErrorCode.VENUE_LIST_NOT_FOUND
                )
            }

            const reqVenuesQuery = reqVenues.length ? `and ( ${reqVenues.map((venue_id: any) => `infra.venue_id = ${venue_id}`).join(' or ')} )` : ''
            const query = `select infra.venue_id, infra.org_id, mac_address, name, status from public."Infrastructure" infra left join public."Venue" venue on infra.venue_id = venue.venue_id where infra.org_id = ${org_id} 
                    ${reqVenuesQuery}
                    and infra.is_active = true
                    and status = 'connected'
                    and infra_category = 1
                `
            const script = `bundle.wifi();
                let paths = [
                        [ 'network.wireless', 'status' ],
                        [ 'network.device', 'status' ],
                        [ 'network.interface', 'dump' ],
                        [ 'log', 'read', { stream: false } ],
                ];
                for (let path in paths)
                        bundle.ubus(path[0], path[1], path[2]);
                for (let config in [ 'network', 'wireless', 'dhcp', 'firewall', 'system' ])
                        bundle.uci(config);
                for (let cmd in [ "route", "ifconfig", "logread" ])
                        bundle.shell(cmd);`

            const encodedScript = Base64.encode(script)

            const queryRes = await this.DataSource.execute(query)

            if (queryRes.length == 0) {
                Util.throwCustomError(
                    403,
                    ErrorMessage.INFRASTRUCTURE_NOT_ONLINE,
                    ErrorCode.INFRASTRUCTURE_NOT_ONLINE
                )
            }

            const epoch = moment().unix()
            const basePath = `/home/node/app/asblogs`
            const { results, errors } = await PromisePool.for(queryRes).process(async (infraData: any) => {
                let payload = {} as any
                payload.deffered = true
                // payload.scriptId = '54da8fc7-5c7e-42fc-94e3-d540a13c552a'

                payload.script = encodedScript
                payload.serialNumber = infraData.mac_address
                payload.timeout = 30
                payload.type = 'bundle'
                payload.when = 0

                console.log('payload', payload)

                const url = CONSTANT.TIP_ROUTE.DEVICE + '/' + infraData.mac_address + '/script'
                const res = await this.tipService.runScript(infraData.mac_address, payload)
                console.log('res from controller', res)

                // Download Part
                await delay(15000)

                const downloadUrl = `${CONSTANT.TIP_ROUTE.FILE}/${res.data.UUID}?serialNumber=${infraData.mac_address}`
                console.log(downloadUrl)
                const tipToken = await this.tipService.getToken()
                const filePath = `${basePath}/asblogs_${epoch}/org_id_${org_id}/"${infraData.name}"/${infraData.mac_address}/asbLogs.tgz`

                const downloadRes = await this.downloadASBLogs(downloadUrl, tipToken, filePath)
            })

            const makeZip = await this.zipFolder(`${basePath}/asblogs_${epoch}`, epoch)

            await delay(2000)

            const tgzPath = `${basePath}/asblogs_${epoch}.tgz`
            const folderPath = `${basePath}/asblogs_${epoch}`

            const data = await fs.readFileSync(tgzPath);
            this.response.setHeader('Content-Type', 'application/x-gzip');
            this.response.setHeader('Content-Type', 'application/octet-stream');
            this.response.setHeader('Content-Disposition', `attachment; filename=asblogs_${epoch}.tgz`);
            this.response.setHeader('Access-Control-Expose-Headers', 'Content-Disposition');
            this.response.statusCode = 200
            this.response.end(data)

            await delay(10000)

            //Delete .tgz
            fs.unlink(tgzPath, (err: any) => {
                if (err) {
                    throw err
                } else {
                    console.log('File deleted successfully');
                }
            });

            //Delete folder 
            fs.rm(folderPath, { recursive: true }, (err: any) => {
                if (err) {
                    console.error('Error deleting the folder:', err);
                } else {
                    console.log('Folder deleted successfully');
                }
            });
        } catch (e) {
            this.error(`Error: `, e)
            Util.throwInternalError(e);
        }
    }
}