/*
- Telemtery Traffic APIs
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
    Request,
    response,
    RestBindings,
    tags
} from '@loopback/rest';

import {
    BaseLogger
} from '../../logging';

import {
    DbDataSource
} from '../../datasources';

import {
    OrgUtility
} from '../../services/validateorg.service';

import {
    deviceUplinkTrafficProperty,
    deviceDownLinkTrafficProperty,
    venueDownLinkTrafficProperty,
    venueUplinkTrafficProperty,
    orgDownLinkTrafficProperty,
    orgUplinkTrafficProperty,
    userDeviceTrafficProperty,
    networkTrafficProperty,

} from '../properties'


import {
    InfrastructureRepository,
    VenueRepository,
    OrganizationRepository
} from '../../repositories';


import {
    graphTableSingleDaySuffix,
    graphTableMultiDaySuffix,
    freqOneDay,
    freqMultiDay
} from '../../constants/string'

import moment = require('moment');
import { ClientGraphQueryBuilder, InfraGraphQueryBuilder, OrgGraphQueryBuilder, VenueGraphQueryBuilder } from '../../services/datagrid/graph-queries';

const childrenProperty: any = {
    name: 'children',
    in: 'query',
    required: true,
    description: 'Boolean value to check if child entities need to include while aggregation',
    schema: { type: 'boolean' }
}

export class TelemetryTrafficController extends BaseLogger {
    constructor(
        @repository(InfrastructureRepository) public infrastructureRepository: InfrastructureRepository,
        @repository(VenueRepository) public venueRepository: VenueRepository,
        @repository(OrganizationRepository) public organizationRepository: OrganizationRepository,
        @inject(RestBindings.Http.REQUEST) protected req: Request,
        @inject('datasources.db') private DataSource: DbDataSource,
        @inject('services.org-service') private orgUtil: OrgUtility,
        @inject('services.org-graph-query-builder') private orgGraphQuery: OrgGraphQueryBuilder,
        @inject('services.venue-graph-query-builder') private venueGraphQuery: VenueGraphQueryBuilder,
        @inject('services.infra-graph-query-builder') private infraGraphQuery: InfraGraphQueryBuilder,
        @inject('services.client-graph-query-builder') private clientGraphQuery: ClientGraphQueryBuilder,
        @inject(AuthenticationBindings.CURRENT_USER, { optional: true }) private currentUser: IdentityContext,

    ) {
        currentUser = currentUser || {}
        super({method: currentUser.method, identifier:`${currentUser.tokenType} user:${currentUser?.identityId || 'unknown'}`, url: currentUser.url, os: currentUser.os, browser: currentUser.browser})
    }

    async calculateDelta(latestTxAvg: number, latestRxAvg: number, prevTxAvg: number, prevRxAvg: number): Promise<string> {
        return new Promise<string>((resolve, reject) => {
            let deltaFloat: string = ""
            let Nr: number = 0
            let Dr: number = 0

            let latest_avg: number = latestTxAvg + latestRxAvg
            let prev_avg: number = prevTxAvg + prevRxAvg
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

    // Infrastructure Traffic API
    @authenticate({
        strategy: 'auth0-jwt',
        options: { scopes: [PERMISSION.INFRA.VIEW, PERMISSION.INFRA_STATS.VIEW] }
    })
    @get('/traffic/device/{macAddress}')
    @tags("APIs")
    @response(200, {
        description: 'successful operation',
        content: {
            'application/json': {
                schema: {
                    title: 'InfrastructureTraffic',
                    description: 'Traffic trend for an infrastructure',
                    type: 'object',
                    properties: {
                        uplink: {
                            type: 'array',
                            items: {
                                type: 'object',
                                properties: deviceUplinkTrafficProperty
                            }
                        },
                        downlink: {
                            type: 'array',
                            items: {
                                type: 'object',
                                properties: deviceDownLinkTrafficProperty
                            }
                        },
                    }
                },
            },
        }
    }
    )
    async getData(
        @param.path.string('macAddress', {description: 'MAC Address of AP that need to be fetch'}) device_serial: string,
        @param.query.string('startDate', {required: false, description: 'Start date for data', schema:{type: 'string', format:'date'}}) startDate: string,
        @param.query.string('endDate', {required: false, description: 'End date for data',schema:{type: 'string', format:'date'}}) endDate: string,
        @param.query.string('timezoneOffset', {required: false, description: 'Timezone offset of user'}) timezone_Offset: string,
        @param.query.string('historical_trend', {required: false, description: 'Boolean to check if historical trend is required'}) historical_trend: boolean,
        @param.query.string('realTime', {required: false, description: 'Get realtime data', schema:{type:'boolean', default: false}}) realTime: boolean,

    ): Promise<any | null> {
        const identId = this.currentUser?.identityId!;
        try {
            let diffDays
            let graphData_uplink;
            let graphData_downlink;
            let responseObj = {} as any;
            let re = new RegExp("[0-9a-fA-F]{12}");
            historical_trend = historical_trend ? historical_trend : true
            let result = Util.processDatewithGraph(startDate || moment().format(), endDate || moment().format(), parseInt(timezone_Offset) || 0,true, realTime)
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

            // Validating date 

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
            let venue_id = infra_details?.venueId
            const validateOrg = await this.orgUtil.verifyParent(org_id);

           
            let bucket_name = 'bucket_30_m'// : 'bucket_1_d'

            let table_name =  realTime ? 'device_interfaces' : (`traffic_avg_${graphTableSingleDaySuffix}_infra`)
            let frequency =  freqOneDay //: freqMultiDay


            let uplink_name = Number(infra_details?.infraCategory) == 1 ? 'up%' : 'eth%'

            let params = {diffDays, frequency, bucket_name, table_name, startDate, endDate, device_serial, timezone_Offset, org_id, venue_id, uplink_name};
      
            if (diffDays == 0) {    // Fetch bi-hourly aggregated statistics for device traffic
                let upLinkQuery = realTime ? 
                    `
                    select label , round(sum(rx_bytes)::numeric,5) as tx_bytes, round(sum(tx_bytes)::numeric,5) as rx_bytes from (
                        select timestamp as label,'${uplink_name}' as myname,
                    (case when name ilike '${uplink_name}' then coalesce(delta_rx,0) else 0 end) rx_bytes,

                    (case when name ilike '${uplink_name}' then coalesce(delta_tx,0) else 0 end) tx_bytes

                        from device_interfaces 
                            where device_serial = '${device_serial}' 
                            and org_id = ${org_id} and venue_id = ${venue_id}
                            and

                                timestamp >= '${startDate}' and 
                                timestamp <= '${endDate}'
                            order by timestamp
                        ) as traffic group by label 
                    `
                    // `
                    //     select timestamp as label, 
                    //     (case when name ilike '${uplink_name}' then delta_rx else 0 end) rx_bytes,

                    //     (case when name ilike '${uplink_name}' then delta_tx else 0 end) tx_bytes

                    //         from device_interfaces 
                    //             where device_serial = '${device_serial}' and
                                      
                    //                   timestamp >= '${startDate}' and 
                    //                   timestamp <= '${endDate}'
                    //             order by timestamp
                    // ` 
                    :
                    this.infraGraphQuery.getUplinkTrafficTrendForInfra(params)
                let downLinkQuery = realTime ?
                    `
                        select timestamp as label, 
                        
                        (case when name ilike 'down%' then delta_rx else 0 end) tx_bytes,

                        (case when name ilike 'down%' then delta_tx else 0 end) rx_bytes
                            from device_interfaces 
                                where device_serial = '${device_serial}'
                                and org_id = ${org_id} and venue_id = ${venue_id}
                                and 
                                    timestamp >= '${startDate}' and 
                                    timestamp <= '${endDate}'
                                order by timestamp
                    ` :
                    this.infraGraphQuery.getDownlinkTrafficTrendForInfra(params);
                //console.log(upLinkQuery)
                //console.log(downLinkQuery)

                let res = await Promise.all([
                    this.DataSource.execute(upLinkQuery),
                    this.DataSource.execute(downLinkQuery)
                ])
                graphData_uplink = Util.add30minutesToLabel(res[0]) 
                graphData_downlink = Util.add30minutesToLabel(res[1])
                if(realTime){
                    const firstTime = new Date(startDate)
                    const lastTime = new Date(endDate)
                    if(!graphData_uplink.length){
                        graphData_uplink = [{label: firstTime,rx_bytes:0,tx_bytes:0},{label: lastTime,rx_bytes:0,tx_bytes:0}]
                    }else{
                        
                        const firstValue = graphData_uplink.slice(0,1)[0]
                        const lastValue = graphData_uplink.slice(-1)[0]
                        if(lastValue.label.getTime() < lastTime.getTime()){
                            graphData_uplink.push({label: lastTime,rx_bytes:0,tx_bytes:0})
                        }
                        if(firstValue.label.getTime() > firstTime.getTime()){
                            graphData_uplink.unshift({label: firstTime,rx_bytes:0,tx_bytes:0})
                        }
                    }
                    if(!graphData_downlink.length){
                        graphData_downlink = [{label: firstTime,rx_bytes:0,tx_bytes:0},{label: lastTime,rx_bytes:0,tx_bytes:0}]
                    }else{
                        
                        const firstValue = graphData_downlink.slice(0,1)[0]
                        const lastValue = graphData_downlink.slice(-1)[0]
                        if(lastValue.label.getTime() < lastTime.getTime()){
                            graphData_downlink.push({label: lastTime,rx_bytes:0,tx_bytes:0})
                        }
                        if(firstValue.label.getTime() > firstTime.getTime()){
                            graphData_downlink.unshift({label: firstTime,rx_bytes:0,tx_bytes:0})
                        }
                    }
                }
                 
            } else {    // Fetch daily aggregated statistics for device traffic
                let res = await Promise.all([
                    this.DataSource.execute(this.infraGraphQuery.getUplinkTrafficTrendForInfra(params)),
                    this.DataSource.execute(this.infraGraphQuery.getDownlinkTrafficTrendForInfra(params))
                ])
                graphData_uplink = res[0]
                graphData_downlink = res[1] 

            }
            responseObj['uplink'] = graphData_uplink
            responseObj['downlink'] = graphData_downlink
            return responseObj;
        } catch (error) {
            this.error(` macAddress: ${device_serial} Error: `,error)
            Util.throwInternalError(error)
        }
    }



    // Venue Traffic API
    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.VENUE.VIEW, PERMISSION.VENUE_STATS.VIEW] } })
    @get('/traffic/venue/{id}')
    @tags("APIs")
    @response(200, {
        description: 'successful operation',
        content: {
            'application/json': {
                schema: {
                    title: 'VenueTraffic',
                    description: 'Traffic trend for a venue',
                    type: 'object',
                    properties: {
                        uplink: {
                            type: 'array',
                            items: {
                                type: 'object',
                                properties: venueUplinkTrafficProperty
                            }
                        },
                        downlink: {
                            type: 'array',
                            items: {
                                type: 'object',
                                properties: venueDownLinkTrafficProperty
                            }
                        },
                    }
                },
            },
        }
    }
    )
    async getVenueTrafficData(
        @param.path.number('id', {description: 'ID of venue that need to be fetch'}) venue_id: number,
        @param.query.string('startDate', {required: true, description: 'Start date for data', schema:{type:'string', format:'date'}}) startDate: string,
        @param.query.string('endDate', {required: true, description: 'End date for data',schema:{type:'string', format:'date'}}) endDate: string,
        @param.query.boolean('children', {required: true, description: 'Set if child venues should be included or not'}) children: boolean,
        @param.query.string('timezoneOffset', {required: true, description: 'Timezone offset of user'}) timezone_Offset: string,
        @param.query.string('historical_trend', {required: false, description: 'Boolean to check if historical trend is required'}) historical_trend: boolean

    ): Promise<any | null> {
        const identId = this.currentUser?.identityId;
        try {
            let diffDays
            let responseObj = {} as any
            let graphDataUplinkQuery: string
            let graphDataDownlinkQuery: string
            historical_trend = historical_trend ? historical_trend : true
            let result = Util.processDatewithGraph(startDate, endDate, parseInt(timezone_Offset) || 0,true)
            startDate = result.startDate
            endDate = result.endDate
            diffDays = result.diffDays
      
      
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

            // Latest traffic data for venue
            // if (children) {
            //     currentTrafficQuery =
            //         `
            //         with recursive venue_list as (
            //             select venue_id, parent_venue_id from public."Venue" where venue_id = ${venue_id} and is_active = true
            //             union all
            //             select venue_table.venue_id, venue_table.parent_venue_id from public."Venue" as venue_table inner join venue_list on (
            //                 venue_list.venue_id = venue_table.parent_venue_id and is_active = true
            //             ) 
            //         ),
            
            //         infra_status as (
            //             select distinct on (device_connection.device_serial) device_connection.device_serial, device_connection.device_status, device_connection.timestamp from public."Infrastructure" inner join device_connection on (
            //                 device_connection.device_serial = public."Infrastructure".mac_address and public."Infrastructure".venue_id in (
            //                     select venue_id from venue_list
            //                 ) and public."Infrastructure".is_active= 'true' and public."Infrastructure".infra_category = 1
            //             ) order by device_connection.device_serial, device_connection.timestamp desc
            //         ) 
            
            //         select coalesce(sum(device_interfaces.modified_tx),0) as tx_bytes, coalesce(sum(device_interfaces.modified_rx),0) as rx_bytes from infra_status inner join device_interfaces on (
            //             infra_status.device_serial = device_interfaces.device_serial and infra_status.device_status = 'connected' and device_interfaces.timestamp = (
            //                 select max(timestamp) from device_interfaces where device_serial = infra_status.device_serial
            //             )
            //         )
            //         `
            // } else {
            //     currentTrafficQuery =
            //         `
            //         with infra_status as (
            //             select distinct on (device_connection.device_serial) device_connection.device_serial, device_connection.device_status, device_connection.timestamp from public."Infrastructure" inner join device_connection on (
            //                 device_connection.device_serial = public."Infrastructure".mac_address and public."Infrastructure".venue_id = '${venue_id}' and public."Infrastructure".is_active= 'true' and public."Infrastructure".infra_category = 1
            //             ) order by device_connection.device_serial, device_connection.timestamp desc
            //         ) 
        
            //         select coalesce(sum(device_interfaces.modified_tx),0) as tx_bytes, coalesce(sum(device_interfaces.modified_rx),0) as rx_bytes from infra_status inner join device_interfaces on (
            //             infra_status.device_serial = device_interfaces.device_serial and infra_status.device_status = 'connected' and device_interfaces.timestamp = (
            //                 select max(timestamp) from device_interfaces where device_serial = infra_status.device_serial
            //             )
            //         )
            //         `
            // }

            // let currentTrafficResponse = await this.DataSource.execute(currentTrafficQuery)
            // let latestTxAvg = Number(currentTrafficResponse[0].tx_bytes)
            // let latestRxAvg = Number(currentTrafficResponse[0].rx_bytes)
            // responseObj['avg_tx_bytes'] = parseFloat(latestTxAvg.toFixed(1))
            // responseObj['avg_rx_bytes'] = parseFloat(latestRxAvg.toFixed(1))

            // if (!historical_trend) {
            //     return responseObj;
            // }

            // let bucket_name = diffDays == 0 ? 'bucket_30_m' : 'bucket_1_d'

            // let table_name =  diffDays == 0 ? `traffic_avg_${graphTableSingleDaySuffix}_venue` : `traffic_avg_${graphTableMultiDaySuffix}_venue`
            // let frequency =  diffDays == 0 ? freqOneDay  : freqMultiDay
            let bucket_name = 'bucket_30_m'

            let table_name =  `new_traffic_${graphTableSingleDaySuffix}_venue`
            let frequency =  freqOneDay

            let params = {diffDays, children, venue_id, frequency, bucket_name, table_name, startDate, endDate, timezone_Offset};

            if (diffDays == 0) {  // Fetch bi-hourly aggregated statistics for venue level device traffic
                let graphDataUplinkQuery = this.venueGraphQuery.getUplinkTrafficTrendForVenue(params)
                let graphDataDownlinkQuery = this.venueGraphQuery.getDownlinkTrafficTrendForVenue(params)

                let res = await Promise.all([
                    this.DataSource.execute(graphDataUplinkQuery),
                    this.DataSource.execute(graphDataDownlinkQuery)
                ])
                let graphDataUplinkResponse = res[0]
                let graphDataDownlinkResponse = res[1]

                responseObj['uplink'] = Util.add30minutesToLabel(graphDataUplinkResponse)
                responseObj['downlink'] = Util.add30minutesToLabel(graphDataDownlinkResponse)
            } else {    // Fetch daily aggregated statistics for venue level device traffic
                let graphDataUplinkQuery = this.venueGraphQuery.getUplinkTrafficTrendForVenue(params)
                let graphDataDownlinkQuery = this.venueGraphQuery.getDownlinkTrafficTrendForVenue(params)

                let res = await Promise.all([
                    this.DataSource.execute(graphDataUplinkQuery),
                    this.DataSource.execute(graphDataDownlinkQuery)
                ])
                let graphDataUplinkResponse = res[0]
                let graphDataDownlinkResponse = res[1]

                responseObj['uplink'] = graphDataUplinkResponse
                responseObj['downlink'] = graphDataDownlinkResponse
            }
           
            return responseObj;
        } catch (error) {
            this.error(` venueID: ${venue_id} includesChildren: ${children} Error: `,error)
            Util.throwInternalError(error)
        }
    }



    // Organization Traffic API
    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.ORG_STATS.VIEW] } })
    @get('/traffic/organization/{id}')
    @tags("APIs")
    @response(200, {
        description: 'successful operation',
        content: {
            'application/json': {
                schema: {
                    title: 'OrganizationTraffic',
                    description: 'Traffic trend for an organization',
                    type: 'object',
                    properties: {
                        uplink: {
                            type: 'array',
                            items: {
                                type: 'object',
                                properties: orgUplinkTrafficProperty
                            }
                        },
                        downlink: {
                            type: 'array',
                            items: {
                                type: 'object',
                                properties: orgDownLinkTrafficProperty
                            }
                        },
                    }
                },
            },
        }
    }
    )
    async getOrgTrafficData(
        @param.path.number('id', {description: 'ID of organization that need to be fetch'}) org_id: number,
        @param.query.string('startDate', {required: true, description: 'Start date for data', schema: {type:'string', format: 'date'}}) startDate: string,
        @param.query.string('endDate', {required: true, description: 'End date for data', schema: {type:'string', format: 'date'}}) endDate: string,
        @param.query.boolean('children', {required: true, description: 'Set if child organizations should be included or not'}) children: boolean,
        @param.query.string('timezoneOffset', {required: true, description: 'Timezone offset of user'}) timezone_Offset: string,
        @param.query.string('historical_trend', {required: false, description: 'Boolean to check if historical trend is required'}) historical_trend: boolean
    ): Promise<any | null> {
        const identId = this.currentUser?.identityId;
        try {
            let diffDays
            let responseObj = {} as any
            historical_trend = historical_trend ? historical_trend : true
            let result = Util.processDatewithGraph(startDate, endDate, parseInt(timezone_Offset) || 0,true)
            startDate = result.startDate
            endDate = result.endDate
            diffDays = result.diffDays
      
           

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
            
            // // Latest traffic data for organization
            // if (children) {
            //     currentTrafficQuery =
            //         `
            //         with recursive org_list as (
            //             select org_id, parent_org_id from public."Organization" where org_id = ${org_id} and is_active = true
            //             union all
            //             select org_table.org_id, org_table.parent_org_id from public."Organization" as org_table inner join org_list on (
            //                 org_list.org_id = org_table.parent_org_id and is_active = true
            //             ) 
            //         ),
            
            //         infra_status as (
            //             select distinct on (device_connection.device_serial) device_connection.device_serial, device_connection.device_status, device_connection.timestamp from public."Infrastructure" inner join device_connection on (
            //                 device_connection.device_serial = public."Infrastructure".mac_address and public."Infrastructure".org_id in (
            //                     select org_id from org_list
            //                 ) and public."Infrastructure".is_active= 'true' and public."Infrastructure".infra_category = 1
            //             ) order by device_connection.device_serial, device_connection.timestamp desc
            //         ) 
            
            //         select coalesce(sum(device_interfaces.modified_tx),0) as tx_bytes, coalesce(sum(device_interfaces.modified_rx),0) as rx_bytes from infra_status inner join device_interfaces on (
            //             infra_status.device_serial = device_interfaces.device_serial and infra_status.device_status = 'connected' and device_interfaces.timestamp = (
            //                 select max(timestamp) from device_interfaces where device_serial = infra_status.device_serial
            //             )
            //         )
            //         `
            // } else {
            //     currentTrafficQuery =
            //         `
            //         with infra_status as (
            //             select distinct on (device_connection.device_serial) device_connection.device_serial, device_connection.device_status, device_connection.timestamp from public."Infrastructure" inner join device_connection on (
            //                 device_connection.device_serial = public."Infrastructure".mac_address and public."Infrastructure".org_id = '${org_id}' and public."Infrastructure".is_active= 'true' and public."Infrastructure".infra_category = 1
            //             ) order by device_connection.device_serial, device_connection.timestamp desc
            //         ) 
        
            //         select coalesce(sum(device_interfaces.modified_tx),0) as tx_bytes, coalesce(sum(device_interfaces.modified_rx),0) as rx_bytes from infra_status inner join device_interfaces on (
            //             infra_status.device_serial = device_interfaces.device_serial and infra_status.device_status = 'connected' and device_interfaces.timestamp = (
            //                 select max(timestamp) from device_interfaces where device_serial = infra_status.device_serial
            //             )
            //         )

            //         `
            // }

            // let currentTrafficResponse = await this.DataSource.execute(currentTrafficQuery)
            // let latestTxAvg = Number(currentTrafficResponse[0].tx_bytes)
            // let latestRxAvg = Number(currentTrafficResponse[0].rx_bytes)
            // responseObj['avg_tx_bytes'] = parseFloat(latestTxAvg.toFixed(1))
            // responseObj['avg_rx_bytes'] = parseFloat(latestRxAvg.toFixed(1))

            // if (!historical_trend) {
            //     return responseObj;    
            // }

//            let bucket_name = diffDays == 0 ? 'bucket_30_m' : 'bucket_1_d'

  //          let table_name =  diffDays == 0 ? `traffic_avg_${graphTableSingleDaySuffix}_org` : `traffic_avg_${graphTableMultiDaySuffix}_org`
    //        let frequency =  diffDays == 0 ? freqOneDay : freqMultiDay
            let bucket_name = 'bucket_30_m'// : 'bucket_1_d'

            let table_name =  `new_traffic_${graphTableSingleDaySuffix}_org`// : `traffic_avg_${graphTableMultiDaySuffix}_org`
            let frequency =   freqOneDay //: freqMultiDay

            let params = {diffDays, children, org_id, bucket_name, startDate, endDate, frequency, table_name, timezone_Offset}
            let graphDataUplinkQuery = this.orgGraphQuery.getUplinkTrafficTrendForOrg(params)
            let graphDataDownlinkQuery = this.orgGraphQuery.getDownlinkTrafficTrendForOrg(params)

            let res = await Promise.all([
                this.DataSource.execute(graphDataUplinkQuery),
                this.DataSource.execute(graphDataDownlinkQuery)
            ])
            let graphDataUplinkResponse = res[0]
            let graphDataDownlinkResponse = res[1]

            responseObj['uplink'] = diffDays == 0 ? Util.add30minutesToLabel(graphDataUplinkResponse) : graphDataUplinkResponse
            responseObj['downlink'] = diffDays == 0 ? Util.add30minutesToLabel(graphDataDownlinkResponse) : graphDataDownlinkResponse

            return responseObj;
        } catch (error) {
            this.error(` orgID: ${org_id} includesChildren: ${children} Error: `,error)
            Util.throwInternalError(error)
        }
    }


    // Userdevice Traffic API
    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.DEVICE.VIEW], checkForVenue: true } })
    @get('/traffic/userdevice/{mac}')
    @tags("APIs")
    @response(200, {
        description: 'successful operation',
        content: {
            'application/json': {
                schema: {
                    title: 'UserdeviceTraffic',
                    description: 'Traffic trend for a userdevice',
                    type: 'array',
                    items: {
                        type: 'object',
                        properties:
                        {
                            traffic: {
                                type: 'array',
                                items: {
                                    type: 'object',
                                    properties: userDeviceTrafficProperty
                                }
                            },
                        }
                    }
                },
            }
        },
    })

    async getDeviceUpDownData(
        @param.path.string('mac', {description: 'MAC of userdevice that need to be fetch'}) mac: string,
        @param.query.string('startDate', {required: true, description: 'Start date for data',schema: {type: 'string', format: 'date'}}) startDate: string,
        @param.query.string('endDate', {required: true, description: 'End date for data',schema: {type: 'string', format: 'date'}}) endDate: string,
        @param.query.string('timezoneOffset', {required: true, description: 'Timezone offset of user'}) timezone_Offset: string,
        @param.query.string('historical_trend', {required: false, description: 'Boolean to check if historical trend is required'}) historical_trend: boolean,
        @param.query.string('ssid', {required: false, description: 'Network name to which UE connected'}) ssid: string,
        @param.query.boolean('lastHour', {required: false, description: 'Set if realtime last hour data required'}) lastHour: boolean
    ): Promise<any | null> {
        const identId = this.currentUser?.identityId;
        try {
            let diffDays
            let graphDataQuery: any
            let responseObj = {} as any
            let re = new RegExp("^[a-fA-F0-9]{2}(:[a-fA-F0-9]{2}){5}$");                                
            historical_trend = historical_trend ? historical_trend : true
            let ssid_check = ssid ? ` and lower(ssid) = ${ssid.toLowerCase()} ` : ''
            let result = Util.processDatewithGraph(startDate, endDate, parseInt(timezone_Offset) || 0,true)
            startDate = result.startDate
            endDate = result.endDate
            diffDays = result.diffDays
      
            // Validating MAC address
            if (!re.test(mac.toLowerCase())) {
                this.error(`MAC:  ${mac} Error: ${ErrorMessage.INVALID_MAC_ADDRESS}}`)
                Util.throwCustomError(
                    400,
                    ErrorMessage.INVALID_MAC_ADDRESS,
                    ErrorCode.INVALID_MAC_ADDRESS
                )
            }

            

           

            let org_id = this.currentUser.sessionId//isExistsMACResponse[0]?.org_id
            let checkVenue: boolean = true

            //Validating venue access
            try{
                this.orgUtil.verifyVenueLevel({sessionId: org_id})
            } catch(e) {
                if(this.currentUser.permissionId != org_id) throw e
                checkVenue = false
            }

            let allowedVenueListQuery = ''
            let restrictedVenueListQuery = ''
            //Gathering allowed venue list

            if (this.currentUser.permissionId == org_id && (this.currentUser.allVenues == false) || checkVenue == false) {
                let allowedVenues = this.currentUser.venues
                let permittedVenues:any = []
                allowedVenues?.map((ele:any) => {
                  if(!ele.permissions.length || ele.permissions.includes("1:device") || ele.permissions.includes("4:device")) {
                    permittedVenues.push(ele.venueId)
                  }
                })
                if (permittedVenues.length){
                    let allowedVenueList = permittedVenues.join(',')
                    allowedVenueListQuery = `and venue_id in (${allowedVenueList})`
                } else return []
            } // Gather restricted venue list
            else if (this.currentUser.permissionId == org_id && this.currentUser.allVenues == true) {
                let restrictedVenues:any = []
                let customVenues = this.currentUser.venues
                customVenues?.map((ele:any) => {
                    try{
                        this.orgUtil.verifyVenueLevel({venueId: ele.venueId, sessionId: org_id})
                    } catch (e) {
                        restrictedVenues.push(ele.venueId)
                    }
                })
                restrictedVenueListQuery = restrictedVenues.length ? `and venue_id not in (${restrictedVenues.join(',')})` : ''
            }   


      
            
           let frequency =  freqOneDay
            let bucket_name = `bucket_${graphTableSingleDaySuffix}`
            let table_name = `traffic_avg_${graphTableSingleDaySuffix}_ue`

            let params = {diffDays, frequency, bucket_name, table_name, startDate, endDate, timezone_Offset, mac, ssid_check, lastHour}
            if (diffDays == 0 && !lastHour) {  // Fetch bi-hourly aggregated statistics for userdevice traffic
                graphDataQuery = this.clientGraphQuery.getTrafficTrendForClient(params)
             
                let graphDataResponse = await this.DataSource.execute(graphDataQuery)
                responseObj['traffic'] = Util.add30minutesToLabel(graphDataResponse)
            } else {  // Fetch daily aggregated statistics for userdevice traffic
                graphDataQuery = this.clientGraphQuery.getTrafficTrendForClient(params)
                
                let graphDataResponse = await this.DataSource.execute(graphDataQuery)
                responseObj['traffic'] = graphDataResponse
            }
            return responseObj;
        } catch (error) {
            this.error(` MAC_Address: ${mac} Error: `,error)
            Util.throwInternalError(error)
        }
    }



    // Network Traffic API
    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.NETWORK.VIEW], checkForVenue: true } })
    @get('/traffic/organization/{id}/network')
    @tags("APIs")
    @response(200, {
        description: 'successful operation',
        content: {
            'application/json': {
                schema: {
                    title: 'NetworkTraffic',
                    description: 'Traffic trend for a network',
                    type: 'object',
                    properties: {
                        traffic: {
                            type: 'array',
                            items: {
                                type: 'object',
                                properties: networkTrafficProperty
                            }
                        }
                    }
                },
            },
        }
    }
    )
    async getNetworkTraffic(
        @param.path.number('id', {description: 'ID of organization that need to be fetch'}) org_id: number,
        // @param.query.string('venueList', {required: true, description: 'Comma separated string for venue id'}) venues: string,
        @param.query.string('startDate', {required: true, description: 'Start date for data', schema: {type: 'string', format: 'date'}}) startDate: string,
        @param.query.string('endDate', {required: true, description: 'End date for data', schema: {type: 'string', format: 'date'}}) endDate: string,
        @param.query.string('timezoneOffset', {required: true, description: 'Timezone offset of user'}) timezone_Offset: string,
        @param.query.string('historical_trend', {required: false, description: 'Boolean to check if historical trend is required'}) historical_trend: boolean,
        @param.query.string('ssid', {required: true, description: 'SSID name for network'}) ssid: string,
        @param.query.number('network_id', {required: true, description: 'Network ID for which trafic is required', schema: {type: 'number'}}) network_id: number

    ): Promise<any | null> {
        const identId = this.currentUser?.identityId;
        try {
            let diffDays

            let responseObj = {} as any
            historical_trend = historical_trend ? historical_trend : true

            let result = Util.processDatewithGraph(startDate, endDate, parseInt(timezone_Offset) || 0,true)
            startDate = result.startDate
            endDate = result.endDate
            diffDays = result.diffDays
            ssid = ssid.toLowerCase().replace("'","`")

            // Validating if venues list is empty
            // if (!venues) {
            //     this.error(` orgID: ${org_id} Error: ${ErrorMessage.VENUE_LIST_NOT_FOUND}`)
            //     Util.throwCustomError(
            //         400,
            //         ErrorMessage.VENUE_LIST_NOT_FOUND,
            //         ErrorCode.VENUE_LIST_NOT_FOUND
            //     )
            // }

            // Validating if venues list is formatted properly in comma as a separated format
            let format = /[!@#$ %^&*()_+\-=\[\]{};':"\\/.<>\/?]/;
            // if (format.test(venues)) {
            //     this.error(` orgID: ${org_id} venueList: ${venues} Error: ${ErrorMessage.INVALID_VENUE_LIST_FORMAT}`)
            //     Util.throwCustomError(
            //         400,
            //         ErrorMessage.INVALID_VENUE_LIST_FORMAT,
            //         ErrorCode.INVALID_VENUE_LIST_FORMAT
            //     )
            // }

            // Validating if venue list element is NaN
            // var ven_list: any = venues.split(',');
            // for (let i = 0; i < ven_list.length; i++) {
            //     if (isNaN(ven_list[i])) {
            //         this.error(` orgID: ${org_id} venueList: ${ven_list} Error: ${ErrorMessage.INVALID_VENUE_ID}`)
            //         Util.throwCustomError(
            //             400,
            //             ErrorMessage.INVALID_VENUE_ID,
            //             ErrorCode.INVALID_VENUE_ID
            //         )
            //     }
            // }

            // Remove any duplicate entry
            // ven_list = [...new Set(ven_list)];

            // Validating if venue list IDs are valid and registered with system
            // let venue_tuples = `('${ven_list.join("','")}')`;
            // const venue_count = await this.DataSource.execute(`select count(*) from Public."Venue" where venue_id IN ${venue_tuples} and org_id = ${org_id} and is_active = true`);

            // if (venue_count[0].count != ven_list.length) {
            //     this.error(` orgID: ${org_id} venueList: ${ven_list} Error: ${ErrorMessage.VENUE_NOT_FOUND}`)
            //     Util.throwCustomError(
            //         404,
            //         ErrorMessage.VENUE_NOT_FOUND,
            //         ErrorCode.VENUE_NOT_FOUND
            //     )
            // }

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

            //Validating venue access
            let checkVenue: boolean = true

            try{
                this.orgUtil.verifyVenueLevel({sessionId: org_id})
            } catch(e) {
                if(this.currentUser.permissionId != org_id) throw e
                checkVenue = false
            }

            let allowedVenueListQuery = ''
            let restrictedVenueListQuery = ''
            //Gathering allowed venue list

            if (this.currentUser.permissionId == org_id && (this.currentUser.allVenues == false) || checkVenue == false) {
                let allowedVenues = this.currentUser.venues
                let permittedVenues:any = []
                allowedVenues?.map((ele:any) => {
                  if(!ele.permissions.length || ele.permissions.includes("1:device") || ele.permissions.includes("4:device")) {
                    permittedVenues.push(ele.venueId)
                  }
                })
                if (permittedVenues.length){
                    let allowedVenueList = permittedVenues.join(',')
                    allowedVenueListQuery = `and connected_devices.venue_id in (${allowedVenueList})`
                } else return []
            } // Gather restricted venue list
            else if (this.currentUser.permissionId == org_id && this.currentUser.allVenues == true) {
                let restrictedVenues:any = []
                let customVenues = this.currentUser.venues
                customVenues?.map((ele:any) => {
                    try{
                        this.orgUtil.verifyVenueLevel({venueId: ele.venueId, sessionId: org_id})
                    } catch (e) {
                        restrictedVenues.push(ele.venueId)
                    }
                })
                restrictedVenueListQuery = restrictedVenues.length ? `and connected_devices.venue_id not in (${restrictedVenues.join(',')})` : ''
            }   


            // Validating organization access
            const validateOrg = await this.orgUtil.verifyParent(org_id);

            // let bucket_name = diffDays == 0 ? 'bucket_30_m' : 'bucket_1_d'

            // let table_name =  diffDays == 0 ? `traffic_avg_${graphTableSingleDaySuffix}_network` : `traffic_avg_${graphTableMultiDaySuffix}_network`
            // let frequency =  diffDays == 0 ? freqOneDay : freqMultiDay
            let bucket_name = 'bucket_30_m'// : 'bucket_1_d'

            let table_name =  `traffic_avg_${graphTableSingleDaySuffix}_network`// : `traffic_avg_${graphTableMultiDaySuffix}_network`
            let frequency =  freqOneDay //: freqMultiDay

            let graphDataQuery = this.orgGraphQuery.getNetworkTrafficTrendForOrg( {diffDays, network_id, org_id, bucket_name, startDate, endDate, frequency, table_name, timezone_Offset})
            
            if (diffDays == 0) {  // Fetch bi-hourly aggregated statistics for network level device traffic
               
            let graphDataResponse = await this.DataSource.execute(graphDataQuery)
            responseObj['traffic'] = Util.add30minutesToLabel(graphDataResponse)

            } else {  // Fetch daily aggregated statistics for network level device traffic

                //console.log("--", graphDataQuery)

                let graphDataResponse = await this.DataSource.execute(graphDataQuery)
                responseObj['traffic'] = graphDataResponse
            }
            return responseObj;
        } catch (error) {
            this.error(` orgID: ${org_id}  Error: `,error)
            Util.throwInternalError(error)
        }
    }

}