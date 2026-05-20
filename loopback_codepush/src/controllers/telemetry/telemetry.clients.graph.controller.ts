/*
- Telemtery Client APIs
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
    InfrastructureRepository,
    VenueRepository,
    OrganizationRepository
} from '../../repositories';
import { clientListProperty, eventsOrderByProperty } from '../properties';
import moment from 'moment';
import { offsetProperty, limitProperty } from './telemetry.userdevices.controller';
import { severityMapping } from '../../global';
import { ClientGraphQueryBuilder } from '../../services/datagrid/graph-queries';



export class TelemetryClientsGraphController extends BaseLogger {
    constructor(
        @repository(InfrastructureRepository) public infrastructureRepository: InfrastructureRepository,
        @repository(VenueRepository) public venueRepository: VenueRepository,
        @repository(OrganizationRepository) public organizationRepository: OrganizationRepository,
        @inject(RestBindings.Http.REQUEST) protected req: Request,
        @inject('datasources.db') private DataSource: DbDataSource,
        @inject('services.org-service') private orgUtil: OrgUtility,
        @inject(RestBindings.Http.RESPONSE) protected response: Response,
        @inject('services.client-graph-query-builder') private clientGraphQuery: ClientGraphQueryBuilder,
        @inject(AuthenticationBindings.CURRENT_USER, { optional: true }) private currentUser: IdentityContext,
    ) {
        currentUser = currentUser || {}
        super({method: currentUser.method, identifier:`${currentUser.tokenType} user:${currentUser?.identityId || 'unknown'}`, url: currentUser.url, os: currentUser.os, browser: currentUser.browser})
    }

 






    // Client details API
    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.DEVICE.VIEW], checkForVenue: true } })
    @get('/userdevice/{mac}/phy')
    @tags("APIs")
    @response(200, {
        description: 'successful operation',
        content: {


                'application/json': {
                    schema: {
                        title: 'ClientPhyGraph',
                        description: 'Client phy graph',
                        type: 'array',
                        items: {
                            type: 'object',
                            properties: {
                                label: {type: 'string',},
                                tx_phy_avg: {type: 'number',},
                                rx_phy_avg: {type: 'number',},
                                properties: {
                                    type: 'object',
                                    properties: {

                                    }
                                }
                            }
                        }
                    },
                },
            
        }
    }
    )
    async ClientPhyData(
        @param({
            name: 'mac',
            in: 'path',
            description: 'Client mac address',
            required: true,
            schema: { type: 'string' },
        })
        mac: string,
        @param.query.string('startDate', {required: false, description: 'Start date for data', schema:{type: 'string', format:'date'}}) startDate: string,
        @param.query.string('endDate', {required: false, description: 'End date for data',schema:{type: 'string', format:'date'}}) endDate: string,
        @param.query.string('timezoneOffset', {required: false, description: 'Timezone offset of user'}) timezone_Offset: string,
        @param.query.boolean('lastHour', {required: false, description: 'Set if realtime last hour data required'}) lastHour: boolean
        
    ): Promise<any | null> {
        try {
            let re = new RegExp("^[a-fA-F0-9]{2}(:[a-fA-F0-9]{2}){5}$");
            // Validating MAC address
            if (!re.test(mac.toLowerCase())) {
                this.error(`ClientData: MAC_Address: ${mac} Error: ${ErrorMessage.INVALID_MAC_ADDRESS}}`)
                Util.throwCustomError(
                    400,
                    ErrorMessage.INVALID_MAC_ADDRESS,
                    ErrorCode.INVALID_MAC_ADDRESS
                )
            }
            let result = Util.processDatewithGraph(startDate || moment().format(), endDate || moment().format(), parseInt(timezone_Offset) || 0, true)
             timezone_Offset = timezone_Offset || '0'
             startDate = result.startDate
             endDate = result.endDate
             let diffDays = result.diffDays
             let bucket_name = 'bucket_30_m'
             
             let graphDataQuery = this.clientGraphQuery.getPhyrateTrendForClient({diffDays, mac, startDate, endDate, timezone_Offset, bucket_name, lastHour})
             //console.log(graphDataQuery)
             let graphDataResponse = await this.DataSource.execute(graphDataQuery)
             return diffDays == 0 && !lastHour ? Util.add30minutesToLabel(graphDataResponse) : graphDataResponse
             
            

        } catch (error) {
            this.error(`ClientData: MAC_Address: ${mac} Error: `,error)
            Util.throwInternalError(error)
        }
    }
     // Client details API
     @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.DEVICE.VIEW], checkForVenue: true } })
     @get('/userdevice/{mac}/rssi')
     @tags("APIs")
     @response(200, {
         description: 'successful operation',
         content: {
                 'application/json': {
                     schema: {
                         title: 'ClientRSSIGraph',
                         description: 'Client rssi graph',
                         type: 'array',
                         items: {
                             type: 'object',
                             properties: {
                                 label: {type: 'string',},
                                 rssi_avg: {type: 'number',}
                             }
                         }
                     },
                 },
             
         }
     }
     )
     async ClientRSSIData(
         @param({
             name: 'mac',
             in: 'path',
             description: 'Client mac address',
             required: true,
             schema: { type: 'string' },
         })
         mac: string,
         @param.query.string('startDate', {required: false, description: 'Start date for data', schema:{type: 'string', format:'date'}}) startDate: string,
         @param.query.string('endDate', {required: false, description: 'End date for data',schema:{type: 'string', format:'date'}}) endDate: string,
         @param.query.string('timezoneOffset', {required: false, description: 'Timezone offset of user'}) timezone_Offset: string,
         @param.query.boolean('lastHour', {required: false, description: 'Set if realtime last hour data required'}) lastHour: boolean
        
     ): Promise<any | null> {
         try {
             let re = new RegExp("^[a-fA-F0-9]{2}(:[a-fA-F0-9]{2}){5}$"); 
             // Validating MAC address
             if (!re.test(mac.toLowerCase())) {
                 this.error(`ClientData: MAC_Address: ${mac} Error: ${ErrorMessage.INVALID_MAC_ADDRESS}}`)
                 Util.throwCustomError(
                     400,
                     ErrorMessage.INVALID_MAC_ADDRESS,
                     ErrorCode.INVALID_MAC_ADDRESS
                 )
             }
             let result = Util.processDatewithGraph(startDate || moment().format(), endDate || moment().format(), parseInt(timezone_Offset) || 0, true)
             timezone_Offset = timezone_Offset || '0'
             startDate = result.startDate
             endDate = result.endDate
             let diffDays = result.diffDays
             let bucket_name = 'bucket_30_m'
             
             let graphDataQuery = this.clientGraphQuery.getRSSITrendForClient({diffDays, mac, startDate, endDate, timezone_Offset, bucket_name, lastHour})
             
             //console.log(graphDataQuery)
             let graphDataResponse = await this.DataSource.execute(graphDataQuery)
             return diffDays == 0 && !lastHour ? Util.add30minutesToLabel(graphDataResponse) : graphDataResponse
             
 
         } catch (error) {
             this.error(`ClientData: MAC_Address: ${mac} Error: `,error)
             Util.throwInternalError(error)
         }
     }

}
