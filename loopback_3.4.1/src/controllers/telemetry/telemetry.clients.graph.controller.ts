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
    @get('/userdevice/{mac}/phy', {
        responses: {
            '200': {
                description: 'PHY statistics retrieved successfully',
                content: {
                    'application/json': {
                        schema: {
                            title: 'ClientPhyGraph',
                            description: 'Time-series PHY layer statistics for client device',
                            type: 'array',
                            items: {
                                type: 'object',
                                properties: {
                                    label: {type: 'string', description: 'Timestamp label for the data point'},
                                    tx_phy_avg: {type: 'number', description: 'Average transmit PHY rate in Mbps'},
                                    rx_phy_avg: {type: 'number', description: 'Average receive PHY rate in Mbps'}
                                }
                            }
                        },
                    },
                }
            }
        },
        summary: "Get PHY rate trend for client device",
        description: `Returns time-series data of PHY (Physical Layer) transmission and reception rates for the specified wireless client device. Data is aggregated into time buckets based on the selected date range.

**Purpose:**
Provides insight into the client's physical layer performance over time, useful for troubleshooting connectivity issues and analyzing wireless performance trends.

**Key Validations:**
- MAC address must match valid format (XX:XX:XX:XX:XX:XX with hex digits)
- Date range automatically calculated if not provided (defaults to current day)
- Timezone offset validated and defaults to 0 if not provided

**Required Fields:**
- \`mac\` (path): Client device MAC address

**Path Parameters:**
- \`mac\` (string, pattern: [a-fA-F0-9]{2}(:[a-fA-F0-9]{2}){5}): Client MAC address in colon-separated format

**Query Parameters:**
- \`startDate\` (string, optional, format: date): Start date for trend data (defaults to current date)
- \`endDate\` (string, optional, format: date): End date for trend data (defaults to current date)
- \`timezoneOffset\` (string, optional): Timezone offset in minutes for timestamp conversion (defaults to 0)
- \`lastHour\` (boolean, optional): When \`true\`, returns only data from the last hour regardless of date parameters

**Response:**
Returns an array of time-series data points, each containing:
- \`label\` (string): Timestamp label for the data point
- \`tx_phy_avg\` (number): Average transmit PHY rate in Mbps for the time bucket
- \`rx_phy_avg\` (number): Average receive PHY rate in Mbps for the time bucket
- \`properties\` (object): Additional metadata for the data point

**Behavior:**
- **Time Bucketing**: Data aggregated into 30-minute buckets (\`bucket_30_m\`) for consistent visualization
- **Date Processing**: Automatically calculates date range difference to determine appropriate bucketing strategy
- **Same-Day Data**: When \`startDate\` equals \`endDate\` and \`lastHour=false\`, adds 30-minute interval labels to fill gaps
- **Real-time Mode**: When \`lastHour=true\`, fetches only the most recent 60 minutes of data
- **Default Values**: Missing parameters default to current timestamp and timezone UTC

**Error Responses:**
- **400**: Invalid MAC address format
- **500**: Database query errors or internal processing failures`,
    })
    @tags("APIs")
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
     @get('/userdevice/{mac}/rssi', {
         responses: {
             '200': {
                 description: 'RSSI trend data retrieved successfully',
                 content: {
                     'application/json': {
                         schema: {
                             title: 'ClientRSSIGraph',
                             description: 'Time-series RSSI measurements for client device',
                             type: 'array',
                             items: {
                                 type: 'object',
                                 properties: {
                                     label: {type: 'string'},
                                     rssi_avg: {type: 'number'}
                                 }
                             }
                         },
                     },
                 }
             }
         },
         summary: "Get RSSI signal strength trend for client",
         description: `Returns time-series data of RSSI (Received Signal Strength Indicator) measurements for the specified wireless client device. Data is aggregated into time buckets to show signal strength trends over the selected period.

**Purpose:**
Provides historical signal strength data for analyzing wireless connectivity quality, identifying coverage issues, and troubleshooting client connection problems.

**Key Validations:**
- MAC address must match valid format (XX:XX:XX:XX:XX:XX with hex digits)
- Date range automatically calculated if not provided (defaults to current day)
- Timezone offset validated and defaults to 0 if not provided

**Required Fields:**
- \`mac\` (path): Client device MAC address

**Path Parameters:**
- \`mac\` (string, pattern: [a-fA-F0-9]{2}(:[a-fA-F0-9]{2}){5}): Client MAC address in colon-separated format

**Query Parameters:**
- \`startDate\` (string, optional, format: date): Start date for trend data (defaults to current date)
- \`endDate\` (string, optional, format: date): End date for trend data (defaults to current date)
- \`timezoneOffset\` (string, optional): Timezone offset in minutes for timestamp conversion (defaults to 0)
- \`lastHour\` (boolean, optional): When \`true\`, returns only data from the last hour regardless of date parameters

**Response:**
Returns an array of time-series data points, each containing:
- \`label\` (string): Timestamp label for the data point
- \`rssi_avg\` (number): Average RSSI value in dBm for the time bucket (typically ranges from -30 dBm excellent to -90 dBm poor)

**Behavior:**
- **Time Bucketing**: Data aggregated into 30-minute buckets (\`bucket_30_m\`) for consistent trend visualization
- **Date Processing**: Automatically calculates date range difference to determine bucketing strategy
- **Same-Day Data**: When \`startDate\` equals \`endDate\` and \`lastHour=false\`, adds 30-minute interval labels to fill gaps in timeline
- **Real-time Mode**: When \`lastHour=true\`, fetches only the most recent 60 minutes of signal strength data
- **Default Values**: Missing date/timezone parameters default to current timestamp and UTC timezone
- **Signal Interpretation**: Higher (less negative) RSSI values indicate stronger signal strength

**Error Responses:**
- **400**: Invalid MAC address format
- **500**: Database query errors or internal processing failures`,
     })
     @tags("APIs")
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
