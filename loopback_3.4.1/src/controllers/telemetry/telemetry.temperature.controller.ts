/*
- Telemtery Temperature APIs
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
    deviceTemperatureProperty,
    venueTemperatureProperty
} from '../properties'


import {
    InfrastructureRepository,
    VenueRepository,
    OrganizationRepository
} from '../../repositories';


import {
    graphTableSingleDaySuffix,
    freqOneDay
} from '../../constants/string'

import moment = require('moment');
import { InfraGraphQueryBuilder, VenueGraphQueryBuilder } from '../../services/datagrid/graph-queries';

export class TelemetryTemperatureController extends BaseLogger {
    constructor(
        @repository(InfrastructureRepository) public infrastructureRepository: InfrastructureRepository,
        @repository(VenueRepository) public venueRepository: VenueRepository,
        @repository(OrganizationRepository) public organizationRepository: OrganizationRepository,
        @inject(RestBindings.Http.REQUEST) protected req: Request,
        @inject('datasources.db') private DataSource: DbDataSource,
        @inject('services.org-service') private orgUtil: OrgUtility,
        @inject('services.venue-graph-query-builder') private venueGraphQuery: VenueGraphQueryBuilder,
        @inject('services.infra-graph-query-builder') private infraGraphQuery: InfraGraphQueryBuilder,
        @inject(AuthenticationBindings.CURRENT_USER, { optional: true }) private currentUser: IdentityContext,

    ) {
        currentUser = currentUser || {}
        super({method: currentUser.method, identifier:`${currentUser.tokenType} user:${currentUser?.identityId || 'unknown'}`, url: currentUser.url, os: currentUser.os, browser: currentUser.browser})
    }

    // Infrastructure Temperature API
    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.INFRA.VIEW, PERMISSION.INFRA_STATS.VIEW] } })
    @get('/temperature/device/{id}', {
        summary: 'Get time-series temperature data for infrastructure',
        description: `Returns temperature sensor readings over a specified date range for the specified infrastructure device with danger threshold information.

**Purpose:**
- Retrieve temperature trend data for infrastructure device monitoring
- Support single-day (bi-hourly) and multi-day (daily) aggregation intervals
- Provide danger threshold from infrastructure type configuration
- Enable temperature-based alerting and performance analysis

**Key Validations:**
- Infrastructure must exist and be active
- User must have access to the infrastructure's organization

**Path Parameters:**
- \`id\` (number, required): Infrastructure item ID

**Query Parameters:**
- \`startDate\` (string, optional): Start date for data (format: date, defaults to current date)
- \`endDate\` (string, optional): End date for data (format: date, defaults to current date)
- \`timezoneOffset\` (string, optional): User's timezone offset for date calculations (default: \`0\`)

**Response:**
- Returns object with \`dangerThreshold\` and \`temperatureTrend\` properties
- \`dangerThreshold\` (number or null): Maximum safe temperature from infrastructure type configuration
- \`temperatureTrend\` (array): Time-series temperature data points
  - Single-day queries: bi-hourly intervals with 30-minute labels added
  - Multi-day queries: daily intervals
  - Each data point includes timestamp and temperature readings

**Behavior:**
- Date range automatically processed and adjusted for timezone
- Queries \`temperature_avg_30_m_infra\` table for aggregated temperature data
- Single-day: returns bi-hourly aggregated statistics with added 30-minute labels
- Multi-day: returns daily aggregated statistics
- Danger threshold retrieved from \`InfraType\` table based on infrastructure's type
- Returns \`null\` for danger threshold if infrastructure type not found or threshold not configured
- Uses 30-minute bucket aggregation (\`bucket_30_m\`) for time-series data

**Error Responses:**
- \`404\`: Infrastructure not found
- \`403\`: Access denied to organization
- \`500\`: Internal server error`,
        responses: {
            '200': {
                description: 'successful operation',
                content: {
                    'application/json': {
                        schema: {
                            title: 'InfrastructureTemperature',
                            description: 'Temperature trend for an infrastructure',
                            type: 'object',
                            properties: {
                                dangerThreshold: {
                                    type: 'integer',
                                    default: null
                                },
                                temperatureTrend: {
                                    type: 'array',
                                    items: {
                                        type: 'object',
                                        properties: deviceTemperatureProperty
                                    }
                                },
                            }
                        },
                    },
                }
            }
        }
    })
    @tags("APIs")
    async getInfraTemperatureData(
        @param.path.number('id', {description: 'Infra item id of AP that need to be fetch'}) infra_item_id: Number,
        @param.query.string('startDate', { required: false, description: 'Start date for data', schema:{type: 'string', format:'date'} }) startDate: string,
        @param.query.string('endDate', { required: false, description: 'End date for data',schema:{type: 'string', format:'date'} }) endDate: string,
        @param.query.string('timezoneOffset', {required: false, description: 'Timezone offset of user'}) timezone_Offset: string,
        ): Promise<any | null> {
        const identId = this.currentUser?.identityId;
        try {
            let diffDays
            let graphDataQuery: any
            let responseObj = {} as any;
            let result = Util.processDatewithGraph(startDate || moment().format(), endDate || moment().format(), parseInt(timezone_Offset) || 0,true,false)
            startDate = result.startDate
            endDate = result.endDate
            diffDays = result.diffDays

            // Validating if infrastructure exists for request device serial
            const infra_details = await this.infrastructureRepository.findOne({
                where: { infraItemId: infra_item_id, isActive: true }, 
                fields: ['orgId', 'venueId', 'macAddress']
            });
            if (infra_details == null) {
                this.error(` infra item id: ${infra_item_id} Error: ${ErrorMessage.INFRASTRUCTURE_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
                    ErrorCode.INFRASTRUCTURE_NOT_FOUND,
                )
            }

            // Validating organization access
            let org_id: any = infra_details?.orgId
            let venue_id = infra_details?.venueId
            let device_serial = infra_details?.macAddress
            const validateOrg = await this.orgUtil.verifyParent(org_id);

            let bucket_name = 'bucket_30_m'

            let table_name =  `temperature_avg_${graphTableSingleDaySuffix}_infra`
            let frequency =  freqOneDay

            graphDataQuery = this.infraGraphQuery.getTemperatureTrendForInfra({diffDays, frequency, bucket_name, table_name, startDate, endDate, device_serial, timezone_Offset, org_id, venue_id})
            let graphDataResponse = await this.DataSource.execute(graphDataQuery)

            const query = 'select danger_threshold from "InfraType" where infra_type_id in (select infra_type_id from "Infrastructure" where infra_item_id = $1 and is_active = true)'

            const res = await this.DataSource.execute(query, [infra_item_id])

            responseObj["dangerThreshold"] = (res?.length > 0) ? res[0].danger_threshold : null;

            if (diffDays == 0) {  // Fetch bi-hourly aggregated statistics for userdevices connection
                responseObj["temperatureTrend"] = Util.add30minutesToLabel(graphDataResponse);
            } else {  // Fetch daily aggregated statistics for userdevices connection
                responseObj["temperatureTrend"] = graphDataResponse;
            }
            return responseObj;
        } catch (error) {
            this.error(` infra item id: ${infra_item_id} Error: `,error)
            Util.throwInternalError(error)
        }
    }



    // Venue Temperature API
    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.VENUE.VIEW, PERMISSION.VENUE_STATS.VIEW] } })
    @get('/temperature/venue/{id}', {
        summary: 'Get aggregated temperature data for venue',
        description: `Returns aggregated temperature sensor readings from all infrastructure devices at the specified venue over a date range with optional child venue inclusion.

**Purpose:**
- Retrieve venue-level temperature trend data from all infrastructure devices
- Support hierarchical venue aggregation with child venue inclusion
- Enable single-day (bi-hourly) and multi-day (daily) aggregation intervals
- Provide venue-wide temperature monitoring and analysis

**Key Validations:**
- Venue must exist and be active
- User must have access to the venue's organization

**Path Parameters:**
- \`id\` (number, required): Venue ID

**Query Parameters:**
- \`startDate\` (string, required): Start date for data (format: date)
- \`endDate\` (string, required): End date for data (format: date)
- \`children\` (boolean, required): Include child venues in aggregation
- \`timezoneOffset\` (string, required): User's timezone offset for date calculations
- \`historical_trend\` (boolean, optional): Boolean to check if historical trend is required (default: \`true\`)

**Response:**
- Returns object with \`temperatureTrend\` property
- \`temperatureTrend\` (array): Time-series aggregated temperature data points from all venue infrastructure
  - Single-day queries: bi-hourly intervals with 30-minute labels added
  - Multi-day queries: daily intervals
  - Each data point includes timestamp and aggregated temperature readings

**Behavior:**
- Date range processed and adjusted for timezone
- Queries \`temperature_avg_30_m_infra\` table for aggregated temperature data
- When \`children=true\`, includes temperature data from all descendant venues
- Single-day (diffDays = 0): returns bi-hourly aggregated statistics with added 30-minute labels
- Multi-day (diffDays > 0): returns daily aggregated statistics
- Aggregates temperature readings across all infrastructure devices at the venue
- Uses 30-minute bucket aggregation (\`bucket_30_m\`) for time-series data
- Historical trend parameter controls inclusion of historical data (default enabled)

**Error Responses:**
- \`404\`: Venue not found
- \`403\`: Access denied to organization
- \`500\`: Internal server error`,
        responses: {
            '200': {
                description: 'successful operation',
                content: {
                    'application/json': {
                        schema: {
                            title: 'VenueTemperature',
                            description: 'Temperature trend for a venue',
                            type: 'object',
                            properties: {
                                temperatureTrend: {
                                    type: 'array',
                                    items: {
                                        type: 'object',
                                        properties: venueTemperatureProperty
                                    }
                                },
                            }
                        },
                    },
                }
            }
        }
    })
    @tags("APIs")
    async getVenueTemperatureData(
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
            historical_trend = historical_trend ? historical_trend : true
            let result = Util.processDatewithGraph(startDate, endDate, parseInt(timezone_Offset) || 0,true)
            startDate = result.startDate
            endDate = result.endDate
            diffDays = result.diffDays
      
      
            // Validating if venue exists for request id
            const venue_details = await this.venueRepository.findOne({
                where: { venueId: venue_id, isActive: true },
                fields: ['orgId']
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

            let bucket_name = 'bucket_30_m'

            let table_name =  `temperature_avg_${graphTableSingleDaySuffix}_infra`
            let frequency =  freqOneDay

            let params = {diffDays, children, venue_id, frequency, bucket_name, table_name, startDate, endDate, timezone_Offset};

            let graphDataQuery = this.venueGraphQuery.getTemperatureTrendForVenue(params)
            let graphDataResponse = await this.DataSource.execute(graphDataQuery)

            if (diffDays == 0) {  // Fetch bi-hourly aggregated statistics for venue level device traffic
                responseObj['temperatureTrend'] = Util.add30minutesToLabel(graphDataResponse)
            } else {    // Fetch daily aggregated statistics for venue level device traffic
                responseObj['temperatureTrend'] = graphDataResponse
            }
           
            return responseObj;
        } catch (error) {
            this.error(` venueID: ${venue_id} includesChildren: ${children} Error: `,error)
            Util.throwInternalError(error)
        }
    }

}