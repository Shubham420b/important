import {authenticate, AuthenticationBindings} from "@loopback/authentication";
import {inject} from "@loopback/core";
import {
  get,
  param,
  response,
  Response,
  RestBindings,
  tags
} from "@loopback/rest";

import {BaseLogger} from "../../logging";
import { OrgUtility } from '../../services/validateorg.service';
import {ErrorMessage, ErrorCode, Util} from "../../global";
import { venueDownlinkTrafficProperty, venueLoadProperty, venueUplinkTrafficProperty, venueUserdeviceProperty, vstackMetricsProperty } from "../properties";
import { VenueGraphQueryBuilder } from "../../services/datagrid/graph-queries";
import { freqOneDay, graphTableSingleDaySuffix } from "../../constants";
import { APIClientBindings, APIClientReq } from "../../components";
import { VenueRepository } from "../../repositories";
import { repository } from "@loopback/repository";
import { DbDataSource } from "../../datasources";
import { deviceMemoryProperty, deviceTemperatureProperty, venueTemperatureProperty } from "../properties";

const moment = require('moment');

/**
 * VStack Controller
 * Handles virtual stack management and operations
 */
export class VStackController extends BaseLogger {
  constructor(
    @repository(VenueRepository) public venueRepository: VenueRepository,
    @inject('datasources.db') private DataSource: DbDataSource,
    @inject("services.org-service") private orgUtil: OrgUtility,
    @inject('services.venue-graph-query-builder') private venueGraphQuery: VenueGraphQueryBuilder,
    @inject(RestBindings.Http.RESPONSE) protected response: Response,
    @inject(APIClientBindings.CLIENT_REQ) private apiClient: APIClientReq,
    @inject(AuthenticationBindings.CURRENT_USER, {optional: true})
    private currentUser: IdentityContext = {} as IdentityContext
  ) {
    super({
      method: currentUser.method,
      identifier: `${currentUser?.tokenType} user:${currentUser?.identityId || "unknown"}`,
      url: currentUser.url,
      os: currentUser.os,
      browser: currentUser.browser,
    });
  }

  @authenticate({ 
    strategy: 'auth0-jwt', 
    options: { scopes: [PERMISSION.VSTACK.VIEW] } 
  })
  @get('/venues/{id}/vstack/load', {
    summary: 'Get vStack CPU load trend for venue switches',
    description: `Returns aggregated CPU load average metrics for all switches in the vStack appliance with configurable time-series data and 30-minute bucketing.

**Purpose:**
- Retrieve CPU load trend data for vStack venue monitoring
- Support historical analysis with custom date ranges
- Enable load performance tracking across all switches in the vStack deployment
- Provide time-series data for graph visualization with timezone-aware formatting

**Key Validations:**
- Venue must exist and be active
- Venue must be configured as a vStack venue (\`vstack\` flag must be \`true\`)
- User must have access to venue's organization
- Date range validated and processed for graph queries

**Path Parameters:**
- \`id\` (number, required): Venue ID

**Query Parameters:**
- \`startDate\` (string, optional): Start date for data range (format: date; defaults to current date)
- \`endDate\` (string, optional): End date for data range (format: date; defaults to current date)
- \`timezoneOffset\` (string, optional): User's timezone offset in minutes for date formatting (defaults to \`0\`)

**Response:**
- \`loadTrend\` (array): Time-series array of CPU load data points
  - Each object contains load average metrics with timestamp
  - Properties defined by \`venueLoadProperty\` schema
  - Timestamps adjusted based on \`timezoneOffset\` parameter

**Behavior:**
- Venue validation: queries \`Venue\` table for \`venueId\`, \`isActive\`, \`orgId\`, \`vstack\` fields
- Organization access validated through \`verifyParent\` check
- vStack verification: throws error if \`vstack\` flag is not \`true\`
- Date processing:
  - Calls \`Util.processDatewithGraph\` to normalize date range
  - Calculates \`diffDays\` (difference between start and end dates)
  - Defaults to current date if not provided
- Graph query construction:
  - Uses 30-minute buckets (\`bucket_30_m\`)
  - Queries \`load_avg_1d_infra\` table from graph database
  - Frequency set to \`freqOneDay\` for daily aggregation
  - Filters by venue ID to include all switches
- Same-day queries (\`diffDays == 0\`):
  - Applies \`add30minutesToLabel\` transformation for intra-day labeling
  - Enhances time granularity for current-day monitoring
- Returns aggregated load data across all switches in vStack venue

**Error Responses:**
- \`404\`: Venue not found or not active
- \`400\`: Venue is not configured as vStack venue
- \`403\`: Access denied to organization
- \`500\`: Internal server error or graph database query failure`,
    responses: {
      '200': {
        description: 'Load trend for all switches in vstack venue',
        content: {
          'application/json': {
            schema: {
              title: 'VStackVenueLoad',
              description: 'Load trend for all switches in vstack venue',
              type: 'object',
              properties: {
                loadTrend: {
                  type: 'array',
                  items: {
                    type: 'object',
                    properties: venueLoadProperty
                  }
                }
              }
            }
          }
        }
      }
    }
  })
  @tags("APIs")
  async getVStackLoad(
    @param.path.number('id', {description: 'Venue ID that needs to be fetched'}) venue_id: number,
    @param.query.string('startDate', { required: false, description: 'Start date for data', schema:{type: 'string', format:'date'} }) startDate: string,
    @param.query.string('endDate', { required: false, description: 'End date for data',schema:{type: 'string', format:'date'} }) endDate: string,
    @param.query.string('timezoneOffset', {required: false, description: 'Timezone offset of user'}) timezone_Offset: string,
  ): Promise<any> {
    try {
      this.info(`Getting VStack load for venue ID: ${venue_id}`);

      let diffDays: number;
      let graphDataQuery: any;
      let responseObj = {} as any;
      let result = Util.processDatewithGraph(startDate || moment().format(), endDate || moment().format(), parseInt(timezone_Offset) || 0, true);
      startDate = result.startDate;
      endDate = result.endDate;
      diffDays = result.diffDays;

        const venue_details = await this.venueRepository.findOne({
            where: { venueId: venue_id, isActive: true },
            fields: [ 'orgId', 'vstack']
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

      if (!venue_details?.vstack) {
        this.error(` venueID: ${venue_id} Error: ${ErrorMessage.VENUE_NOT_VSTACK}`)
        Util.throwCustomError(
          400,
          ErrorMessage.VENUE_NOT_VSTACK,
          ErrorCode.VENUE_NOT_VSTACK,
        )
      }

      let bucket_name = 'bucket_30_m';
      let table_name = `load_avg_${graphTableSingleDaySuffix}_infra`;
      let frequency = freqOneDay;

      graphDataQuery = this.venueGraphQuery.getLoadTrendForVstackVenue({diffDays, frequency, bucket_name, table_name, startDate, endDate, venue_id});
      // console.log("Graph Query: ", graphDataQuery);
      
      let graphDataResponse = await this.DataSource.execute(graphDataQuery);

      if (diffDays == 0) {
        graphDataResponse = Util.add30minutesToLabel(graphDataResponse);
      }
      
      responseObj["loadTrend"] = graphDataResponse;

      return responseObj;

    } catch (error: any) {
      this.error(`Error getting VStack load for venue ${venue_id}: ${Util.stringifyError(error)}`);
      Util.throwInternalError(error);
    }
  }

  @authenticate({ 
    strategy: 'auth0-jwt', 
    options: { scopes: [PERMISSION.VSTACK.VIEW] } 
  })
  @get('/venues/{id}/vstack/memory', {
    summary: 'Get vStack memory usage trend for venue switches',
    description: `Returns aggregated memory utilization metrics for all switches in the vStack appliance with configurable time-series data and 30-minute bucketing.

**Purpose:**
- Retrieve memory utilization trend data for vStack venue monitoring
- Support historical memory analysis with custom date ranges
- Enable memory performance tracking across all switches in the vStack deployment
- Provide time-series data for graph visualization with timezone-aware formatting

**Key Validations:**
- Venue must exist and be active
- Venue must be configured as a vStack venue (\`vstack\` flag must be \`true\`)
- User must have access to venue's organization
- Date range validated and processed for graph queries

**Path Parameters:**
- \`id\` (number, required): Venue ID

**Query Parameters:**
- \`startDate\` (string, optional): Start date for data range (format: date; defaults to current date)
- \`endDate\` (string, optional): End date for data range (format: date; defaults to current date)
- \`timezoneOffset\` (string, optional): User's timezone offset in minutes for date formatting (defaults to \`0\`)

**Response:**
- \`memoryTrend\` (array): Time-series array of memory utilization data points
  - Each object contains memory usage metrics with timestamp
  - Properties defined by \`deviceMemoryProperty\` schema
  - Timestamps adjusted based on \`timezoneOffset\` parameter

**Behavior:**
- Venue validation: queries \`Venue\` table for \`venueId\`, \`isActive\`, \`orgId\`, \`vstack\` fields
- Organization access validated through \`verifyParent\` check
- vStack verification: throws error if \`vstack\` flag is not \`true\`
- Date processing:
  - Calls \`Util.processDatewithGraph\` to normalize date range
  - Calculates \`diffDays\` (difference between start and end dates)
  - Defaults to current date if not provided
- Graph query construction:
  - Uses 30-minute buckets (\`bucket_30_m\`)
  - Queries \`memory_avg_1d_infra\` table from graph database
  - Frequency set to \`freqOneDay\` for daily aggregation
  - Filters by venue ID to include all switches
- Same-day queries (\`diffDays == 0\`):
  - Applies \`add30minutesToLabel\` transformation for intra-day labeling
  - Enhances time granularity for current-day monitoring
- Returns aggregated memory data across all switches in vStack venue

**Error Responses:**
- \`404\`: Venue not found or not active
- \`400\`: Venue is not configured as vStack venue
- \`403\`: Access denied to organization
- \`500\`: Internal server error or graph database query failure`,
    responses: {
      '200': {
        description: 'Memory trend for all switches in vstack venue',
        content: {
          'application/json': {
            schema: {
              title: 'VStackVenueMemory',
              description: 'Memory trend for all switches in vstack venue',
              type: 'object',
              properties: {
                memoryTrend: {
                  type: 'array',
                  items: {
                    type: 'object',
                    properties: deviceMemoryProperty
                  }
                }
              }
            }
          }
        }
      }
    }
  })
  @tags("APIs")
  async getVStackMemory(
    @param.path.number('id', {description: 'Venue ID that needs to be fetched'}) venue_id: number,
    @param.query.string('startDate', { required: false, description: 'Start date for data', schema:{type: 'string', format:'date'} }) startDate: string,
    @param.query.string('endDate', { required: false, description: 'End date for data',schema:{type: 'string', format:'date'} }) endDate: string,
    @param.query.string('timezoneOffset', {required: false, description: 'Timezone offset of user'}) timezone_Offset: string,
  ): Promise<any> {
    try {
      this.info(`Getting VStack memory for venue ID: ${venue_id}`);

      let diffDays: number;
      let graphDataQuery: any;
      let responseObj = {} as any;
      let result = Util.processDatewithGraph(startDate || moment().format(), endDate || moment().format(), parseInt(timezone_Offset) || 0, true);
      startDate = result.startDate;
      endDate = result.endDate;
      diffDays = result.diffDays;

      const venue_details = await this.venueRepository.findOne({
            where: { venueId: venue_id, isActive: true },
            fields: [ 'orgId', 'vstack']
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

      if (!venue_details?.vstack) {
        this.error(` venueID: ${venue_id} Error: ${ErrorMessage.VENUE_NOT_VSTACK}`)
        Util.throwCustomError(
          400,
          ErrorMessage.VENUE_NOT_VSTACK,
          ErrorCode.VENUE_NOT_VSTACK,
        )
      }

      let bucket_name = 'bucket_30_m';
      let table_name = `memory_avg_${graphTableSingleDaySuffix}_infra`;
      let frequency = freqOneDay;

      graphDataQuery = this.venueGraphQuery.getMemoryTrendForVstackVenue({diffDays, frequency, bucket_name, table_name, startDate, endDate, venue_id});
      // console.log("Graph Query: ", graphDataQuery);
      
      let graphDataResponse = await this.DataSource.execute(graphDataQuery);

      if (diffDays == 0) {
        graphDataResponse = Util.add30minutesToLabel(graphDataResponse);
      }
      
      responseObj["memoryTrend"] = graphDataResponse;

      return responseObj;

    } catch (error: any) {
      this.error(`Error getting VStack memory for venue ${venue_id}: ${Util.stringifyError(error)}`);
      Util.throwInternalError(error);
    }
  }

  @authenticate({ 
    strategy: 'auth0-jwt', 
    options: { scopes: [PERMISSION.VSTACK.VIEW] } 
  })
  @get('/venues/{id}/vstack/temperature', {
    summary: 'Get vStack temperature trend for venue switches',
    description: `Returns aggregated temperature sensor readings for all switches in the vStack appliance with configurable time-series data and 30-minute bucketing.

**Purpose:**
- Retrieve temperature trend data for vStack venue environmental monitoring
- Support historical temperature analysis with custom date ranges
- Enable thermal performance tracking across all switches in the vStack deployment
- Provide time-series data for thermal management and graph visualization with timezone-aware formatting

**Key Validations:**
- Venue must exist and be active
- Venue must be configured as a vStack venue (\`vstack\` flag must be \`true\`)
- User must have access to venue's organization
- Date range validated and processed for graph queries

**Path Parameters:**
- \`id\` (number, required): Venue ID

**Query Parameters:**
- \`startDate\` (string, optional): Start date for data range (format: date; defaults to current date)
- \`endDate\` (string, optional): End date for data range (format: date; defaults to current date)
- \`timezoneOffset\` (string, optional): User's timezone offset in minutes for date formatting (defaults to \`0\`)

**Response:**
- \`temperatureTrend\` (array): Time-series array of temperature sensor data points
  - Each object contains temperature readings with timestamp
  - Properties defined by \`venueTemperatureProperty\` schema
  - Timestamps adjusted based on \`timezoneOffset\` parameter

**Behavior:**
- Venue validation: queries \`Venue\` table for \`venueId\`, \`isActive\`, \`orgId\`, \`vstack\` fields
- Organization access validated through \`verifyParent\` check
- vStack verification: throws error if \`vstack\` flag is not \`true\`
- Date processing:
  - Calls \`Util.processDatewithGraph\` to normalize date range
  - Calculates \`diffDays\` (difference between start and end dates)
  - Defaults to current date if not provided
- Graph query construction:
  - Uses 30-minute buckets (\`bucket_30_m\`)
  - Queries \`temperature_avg_1d_infra\` table from graph database
  - Frequency set to \`freqOneDay\` for daily aggregation
  - Filters by venue ID to include all switches
- Same-day queries (\`diffDays == 0\`):
  - Applies \`add30minutesToLabel\` transformation for intra-day labeling
  - Enhances time granularity for current-day monitoring
- Returns aggregated temperature data across all switches in vStack venue

**Error Responses:**
- \`404\`: Venue not found or not active
- \`400\`: Venue is not configured as vStack venue
- \`403\`: Access denied to organization
- \`500\`: Internal server error or graph database query failure`,
    responses: {
      '200': {
        description: 'Temperature trend for all switches in vstack venue',
        content: {
          'application/json': {
            schema: {
              title: 'VStackVenueTemperature',
              description: 'Temperature trend for all switches in vstack venue',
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
            }
          }
        }
      }
    }
  })
  @tags("APIs")
  async getVStackTemperature(
    @param.path.number('id', {description: 'Venue ID that needs to be fetched'}) venue_id: number,
    @param.query.string('startDate', { required: false, description: 'Start date for data', schema:{type: 'string', format:'date'} }) startDate: string,
    @param.query.string('endDate', { required: false, description: 'End date for data',schema:{type: 'string', format:'date'} }) endDate: string,
    @param.query.string('timezoneOffset', {required: false, description: 'Timezone offset of user'}) timezone_Offset: string,
  ): Promise<any> {
    try {
      this.info(`Getting VStack temperature for venue ID: ${venue_id}`);

      let diffDays: number;
      let graphDataQuery: any;
      let responseObj = {} as any;
      let result = Util.processDatewithGraph(startDate || moment().format(), endDate || moment().format(), parseInt(timezone_Offset) || 0, true);
      startDate = result.startDate;
      endDate = result.endDate;
      diffDays = result.diffDays;

      const venue_details = await this.venueRepository.findOne({
            where: { venueId: venue_id, isActive: true },
            fields: [ 'orgId', 'vstack']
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

      if (!venue_details?.vstack) {
        this.error(` venueID: ${venue_id} Error: ${ErrorMessage.VENUE_NOT_VSTACK}`)
        Util.throwCustomError(
          400,
          ErrorMessage.VENUE_NOT_VSTACK,
          ErrorCode.VENUE_NOT_VSTACK,
        )
      }

      let bucket_name = 'bucket_30_m';
      let table_name = `temperature_avg_${graphTableSingleDaySuffix}_infra`;
      let frequency = freqOneDay;

      graphDataQuery = this.venueGraphQuery.getTemperatureTrendForVstackVenue({diffDays, frequency, bucket_name, table_name, startDate, endDate, venue_id});
      // console.log("Graph Query: ", graphDataQuery);
      
      let graphDataResponse = await this.DataSource.execute(graphDataQuery);

      if (diffDays == 0) {
        graphDataResponse = Util.add30minutesToLabel(graphDataResponse);
      }
      
      responseObj["temperatureTrend"] = graphDataResponse;

      return responseObj;

    } catch (error: any) {
      this.error(`Error getting VStack temperature for venue ${venue_id}: ${Util.stringifyError(error)}`);
      Util.throwInternalError(error);
    }
  }

  @authenticate({ 
    strategy: 'auth0-jwt', 
    options: { scopes: [PERMISSION.VSTACK.VIEW] } 
  })
  @get('/venues/{id}/vstack/clients', {
    summary: 'Get vStack wired client count trend for venue',
    description: `Returns aggregated wired client device counts for all switches in the vStack appliance with configurable time-series data and 30-minute bucketing.

**Purpose:**
- Retrieve wired client count trend data for vStack venue monitoring
- Support historical client connectivity analysis with custom date ranges
- Enable client device tracking across all switches in the vStack deployment
- Provide time-series data for client usage visualization with timezone-aware formatting

**Key Validations:**
- Venue must exist and be active
- Venue must be configured as a vStack venue (\`vstack\` flag must be \`true\`)
- User must have access to venue's organization
- Date range validated and processed for graph queries

**Path Parameters:**
- \`id\` (number, required): Venue ID

**Query Parameters:**
- \`startDate\` (string, optional): Start date for data range (format: date; defaults to current date)
- \`endDate\` (string, optional): End date for data range (format: date; defaults to current date)
- \`timezoneOffset\` (string, optional): User's timezone offset in minutes for date formatting (defaults to \`0\`)

**Response:**
- \`userdeviceTrend\` (array): Time-series array of wired client count data points
  - Each object contains client device counts with timestamp
  - Properties defined by \`venueUserdeviceProperty\` schema
  - Timestamps adjusted based on \`timezoneOffset\` parameter
  - Counts only wired clients connected through vStack switches

**Behavior:**
- Venue validation: queries \`Venue\` table for \`venueId\`, \`isActive\`, \`orgId\`, \`vstack\` fields
- Organization access validated through \`verifyParent\` check
- vStack verification: throws error if \`vstack\` flag is not \`true\`
- Date processing:
  - Calls \`Util.processDatewithGraph\` to normalize date range
  - Calculates \`diffDays\` (difference between start and end dates)
  - Defaults to current date if not provided
- Graph query construction:
  - Uses 30-minute buckets (\`bucket_30_m\`)
  - Queries \`userdevice_count_1d_infra\` table from graph database
  - Frequency set to \`freqOneDay\` for daily aggregation
  - Filters by venue ID to include all switches
  - Counts wired clients only (switch-connected devices)
- Same-day queries (\`diffDays == 0\`):
  - Applies \`add30minutesToLabel\` transformation for intra-day labeling
  - Enhances time granularity for current-day monitoring
- Returns aggregated wired client counts across all switches in vStack venue

**Error Responses:**
- \`404\`: Venue not found or not active
- \`400\`: Venue is not configured as vStack venue
- \`403\`: Access denied to organization
- \`500\`: Internal server error or graph database query failure`,
    responses: {
      '200': {
        description: 'Wired client trend for all switches in vstack venue',
        content: {
          'application/json': {
            schema: {
              title: 'VStackVenueWiredClients',
              description: 'Wired client trend for all switches in vstack venue',
              type: 'object',
              properties: {
                userdeviceTrend: {
                  type: 'array',
                  items: {
                      type: 'object',
                      properties: venueUserdeviceProperty
                  }
                },
              }
            }
          }
        }
      }
    }
  })
  @tags("APIs")
  async getVStackClients(
    @param.path.number('id', {description: 'Venue ID that needs to be fetched'}) venue_id: number,
    @param.query.string('startDate', { required: false, description: 'Start date for data', schema:{type: 'string', format:'date'} }) startDate: string,
    @param.query.string('endDate', { required: false, description: 'End date for data',schema:{type: 'string', format:'date'} }) endDate: string,
    @param.query.string('timezoneOffset', {required: false, description: 'Timezone offset of user'}) timezone_Offset: string,
  ): Promise<any> {
    try {
      this.info(`Getting VStack clients for venue ID: ${venue_id}`);

      let diffDays: number;
      let graphDataQuery: any;
      let responseObj = {} as any;
      let result = Util.processDatewithGraph(startDate || moment().format(), endDate || moment().format(), parseInt(timezone_Offset) || 0, true);
      startDate = result.startDate;
      endDate = result.endDate;
      diffDays = result.diffDays;

      const venue_details = await this.venueRepository.findOne({
            where: { venueId: venue_id, isActive: true },
            fields: [ 'orgId', 'vstack']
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

      if (!venue_details?.vstack) {
        this.error(` venueID: ${venue_id} Error: ${ErrorMessage.VENUE_NOT_VSTACK}`)
        Util.throwCustomError(
          400,
          ErrorMessage.VENUE_NOT_VSTACK,
          ErrorCode.VENUE_NOT_VSTACK,
        )
      }

      let bucket_name = 'bucket_30_m';
      let table_name = `userdevice_count_${graphTableSingleDaySuffix}_infra`;
      let frequency = freqOneDay;

      graphDataQuery = this.venueGraphQuery.getUserdeviceTrendForVstackVenue({diffDays, frequency, bucket_name, table_name, startDate, endDate, venue_id});
      // console.log("Graph Query: ", graphDataQuery);
      
      let graphDataResponse = await this.DataSource.execute(graphDataQuery);

      if (diffDays == 0) {
        graphDataResponse = Util.add30minutesToLabel(graphDataResponse);
      }
      
      responseObj["userdeviceTrend"] = graphDataResponse;

      return responseObj;

    } catch (error: any) {
      this.error(`Error getting VStack clients for venue ${venue_id}: ${Util.stringifyError(error)}`);
      Util.throwInternalError(error);
    }
  }

  @authenticate({ 
    strategy: 'auth0-jwt', 
    options: { scopes: [PERMISSION.VSTACK.VIEW] } 
  })
  @get('/venues/{id}/vstack/metrics', {
    summary: 'Get comprehensive vStack metrics summary for venue',
    description: `Returns real-time aggregated performance metrics for the vStack venue including switch counts, alarms, health status, uptime, ports, firmware, and connected clients.

**Purpose:**
- Retrieve comprehensive vStack venue metrics for dashboard overview
- Provide real-time health status and operational metrics
- Enable quick assessment of vStack deployment status
- Support monitoring of switches, ports, clients, and alerts in a single call
- Include child venue rollup for hierarchical metrics aggregation

**Key Validations:**
- Venue must exist and be active
- Venue must be configured as a vStack venue (\`vstack\` flag must be \`true\`)
- User must have access to venue's organization

**Path Parameters:**
- \`id\` (number, required): Venue ID

**Response:**
- \`totalSwitchCount\` (number): Total number of switches in vStack venue (including child venues)
- \`onlineSwitchCount\` (number): Number of connected switches
- \`criticalAlarms\` (number): Count of critical alarms (\`alert_impact = 2\`)
- \`majorAlarms\` (number): Count of major alarms (\`alert_impact = 1\`)
- \`minorAlarms\` (number): Count of minor alarms (\`alert_impact = 0\`)
- \`healthStatus\` (string): Overall health status (\`Red\`, \`Yellow\`, \`Green\`)
  - \`Red\`: All switches offline OR critical alarms exist
  - \`Yellow\`: Some switches offline OR major/minor alarms exist (and not Red)
  - \`Green\`: All switches online AND no alarms
- \`uptimeReported\` (string): Average uptime of connected switches (rounded to nearest integer)
- \`firmwareVersion\` (string): Current firmware version from firmware microservice
- \`totalPorts\` (number): Total number of upstream ports across all switches
- \`onlinePorts\` (number): Number of ports with carrier signal (\`carrier = true\` and switch \`status = connected\`)
- \`connectedClients\` (number): Number of wired clients connected to switches

**Behavior:**
- Venue validation: queries \`Venue\` table for \`venueId\`, \`isActive\`, \`orgId\`, \`vstack\` fields
- Organization access validated through \`verifyParent\` check
- vStack verification: throws error if \`vstack\` flag is not \`true\`
- Parallel metric queries (4 concurrent operations):
  1. **Metrics query**: PostgreSQL CTE-based query
     - Builds \`venue_list\` CTE with venue and all child venues from \`children\` array
     - Filters infrastructure for category 2 (switches only) with \`is_active = true\`
     - Joins with \`alerts\` table for open alarms (\`alert_status = 'open'\`)
     - Checks venue ID in \`affected_venues\` array and \`children\` array for hierarchical rollup
     - Aggregates switch counts, uptime average, alarm counts by severity
     - Calculates \`healthStatus\` with CASE logic (Red/Yellow/Green)
  2. **Ports query**: PostgreSQL query on \`infra_stats_realtime\` table
     - Joins with \`Infrastructure\` on \`mac_address\` = \`device_serial\`
     - Parses \`link_state_json->'upstream'\` JSONB for port states
     - Counts total ports and online ports (carrier signal detection)
     - Filters by venue list (including children) and \`infra_category = 2\`
  3. **Firmware query**: Calls firmware microservice API
     - Endpoint: \`GET /firmware/upgrade/details?venueId={id}\`
     - Returns current firmware version information
  4. **Clients query**: Internal API call to telemetry service
     - Endpoint: \`GET /api/v1/userdevice/venue/{id}/clients/count\`
     - Parameters: \`columns=Name,MAC Address&source=Switch&children=true\`
     - Returns wired client counts from switches
     - Extracts \`wired\` property from response
- Returns null for any metric that fails or has no data
- All queries include child venues for complete vStack deployment view

**Error Responses:**
- \`404\`: Venue not found or not active
- \`400\`: Venue is not configured as vStack venue
- \`403\`: Access denied to organization
- \`500\`: Internal server error, database query failure, or microservice communication failure`,
    responses: {
      '200': {
        description: 'Get metrics for a vstack venue',
        content: {
          'application/json': {
            schema: {
              title: 'VStackVenueMetrics',
              description: 'Get metrics for a vstack venue',
              type: 'object',
              properties: vstackMetricsProperty
            }
          }
        }
      }
    }
  })
  @tags("APIs")
  async getVStackMetrics(
    @param.path.number('id', {description: 'Venue ID that needs to be fetched'}) venue_id: number,
  ): Promise<any> {
    try {
      this.info(`Getting VStack metrics for venue ID: ${venue_id}`);

      const venue_details = await this.venueRepository.findOne({
            where: { venueId: venue_id, isActive: true },
            fields: [ 'orgId', 'vstack']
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

      if (!venue_details?.vstack) {
        this.error(` venueID: ${venue_id} Error: ${ErrorMessage.VENUE_NOT_VSTACK}`)
        Util.throwCustomError(
          400,
          ErrorMessage.VENUE_NOT_VSTACK,
          ErrorCode.VENUE_NOT_VSTACK,
        )
      }

      const metricsQuery = `
          with venue_list as (
            select unnest(children) as venue_id from public."Venue" where venue_id = $1 and is_active = true
            union
            select $2 as venue_id
          ),
          infras AS (
              SELECT 
                  infra_item_id,
                  venue_id,
                  infra_category,
                  status,
                  uptime_reported,
                  enabled
              FROM "Infrastructure"
              WHERE is_active = TRUE
                AND infra_category = 2
          ),
          alert AS (
              SELECT 
                  id,
                  venue_id,
                  affected_venues,
                  alert_type,
                  alert_impact
              FROM alerts
              WHERE alert_status = 'open'
          ),
          venue_result AS (
              SELECT 
                  venue.venue_id,

                  -- Infra counts
                  COUNT(DISTINCT infra_item_id) FILTER (WHERE status = 'connected' and infra_category = 2)::int AS onlineSwitchCount,
                  COUNT(DISTINCT infra_item_id) FILTER (WHERE infra_category = 2)::int AS totalSwitchCount,

                  -- Uptime
                  COALESCE(
                      ROUND(
                          AVG(uptime_reported::numeric) 
                              FILTER (WHERE status = 'connected' AND enabled = TRUE),
                      0)::double precision,
                  0) AS uptimereported,

                  -- Alarm counts
                  COUNT(DISTINCT alert.id) FILTER (WHERE alert_type = 'alarm' AND alert_impact = 2)::int AS criticalalarm,
                  COUNT(DISTINCT alert.id) FILTER (WHERE alert_type = 'alarm' AND alert_impact = 1)::int AS majoralarm,
                  COUNT(DISTINCT alert.id) FILTER (WHERE alert_type = 'alarm' AND alert_impact = 0)::int AS minoralarm,

                  -- HealthStatus logic
                  CASE
                      -- RED: all switches offline OR critical alarms exist
                      WHEN COUNT(DISTINCT infra_item_id) FILTER (WHERE status = 'connected') = 0
                          OR COUNT(DISTINCT alert.id) FILTER (WHERE alert_type = 'alarm' AND alert_impact = 2) > 0
                      THEN 'Red'

                      -- YELLOW: some offline OR major/minor alarms (and not RED)
                      WHEN COUNT(DISTINCT infra_item_id) FILTER (WHERE status = 'connected')
                              < COUNT(DISTINCT infra_item_id)
                          OR COUNT(DISTINCT alert.id) FILTER (WHERE alert_type = 'alarm' AND alert_impact IN (0,1)) > 0
                      THEN 'Yellow'

                      -- GREEN: all online AND no alarms
                      ELSE 'Green'
                  END AS healthStatus

              FROM "Venue" venue
              LEFT JOIN infras 
                  ON (infras.venue_id = venue.venue_id OR infras.venue_id = ANY(venue.children))
              LEFT JOIN alert 
                  ON (
                      alert.venue_id = venue.venue_id
                      OR alert.venue_id = ANY(venue.children)
                      OR venue.venue_id = ANY(alert.affected_venues)
                      OR (venue.children && alert.affected_venues)
                  )
              WHERE venue.is_active = TRUE 
                AND venue.venue_id in (SELECT venue_id FROM venue_list)
              GROUP BY venue.venue_id
          )
        SELECT
            onlineSwitchCount AS "onlineSwitchCount",
            totalSwitchCount AS "totalSwitchCount",
            uptimereported AS "uptimeReported",
            criticalalarm AS "criticalAlarm",
            majoralarm AS "majorAlarm",
            minoralarm AS "minorAlarm",
            healthStatus AS "healthStatus"
        FROM venue_result;
      `;

      const portsQuery = `
        with venue_list as (
          select unnest(children) as venue_id from public."Venue" where venue_id = $1 and is_active = true
          union
          select $2 as venue_id
        )
        SELECT
          SUM(total_ports)::integer AS "totalPorts",
          SUM(online_ports)::integer AS "onlinePorts"
        FROM (
          SELECT
            COUNT(*) AS total_ports,
            COUNT(*) FILTER (WHERE i.status = 'connected' AND (value->>'carrier')::boolean = true) AS online_ports
          FROM infra_stats_realtime r
          JOIN "Infrastructure" i
            ON r.device_serial = i.mac_address
          , LATERAL jsonb_each(r.link_state_json->'upstream') AS ports(key, value)
          WHERE r.venue_id IN (SELECT venue_id FROM venue_list)
            AND r.infra_category = 2
          and i.is_active = true
        ) AS switch_counts;
        `;

      const [metricsResult, portsResult, firmwareRes, clientRes] = await Promise.all([
        this.DataSource.execute(metricsQuery, [venue_id, venue_id]),
        this.DataSource.execute(portsQuery, [venue_id, venue_id]),
        this.apiClient.interMicroServiceCall({method:'GET', url:`${process.env.FIRMWARE_URL}/firmware/upgrade/details?venueId=${venue_id}`}),
        this.apiClient.interMicroServiceCallUsingReq({method:'GET', url:`http://localhost:${process.env.PORT}/api/v1/userdevice/venue/${venue_id}/clients/count?columns=Name,MAC%20Address&source=Switch&children=true`})
      ]);

      this.debug("clientRes: ", clientRes?.data);
      
      const responseMetrics = {
        "totalSwitchCount": metricsResult?.[0]?.totalSwitchCount ?? null,
        "onlineSwitchCount": metricsResult?.[0]?.onlineSwitchCount ?? null,
        "criticalAlarms": metricsResult?.[0]?.criticalAlarm ?? null,
        "majorAlarms": metricsResult?.[0]?.majorAlarm ?? null,
        "minorAlarms": metricsResult?.[0]?.minorAlarm ?? null,
        "healthStatus": metricsResult?.[0]?.healthStatus ?? null,
        "uptimeReported": metricsResult?.[0]?.uptimeReported ? String(metricsResult[0].uptimeReported) : null,
        "firmwareVersion": firmwareRes?.data?.firmwareVersion ?? null,
        "totalPorts": portsResult?.[0]?.totalPorts ?? null,
        "onlinePorts": portsResult?.[0]?.onlinePorts ?? null,
        "connectedClients": clientRes?.data?.wired ?? null
      };

      return responseMetrics;

    } catch (error: any) {
      this.error(`Error getting VStack metrics for venue ${venue_id}: ${Util.stringifyError(error)}`);
      Util.throwInternalError(error);
    }
  }

  @authenticate({ 
    strategy: 'auth0-jwt', 
    options: { scopes: [PERMISSION.VSTACK.VIEW] } 
  })
  @get('/venues/{id}/vstack/traffic', {
    summary: 'Get vStack traffic trends for venue switches',
    description: `Returns aggregated uplink and downlink traffic throughput metrics for all switches in the vStack appliance with configurable time-series data and 30-minute bucketing.

**Purpose:**
- Retrieve bidirectional traffic trend data for vStack venue network monitoring
- Support historical traffic analysis with custom date ranges
- Enable bandwidth utilization tracking across all switches in the vStack deployment
- Provide separate uplink and downlink time-series data for graph visualization with timezone-aware formatting

**Key Validations:**
- Venue must exist and be active
- Venue must be configured as a vStack venue (\`vstack\` flag must be \`true\`)
- User must have access to venue's organization
- Date range validated and processed for graph queries

**Path Parameters:**
- \`id\` (number, required): Venue ID

**Query Parameters:**
- \`startDate\` (string, optional): Start date for data range (format: date; defaults to current date)
- \`endDate\` (string, optional): End date for data range (format: date; defaults to current date)
- \`timezoneOffset\` (string, optional): User's timezone offset in minutes for date formatting (defaults to \`0\`)

**Response:**
- \`uplink\` (array): Time-series array of uplink traffic data points
  - Each object contains uplink throughput metrics with timestamp
  - Properties defined by \`venueUplinkTrafficProperty\` schema
  - Timestamps adjusted based on \`timezoneOffset\` parameter
- \`downlink\` (array): Time-series array of downlink traffic data points
  - Each object contains downlink throughput metrics with timestamp
  - Properties defined by \`venueDownlinkTrafficProperty\` schema
  - Timestamps adjusted based on \`timezoneOffset\` parameter

**Behavior:**
- Venue validation: queries \`Venue\` table for \`venueId\`, \`isActive\`, \`orgId\`, \`vstack\` fields
- Organization access validated through \`verifyParent\` check
- vStack verification: throws error if \`vstack\` flag is not \`true\`
- Date processing:
  - Calls \`Util.processDatewithGraph\` to normalize date range
  - Calculates \`diffDays\` (difference between start and end dates)
  - Defaults to current date if not provided
- Graph query construction:
  - Uses 30-minute buckets (\`bucket_30_m\`)
  - Queries \`traffic_avg_1d_vstack_venue\` table from graph database
  - Frequency set to \`freqOneDay\` for daily aggregation
  - Filters by venue ID to include all switches
  - Separate queries for uplink (\`trafficType: 'up'\`) and downlink (\`trafficType: 'down'\`)
- Parallel execution:
  - Uplink and downlink queries executed concurrently using \`Promise.all\`
  - Improves response time for dual-direction traffic data
- Same-day queries (\`diffDays == 0\`):
  - Applies \`add30minutesToLabel\` transformation to both uplink and downlink for intra-day labeling
  - Enhances time granularity for current-day monitoring
- Returns aggregated bidirectional traffic data across all switches in vStack venue

**Error Responses:**
- \`404\`: Venue not found or not active
- \`400\`: Venue is not configured as vStack venue
- \`403\`: Access denied to organization
- \`500\`: Internal server error or graph database query failure`,
    responses: {
      '200': {
        description: 'Traffic trend for all switches in vstack venue',
        content: {
          'application/json': {
            schema: {
              title: 'VStackVenueTraffic',
              description: 'Traffic trend for all switches in vstack venue',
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
                        properties: venueDownlinkTrafficProperty
                    }
                },
              }
            }
          }
        }
      }
    }
  })
  @tags("APIs")
  async getVStackTraffic(
    @param.path.number('id', {description: 'Venue ID that needs to be fetched'}) venue_id: number,
    @param.query.string('startDate', { required: false, description: 'Start date for data', schema:{type: 'string', format:'date'} }) startDate: string,
    @param.query.string('endDate', { required: false, description: 'End date for data',schema:{type: 'string', format:'date'} }) endDate: string,
    @param.query.string('timezoneOffset', {required: false, description: 'Timezone offset of user'}) timezone_Offset: string,
  ): Promise<any> {
    try {
      this.info(`Getting VStack traffic for venue ID: ${venue_id}`);

      let diffDays: number;
      let responseObj = {} as any;
      let result = Util.processDatewithGraph(startDate || moment().format(), endDate || moment().format(), parseInt(timezone_Offset) || 0, true);
      startDate = result.startDate;
      endDate = result.endDate;
      diffDays = result.diffDays;

      const venue_details = await this.venueRepository.findOne({
            where: { venueId: venue_id, isActive: true },
            fields: [ 'orgId', 'vstack']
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

      if (!venue_details?.vstack) {
        this.error(` venueID: ${venue_id} Error: ${ErrorMessage.VENUE_NOT_VSTACK}`)
        Util.throwCustomError(
          400,
          ErrorMessage.VENUE_NOT_VSTACK,
          ErrorCode.VENUE_NOT_VSTACK,
        )
      }

      let bucket_name = 'bucket_30_m';
      let table_name = `traffic_avg_${graphTableSingleDaySuffix}_vstack_venue`;
      let frequency = freqOneDay;

      let params = {diffDays, venue_id, frequency, bucket_name, table_name, startDate, endDate, timezone_Offset};

      let graphDataUplinkQuery = this.venueGraphQuery.getTrafficTrendForVstackVenue({...params, trafficType: 'up'})
      let graphDataDownlinkQuery = this.venueGraphQuery.getTrafficTrendForVstackVenue({...params, trafficType: 'down'})

      let res = await Promise.all([
          this.DataSource.execute(graphDataUplinkQuery),
          this.DataSource.execute(graphDataDownlinkQuery)
      ])
      let graphDataUplinkResponse = res[0]
      let graphDataDownlinkResponse = res[1]

      if (diffDays == 0) {
        graphDataUplinkResponse = Util.add30minutesToLabel(graphDataUplinkResponse)
        graphDataDownlinkResponse = Util.add30minutesToLabel(graphDataDownlinkResponse)
      } 

      responseObj['uplink'] = graphDataUplinkResponse
      responseObj['downlink'] = graphDataDownlinkResponse
      
      return responseObj;

    } catch (error: any) {
      this.error(`Error getting VStack traffic for venue ${venue_id}: ${Util.stringifyError(error)}`);
      Util.throwInternalError(error);
    }
  }

}