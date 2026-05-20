/*
- Telemtery Orzanization's APIs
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
  tags
} from '@loopback/rest';

import {
  BaseLogger
} from '../../logging';

import {
  DbDataSource, 
} from '../../datasources';

import {
  GraphService,
  OrgUtility
} from '../../services';

import {
  orgInfraProperty,
  VenueCountProp,
  orgAlarmsProperty,
  orgUEProperty,
  notificationOrderByProperty,
  statusNotificationProperty,
  affectedEntityNameFilterProperty,
  affectedEntityTypeFilterProperty,
  alertIdFilterNotificationProperty,
  alertTypeFilterNotificationProperty,
  createdDate,
  impactFilterNotificationProperty,
  notifcationListDetails,
  timezoneOffset,
  updatedDate,
  orgIdPathProperty,
  orgDashboardOrderBy,
  orgDashboardOrder,
  orgDashboardViewFilter,
  orgDashboardViewTypeFilter,
  orgTypeIdQueryFilter,
  locationQueryFilter,
  stateQueryFilter,
  operationsQueryFilter,
  venueIdAlertQueryProperty,
  infraIdAlertQueryProperty,  
  orgDashboardProperty,
  orgIdAlertQueryProperty,
  notificationCounts
} from '../properties'


import {
  InfrastructureRepository,
  VenueRepository,
  OrganizationRepository
} from '../../repositories';

import { 
  freqMultiDay, 
  freqOneDay, 
  graphTableMultiDaySuffix, 
  graphTableSingleDaySuffix 
} from '../../constants/string';
import { countryQueryProperty, orderProperty, Organization, orgIdsQueryProperty, orgTypeIdProperty, searchProperty } from '../../models';
import { offsetProperty, limitProperty } from './telemetry.userdevices.controller';
import moment from 'moment';

import PromisePool from '@supercharge/promise-pool/dist';
import { venueStateMapping } from '../../global';
import { APIClient, APIClientBindings, APIClientReq, CacheBindings, InfraStatsCache } from '../../components';


const childrenProperty: any = {
  name: 'children',
  in: 'query',
  required: true,
  description: 'Boolean value to check if child entities need to include while aggregation',
  schema: { type: 'boolean' }
}

const orgIDProperty: any = {
  name: 'orgId',
  in: 'query',
  required: true,
  description: 'Organization Id',
  schema: {type: 'number'}
}

export class TelemetryOrganizationController extends BaseLogger {
  constructor(
    @repository(InfrastructureRepository) public infrastructureRepository: InfrastructureRepository,
    @repository(VenueRepository) public venueRepository: VenueRepository,
    @repository(OrganizationRepository) public organizationRepository: OrganizationRepository,
    @inject(RestBindings.Http.REQUEST) protected req: Request,
    @inject('datasources.db') private DataSource: DbDataSource,
    @inject('services.org-service') private orgUtil: OrgUtility,
    @inject(APIClientBindings.CLIENT_REQ) private apiClient: APIClientReq,
    @inject(AuthenticationBindings.CURRENT_USER, { optional: true }) private currentUser: IdentityContext,
  ) {
    currentUser = currentUser || {}
    super({method: currentUser.method, identifier:`${currentUser.tokenType} user:${currentUser?.identityId || 'unknown'}`, url: currentUser.url, os: currentUser.os, browser: currentUser.browser})
  }


  async getBillingData(columns:string, res:any, filter:string):Promise<any>{
    if(columns && (columns.includes('proposedamt') || columns.includes('proposedsubscription'))) {
      let orgList:any 
      if(filter == 'All') orgList = `${res['org_list']}`
      else orgList = res['orgId']
      let result = await this.apiClient.interMicroServiceCallUsingReq({method: 'GET', url: `${process.env.BILLING_URL}/organization/quotes?orgIds=${orgList}`})
      return result
    }
    else return ''
  }

  
 // Organization Venues API (New)
  @authenticate({ 
    strategy: 'auth0-jwt', 
    options: { scopes: [PERMISSION.ORG_STATS.VIEW, PERMISSION.VENUE.VIEW] }
  })
  @get('/organization/{id}/venue-stats', {
    summary: 'Get venue stats with trends for organization',
    description: `Returns comprehensive venue statistics including counts, status breakdown, alarm counts, and trend comparisons against the previous 24-hour period for the specified organization.

**Purpose:**
- Provide venue statistics for organization dashboard display
- Track venue status distribution: online, offline, and inactive
- Monitor venues with active alarms
- Calculate 24-hour trend percentages for all metrics

**Key Validations:**
- Organization must exist and be active
- User must have access to the organization

**Path Parameters:**
- \`id\` (number, required): Organization ID

**Query Parameters:**
- \`children\` (boolean, required): Include child organizations in aggregation
- \`currentDate\` (string, optional): Start date for data (format: date)
- \`timezoneOffset\` (string, optional): User's timezone offset

**Response:**
- Returns object with venue counts and trends:
  - \`totalVenues\` (number): Total venue count
  - \`onlineVenues\` (number): Venues with at least one connected infrastructure or no infrastructure
  - \`offlineVenues\` (number): Venues with only disconnected infrastructure
  - \`inactiveVenues\` (number): Venues with only pending infrastructure
  - \`venuesWithAlarm\` (number): Venues with open alarm-type alerts
  - \`onlineVenuesTrend\` (number): 24-hour percentage change for online venues (capped at ±100%)
  - \`offlineVenuesTrend\` (number): 24-hour percentage change for offline venues (capped at ±100%)
  - \`inactiveVenuesTrend\` (number): 24-hour percentage change for inactive venues (capped at ±100%)
  - \`venuesWithAlarmTrend\` (number): 24-hour percentage change for venues with alarms (capped at ±100%)

**Behavior:**
- Aggregates venue data from current and 24-hour prior time buckets (30-minute intervals)
- Online status includes: venues with connected infrastructure, venues with no infrastructure, or venues with only demo infrastructure
- Offline status: venues with at least one disconnected infrastructure and no connected infrastructure
- Inactive status: venues with only pending infrastructure
- Trend calculation: percentage change from 24 hours ago, capped between -100% and +100%
- When \`children=true\`, includes all descendant organizations

**Error Responses:**
- \`404\`: Organization not found
- \`403\`: Access denied to organization
- \`500\`: Internal server error`,
    responses: {
      '200': {
        description: 'successful operation',
        content: {
          'application/json': {
            schema: {
              title: 'OrganizationVenues',
              description: 'Venue count for organization',
              type: 'object',
              properties: {
                ...VenueCountProp
              }
            },
          },
        }
      }
    }
  })
  @tags("APIs")
  async getOrgVenues(
    @param.path.number('id', {description: 'ID of organization that need to be fetch'}) org_id: number,
    @param.query.boolean('children', {required: true, description: 'Set if child organizations should be included or not'}) children: boolean,
    @param.query.string('currentDate', { required: false, description: 'Start date for data', schema:{type: 'string', format:'date'} }) currentDate: string,
    @param.query.string('timezoneOffset', {required: false, description: 'Timezone offset of user'}) timezone_Offset: string,

  ): Promise<any | null> {
    const identId = this.currentUser?.identityId;
    try {
      let responseObj = {} as any;     
      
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
      await this.orgUtil.verifyParent(org_id);

      let query = 
      `
        with 
        org_list as (
          select ${children ? `unnest(array_append(children, ${org_id})) as org_id` : `org_id`} from public."Organization" where org_id = ${org_id} and is_active = true
        ),
        -- Current venue_view for current stats
        venue_view as (
          select venue_table.venue_id as venue_id, venue_table.org_id as org_id, infra_table.mac_address as mac_address, infra_table.infra_item_id as infra_item_id, infra_table.status, infra_table.enabled 
          from public."Venue" as venue_table 
          left join public."Infrastructure" as infra_table 
            on (
              (venue_table.venue_id = infra_table.venue_id)
              and infra_table.is_active = true and enabled = true
            ) 
          where venue_table.org_id in (select org_id from org_list) and venue_table.is_active = true
        ),
        -- Venue view for alarms
        venue_view_alarms as (
          select venue_table.venue_id as venue_id, venue_table.org_id as org_id, venue_table.children as children, venue_table.venue_type 
          from public."Venue" as venue_table 
          where venue_table.org_id in (select org_id from org_list) and venue_table.is_active = true
        ),
        -- Previous period bounds
        current_ts as (
          select now() as ts, extract(minute from now()) as curr_min
        ),
        bounds as (
          select
            case when curr_min > 30 then date_trunc('hour', ts) + interval '30 minutes' - interval '1 day' else date_trunc('hour', ts) - interval '1 day' end as lower_bound,
            case when curr_min > 30 then date_trunc('hour', ts + interval '30 minutes') - interval '1 day' else date_trunc('hour', ts) + interval '30 minutes' - interval '1 day' end as upper_bound
          from current_ts
        ),
        -- Previous venue_view for previous stats
        prev_venue_view as (
          select 
              org_id, 
              venue_id,  
              case 
                  when (online_infra_count > 0) 
                      or (online_infra_count = 0 and offline_infra_count = 0 and pending_infra_count = 0 and demo_infra_count = 0) 
                      or (online_infra_count = 0 and offline_infra_count = 0 and pending_infra_count = 0 and demo_infra_count > 0) 
                  then 'online'
                  
                  when (online_infra_count = 0 and offline_infra_count > 0 and pending_infra_count = 0 and demo_infra_count >= 0)
                  then 'offline'
                  
                  when (online_infra_count = 0 and offline_infra_count = 0 and pending_infra_count > 0 and demo_infra_count >= 0)
                  then 'pending'
                  
                  else null
              end as state
          from infra_trend_30_m_org
          where bucket_30_m = (select lower_bound from bounds) and org_id in (select org_id from org_list)
        )
        select 
          -- Current stats
          total_venue.count as total_venues, 
          connected_venue.count as total_connected_venues, 
          inactive_venue.count as total_inactive_venues, 
          total_venue.count - (connected_venue.count + inactive_venue.count) as total_disconnected_venues,
          -- Current alarms
          venue_alarms.count as total_venues_with_alarms,
          -- Previous stats
          prev_online.count as prev_connected_venues,
          prev_offline.count as prev_disconnected_venues,
          prev_pending.count as prev_inactive_venues,
          -- Previous alarms
          prev_alarms.count as prev_venues_with_alarms
        from 
          (select count(distinct venue_id) from venue_view where venue_id not in (
            select venue_id from venue_view where status = 'connected' or status = 'disconnected'
          ) and status = 'pending') as inactive_venue,
          (select count(distinct venue_id) from venue_view) as total_venue,
          (select count(distinct venue_id) as count 
            from (
                select venue_id
                from venue_view
                group by venue_id
                having 
                    bool_or(status = 'connected') 
                    or bool_or(mac_address is null) 
                    or (bool_and(status = 'demo') and bool_or(mac_address is not null))
            ) as subquery
          ) as connected_venue,
          (select count(distinct venue.venue_id) as count
            from alerts alert
            left join venue_view_alarms venue
              on (alert.venue_id = venue.venue_id)
            where alert_status = 'open' and alert_type = 'alarm'
          ) as venue_alarms,
          (select count(distinct venue_id) from prev_venue_view where state = 'online') as prev_online,
          (select count(distinct venue_id) from prev_venue_view where state = 'offline') as prev_offline,
          (select count(distinct venue_id) from prev_venue_view where state = 'pending') as prev_pending,
          (select count(distinct venue_id) as count 
            from alerts_count_30_m_org 
            where bucket_30_m::timestamp = (select lower_bound from bounds) 
              and org_id in (select org_id from org_list)
          ) as prev_alarms
      `

      let res = await this.DataSource.execute(query)

      let totalVenues = res[0].total_venues
      let totalConnectedVenues = res[0].total_connected_venues
      let totalDisconnectedVenues = res[0].total_disconnected_venues
      let totalInactiveVenues = res[0].total_inactive_venues
      let totalVenuesWithAlarms = res[0].total_venues_with_alarms

      let prevConnectedVenues = res[0].prev_connected_venues
      let prevDisconnectedVenues = res[0].prev_disconnected_venues
      let prevInactiveVenues = res[0].prev_inactive_venues
      let prevVenuesWithAlarms = res[0].prev_venues_with_alarms
      
      let onlineVenuesTrend = parseInt(prevConnectedVenues) > 0 ? ((parseInt(totalConnectedVenues) - parseInt(prevConnectedVenues)) * 100  / parseInt(prevConnectedVenues)) : ((parseInt(totalConnectedVenues)) == 0 ? 0 : 100)
      let offlineVenuesTrend = parseInt(prevDisconnectedVenues) > 0 ? ((parseInt(totalDisconnectedVenues) - parseInt(prevDisconnectedVenues)) * 100  / parseInt(prevDisconnectedVenues)) : ((parseInt(totalDisconnectedVenues)) == 0 ? 0 : 100)
      let inactiveVenuesTrend = parseInt(prevInactiveVenues) > 0 ? ((parseInt(totalInactiveVenues) - parseInt(prevInactiveVenues)) * 100  / parseInt(prevInactiveVenues)) : ((parseInt(totalInactiveVenues)) == 0 ? 0 : 100)
      let venuesWithAlarmTrend = parseInt(prevVenuesWithAlarms) > 0 ? ((parseInt(totalVenuesWithAlarms) - parseInt(prevVenuesWithAlarms)) * 100  / parseInt(prevVenuesWithAlarms)) : ((parseInt(totalVenuesWithAlarms)) == 0 ? 0 : 100)

      // let total_disconnected_venues = total_venues - (total_inactive_venues + total_connected_venues)

      responseObj["totalVenues"] = Number(totalVenues)
      responseObj["onlineVenues"] = Number(totalConnectedVenues)
      responseObj["offlineVenues"] = Number(totalDisconnectedVenues)
      responseObj["inactiveVenues"] = Number(totalInactiveVenues)
      responseObj["venuesWithAlarm"] = Number(totalVenuesWithAlarms)
      responseObj["onlineVenuesTrend"] = onlineVenuesTrend >= 100 ? 100 : (onlineVenuesTrend <= -100 ? -100 : Number(onlineVenuesTrend.toFixed(2)))
      responseObj["offlineVenuesTrend"] = offlineVenuesTrend >= 100 ? 100 : (offlineVenuesTrend <= -100 ? -100 : Number(offlineVenuesTrend.toFixed(2)))
      responseObj["inactiveVenuesTrend"] = inactiveVenuesTrend >= 100 ? 100 : (inactiveVenuesTrend <= -100 ? -100 : Number(inactiveVenuesTrend.toFixed(2)))
      responseObj["venuesWithAlarmTrend"] = venuesWithAlarmTrend >= 100 ? 100 : (venuesWithAlarmTrend <= -100 ? -100 : Number(venuesWithAlarmTrend.toFixed(2)))

      return responseObj;
    } catch (error) {
      this.error(` orgID: ${org_id} includesChildren: ${children} Error: `,error)
      Util.throwInternalError(error)
    }
  }

  // Organization Infrastructure API
  @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.INFRA.VIEW, PERMISSION.ORG_STATS.VIEW], checkForVenue: true } })
  @get('/organization/{id}/infra-stats', {
    summary: 'Get infrastructure stats with trends for organization',
    description: `Returns comprehensive infrastructure statistics including counts, status breakdown, alarm counts, and trend comparisons from cached data for the specified organization.

**Purpose:**
- Provide infrastructure statistics for organization dashboard display
- Track infrastructure status distribution: online, offline, and pending
- Monitor infrastructure with active alarms
- Calculate 24-hour trend percentages for all metrics
- Utilize cached data for optimized performance

**Key Validations:**
- Organization must exist and be active
- User must have access to the organization
- Venue-level permissions are enforced for restricted users

**Path Parameters:**
- \`id\` (number, required): Organization ID

**Query Parameters:**
- \`children\` (boolean, required): Include child organizations in aggregation
- \`currentDate\` (string, optional): Start date for data (format: date)
- \`timezoneOffset\` (string, optional): User's timezone offset

**Response:**
- Returns cached object with infrastructure counts and trends:
  - \`totalInfra\` (number): Total infrastructure count
  - \`onlineInfra\` (number): Connected infrastructure devices
  - \`offlineInfra\` (number): Disconnected infrastructure devices
  - \`pendingInfra\` (number): Pending infrastructure devices
  - \`infraWithAlarm\` (number): Infrastructure with open alarm-type alerts
  - \`onlineInfraTrend\` (number): 24-hour percentage change for online infrastructure
  - \`offlineInfraTrend\` (number): 24-hour percentage change for offline infrastructure
  - \`pendingInfraTrend\` (number): 24-hour percentage change for pending infrastructure
  - \`infraWithAlarmTrend\` (number): 24-hour percentage change for infrastructure with alarms

**Behavior:**
- Data retrieved from \`InfraStatsCache\` for performance optimization
- Cache is refreshed periodically by background jobs
- When \`children=true\`, includes all descendant organizations
- Venue-level filtering applied for users with restricted access

**Error Responses:**
- \`404\`: Organization not found
- \`403\`: Access denied to organization or venues
- \`500\`: Internal server error or cache retrieval failure`,
    responses: {
      '200': {
          description: 'successful operation',
          content: {
              'application/json': {
                  schema: {
                      title: 'OrganizationInfrastructure',
                      description: 'Infrastructure count for an organization',
                      type: 'object',
                      properties: {
                          ...orgInfraProperty
                      }
                  },
              },
          }
      }
    }
  })
  @tags("APIs")
  async getOrgInfraCountData(
      @param.path.number('id', {description: 'ID of organization that needs to be fetch.'}) org_id: number,
      @param.query.boolean('children', {required: true, description: 'Set if child organizations should be included or not'}) children: boolean,
      @param.query.string('currentDate', { required: false, description: 'Start date for data', schema:{type: 'string', format:'date'} }) currentDate: string,
      @param.query.string('timezoneOffset', {required: false, description: 'Timezone offset of user'}) timezone_Offset: string,  
      @inject(CacheBindings.INFRA_STATS_CACHE) infraStatsCache: InfraStatsCache,
  ): Promise<any | null> {
      try {
          // Validating organization access
          await this.orgUtil.verifyParent(org_id);
          this.orgUtil.verifyVenueLevel({sessionId: org_id})

          const infraStats = await infraStatsCache.get(org_id, children);
          return infraStats;
           
      } catch (error) {
          this.error(` orgID: ${org_id} includesChildren: ${children} Error: `,error)
          Util.throwInternalError(error)
      }
  }
  
  
  // Organization UE API
  @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.ORG_STATS.VIEW] } })
  @get('/organization/{id}/userdevice-stats', {
    summary: 'Get client device counts by type for organization',
    description: `Returns real-time client device statistics broken down by connection type (wired/wireless) for the specified organization.

**Purpose:**
- Provide connected client device counts for organization dashboard
- Track client distribution by connection type: wired and wireless
- Query real-time client connection data from \`device_realtime_clients_new\` table

**Key Validations:**
- Organization must exist and be active
- User must have access to the organization

**Path Parameters:**
- \`id\` (number, required): Organization ID

**Query Parameters:**
- \`children\` (boolean, required): Include child organizations in aggregation

**Response:**
- Returns object with client device counts:
  - \`all\` (number): Total connected client devices
  - \`wired\` (number): Connected wired client devices
  - \`wireless\` (number): Connected wireless client devices
- Returns \`{"all": 0, "wired": 0, "wireless": 0}\` when no infrastructure exists

**Behavior:**
- Queries real-time client connection data
- Only includes clients with \`userdevice_status = 'connected'\`
- Filters by infrastructure MAC addresses belonging to the organization
- When \`children=true\`, includes all descendant organizations using the \`children\` array
- Returns zero counts when organization has no active infrastructure

**Error Responses:**
- \`404\`: Organization not found
- \`403\`: Access denied to organization
- \`500\`: Internal server error`,
    responses: {
      '200': {
          description: 'successful operation',
          content: {
              'application/json': {
                  schema: {
                      title: 'OrganizationUserdevice',
                      description: 'Userdevice count for an organization',
                      type: 'object',
                      properties: {
                          ...orgUEProperty
                      }
                  },
              },
          }
      }
    }
  })
  @tags("APIs")
  async getOrgUECountData(
      @param.path.number('id', {description: 'ID of organization that needs to be fetch.'}) org_id: number,
      @param.query.boolean('children', {required: true, description: 'Set if child organizations should be included or not'}) children: boolean,
  ):Promise<any | null> {
    const identId = this.currentUser?.identityId;
    try {
      let currentUEQuery: string
      let responseObj = {} as any;
      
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

      // Latest userdevice data for organization
      if (children) {
        currentUEQuery = 
        // `
        //     with recursive org_list as (
        //         select org_id, parent_org_id from public."Organization" where org_id = ${org_id} and is_active = true
        //         union all
        //         select org_table.org_id, org_table.parent_org_id from public."Organization" as org_table inner join org_list on (
        //             org_list.org_id = org_table.parent_org_id and is_active = true
        //         ) 
        //     ),
            `
            with org_list as (
              select unnest(children) as org_id from public."Organization" where org_id = ${org_id} and is_active = true
              union
              select ${org_id} as org_id
            ),
  
            infra as (select mac_address from "Infrastructure" where org_id in (select org_id from org_list) and is_active = true)

            select case when ((select count(*) from infra) > 0)
                then ( select count(*)::int
                                    from device_realtime_clients_new 
                                    where 
                                device_serial in (select mac_address from infra)
                                and  userdevice_status = 'connected' and org_id in (select org_id from org_list))
                else 
                    0
                    end as all,
                    case when ((select count(*) from infra) > 0)
                        then ( select count(*)::int 
                                            from device_realtime_clients_new 
                                            where 
                                        device_serial in (select mac_address from infra)
                                        and  userdevice_status = 'connected' and client_type = 'wired' and org_id in (select org_id from org_list))
                        else 
                            0
                    end as wired,
                    case when ((select count(*) from infra) > 0)
                        then ( select count(*)::int 
                                            from device_realtime_clients_new 
                                            where 
                                        device_serial in (select mac_address from infra)
                                        and  userdevice_status = 'connected' and client_type = 'wireless' and org_id in (select org_id from org_list))
                        else 
                            0
                    end as wireless
            `
      } else {
          currentUEQuery = 
          `
          with infra as (select mac_address from "Infrastructure" where org_id = '${org_id}' and is_active = true)

          select case when ((select count(*) from infra) > 0)
              then ( select count(*)::int 
                                  from device_realtime_clients_new 
                                  where 
                              device_serial in (select mac_address from infra)
                              and  userdevice_status = 'connected' and org_id = ${org_id})
              else 
                  0
          end as all,
          case when ((select count(*) from infra) > 0)
              then ( select count(*)::int 
                                  from device_realtime_clients_new 
                                  where 
                              device_serial in (select mac_address from infra)
                              and  userdevice_status = 'connected' and client_type = 'wired' and org_id = ${org_id})
              else 
                  0
          end as wired,
          case when ((select count(*) from infra) > 0)
              then ( select count(*)::int 
                                  from device_realtime_clients_new 
                                  where 
                              device_serial in (select mac_address from infra)
                              and  userdevice_status = 'connected' and client_type = 'wireless' and org_id = ${org_id})
              else 
                  0
          end as wireless
          `
      }  
      let currentUEResponse = await this.DataSource.execute(currentUEQuery)
      return currentUEResponse[0] ? currentUEResponse[0] : {"all": 0, "wired": 0, "wireless": 0};
    } catch (error) {
        this.error(` orgID: ${org_id} includesChildren: ${children} Error: `,error)
        Util.throwInternalError(error)
    }
  }


  @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.ORG_STATS.VIEW, PERMISSION.ORG.VIEW] } })
  @get('/organization/{id}/dashboard', {
    summary: 'Get MSP organization dashboard data grid',
    description: `Returns a comprehensive, paginated, and filterable data grid of child organizations for MSP dashboard with infrastructure, venue, operational status, and financial information.

**Purpose:**
- Retrieve child organizations for MSP dashboard display
- Support multiple view types: Network, Business, Deployment
- Enable filtering by status: All, Issues (with alarms), Offline (fully disconnected)
- Provide column-based data projection for optimized queries
- Include financial data: quoted amounts and subscription information

**Key Validations:**
- Organization must exist and be active
- User must have access to the organization

**Path Parameters:**
- \`id\` (number, required): Parent organization ID (typically MSP)

**Query Parameters:**
- \`offset\` (number): Pagination offset (default: \`0\`)
- \`limit\` (number): Number of records to return (default: \`50\`)
- \`viewType\` (string): View type - Network, Business, Deployment (default: \`Network\`)
- \`columns\` (string): Comma-separated column list - Infrastructure, Venue, Operations, Location, State, Quoted Amt, Quoted Subscription, Live Sites
- \`orderBy\` (string): Sort field - orgName, totalVenue, onlineVenue, totalInfra, onlineInfra, etc.
- \`order\` (string): Sort order - ASC or DESC (default: \`ASC\`)
- \`search\` (string): Search by organization name, location, state
- \`filter\` (string): Filter preset - All, Issues, Offline (default: \`All\`)
- \`locationFilter\` (string): Comma-separated location filter
- \`stateFilter\` (string): Comma-separated state IDs filter
- \`operationsFilter\` (string): Comma-separated operation types - ticket, alarm, firmware

**Response:**
- Returns array of organization objects with selected columns
- Network view: includes infrastructure counts, venue counts, offline AP/Switch counts, operations status
- Business view: includes state, location, quoted amounts, subscription data, live sites count
- Each organization includes \`orgId\`, \`orgName\`, \`orgTypeId\`, \`leafNode\`, \`org_list\` (hierarchy array)

**Behavior:**
- Routes to different query logic based on \`viewType\` and \`filter\`
- Issues filter: returns only organizations with open alarm-type alerts
- Offline filter: returns only organizations where all infrastructure is disconnected
- Operations filter checks for active tickets, alarms, or firmware notifications
- Financial data fetched from billing microservice when columns include quoted amounts/subscription
- Search supports case-insensitive partial matching with special character escaping
- Aggregation includes child organizations for non-leaf nodes

**Error Responses:**
- \`404\`: Organization not found
- \`403\`: Access denied to organization
- \`500\`: Internal server error or microservice communication failure`,
    responses: {
      '200': {
        description: 'successful operation',
        content: {
          'application/json': {
            schema: {
              title: 'OrganizationDetails',
              description: 'Details for an organization',
              type: 'array',
              items: {
                type: 'object',
                properties: {
                  ...orgDashboardProperty
                }
              }
            },
          },
        }
      }
    }
  })
  @tags("APIs")
  async orgDashboard(
    @param(orgIdPathProperty) org_id: number,
    @param(limitProperty) limit: number,
    @param(offsetProperty) offset: number,
    @param(orgDashboardViewTypeFilter) viewType: string,
    @param({
      name: 'columns',
      in: 'query',
      description: 'Column list comma seperated from: Infrastructure, Venue, Operations, Location, State, Quoted Amt, Quoted Subscription, Live Sites',
      schema: {type: 'string'},
    }) columns: string,
    @param(orgDashboardOrderBy) orderBy:string,
    @param(orgDashboardOrder) order: string,
    @param({
      name: 'search',
      in: 'query',
      required: false,
      description: 'Search by Organization Name, Location, State',
      schema: { type: 'string' },
    }) search: string,
    @param(orgDashboardViewFilter) filter: string,
    @param(locationQueryFilter) locationFilter: string,
    @param(stateQueryFilter) stateFilter: string,
    @param(operationsQueryFilter) operationsFilter: string
  )
  :Promise<any> {
    try{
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

      const validateOrg = await this.orgUtil.verifyParent(org_id);
      search = search ? search.trim() : null!
      if(search?.includes('\'')) {
        search = search.replace(/'/g, "''");
      }

      if(viewType == 'Deployment') {
        viewType = 'Network'
      }

      if(columns) {
        columns = columns.toLowerCase()
        columns = columns.replace(/\s+/g, '')
      } else columns = null!

      let aggWhereClause = ''
      if(filter == 'Issues' || filter == 'Offline') {
        aggWhereClause = `org_id = org.org_id`
      }
      else aggWhereClause = `(org_id = any(org.children) or org_id = org.org_id)`

      let state = `state`
      let totalVenue = `(select count(*)::integer from "Venue" where ${aggWhereClause} and is_active = true) as "totalVenue"`
      let onlineVenue = `(select count(distinct venue_id)::integer from "Infrastructure" where ${aggWhereClause} and status = 'connected' and is_active = true) as "onlineVenue"`
      let totalInfra = `(select count(*)::integer from "Infrastructure" where ${aggWhereClause} and is_active = true) as "totalInfra"`
      let onlineInfra = `(select count(*)::integer from "Infrastructure" where ${aggWhereClause} and status = 'connected' and is_active = true) as "onlineInfra"`
      let offlineAP = `(select count(distinct infra_item_id)::integer from "Infrastructure" where ${aggWhereClause} and status = 'disconnected' and infra_category = 1 and is_active = true) as "offlineAP"`
      let offlineSwitch = `(select count(distinct infra_item_id)::integer from "Infrastructure" where ${aggWhereClause} and status = 'disconnected' and infra_category = 2 and is_active = true) as "offlineSwitch"`
      let location = `location`
      let liveSites = `(select count(*)::integer from "Venue" where ${aggWhereClause} and is_active = true and state = 4) as "liveSites"`
      let operation = `
      bool_or( case
        when alert_type = 'ticket' then true
        else false
        end )as "ticketStatus",
     bool_or( case
        when alert_type = 'alarm' then true
        else false
        end) as "alarmStatus"
      ,
     bool_or( case
        when alert_type = 'notification' then true
        else false
        end) 
       as "firmwareStatus"
      `

      let stateSearchQuery = ``

      let whereClause = ''
      if(search || locationFilter || stateFilter || operationsFilter) {
        whereClause = ` org.org_id in (select unnest(children) as org_id from public."Organization" where org_id = ${org_id} and is_active = true)` 
      } else whereClause = `parent_org_id = ${org_id}`

      if(search && ((viewType == 'Network' && (columns && columns.includes('state'))) || ((viewType == 'Business' && !columns) || (viewType == 'Business' && (columns && columns.includes('state')))))) {
        
        const state: any = {
            'canceled': 1,
            'commercial': 2,
            'disabled': 3,
            'first order' :4,
            'inactive' :5,
            'lost' :6,
            'onboarding': 7,
            'opportunity': 8,
            'quote': 9
        }
       
        const stateArray:any = []      
        for (const key in state) {
          if (state.hasOwnProperty(key) && key.toLowerCase().includes(search.toLowerCase())) {
            stateArray.push(state[key])
          }
        }

        if(stateArray.length) {
          let stateString = stateArray.join(',')
          stateSearchQuery = `or(state in (${stateString}))`
        }

      }

      let locationSearchQuery = ''
      if((viewType == 'Network' && !columns) || (viewType == 'Business' && !columns)  || (viewType == 'Network' && (columns && columns.includes('location'))) || (viewType == 'Business' && (columns && columns.includes('location')))) {
        locationSearchQuery = `or location ilike '%${search}%'`
      }

        const searchQuery: string = search ? ` and (
          display_name ilike '%${search}%'
          ${locationSearchQuery}
          ${stateSearchQuery}
      )` : ''

      //console.log('search query', searchQuery)
      viewType = orgDashboardViewTypeFilter.schema.enum.includes(viewType) ? viewType : orgDashboardViewTypeFilter.schema.default
      order = orgDashboardOrder.schema.enum.includes(order) ? order : orgDashboardOrder.schema.default

      if(orgDashboardOrderBy.schema.enum.includes(orderBy)) {
        if(orderBy.includes('orgName')) orderBy = 'lower(display_name)'
        else orderBy = `"${orderBy}"`
      } else {
        orderBy = orgDashboardOrderBy.schema.default
        orderBy = `"${orderBy}"`
      }

      let requiredLocation = Util.toArray(locationFilter, false)
      let locationFilterQuery = requiredLocation.length ? `and (location in (${requiredLocation.map((ele:any) => `UPPER('${ele}')`).join(',')}))` : ''

      let requiredState = Util.toArray(stateFilter, true)
      let stateFilterQuery = requiredState.length ? `and (state in (${requiredState.join(',')}))` : ''

      operationsFilter = operationsFilter ? operationsFilter.toLowerCase() : ''
      let _requiredOperations = Util.toArray(operationsFilter, false)
      let operationsFilterQuery = ''
      if (_requiredOperations.length) {
        let requiredOperations = _requiredOperations.map((ele:any) => {
          if(ele == 'firmware') return 'notification'
          else return ele
        })
        operationsFilterQuery = `and (alert_type in (${requiredOperations.map((ele:any) => `'${ele}'`).join(',')}))`
      }

      filter = orgDashboardViewFilter.schema.enum.includes(filter) ? filter : orgDashboardViewFilter.schema.default

      let issuesBaseQuery = `
      with org_view as (
      select unnest(children) as org_id from public."Organization" where org_id = ${org_id} and is_active = true
      ),
      org_list as (
        select distinct(org_id) from "alerts" al where alert_status = 'open' and alert_type = 'alarm' and org_id in (select org_id from org_view)
      )
      select org.org_id as "orgId", org_type_id as "orgTypeId", notes, TRUE as "leafNode",    
    `

    let downBaseQuery = `
    with org_view as (
      select unnest(children) as org_id from public."Organization" where org_id = ${org_id} and is_active = true
      ),
      org_list as (
      select distinct infra."org_id" :: integer
      from "Infrastructure" infra
      join org_view org ON infra."org_id" = org."org_id"
      where infra."status" = 'disconnected' and is_active = true
      and infra."org_id" NOT IN (
        select distinct "org_id"
        from "Infrastructure"
        where "status" = 'connected' and is_active = true
      )
    )
    select org.org_id as "orgId", org_type_id as "orgTypeId", notes, TRUE as "leafNode",
    `

      if(viewType == 'Network') {
      
        let networkQueryRes: any
        
        if(filter == 'All') {
          let networkQuery = columns ? 
          `
          select org.org_id as "orgId",
          ${columns.includes('state') ? `${state},`:''}
          ${columns.includes('infrastructure') ? `${totalInfra}, ${onlineInfra},`:''}
          ${columns.includes('venue') ? `${totalVenue}, ${onlineVenue},` : ''}
          ${columns.includes('operations') ? `${operation},` : ''}
          ${columns.includes('location') ? `${location},` : ''}
          ${columns.includes('livesites') ? `${liveSites},` : ''}
          ${offlineAP},
          ${offlineSwitch},
          display_name as "orgName", leaf_node as "leafNode", org_type_id as "orgTypeId",
          array_append(children, org.org_id) as "org_list"
          from "Organization" org left join (select org_id,alert_type,alert_status from alerts where alert_status = 'open') alerts on (org.org_id = alerts.org_id)
          where ${whereClause} and is_active = true
          ${searchQuery}
          ${locationFilterQuery}
          ${stateFilterQuery}
          ${operationsFilterQuery}
          group by org.org_id
          order by ${orderBy} ${order} 
          limit ${limit}
          offset ${offset}
  
          ` :         
          `
          select org.org_id as "orgId",
          ${totalVenue},
          ${onlineVenue},
          ${totalInfra},
          ${onlineInfra},
          ${offlineAP},
          ${offlineSwitch},
          ${operation},
          ${location},
          display_name as "orgName", leaf_node as "leafNode", org_type_id as "orgTypeId",
          array_append(children, org.org_id) as "org_list"
          from "Organization" org left join (select org_id,alert_type,alert_status from alerts where alert_status = 'open') alerts on (org.org_id = alerts.org_id)
          where ${whereClause} and is_active = true
          ${searchQuery}
          ${locationFilterQuery}
          ${stateFilterQuery}
          ${operationsFilterQuery}
          group by org.org_id
          order by ${orderBy} ${order}
          limit ${limit}
          offset ${offset}
  
          `
          networkQueryRes = await this.DataSource.execute(networkQuery)
        }
        else if(filter == 'Issues') {

          let networkQuery = columns ?
          `
          ${issuesBaseQuery}
          ${columns.includes('state') ? `${state},`:''}
          ${columns.includes('infrastructure') ? `${totalInfra}, ${onlineInfra},`:''}
          ${columns.includes('venue') ? `${totalVenue}, ${onlineVenue},` : ''}
          ${columns.includes('operations') ? `${operation},` : ''}
          ${columns.includes('location') ? `${location},` : ''}
          ${columns.includes('livesites') ? `${liveSites},` : ''}
          ${offlineAP},
          ${offlineSwitch},
          display_name as "orgName" from "Organization" org inner join org_list ol on org.org_id = ol.org_id
          ${searchQuery}
          ${locationFilterQuery}
          ${stateFilterQuery}
          left join (select org_id,alert_type,alert_status from alerts where alert_status = 'open') alerts on (org.org_id = alerts.org_id)
          group by org.org_id
          order by ${orderBy} ${order} 
          limit ${limit}
          offset ${offset}
          ` 
          :
          `
          ${issuesBaseQuery}
          ${operation},
          ${location},
          ${onlineInfra},
          ${totalInfra},
          ${onlineVenue},
          ${totalVenue},
          display_name as "orgName" from "Organization" org inner join org_list ol on (org.org_id = ol.org_id)
          ${searchQuery}
          ${locationFilterQuery}
          ${stateFilterQuery}
          left join (select org_id,alert_type,alert_status from alerts where alert_status = 'open') alerts on (org.org_id = alerts.org_id)
          group by org.org_id
          order by ${orderBy} ${order} 
          limit ${limit}
          offset ${offset}
          `
          networkQueryRes = await this.DataSource.execute(networkQuery)
        }
        else if(filter == 'Offline') {

          let networkQuery = columns ? 
          `
          ${downBaseQuery}
          ${columns.includes('state') ? `${state},`:''}
          ${columns.includes('infrastructure') ? `${totalInfra}, ${onlineInfra},`:''}
          ${columns.includes('venue') ? `${totalVenue}, ${onlineVenue},` : ''}
          ${columns.includes('operations') ? `${operation},` : ''}
          ${columns.includes('location') ? `${location},` : ''}
          ${columns.includes('livesites') ? `${liveSites},` : ''}
          ${offlineAP},
          ${offlineSwitch},
          display_name as "orgName" from "Organization" org inner join org_list ol on org.org_id = ol.org_id
          ${searchQuery}
          ${locationFilterQuery}
          ${stateFilterQuery}
          left join (select org_id,alert_type,alert_status from alerts where alert_status = 'open') alerts on (org.org_id = alerts.org_id)
          group by org.org_id
          order by ${orderBy} ${order} 
          limit ${limit}
          offset ${offset}

          `
          :
          `
          ${downBaseQuery}
          ${operation},
          ${location},
          ${onlineInfra},
          ${totalInfra},
          ${onlineVenue},
          ${totalVenue},
          ${offlineAP},
          ${offlineSwitch},
          display_name as "orgName" from "Organization" org inner join org_list ol on org.org_id = ol.org_id
          ${searchQuery}
          ${locationFilterQuery}
          ${stateFilterQuery}
          left join (select org_id,alert_type,alert_status from alerts where alert_status = 'open') alerts on (org.org_id = alerts.org_id)
          group by org.org_id
          order by ${orderBy} ${order} 
          limit ${limit}
          offset ${offset}
   
          `
          networkQueryRes = await this.DataSource.execute(networkQuery)
        }

        await PromisePool.for(networkQueryRes).withConcurrency(limit)
        .process(async (res:any) => {
          try{
            let orgList:any 
            if(filter == 'All') orgList = `${res['org_list']}`
            else orgList = res['orgId']
            
            const [ticketCount, billingData] = await Promise.all([
              await this.apiClient.interMicroServiceCall({method: 'GET', url: `${process.env.SUPPORT_URL}/ticket/organization/count?orgs=[${orgList}]`}),
              await this.getBillingData(columns, res, filter)
            ])
            res['ticketCount'] = ticketCount.data
            if(columns && columns.includes('proposedamt')) res['quotedAmt'] = billingData.data.quoted
            if(columns && columns.includes('proposedsubscription')) res['quotedSubscription'] = billingData.data.quotedSubscription
            if(filter == 'All')
              delete res.org_list
          } catch(e) {
            this.error(`Error: ${e}`)
          }
        })

        return networkQueryRes
      }  
      else if (viewType == 'Business') {
        let businessQueryRes:any

        if(filter == 'All') {
          let businessQuery = columns ?
          `
          select org.org_id as "orgId",
          ${columns.includes('state') ? `${state},`:''}
          ${columns.includes('infrastructure') ? `${totalInfra}, ${onlineInfra},`:''}
          ${columns.includes('venue') ? `${totalVenue}, ${onlineVenue},` : ''}
          ${columns.includes('operations') ? `${operation},` : ''}
          ${columns.includes('location') ? `${location},` : ''}
          ${columns.includes('livesites') ? `${liveSites},` : ''}
          display_name as "orgName", leaf_node as "leafNode", notes, 
          org_type_id as "orgTypeId", array_append(children, org.org_id) as "org_list" 
          from "Organization" org left join (select org_id, alert_type, alert_status from alerts where alert_status = 'open') alerts on (org.org_id = alerts.org_id)
          where ${whereClause} and is_active = true
          ${searchQuery}
          ${locationFilterQuery}
          ${stateFilterQuery}
          ${operationsFilterQuery}
          group by org.org_id
          order by ${orderBy} ${order}
          limit ${limit}
          offset ${offset}
  
          ` : 
          `select org.org_id as "orgId",
          ${state},
          ${location},
          ${liveSites},
          display_name as "orgName", leaf_node as "leafNode", notes,
          org_type_id as "orgTypeId", array_append(children, org.org_id) as "org_list" 
          from "Organization" org left join (select org_id, alert_type, alert_status from alerts where alert_status = 'open') alerts on (org.org_id = alerts.org_id)
          where ${whereClause} and is_active = true
          ${searchQuery}
          ${locationFilterQuery}
          ${stateFilterQuery}
          ${operationsFilterQuery}
          group by org.org_id
          order by ${orderBy} ${order}
          limit ${limit}
          offset ${offset}`
          
          businessQueryRes = await this.DataSource.execute(businessQuery)
  
        }
        else if(filter == 'Issues')
        {
          let businessQuery = columns ?
          `
            ${issuesBaseQuery}
            ${columns.includes('state') ? `${state},`:''}
            ${columns.includes('infrastructure') ? `${totalInfra}, ${onlineInfra},`:''}
            ${columns.includes('venue') ? `${totalVenue}, ${onlineVenue},` : ''}
            ${columns.includes('operations') ? `${operation},` : ''}
            ${columns.includes('location') ? `${location},` : ''}
            ${columns.includes('livesites') ? `${liveSites},` : ''}
            display_name as "orgName" from "Organization" org inner join org_list ol on org.org_id = ol.org_id
            ${searchQuery}
            ${locationFilterQuery}
            ${stateFilterQuery}
            left join (select org_id,alert_type,alert_status from alerts where alert_status = 'open') alerts on (org.org_id = alerts.org_id)
            group by org.org_id
            order by ${orderBy} ${order} 
            limit ${limit}
            offset ${offset}

          ` 
          :
          `
          ${issuesBaseQuery}
          ${location},
          ${state},
          ${liveSites},
          display_name as "orgName" from "Organization" org inner join org_list ol on org.org_id = ol.org_id
          ${searchQuery}
          ${locationFilterQuery}
          ${stateFilterQuery}
          left join (select org_id,alert_type,alert_status from alerts where alert_status = 'open') alerts on (org.org_id = alerts.org_id)
          group by org.org_id
          order by ${orderBy} ${order} 
          limit ${limit}
          offset ${offset}
          `
          businessQueryRes = await this.DataSource.execute(businessQuery)
        }
        else if(filter == 'Offline') {
          let businessQuery = columns ?
          `
          ${downBaseQuery}
          ${columns.includes('state') ? `${state},`:''}
          ${columns.includes('infrastructure') ? `${totalInfra}, ${onlineInfra},`:''}
          ${columns.includes('venue') ? `${totalVenue}, ${onlineVenue},` : ''}
          ${columns.includes('operations') ? `${operation},` : ''}
          ${columns.includes('location') ? `${location},` : ''}
          ${columns.includes('livesites') ? `${liveSites},` : ''}
          display_name as "orgName" from "Organization" org inner join org_list ol on org.org_id = ol.org_id
          ${searchQuery}
          ${locationFilterQuery}
          ${stateFilterQuery}
          left join (select org_id,alert_type,alert_status from alerts where alert_status = 'open') alerts on (org.org_id = alerts.org_id)
          group by org.org_id
          order by ${orderBy} ${order} 
          limit ${limit}
          offset ${offset}
          `
          :
          `
          ${downBaseQuery}
          ${location},
          ${state},
          ${liveSites},
          display_name as "orgName" from "Organization" org inner join org_list ol on org.org_id = ol.org_id
          ${searchQuery}
          ${locationFilterQuery}
          ${stateFilterQuery}
          left join (select org_id,alert_type,alert_status from alerts where alert_status = 'open') alerts on (org.org_id = alerts.org_id)
          group by org.org_id
          order by ${orderBy} ${order} 
          limit ${limit}
          offset ${offset}
          
          `
          businessQueryRes = await this.DataSource.execute(businessQuery)
        }


        if(columns == null || (columns.includes('proposedamt') || columns.includes('proposedsubscription'))) {
          await PromisePool.for(businessQueryRes).withConcurrency(limit)
          .process(async (res:any) => {
            try{
              let orgList:any 
              if(filter == 'All') orgList = `${res['org_list']}`
              else orgList = res['orgId']
              let billingData = await this.apiClient.interMicroServiceCallUsingReq({method: 'GET', url: `${process.env.BILLING_URL}/organization/quotes?orgIds=${orgList}`})
              if(!columns || columns.includes('proposedamt')) res['quotedAmt'] = billingData.data.quoted
              if(!columns || columns.includes('proposedsubscription')) res['quotedSubscription'] = billingData.data.quotedSubscription
              if(filter == 'All') delete res['org_list']
            } catch(e) {
              this.error(`Error: ${e}`)
            } 
          })
        } else if (filter == 'All') {
          await PromisePool.for(businessQueryRes).withConcurrency(limit)
          .process(async (res:any) => {
            try{
              delete res['org_list']
            }
            catch(e) {
              this.error(`Error: ${e}`)
            }
          }
        )}
        return businessQueryRes
      }
      return ''
    } catch(e) {
      this.error(`Error: ${e}`)
      Util.throwInternalError(e)
    }
  }

  @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.ORG_STATS.VIEW, PERMISSION.ORG.VIEW] } })
  @get('/organization/{id}/dashboard/count', {
    summary: 'Get organization dashboard filter counts',
    description: `Returns aggregated counts of child organizations by filter category (All, Issues, Offline) for MSP dashboard display.

**Purpose:**
- Provide organization filter counts for MSP dashboard UI
- Support counts for All organizations, Issues (with alarms), and Offline (fully disconnected)
- Enable same filtering criteria as dashboard list endpoint

**Key Validations:**
- Organization must exist and be active
- User must have access to the organization

**Path Parameters:**
- \`id\` (number, required): Parent organization ID (typically MSP)

**Query Parameters:**
- \`viewType\` (string): View type - Network, Business, Deployment (default: \`Network\`)
- \`columns\` (string): Comma-separated column list (affects query optimization)
- \`search\` (string): Search filter by organization name, location, state
- \`locationFilter\` (string): Comma-separated location filter
- \`stateFilter\` (string): Comma-separated state IDs filter
- \`operationsFilter\` (string): Comma-separated operation types - ticket, alarm, firmware

**Response:**
- Returns object with count properties:
  - \`all\` (number): Total child organizations matching criteria
  - \`issue\` (number): Organizations with open alarm-type alerts
  - \`offline\` (number): Organizations where all infrastructure is disconnected

**Behavior:**
- Executes three parallel count queries for All, Issues, and Offline filters
- All count includes hierarchical organization counts (uses \`org_list\` array length)
- Issues count filters organizations with \`alert_status = 'open'\` and \`alert_type = 'alarm'\`
- Offline count filters organizations where all infrastructure has \`status = 'disconnected'\` and no \`status = 'connected'\`
- Search supports case-insensitive partial matching with special character escaping
- Applies same filter criteria as dashboard list endpoint

**Error Responses:**
- \`404\`: Organization not found
- \`403\`: Access denied to organization
- \`500\`: Internal server error`,
    responses: {
      '200': {
        description: 'successful operation',
        content: {
          'application/json': {
            schema: {
              title: 'OrganizationCount',
              description: 'Filter count for an organization',
              type: 'object',
              properties: {
                all: { type: 'number' },
                issue: { type: 'number' },
                offline: { type: 'number' }
              }
            },
          },
        }
      }
    }
  })
  @tags("APIs")
  async orgDashboardFilterCount(
    @param(orgIdPathProperty) org_id: number,
    @param(orgDashboardViewTypeFilter) viewType: string,
    @param({
      name: 'columns',
      in: 'query',
      description: 'Column list comma seperated from: Infrastructure, Venue, Operations, Location, State, Quoted Amt, Quoted Subscription, Live Sites',
      schema: {type: 'string'},
    }) columns: string,
    @param({
      name: 'search',
      in: 'query',
      required: false,
      description: 'Search by Organization Name, Location, State',
      schema: { type: 'string' },
    }) search: string,
    @param(locationQueryFilter) locationFilter: string,
    @param(stateQueryFilter) stateFilter: string,
    @param(operationsQueryFilter) operationsFilter: string
  )

  :Promise<any> {
    try{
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

      search = search ? search.trim() : null!
      if(search?.includes('\'')) {
        search = search.replace(/'/g, "''");
      }

      if(viewType == 'Deployment') {
        viewType = 'Network'
      }

      let state = `state`
      let location = `location`

      if(columns) {
        columns = columns.toLowerCase()
        columns = columns.replace(/\s+/g, '')
      } else columns = null!

      viewType = orgDashboardViewTypeFilter.schema.enum.includes(viewType) ? viewType : orgDashboardViewTypeFilter.schema.default

      let allWhereClause = ''
      if(search || locationFilter || stateFilter || operationsFilter) {
        allWhereClause = ` org.org_id in (select unnest(children) as org_id from public."Organization" where org_id = ${org_id} and is_active = true)` 
      } else allWhereClause = `parent_org_id = ${org_id} and is_active = true`
      

      let requiredLocation = Util.toArray(locationFilter, false)
      let locationFilterQuery = requiredLocation.length ? `and (location in (${requiredLocation.map((ele:any) => `UPPER('${ele}')`).join(',')}))` : ''

      let requiredState = Util.toArray(stateFilter, true)
      let stateFilterQuery = requiredState.length ? `and (state in (${requiredState.join(',')}))` : ''

      operationsFilter = operationsFilter ? operationsFilter.toLowerCase() : ''
      let _requiredOperations = Util.toArray(operationsFilter, false)
      let operationsFilterQuery = ''
      if (_requiredOperations.length) {
        let requiredOperations = _requiredOperations.map((ele:any) => {
          if(ele == 'firmware') return 'notification'
          else return ele
        })
        operationsFilterQuery = `and (alert_type in (${requiredOperations.map((ele:any) => `'${ele}'`).join(',')}))`
      }

      // MSP State Search Filter
      let stateSearchQuery = ``

      if(search && ((viewType == 'Network' && (columns && columns.includes('state'))) || ((viewType == 'Business' && !columns) || (viewType == 'Business' && (columns && columns.includes('state')))))) {
        const state:any =  {
            'canceled': 1,
            'commercial': 2,
            'disabled': 3,
            'first order' :4,
            'inactive' :5,
            'lost' :6,
            'onboarding': 7,
            'opportunity': 8,
            'quote': 9
        }
       
        const stateArray:any = []      
        for (const key in state) {
          if (state.hasOwnProperty(key) && key.toLowerCase().includes(search.toLowerCase())) {
            stateArray.push(state[key])
          }
        }

        if(stateArray.length) {
          let stateString = stateArray.join(',')
          stateSearchQuery = `or(state in (${stateString}))`
        }

      }

      let locationSearchQuery = ''
      if((viewType == 'Network' && !columns) || (viewType == 'Business' && !columns)  || (viewType == 'Network' && (columns && columns.includes('location'))) || (viewType == 'Business' && (columns && columns.includes('location')))) {
        locationSearchQuery = `or location ilike '%${search}%'`
      }

      const searchQuery: string = search ? ` and (
        display_name ilike '%${search}%'
        ${locationSearchQuery}
        ${stateSearchQuery}
      )` : ''

      let issuesBaseQuery = `
      with org_view as (
      select unnest(children) as org_id from public."Organization" where org_id = ${org_id} and is_active = true
      ),
      org_list as (
        select distinct(org_id) from "alerts" al where alert_status = 'open' and alert_type = 'alarm' and org_id in (select org_id from org_view)
      )
      `

      let downBaseQuery = `
      with org_view as (
        select unnest(children) as org_id from public."Organization" where org_id = ${org_id} and is_active = true
        ),
        org_list as (
        select distinct infra."org_id" :: integer
        from "Infrastructure" infra
        join org_view org ON infra."org_id" = org."org_id"
        where infra."status" = 'disconnected' and is_active = true
        and infra."org_id" NOT IN (
          select distinct "org_id"
          from "Infrastructure"
          where "status" = 'connected' and is_active = true
        )
      )
      `
      let allQuery:any
      let issuesQuery:any
      let downQuery:any

      if(viewType == 'Network') {

        allQuery = columns ? 
        `
        with all_count as (
          select org.org_id as "orgId",
          ${columns.includes('state') ? `${state},`:''}
          ${columns.includes('location') ? `${location},` : ''}
          display_name as "orgName", leaf_node as "leafNode", org_type_id as "orgTypeId",
          array_append(children, org.org_id) as "org_list"
          from "Organization" org left join (select org_id,alert_type,alert_status from alerts where alert_status = 'open') alerts on (org.org_id = alerts.org_id) where ${allWhereClause} 
          ${searchQuery}
          ${locationFilterQuery}
          ${stateFilterQuery}
          ${operationsFilterQuery}
          group by org.org_id
        )
        select coalesce(sum(array_length(org_list,1)), 0) as "all" from all_count

        ` :         
        `
          with all_count as (
            select org.org_id as "orgId",
            ${location},
            display_name as "orgName", leaf_node as "leafNode", org_type_id as "orgTypeId",
            array_append(children, org.org_id) as "org_list"
            from "Organization" org left join (select org_id,alert_type,alert_status from alerts where alert_status = 'open') alerts on (org.org_id = alerts.org_id) where ${allWhereClause} 
            ${searchQuery}
            ${locationFilterQuery}
            ${stateFilterQuery}
            ${operationsFilterQuery}
            group by org.org_id
          )
          select coalesce(sum(array_length(org_list,1)), 0) as "all" from all_count
        `
        issuesQuery = columns ?
        `
        ${issuesBaseQuery},
        issue_count as (
          select org.org_id as "orgId", org_type_id as "orgTypeId", leaf_node as "leafNode",    
          ${columns.includes('state') ? `${state},`:''}
          ${columns.includes('location') ? `${location},` : ''}
          display_name as "orgName", array_append(children, org.org_id) as "org_list"
          from "Organization" org inner join org_list ol on org.org_id = ol.org_id
          ${searchQuery}
        )
        select count("orgId") as "issues" from issue_count

        ` 
        :
        `
        ${issuesBaseQuery},
        issue_count as (
          select org.org_id as "orgId", org_type_id as "orgTypeId", leaf_node as "leafNode",    
          ${location},
          display_name as "orgName", array_append(children, org.org_id) as "org_list"
          from "Organization" org inner join org_list ol on org.org_id = ol.org_id
          ${searchQuery}
        )
        select count("orgId") as "issues" from issue_count

        `

        downQuery = columns ? 
        `
        ${downBaseQuery},
        down_count as (
          select org.org_id as "orgId", org_type_id as "orgTypeId", leaf_node as "leafNode", array_append(children, org.org_id) as "org_list",
          ${columns.includes('location') ? `${location},` : ''}
          ${columns.includes('state') ? `${state},`:''}
          display_name as "orgName" from "Organization" org inner join org_list ol on org.org_id = ol.org_id
          ${searchQuery}
        )
        select count("orgId") as "offline" from down_count

        `
        :
        `
        ${downBaseQuery},
        down_count as (
          select org.org_id as "orgId", org_type_id as "orgTypeId", leaf_node as "leafNode", array_append(children, org.org_id) as "org_list",
          ${location},
          display_name as "orgName" from "Organization" org inner join org_list ol on org.org_id = ol.org_id
          ${searchQuery}
        )
        select count("orgId") as "offline" from down_count
        `
      }  
      else if (viewType == 'Business') {

          allQuery = columns ?
          `
          with all_count as (
            select org.org_id as "orgId",
            ${columns.includes('state') ? `${state},`:''}
            ${columns.includes('location') ? `${location},` : ''}
            display_name as "orgName", leaf_node as "leafNode", notes, 
            org_type_id as "orgTypeId", array_append(children, org.org_id) as "org_list" 
            from "Organization" org left join (select org_id,alert_type,alert_status from alerts where alert_status = 'open') alerts on (org.org_id = alerts.org_id) where ${allWhereClause} 
            ${searchQuery}
            ${locationFilterQuery}
            ${stateFilterQuery}
            ${operationsFilterQuery}
            group by org.org_id
          )
          select coalesce(sum(array_length(org_list,1)), 0) as "all" from all_count

  
          ` : 
          `
          with all_count as (
            select org.org_id as "orgId",
            ${state},
            ${location},
            display_name as "orgName", leaf_node as "leafNode", notes,
            org_type_id as "orgTypeId", array_append(children, org.org_id) as "org_list" 
            from "Organization" org left join (select org_id,alert_type,alert_status from alerts where alert_status = 'open') alerts on (org.org_id = alerts.org_id) where ${allWhereClause} 
            ${searchQuery}
            ${locationFilterQuery}
            ${stateFilterQuery}
            ${operationsFilterQuery}
            group by org.org_id
          )
          select coalesce(sum(array_length(org_list,1)), 0) as "all" from all_count
          `
          
          issuesQuery = columns ?
          `
            ${issuesBaseQuery},
            issue_count as (
              select org.org_id as "orgId", org_type_id as "orgTypeId", leaf_node as "leafNode",
              ${columns.includes('state') ? `${state},`:''}
              ${columns.includes('location') ? `${location},` : ''}
              display_name as "orgName", array_append(children, org.org_id) as "org_list"
              from "Organization" org inner join org_list ol on org.org_id = ol.org_id
              ${searchQuery}
            )
            select count("orgId") as "issues" from issue_count
            ` 
          :
          `
          ${issuesBaseQuery},
          issue_count as (
            select org.org_id as "orgId", org_type_id as "orgTypeId", leaf_node as "leafNode",
            ${location},
            ${state},
            display_name as "orgName", array_append(children, org.org_id) as "org_list"
            from "Organization" org inner join org_list ol on org.org_id = ol.org_id
            ${searchQuery}
          )
          select count("orgId") as "issues" from issue_count
          `
          downQuery = columns ?
          `
          ${downBaseQuery},
          down_count as (
            select org.org_id as "orgId", org_type_id as "orgTypeId", leaf_node as "leafNode",
            ${columns.includes('state') ? `${state},`:''}
            ${columns.includes('location') ? `${location},` : ''}
            display_name as "orgName", array_append(children, org.org_id) as "org_list"
            from "Organization" org inner join org_list ol on org.org_id = ol.org_id
            ${searchQuery}
          )
          select count("orgId") as "offline" from down_count

          `
          :
          `
          ${downBaseQuery},
          down_count as (
            select org.org_id as "orgId", org_type_id as "orgTypeId", leaf_node as "leafNode", array_append(children, org.org_id) as "org_list",
            ${location},
            ${state},
            display_name as "orgName" from "Organization" org inner join org_list ol on org.org_id = ol.org_id
            ${searchQuery}
          )
          select count("orgId") as "offline" from down_count
          `
      }
      else return {}
      const queryRes = await Promise.all([
        this.DataSource.execute(allQuery),
        this.DataSource.execute(issuesQuery),
        this.DataSource.execute(downQuery)
      ])

      let res:any = {}
      res['all'] = Number(queryRes[0][0]['all'])
      res['issue'] = Number(queryRes[1][0]['issues'])
      res['offline'] = Number(queryRes[2][0]['offline'])
      return res
    } catch(e) {
      this.error(`Error: ${e}`)
      Util.throwInternalError(e)
    }
  }

  
  @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.ORG.VIEW] } })
  @get('/organization/{id}/withchild', {
    summary: 'Get organization hierarchy with all children',
    description: `Returns the specified organization along with all its child organizations in a flat list structure, excluding MSP organizations.

**Purpose:**
- Retrieve complete organization hierarchy for dropdown filters and UI components
- Provide organization list for hierarchical selection
- Exclude MSP-type organizations from results (\`org_type_id != 2\`)

**Key Validations:**
- Organization must exist and be active
- User must have access to the organization

**Path Parameters:**
- \`id\` (number, required): Organization ID

**Response:**
- Returns array of organization objects, each containing:
  - \`orgId\` (number): Organization ID
  - \`orgDisplayName\` (string): Organization display name
  - \`orgTypeId\` (number): Organization type ID
  - \`parentOrgId\` (number): Parent organization ID
- Sorted by \`orgId\` in ascending order
- Returns empty array if no organizations found

**Behavior:**
- Includes the specified organization and all descendants from the \`children\` array
- Excludes MSP organizations (\`org_type_id = 2\`) from results
- Only includes active organizations (\`is_active = true\`)
- Flattens hierarchical structure into a simple list

**Error Responses:**
- \`404\`: Organization not found
- \`403\`: Access denied to organization
- \`500\`: Internal server error`,
    responses: {
      '200': {
        description: 'successful operation',
        content: {
            'application/json': {
                schema: {
                    title: 'Org List with Children',
                    description: 'List of Orgs',
                    type: 'array',
                    items: {
                        type: 'object',
                        properties: { 
                                      orgId : {type: 'number'},
                                      orgDisplayName: {type: 'string'},
                                      orgTypeId: {type: 'number'},
                                      parentOrgId: {type: 'number'}
                                    }
                    }
                },
            },
        }
      }
    }
  })
  @tags("APIs")
  async getOrg(
    @param(orgIdPathProperty) orgId: number
  )

  :Promise<any> {
    try{
      
      const orgData = await this.organizationRepository.findOne({
        where: { orgId: orgId, isActive: true },
      });

      if (!orgData) {
        this.error(` getOrg: ${orgId} Error: ${ErrorMessage.ORGANIZATION_NOT_FOUND}`)
          Util.throwCustomError(
          404,
          ErrorMessage.ORGANIZATION_NOT_FOUND,
          ErrorCode.ORGANIZATION_NOT_FOUND,
        )
      }

      const validateOrg = await this.orgUtil.verifyParent(orgId);

      const res = await this.DataSource.execute(`with org_list as (select unnest(array_cat(children, array[org_id])) as org_id 
      from "Organization" where org_id = ${orgId} and is_active = true)
      select org_id as "orgId", display_name as "orgDisplayName", 
      org_type_id as "orgTypeId", parent_org_id as "parentOrgId" from 
      "Organization" where is_active = true and org_id in (select org_id from org_list) and org_type_id != 2 order by org_id asc`)

      return res ? res : [];

    } catch(e) {
      this.error(`Error: ${e}`)
      Util.throwInternalError(e)
    }
  }

}

export class TelemetryAlertController extends BaseLogger {
  constructor(
    @repository(InfrastructureRepository) public infrastructureRepository: InfrastructureRepository,
    @repository(VenueRepository) public venueRepository: VenueRepository,
    @repository(OrganizationRepository) public organizationRepository: OrganizationRepository,
    @inject(RestBindings.Http.REQUEST) protected req: Request,
    @inject('datasources.db') private DataSource: DbDataSource,
    @inject('services.org-service') private orgUtil: OrgUtility,
    @inject("services.graph-service") private graphService: GraphService,
    @inject(AuthenticationBindings.CURRENT_USER, { optional: true }) private currentUser: IdentityContext,

  ) {
    currentUser = currentUser || {}
    super({method: currentUser.method, identifier:`user:${currentUser?.idenityId || 'unknown'} `, url: currentUser.url, os: currentUser.os, browser: currentUser.browser})
  }

  async generateDate(dates:string[], offset:number, flag:boolean) {
    let query = 'and (';
    const dateArr: string[] = [];
  
    if(flag) {
      for (let i in dates) {
        const {startDate, endDate} = Util.notificationDate(dates[i], offset);
        const text = `(created_at >= '${startDate}' and created_at <= '${endDate}')`;
        dateArr.push(text);
      }
    }

    else {
      for (let i in dates) {
        const {startDate, endDate} = Util.notificationDate(dates[i], offset);
        const text = `(updated_at >= '${startDate}' and updated_at <= '${endDate}')`;
        dateArr.push(text);
      }
    }

    query = query.concat(dateArr.join(' or '));
    query = query.concat(')');
  
    return query;
  }


  // Organization Alerts API
  @authenticate({ 
    strategy: 'auth0-jwt', 
    options: { scopes: [PERMISSION.ORG_STATS.VIEW, PERMISSION.VENUE.VIEW] }
  })
  @get('/alert/organization/{id}', {
    summary: 'Get time-series alert graph for organization',
    description: `Returns a time-series graph of alerts and alarms for the specified organization over a specified date range with configurable time intervals.

**Purpose:**
- Visualize alert trends over time for organization dashboard
- Support single-day (bi-hourly) and multi-day (daily) time intervals
- Track venue alarm counts across time periods
- Enable hierarchical organization analysis with child inclusion

**Key Validations:**
- Organization must exist and be active
- User must have access to the organization
- Date range is validated and adjusted for timezone

**Path Parameters:**
- \`id\` (number, required): Organization ID

**Query Parameters:**
- \`startDate\` (string, required): Start date for data (format: date)
- \`endDate\` (string, required): End date for data (format: date)
- \`children\` (boolean, required): Include child organizations in aggregation
- \`timezoneOffset\` (string, required): User's timezone offset for date calculations

**Response:**
- Returns object with \`alarmsTrend\` array containing time-series data
- Single-day queries: bi-hourly intervals (30-minute buckets with added 30-minute labels)
- Multi-day queries: daily intervals
- Each data point includes timestamp and alarm counts

**Behavior:**
- Automatically selects aggregation table based on date range: \`alerts_count_30_m_org\` (single day) or \`alerts_count_1_d_org\` (multi-day)
- Single-day: returns bi-hourly aggregated statistics with 30-minute labels added
- Multi-day: returns daily aggregated statistics
- When \`children=true\`, includes all descendant organizations
- Timezone-adjusted date processing ensures accurate time bucket selection

**Error Responses:**
- \`404\`: Organization not found
- \`403\`: Access denied to organization
- \`500\`: Internal server error`,
    responses: {
      '200': {
        description: 'successful operation',
        content: {
          'application/json': {
            schema: {
              title: 'OrganizationAlarmsGraph',
              description: 'Alarm graph for organization',
              type: 'object',
              properties: {
                ...orgAlarmsProperty
              }
            },
          },
        }
      }
    }
  })
  @tags("APIs")
  async getOrgVenues(
    @param.path.number('id', {description: 'ID of organization that need to be fetch'}) org_id: number,
    @param.query.string('startDate', { required: true, description: 'Start date for data',schema:{type:'string', format:'date'} }) startDate: string,
    @param.query.string('endDate', { required: true, description: 'End date for data',schema:{type:'string', format:'date'} }) endDate: string,
    @param.query.boolean('children', {required: true, description: 'Set if child organizations should be included or not'}) children: boolean,
    @param.query.string('timezoneOffset', {required: true, description: 'Timezone offset of user'}) timezone_Offset: string
  ): Promise<any | null> {
    const identId = this.currentUser?.identityId;
    try {
      let diffDays
      let graphDataQuery: string
      let responseObj = {} as any;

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

      let table_name =  diffDays == 0 ? `alerts_count_${graphTableSingleDaySuffix}_org` : `alerts_count_${graphTableMultiDaySuffix}_org`
      let frequency =  diffDays == 0 ? freqOneDay : freqMultiDay

      if (diffDays == 0) {   // Fetch bi-hourly aggregated statistics for organization level userdevices connection
        if (children) {
            graphDataQuery = 
            // `
            // with recursive org_list as (
            //     select org_id, parent_org_id from public."Organization" where org_id = ${org_id} and is_active = true
            //     union all
            //     select org_table.org_id, org_table.parent_org_id from public."Organization" as org_table inner join org_list on (
            //         org_list.org_id = org_table.parent_org_id and is_active = true
            //     ) 
            // ),
          //   `
          //   with org_list as (
          //     select unnest(children) as org_id from public."Organization" where org_id = ${org_id} and is_active = true
          //     union
          //     select ${org_id} as org_id
          //   ),
  
          //   venue_view as (
          //     select venue_table.venue_id as venue_id, venue_table.org_id as org_id from public."Venue" as venue_table where venue_table.org_id  in (
          //       select org_id from org_list
          //     ) and venue_table.is_active = true
          //   ),

          //   alert_view as (
          //     select alerts.venue_id, alerts.created_at as timestamp from venue_view inner join alerts on (venue_view.venue_id = alerts.venue_id and alerts.alert_type = 'alarm'))            

          //   select count(distinct alert_view.venue_id) as alerts_count, interval as label FROM generate_series(
          //     '${startDate}'::timestamp, '${endDate}'::timestamp, INTERVAL '30 minutes'
          //   ) as interval left join alert_view on (
          //     alert_view.timestamp <= interval + interval '30 minutes'
          //   ) group by interval order by interval
          // `
          `
          with org_list as (
            select unnest(children) as org_id from public."Organization" where org_id = ${org_id} and is_active = true
            union
            select ${org_id} as org_id
          )
          select count(distinct alerts.venue_id) as alerts_count, interval as label FROM generate_series(
            '${startDate}'::timestamp, '${endDate}'::timestamp, INTERVAL '30 minutes'
          ) as interval left join alerts_count_30_m_org alerts on (
            alerts.bucket_30_m::timestamp < interval + interval '30 minutes' 
            and alerts.bucket_30_m::timestamp >= interval
            and alerts.org_id in (select org_id from org_list)
          ) group by interval order by interval
        `
        } else {
            graphDataQuery = 
            //   `
            //   with venue_view as (
            //     select venue_table.venue_id as venue_id, venue_table.org_id as org_id from public."Venue" as venue_table where venue_table.org_id =${org_id} and venue_table.is_active = true
            //   ),

            //   alert_view as (
            //     select alerts.venue_id, alerts.created_at as timestamp from venue_view inner join alerts on (venue_view.venue_id = alerts.venue_id and alerts.alert_type = 'alarm'))            

            //   select count(distinct alert_view.venue_id) as alerts_count, interval as label FROM generate_series(
            //     '${startDate}'::timestamp, '${endDate}'::timestamp, INTERVAL '30 minutes'
            //   ) as interval left join alert_view on (
            //     alert_view.timestamp <= interval + interval '30 minutes'
            //   ) group by interval order by interval

            // `
            `
              select count(distinct alerts.venue_id) as alerts_count, interval as label FROM generate_series(
                '${startDate}'::timestamp, '${endDate}'::timestamp, INTERVAL '30 minutes'
              ) as interval left join alerts_count_30_m_org alerts on (
                alerts.bucket_30_m::timestamp < interval + interval '30 minutes'
                and alerts.bucket_30_m::timestamp >= interval 
                and alerts.org_id = ${org_id}
              ) group by interval order by interval

            `

        }

    } else {   // Fetch daily aggregated statistics for organization level userdevices connection
        if (children) {
            graphDataQuery = 
              // `
              // with recursive org_list as (
              //     select org_id, parent_org_id from public."Organization" where org_id = ${org_id} and is_active = true
              //     union all
              //     select org_table.org_id, org_table.parent_org_id from public."Organization" as org_table inner join org_list on (
              //         org_list.org_id = org_table.parent_org_id and is_active = true
              //     ) 
              // ),
              // `
              // with org_list as (
              //   select unnest(children) as org_id from public."Organization" where org_id = ${org_id} and is_active = true
              //   union
              //   select ${org_id} as org_id
              // ),
    
              // venue_view as (
              //   select venue_table.venue_id as venue_id, venue_table.org_id as org_id from public."Venue" as venue_table where venue_table.org_id  in (
              //     select org_id from org_list
              //   ) and venue_table.is_active = true
              // ),

              // alert_view as (
              //   select alerts.venue_id, alerts.created_at as timestamp from venue_view inner join alerts on (venue_view.venue_id = alerts.venue_id and alerts.alert_type = 'alarm'))            

              // select count(distinct alert_view.venue_id) as alerts_count, interval as label FROM generate_series(
              //   '${startDate}'::timestamp, '${endDate}'::timestamp, INTERVAL '1 day'
              // ) as interval left join alert_view on (
              //   alert_view.timestamp <= interval + interval '1 day'
              // ) group by interval order by interval
            
              // `

              `
              with org_list as (
                select unnest(children) as org_id from public."Organization" where org_id = ${org_id} and is_active = true
                union
                select ${org_id} as org_id
              )
              select count(distinct alerts.venue_id) as alerts_count, interval as label FROM generate_series(
                '${startDate}'::timestamp, '${endDate}'::timestamp, INTERVAL '1 day'
              ) as interval left join alerts_count_30_m_org alerts on (
                alerts.bucket_30_m::timestamp <= interval + interval '1 day' 
                and alerts.bucket_30_m::timestamp > interval
                and alerts.org_id in (select org_id from org_list)
              ) group by interval order by interval
            
              `

              // `
              // with recursive org_list as (
              //     select org_id, parent_org_id from public."Organization" where org_id = ${org_id} and is_active = true
              //     union all
              //     select org_table.org_id, org_table.parent_org_id from public."Organization" as org_table inner join org_list on (
              //         org_list.org_id = org_table.parent_org_id and is_active = true
              //     ) 
              // )
              // select timestamp as label, alerts_count from (
              //     select coalesce(sum(alerts_count),0)::INT as alerts_count, time_bucket_gapfill('${frequency}', bucket) as timestamp from ${table_name} where org_id in (
              //         select org_id from org_list
              //     )  and bucket >= '${startDate}' and bucket <= '${endDate}' group by timestamp
              // ) as graph_data;

              // `
        } else {
            graphDataQuery = 
              // `
              //   with venue_view as (
              //     select venue_table.venue_id as venue_id, venue_table.org_id as org_id from public."Venue" as venue_table where venue_table.org_id =${org_id} and venue_table.is_active = true
              //   ),

              //   alert_view as (
              //     select alerts.venue_id, alerts.created_at as timestamp from venue_view inner join alerts on (venue_view.venue_id = alerts.venue_id and alerts.alert_type = 'alarm'))            

              //   select count(distinct alert_view.venue_id) as alerts_count, interval as label FROM generate_series(
              //     '${startDate}'::timestamp, '${endDate}'::timestamp, INTERVAL '1 day'
              //   ) as interval left join alert_view on (
              //     alert_view.timestamp <= interval + interval '1 day'
              //   ) group by interval order by interval

              // `

              `select count(distinct alerts.venue_id) as alerts_count, interval as label FROM generate_series(
                '${startDate}'::timestamp, '${endDate}'::timestamp, INTERVAL '1 day'
              ) as interval left join alerts_count_30_m_org alerts on (
                alerts.bucket_30_m::timestamp <= interval + interval '1 day' 
                and alerts.bucket_30_m::timestamp > interval
                and alerts.org_id = ${org_id}
              ) group by interval order by interval

            `

              // `
              // select timestamp as label, alerts_count from (
              //     select coalesce(sum(alerts_count),0)::INT as alerts_count, time_bucket_gapfill('${frequency}', bucket) as timestamp from ${table_name} where org_id = '${org_id}' and bucket >= '${startDate}' and bucket <= '${endDate}' group by timestamp
              // ) as graph_data;
              // `
        }

    }

    //console.log("----------------query ", graphDataQuery)

    
    let graphDataResponse = await this.DataSource.execute(graphDataQuery)
    responseObj["alarmsTrend"] = diffDays == 0 ? Util.add30minutesToLabel(graphDataResponse) : graphDataResponse
    return responseObj;
    } catch (error) {
      this.error(` orgID: ${org_id} includesChildren: ${children} Error: `,error)
      Util.throwInternalError(error)
    }
  }

  @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.ORG.VIEW] } })
  @get('/alert/organization/{id}/list', {
    summary: 'Get paginated alert list for organization',
    description: `Returns a comprehensive, paginated, and filterable list of alerts and notifications for the specified organization with support for multiple filter criteria and hierarchical querying.

**Purpose:**
- Retrieve alerts (alarms, notifications, tickets) for organization
- Support filtering by type, severity, impact, date range, and affected entities
- Enable search across alert details and affected resources
- Provide hierarchical organization, venue, and infrastructure filtering
- Include connected device information and rogue AP metadata

**Key Validations:**
- Organization must exist and be active
- User must have access to the organization
- When filtering by child organizations, validates they are descendants of the parent
- Venue-level permissions enforced for restricted users

**Path Parameters:**
- \`id\` (number, required): Organization ID

**Query Parameters:**
- \`orderBy\` (string): Sort field - \`alert_id\`, \`alert_type\`, \`display_name\`, \`alert_impact\`, \`organization\`, \`created_at\`, \`updated_at\`
- \`status\` (string, required): Alert status - \`open\` or \`acknowledge\`
- \`alert_types\` (string): Comma-separated alert types (alarm, notification, ticket)
- \`alert_impacts\` (string): Comma-separated impact levels (0=minor, 1=major, 2=critical)
- \`createDate\` (string): Comma-separated created dates for filtering
- \`updateDate\` (string): Comma-separated updated dates for filtering
- \`timeOffset\` (number): User's timezone offset
- \`search\` (string): Search in display name, org name, alert ID, impact level, venue name, affected entities
- \`order\` (string): Sort order - ASC or DESC
- \`offset\` (number): Pagination offset
- \`limit\` (number): Number of records
- \`children\` (boolean): Include child organizations (default: \`false\`)
- \`venueIds\` (string): Comma-separated venue IDs to filter (includes venue hierarchy when \`children=true\`)
- \`infraId\` (string): Comma-separated infrastructure IDs to filter
- \`orgIds\` (string): Comma-separated organization IDs to filter
- \`severity\` (string): Severity filter - \`all\`, \`critical\`, \`major\`, \`minor\` (default: \`all\`)

**Response:**
- Returns \`response\` array containing alert objects
- Each alert includes: \`org_id\`, \`venue_id\`, \`venue_name\`, \`alert_type\`, \`description\`, \`display_name\`, \`created_at\`, \`updated_at\`, \`alert_status\`, \`alert_id\`, \`id\`, \`affected_entities\`, \`alert_impact\`, \`alert_code\`, \`metadata_payload\`, \`orgName\`, \`orgTypeId\`
- For rogue AP alerts (\`venue_alr_9\`): includes infrastructure names from metadata
- For \`alr_1\` alerts with open status: includes \`connected_to\` information from \`device_mapping\` table

**Behavior:**
- Routes to \`alerts\` or \`closed_alerts\` table based on \`status\` parameter
- When \`children=true\`, uses CTE with \`children\` array for hierarchical queries
- Venue filter includes hierarchy when \`children=true\` (uses venue \`children\` array)
- Permission-based filtering for users with restricted venue access
- Search supports case-insensitive partial matching with special character escaping
- Enriches rogue AP events with infrastructure display names
- Adds connected device information for cable disconnection alerts (\`alr_1\`)

**Error Responses:**
- \`404\`: Organization not found or filtered organizations not valid children
- \`403\`: Access denied to organization
- \`500\`: Internal server error`,
    responses: {
      '200': {
          description: 'successful operation',
          content: {
              'application/json': {
                  schema: {
                      title: 'Notification List',
                      description: 'List of Notifications',
                      type: 'array',
                      items: {
                          type: 'object',
                          properties: notifcationListDetails
                      }
                  },
              },
          }
      }
    }
  })
  @tags("APIs")
  async getOrgNotifications(
    @param.path.number('id', {description: 'Organization Id'}) org_id: number,
    @param(notificationOrderByProperty) orderBy: string,
    @param(statusNotificationProperty) status: string,
    @param(alertTypeFilterNotificationProperty) alert_types: string,
    @param(impactFilterNotificationProperty) alert_impacts: string,
    @param(createdDate) createDate: string,
    @param(updatedDate) updateDate: string,
    @param(timezoneOffset) timeOffset: number,
    @param(searchProperty) search: string,
    @param(orderProperty) order: string,
    @param(offsetProperty) offset: number,
    @param(limitProperty) limit: number,
    @param.query.boolean('children', {required: false, description: 'Set if child organizations should be included or not'}) children: boolean,
    @param(venueIdAlertQueryProperty) venueIds: string,
    @param(infraIdAlertQueryProperty) infraId: string,
    @param(orgIdAlertQueryProperty) orgIds: string,
    @param({
      name: 'severity',
      in: 'query',
      required: false,
      description: 'Severity',
      schema: { type: 'string', enum: ['all', 'critical', 'major', 'minor'], default: 'all' },
    })
    severity: string,
  ): Promise<any | null> {
    try{

      // Validate Org

      const orgRes = await this.organizationRepository.findOne({ where: { orgId: org_id, isActive: true }});
      if (!orgRes) {
          this.error(`getOrgNotifications: orgID: ${org_id} Error: ${ErrorMessage.ORGANIZATION_NOT_FOUND}`)
          Util.throwCustomError(
              404,
              ErrorMessage.ORGANIZATION_NOT_FOUND,
              ErrorCode.ORGANIZATION_NOT_FOUND,
          )
      }

      await this.orgUtil.verifyParent(org_id);

      order = orderProperty.schema.enum.includes(order) ? order : orderProperty.schema.default
      orderBy = notificationOrderByProperty.schema.enum.includes(orderBy) ? orderBy : notificationOrderByProperty.schema.default
      children = children ? children : false

      let requiredVenues: Number[] = Util.toArray(venueIds)
      let requiredInfras: Number[] = Util.toArray(infraId)
      let requiredOrgs: Number[] = Util.toArray(orgIds)   

      const isValidSubset = (arr1: Number[], arr2: Number[]): boolean => {
        const set1 = new Set(arr1); // Convert arr1 to a Set once for efficient lookup
        const uniqueArr2 = [...new Set(arr2)]; // Get distinct elements of arr2
        return uniqueArr2.length <= arr1.length && uniqueArr2.every(num => set1.has(num));
      };

      if(!isValidSubset(orgRes!.children, requiredOrgs)) {
        this.error(`getOrgNotifications: orgID: ${org_id} : Length of desired orgs is more than children of orgId passed in path param or orgIds are not part of children | orgIds: [${orgIds}] | Error: ${ErrorMessage.ORGANIZATION_NOT_FOUND}`)
          Util.throwCustomError(
              404,
              ErrorMessage.ORGANIZATION_NOT_FOUND,
              ErrorCode.ORGANIZATION_NOT_FOUND,
          )
      } 

      if(orderBy == 'alert_id') {
        orderBy = `alert_type ${order}, alert_id ${order}`  
        order = ``
      } else if (orderBy == 'alert_type') {
        orderBy = `alert_type ${order}, alert_impact DESC, id ${order}`  
        order = ``
      } else if (orderBy == 'display_name') {
        orderBy = `al.display_name ${order}, id ${order}`  
        order = ``
      } else if (orderBy == 'alert_impact') {
        orderBy = `alert_impact ${order}, id ${order}`  
        order = ``
      } else if (orderBy == 'organization') {
        orderBy = `org.display_name ${order}, id ${order}`  
        order = ``
      }

      let createDateQuery = ``
      let updateDateQuery = ``

      if(createDate) {
        const requiredCreateDate = Util.toArray(createDate, false)
        createDateQuery = await this.generateDate(requiredCreateDate, timeOffset, true)
      }

      if(updateDate) {
        const requiredUpdateDate = Util.toArray(updateDate, false)
        updateDateQuery = await this.generateDate(requiredUpdateDate, timeOffset, false)
      }

      // Alert Type Filter
      const requiredAlertType = Util.toArray(alert_types, false)
      const selectedAlertTypeQuery: string = requiredAlertType.length ? 
      ` and (${requiredAlertType.map((alert_type: any) => `alert_type ilike '%${alert_type}%'`).join(' or ')})` : ''
      

      // Alert Impact Filter
      const requiredImpact = Util.toArray(alert_impacts, true)
      const selectedImpact: string = requiredImpact.length ? 
      ` and (${requiredImpact.map((impact: any) => `alert_impact = ${impact}`).join(' or ')})` : ''

      var severityQuery = '';
      if (severity == 'critical') { severityQuery = 'and al.alert_impact = 2' }
      else if (severity == 'major') { severityQuery = 'and al.alert_impact = 1' }
      else if (severity == 'minor') { severityQuery = 'and al.alert_impact = 0' }


      // Alert Impact Search Filter
      let impactSearchQuery = ``
      if(search) {
        const impact:any = {
          low : 0,
          medium : 1,
          high : 2
        }
        
        const impactArray:any = []
        
        for (const key in impact) {
          if (impact.hasOwnProperty(key) && key.toLowerCase().includes(search.toLowerCase())) {
            impactArray.push(impact[key])
          }
        }

        if(impactArray.length)
         impactSearchQuery = `or (${impactArray.map((impact:any) => `alert_impact = ${impact}`).join(` or `)})`
      }

      search = search ? search.replace(/'/g, "''") : ''

      // Venue Id Filter (if children == true, return children venues result too)
      let venueIdQuery = ''
      if(requiredVenues.length > 0) {
        if(children) {
          venueIdQuery = `
          and ((al.venue_id in (select venue_id from venue_list) or (select array_agg(venue_id) from venue_list) && al.affected_venues) 
          or exists (
            select 1 
            from jsonb_array_elements(affected_entities::jsonb) as org_entity
            left join lateral jsonb_array_elements(org_entity->'venues') as venue_entity on true
            where (venue_entity->>'venue_id')::integer in (select venue_id from venue_list)
          ))
          `
        }
        else {
          venueIdQuery = `and (al.venue_id in (${requiredVenues.join(',')}))`
        }
      }

      let infraIdQuery = requiredInfras?.length ? `and (infra_id in (${requiredInfras.join(',')}))` : ''

      // Search Box
      const searchQuery: string = search ? ` and (
        al.display_name ilike '%${search}%' or
        org.display_name ilike '%${search}%' or
        (alert_type || '' || cast(alert_id AS TEXT)) ilike '%${search ? search.replace(/ /g, '') : ''}%'
        ${impactSearchQuery} or 
        "Venue".name ilike '%${search}%' or
        case when alert_type = 'notification' then (
          exists (
            select affected_entities from jsonb_array_elements(al.affected_entities) as ele
            where exists (
            select * from jsonb_array_elements(ele->'venues') as individual
            where individual->>'venue_name' ilike '%${search}%'
            )
          )) else (
          exists (
            select affected_entities from jsonb_array_elements(al.affected_entities) as ele
            where ele->>'org_name' ilike '%${search}%' or ele->>'venue_name' ilike '%${search}%' or ele->>'infra_name' ilike '%${search}%'
        )) end
      )` : ''

    //Gathering allowed venue list
    let allowedVenueListQuery = ''

      if (this.currentUser.permissionId == org_id && this.currentUser.allVenues == false) {
          let allowedVenues = this.currentUser.venues
          let permittedVenues:any = []
          permittedVenues = allowedVenues?.map((ele:any) => {
            return ele.venueId
          })
          if (permittedVenues.length){
              let allowedVenueList = permittedVenues.join(',')
              allowedVenueListQuery = `and (al.venue_id in (${allowedVenueList}) or al.venue_id is null)`
          } else return []
        }  

        //console.log('allowed venues query:', allowedVenueListQuery)

        let cte = []
        let orgCTE = `
        org_list as (
          select unnest(array_append(children, org_id)) as org_id from "Organization" where org_id = ${org_id} and is_active = true 
        )
        ` 
        if(requiredOrgs.length > 0 ) {
          orgCTE = 
          `
            _org_list as (
              select array_append(children, org_id) as org_id from "Organization" where org_id in (${requiredOrgs.join(',')}) and is_active = true
            ) 
            ,
            org_list as (
              select distinct(unnest(org_id)) org_id from _org_list
            )
          `
        }

        // Always add org cte
        cte.push(orgCTE) 

        let venueCTE = ''
        if(requiredVenues.length > 0 ) {
          venueCTE = 
          `
            _venue_list as (
              select array_append(children, venue_id) as venue_id from "Venue" where venue_id in (${requiredVenues.join(',')}) and is_active = true
            ) 
            ,
            venue_list as (
              select distinct(unnest(venue_id)) venue_id from _venue_list
            )
          `
        // Add venue cte only if venue filter is passed
          cte.push(venueCTE)
        }

      let tableName = status == 'open' ? 'alerts' : 'closed_alerts'

      let notificationQuery =
      children == false ?
       `
        select al.org_id, al.venue_id, "Venue".name as venue_name, alert_type, description, al.display_name, al.created_at, updated_at, alert_status, alert_id, id, affected_entities, alert_impact, infra.is_active, alert_code, metadata_payload, org.display_name as "orgName", org.org_type_id as "orgTypeId"
        from ${tableName} al left join "Organization" org on (al.org_id = org.org_id)
        left join "Infrastructure" infra on infra.infra_item_id = al.infra_id
        left join "Venue" on ("Venue".venue_id = al.venue_id)
        where al.org_id = ${org_id} and alert_status = '${status}'
        ${venueIdQuery}
        ${infraIdQuery}
        ${allowedVenueListQuery}
        ${searchQuery}
        ${selectedAlertTypeQuery}
        ${severityQuery}
        ${selectedImpact}
        ${createDateQuery}
        ${updateDateQuery}
        order by ${orderBy} ${order}
        ${offset ? ' offset ' + offset : ''}
        ${limit ? ' limit ' + limit : ''}
      `
        :
        
      `
        with ${cte.join(',')}
        select al.org_id, al.venue_id, "Venue".name as venue_name, alert_type, description, al.display_name, al.created_at, updated_at, alert_status, alert_id, id, affected_entities, alert_impact, infra.is_active, alert_code, metadata_payload, org.display_name as "orgName", org.org_type_id as "orgTypeId"
        from ${tableName} al left join "Organization" org on (al.org_id = org.org_id)
        left join "Infrastructure" infra on infra.infra_item_id = al.infra_id
        left join "Venue" on ("Venue".venue_id = al.venue_id)
        where al.org_id in (select org_id from org_list) and alert_status = '${status}'
        ${venueIdQuery}
        ${infraIdQuery}
        ${allowedVenueListQuery}
        ${searchQuery}
        ${severityQuery}
        ${selectedAlertTypeQuery}
        ${selectedImpact}
        ${createDateQuery}
        ${updateDateQuery}
        order by ${orderBy} ${order}
        ${offset ? ' offset ' + offset : ''}
        ${limit ? ' limit ' + limit : ''}

      `
      // console.log(notificationQuery)
      let networkQueryResponse = await this.DataSource.execute(notificationQuery)

      //adding infra name for rogue ap event
      const rogueInfras = [...new Set(
        networkQueryResponse
          .filter((item: any) => item?.alert_code === 'venue_alr_9')
          .flatMap((item: any) =>
            item.metadata_payload["reported_by"]
              ?.flatMap((infra: any) => {
                const ids = [];
                if (infra?.infra_id != undefined) {
                  ids.push(infra.infra_id);
                }
                if (item?.metadata_payload?.category == 2 && infra?.offline_infra_id != undefined) {
                  ids.push(infra.offline_infra_id);
                }
                return ids;
              }) || []
          )
      )];
      
      let infraNames = [];
      if (rogueInfras.length > 0) {
        infraNames = await this.DataSource.execute(`select infra_item_id, infra_display_name from "Infrastructure" where infra_item_id in (${rogueInfras.map((id: any) => `'${id}'`).join(',')})`);
      }

      const infraNameMap = new Map(infraNames.map((infra: any) => [infra.infra_item_id, infra.infra_display_name]));

      networkQueryResponse.forEach((item: any) => {
        if (item?.alert_code === 'venue_alr_9') {
          item.metadata_payload["reported_by"]?.forEach((infra: any) => {
            if (infraNameMap.has(infra.infra_id)) {
              infra.infra_name = infraNameMap.get(infra.infra_id);
            }
            if (infraNameMap.has(infra.offline_infra_id)) {
              infra.offline_infra_name = infraNameMap.get(infra.offline_infra_id);
            }
          });
        }
      });

      // Add connected_to information for active alerts with alert_code = 'alr_1'
      const alr1Alerts = networkQueryResponse.filter((alert: any) => 
          alert.alert_code === 'alr_1' && alert.alert_status === 'open' && 
          alert.affected_entities?.[0]?.infra_id
      );

      if (alr1Alerts.length > 0) {
          try {
              this.info(`getOrgNotifications: Found ${alr1Alerts.length} alr_1 alerts, fetching connected_to info for org: ${org_id}`);
              
              // Get unique infrastructure IDs from alr_1 alerts
              const infraIds = [...new Set(alr1Alerts.map((alert: any) => alert.affected_entities[0].infra_id))];
              
              // Get infrastructure details for connected_to lookup (only for APs)
              const infraDetails = await this.infrastructureRepository.find({
                  where: { 
                      infraItemId: { inq: infraIds }, 
                      isActive: true
                  },
                  fields: ['infraItemId', 'macAddress', 'infraCategory']
              });

              if (infraDetails && infraDetails.length > 0) {
                  // Use GraphService to get connected_to information
                  const connectedToData = await this.graphService.getConnectedToForInfras(
                      infraDetails.map(infra => ({
                          infraItemId: infra.infraItemId!,
                          macAddress: infra.macAddress!,
                          infraCategory: infra.infraCategory!
                      }))
                  );

                  // Add connected_to information to alr_1 alerts
                  if (connectedToData && Object.keys(connectedToData).length > 0) {
                      this.info(`getOrgNotifications: Adding connected_to info to alr_1 alerts for org: ${org_id}`);
                      networkQueryResponse = networkQueryResponse.map((item: any) => {
                          if (item.alert_code === 'alr_1' && status === 'open' && 
                              item.affected_entities?.[0]?.infra_id &&
                              connectedToData[item.affected_entities[0].infra_id]) {
                              return {
                                  ...item,
                                  connected_to: connectedToData[item.affected_entities[0].infra_id].connectedTo
                              };
                          }
                          return item;
                      });
                  } else {
                      this.info(`getOrgNotifications: No connected_to data found for org: ${org_id}`);
                  }
              } else {
                  this.info(`getOrgNotifications: No AP infrastructure found for alr_1 alerts in org: ${org_id}`);
              }
          } catch (connectedToError) {
              this.error(`getOrgNotifications: Error fetching connected_to info for org: ${org_id}`, connectedToError);
          }
      }
    
      return { response: networkQueryResponse };

    } catch (e) {
      this.error(`org_id: ${org_id} Error: `,e)
      Util.throwInternalError(e)
    }
  }

  @authenticate({
    strategy: 'auth0-jwt',
    options: { scopes: [PERMISSION.ORG_STATS.VIEW, PERMISSION.ORG.VIEW]}
  })
  @get('/organization/{id}/statistics', {
    summary: 'Get child organization statistics by venue state',
    description: `Returns a statistical breakdown of child organizations grouped by venue state for the specified MSP or parent organization.

**Purpose:**
- Provide organization counts by state for dashboard widgets
- Track organization distribution: disabled, live, onboarding, opportunity
- Enable optional MSP-only filtering

**Key Validations:**
- Organization must exist and be active
- User must have access to the organization

**Path Parameters:**
- \`id\` (number, required): Parent organization ID (typically MSP)

**Query Parameters:**
- \`onlyMSP\` (boolean): Return only MSP organization counts (\`org_type_id = 2\`) when \`true\` (default: \`false\`)

**Response:**
- Returns object with state-based counts:
  - \`disabled\` (number): Organizations in disabled state (\`state = 1\`)
  - \`live\` (number): Organizations in live state (\`state = 2\`)
  - \`onboarding\` (number): Organizations in onboarding state (\`state = 3\`)
  - \`opportunity\` (number): Organizations in opportunity state (\`state = 4\`)
- Returns empty object \`{}\` if no data found

**Behavior:**
- Queries all child organizations from the \`children\` array
- When \`onlyMSP=true\`, filters results to only MSP-type organizations (\`org_type_id = 2\`)
- Only includes active organizations (\`is_active = true\`)
- Groups and counts organizations by their \`state\` field

**Error Responses:**
- \`404\`: Organization not found
- \`403\`: Access denied to organization
- \`500\`: Internal server error`,
    responses: {
      '200': {
          description: 'get org statistics',
          content: {
              'application/json': {
                  schema: {
                      title: 'OrganizationStatistics',
                      description: 'Organization Statistics breakdown by Venue State',
                      type: 'object'
                  },
              },
          }
      }
    }
  })
  @tags("APIs")
  async getOrgsStatistics(
      @param({
          name: 'id',
          in: 'path',
          description: 'orgId',
          required: true,
          schema: { type: 'integer', minimum: 1 },
      })
      orgId: number,
      @param({
        name: 'onlyMSP',
        in: 'query',
        description: 'Return only MSP org counts ',
        schema: { type: 'boolean', default: false }
    }) onlyMSP: boolean,
  ): Promise<any | null> {
      try {
        // Validating organization access
        const orgRes = await this.organizationRepository.findOne({where: { orgId: orgId, isActive: true }});
        if (!orgRes) {
            this.error(`getOrgList: orgID: ${orgId} Error: ${ErrorMessage.ORGANIZATION_NOT_FOUND}`)
            Util.throwCustomError(
                404,
                ErrorMessage.ORGANIZATION_NOT_FOUND,
                ErrorCode.ORGANIZATION_NOT_FOUND,
            )
        }
        await this.orgUtil.verifyParent(orgId);

        let query = 
        `
        with org_list as (
          select children as org_id from "Organization" where org_id = ${orgId} and is_active = true
        )
        select
        count(*) filter (where state = 1)::double precision as "disabled",
        count(*) filter (where state = 2)::double precision as "live",
        count(*) filter (where state = 3)::double precision as "onboarding",
        count(*) filter (where state = 4)::double precision as "opportunity"
        from "Organization" where org_id in (select unnest(org_id) from org_list) ${onlyMSP == true ? 'and org_type_id = 2' : ''}
        `
                
        let res = await this.DataSource.execute(query)
        return res[0] ?? {}
      }
      catch (error: any) {
        this.error(` getOrgList: Error: `,error)
        Util.throwInternalError(error)
    }
  }

  @authenticate({
    strategy: 'auth0-jwt',
    options: { scopes: [PERMISSION.ORG_STATS.VIEW, PERMISSION.ORG.VIEW]}
  })
  @get('/organization/{id}/venues/statistics', {
    summary: 'Get site venue statistics by state',
    description: `Returns a statistical breakdown of site venues grouped by state for the specified organization and its children.

**Purpose:**
- Provide site venue counts by state for dashboard widgets
- Track venue distribution: deployment, design, disabled, live
- Include hierarchical organization data with child venue aggregation

**Key Validations:**
- Organization must exist and be active
- User must have access to the organization

**Path Parameters:**
- \`id\` (number, required): Organization ID

**Response:**
- Returns object with state-based counts:
  - \`deployment\` (number): Venues in deployment state (\`state = 1\`)
  - \`design\` (number): Venues in design state (\`state = 2\`)
  - \`disabled\` (number): Venues in disabled state (\`state = 3\`)
  - \`live\` (number): Venues in live state (\`state = 4\`)
- Returns empty object \`{}\` if no data found

**Behavior:**
- Queries venues from the specified organization and all child organizations (\`children\` array)
- Only includes site venues (\`venue_type = 1\`), excludes zone-type venues
- Only includes active venues (\`is_active = true\`)
- Groups and counts venues by their \`state\` field

**Error Responses:**
- \`404\`: Organization not found
- \`403\`: Access denied to organization
- \`500\`: Internal server error`,
    responses: {
      '200': {
          description: 'get site venues statistics',
          content: {
              'application/json': {
                  schema: {
                      title: 'OrganizationVenuesStatistics',
                      description: 'Organization Site Venues Statistics breakdown by Venue State',
                      type: 'object'
                  },
              },
          }
      }
    }
  })
  @tags("APIs")
  async getVenuesStatistics(
      @param({
          name: 'id',
          in: 'path',
          description: 'orgId',
          required: true,
          schema: { type: 'integer', minimum: 1 },
      })
      orgId: number
  ): Promise<any | null> {
      try {
        // Validating organization access
        const orgRes = await this.organizationRepository.findOne({where: { orgId: orgId, isActive: true }});
        if (!orgRes) {
            this.error(`getOrgList: orgID: ${orgId} Error: ${ErrorMessage.ORGANIZATION_NOT_FOUND}`)
            Util.throwCustomError(
                404,
                ErrorMessage.ORGANIZATION_NOT_FOUND,
                ErrorCode.ORGANIZATION_NOT_FOUND,
            )
        }
        await this.orgUtil.verifyParent(orgId);

        let query = 
        `
        with org_list as (
          select array_append(children, ${orgId}) org_id from "Organization" where org_id = ${orgId} and is_active = true
        ) 
        select 
        count(*) filter (where state = 1)::double precision as "deployment",
        count(*) filter (where state = 2)::double precision as "design",
        count(*) filter (where state = 3)::double precision as "disabled",
        count(*) filter (where state = 4)::double precision as "live"
        from "Venue" where org_id in (select unnest(org_id) from org_list) and is_active = true and venue_type = 1
        `
        
        let res = await this.DataSource.execute(query)
        return res[0] ?? {}
      }
      catch (error: any) {
        this.error(` getOrgList: Error: `,error)
        Util.throwInternalError(error)
    }
  }

  @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.ORG.VIEW] } })
  @get('/alert/organization/{id}/list/count', {
    summary: 'Get alert counts by severity and status',
    description: `Returns aggregated counts of alerts filtered by severity, impact, type, and other criteria for the specified organization.

**Purpose:**
- Provide alert counts for dashboard display and filtering
- Support counts grouped by severity (Critical, Major, Minor)
- Track actionable and historical alert counts
- Enable filtering by same criteria as alert list endpoint

**Key Validations:**
- Organization must exist and be active
- User must have access to the organization
- When filtering by child organizations, validates they are descendants
- Venue-level permissions enforced for restricted users

**Path Parameters:**
- \`id\` (number, required): Organization ID

**Query Parameters:**
- \`status\` (string, required): Alert status - \`open\` or \`acknowledge\`
- \`alert_types\` (string): Comma-separated alert types (alarm, notification, ticket)
- \`alert_impacts\` (string): Comma-separated impact levels (0=minor, 1=major, 2=critical)
- \`search\` (string): Search filter for alert details
- \`children\` (boolean): Include child organizations
- \`venueIds\` (string): Comma-separated venue IDs to filter
- \`infraId\` (string): Comma-separated infrastructure IDs
- \`orgIds\` (string): Comma-separated organization IDs
- \`severity\` (string): Severity filter - \`all\`, \`critical\`, \`major\`, \`minor\`

**Response:**
- Returns object with \`totalCount\`, \`historicalCount\`, \`critical\`, \`major\`, \`minor\` properties
- \`totalCount\`: Total actionable alerts
- \`historicalCount\`: Total historical alerts
- \`critical\`: Critical severity count
- \`major\`: Major severity count
- \`minor\`: Minor severity count

**Behavior:**
- Executes two parallel count queries for \`alerts\` and \`closed_alerts\` tables
- Each query supports FILTER clause for severity-based counts
- When \`children=true\`, uses CTE with children array for hierarchical queries
- Permission-based filtering for users with restricted venue access
- Search supports case-insensitive partial matching

**Error Responses:**
- \`404\`: Organization not found
- \`403\`: Access denied to organization
- \`500\`: Internal server error`,
    responses: {
      '200': {
          description: 'successful operation',
          content: {
              'application/json': {
                  schema: {
                      title: 'NotificationCount',
                      description: 'Count of Notifications',
                      type: 'object',
                      properties:{
                        ...(Util._objectWithProperties(notificationCounts, [
                          "totalCount",
                          "historicalCount",
                          "critical",
                          "major",
                          "minor",
                        ]) as SchemaObject),
                      }
                  },
              },
          }
      }
    }
  })
  @tags("APIs")
  async getOrgNotificationsCount(
    @param.path.number('id', {description: 'Organization Id'}) org_id: number,
    @param(notificationOrderByProperty) orderBy: string,
    @param(statusNotificationProperty) status: string,
    @param(alertTypeFilterNotificationProperty) alert_types: string,
    @param(impactFilterNotificationProperty) alert_impacts: string,
    @param(createdDate) createDate: string,
    @param(updatedDate) updateDate: string,
    @param(timezoneOffset) timeOffset: number,
    @param(searchProperty) search: string,
    @param(orderProperty) order: string,
    @param(offsetProperty) offset: number,
    @param(limitProperty) limit: number,
    @param.query.boolean('children', {required: false, description: 'Set if child organizations should be included or not'}) children: boolean,
    @param(venueIdAlertQueryProperty) venueIds: string,
    @param(infraIdAlertQueryProperty) infraId: string,
    @param(orgIdAlertQueryProperty) orgIds: string,
    @param({
      name: 'severity',
      in: 'query',
      required: false,
      description: 'Severity',
      schema: { type: 'string', enum: ['all', 'critical', 'major', 'minor'], default: 'all' },
    })
    severity: string,
  ): Promise<any | null> {
    try{

      // Validate Org

      const orgRes = await this.organizationRepository.findOne({ where: { orgId: org_id, isActive: true }});
      if (!orgRes) {
          this.error(`getOrgNotifications: orgID: ${org_id} Error: ${ErrorMessage.ORGANIZATION_NOT_FOUND}`)
          Util.throwCustomError(
              404,
              ErrorMessage.ORGANIZATION_NOT_FOUND,
              ErrorCode.ORGANIZATION_NOT_FOUND,
          )
      }

      await this.orgUtil.verifyParent(org_id);

      order = orderProperty.schema.enum.includes(order) ? order : orderProperty.schema.default
      orderBy = notificationOrderByProperty.schema.enum.includes(orderBy) ? orderBy : notificationOrderByProperty.schema.default
      children = children ? children : false

      let requiredVenues: Number[] = Util.toArray(venueIds)
      let requiredInfras: Number[] = Util.toArray(infraId)
      let requiredOrgs: Number[] = Util.toArray(orgIds)   

      const isValidSubset = (arr1: Number[], arr2: Number[]): boolean => {
        const set1 = new Set(arr1); // Convert arr1 to a Set once for efficient lookup
        const uniqueArr2 = [...new Set(arr2)]; // Get distinct elements of arr2
        return uniqueArr2.length <= arr1.length && uniqueArr2.every(num => set1.has(num));
      };

      if(!isValidSubset(orgRes!.children, requiredOrgs)) {
        this.error(`getOrgNotifications: orgID: ${org_id} : Length of desired orgs is more than children of orgId passed in path param or orgIds are not part of children | orgIds: [${orgIds}] | Error: ${ErrorMessage.ORGANIZATION_NOT_FOUND}`)
          Util.throwCustomError(
              404,
              ErrorMessage.ORGANIZATION_NOT_FOUND,
              ErrorCode.ORGANIZATION_NOT_FOUND,
          )
      } 

      if(orderBy == 'alert_id') {
        orderBy = `alert_type ${order}, alert_id ${order}`  
        order = ``
      } else if (orderBy == 'alert_type') {
        orderBy = `alert_type ${order}, alert_impact DESC, id ${order}`  
        order = ``
      } else if (orderBy == 'display_name') {
        orderBy = `al.display_name ${order}, id ${order}`  
        order = ``
      } else if (orderBy == 'alert_impact') {
        orderBy = `alert_impact ${order}, id ${order}`  
        order = ``
      } else if (orderBy == 'organization') {
        orderBy = `org.display_name ${order}, id ${order}`  
        order = ``
      }

      let createDateQuery = ``
      let updateDateQuery = ``

      if(createDate) {
        const requiredCreateDate = Util.toArray(createDate, false)
        createDateQuery = await this.generateDate(requiredCreateDate, timeOffset, true)
      }

      if(updateDate) {
        const requiredUpdateDate = Util.toArray(updateDate, false)
        updateDateQuery = await this.generateDate(requiredUpdateDate, timeOffset, false)
      }

      // Alert Type Filter
      const requiredAlertType = Util.toArray(alert_types, false)
      const selectedAlertTypeQuery: string = requiredAlertType.length ? 
      ` and (${requiredAlertType.map((alert_type: any) => `alert_type ilike '%${alert_type}%'`).join(' or ')})` : ''
      

      // Alert Impact Filter
      const requiredImpact = Util.toArray(alert_impacts, true)
      const selectedImpact: string = requiredImpact.length ? 
      ` and (${requiredImpact.map((impact: any) => `alert_impact = ${impact}`).join(' or ')})` : ''

      var severityQuery = '';
      if (severity == 'critical') { severityQuery = 'and al.alert_impact = 2' }
      else if (severity == 'major') { severityQuery = 'and al.alert_impact = 1' }
      else if (severity == 'minor') { severityQuery = 'and al.alert_impact = 0' }


      // Alert Impact Search Filter
      let impactSearchQuery = ``
      if(search) {
        const impact:any = {
          low : 0,
          medium : 1,
          high : 2
        }
        
        const impactArray:any = []
        
        for (const key in impact) {
          if (impact.hasOwnProperty(key) && key.toLowerCase().includes(search.toLowerCase())) {
            impactArray.push(impact[key])
          }
        }

        if(impactArray.length)
         impactSearchQuery = `or (${impactArray.map((impact:any) => `alert_impact = ${impact}`).join(` or `)})`
      }

      search = search ? search.replace(/'/g, "''") : ''

      // Venue Id Filter (if children == true, return children venues result too)
      let venueIdQuery = ''
      if(requiredVenues.length > 0) {
        if(children) {
          venueIdQuery = `
          and ((al.venue_id in (select venue_id from venue_list) or (select array_agg(venue_id) from venue_list) && al.affected_venues) 
          or exists (
            select 1 
            from jsonb_array_elements(affected_entities::jsonb) as org_entity
            left join lateral jsonb_array_elements(org_entity->'venues') as venue_entity on true
            where (venue_entity->>'venue_id')::integer in (select venue_id from venue_list)
          ))
          `
        }
        else {
          venueIdQuery = `and (al.venue_id in (${requiredVenues.join(',')}))`
        }
      }

      let infraIdQuery = requiredInfras?.length ? `and (infra_id in (${requiredInfras.join(',')}))` : ''

      // Search Box
      const searchQuery: string = search ? ` and (
        al.display_name ilike '%${search}%' or
        org.display_name ilike '%${search}%' or
        (alert_type || '' || cast(alert_id AS TEXT)) ilike '%${search ? search.replace(/ /g, '') : ''}%'
        ${impactSearchQuery} or 
        "Venue".name ilike '%${search}%' or
        case when alert_type = 'notification' then (
          exists (
            select affected_entities from jsonb_array_elements(al.affected_entities) as ele
            where exists (
            select * from jsonb_array_elements(ele->'venues') as individual
            where individual->>'venue_name' ilike '%${search}%'
            )
          )) else (
          exists (
            select affected_entities from jsonb_array_elements(al.affected_entities) as ele
            where ele->>'org_name' ilike '%${search}%' or ele->>'venue_name' ilike '%${search}%' or ele->>'infra_name' ilike '%${search}%'
        )) end
      )` : ''

    //Gathering allowed venue list
    let allowedVenueListQuery = ''

      if (this.currentUser.permissionId == org_id && this.currentUser.allVenues == false) {
          let allowedVenues = this.currentUser.venues
          let permittedVenues:any = []
          permittedVenues = allowedVenues?.map((ele:any) => {
            return ele.venueId
          })
          if (permittedVenues.length){
              let allowedVenueList = permittedVenues.join(',')
              allowedVenueListQuery = `and (al.venue_id in (${allowedVenueList}) or al.venue_id is null)`
          } else return []
        }  

        //console.log('allowed venues query:', allowedVenueListQuery)

        let cte = []
        let orgCTE = `
        org_list as (
          select unnest(array_append(children, org_id)) as org_id from "Organization" where org_id = ${org_id} and is_active = true 
        )
        ` 
        if(requiredOrgs.length > 0 ) {
          orgCTE = 
          `
            _org_list as (
              select array_append(children, org_id) as org_id from "Organization" where org_id in (${requiredOrgs.join(',')}) and is_active = true
            ) 
            ,
            org_list as (
              select distinct(unnest(org_id)) org_id from _org_list
            )
          `
        }

        // Always add org cte
        cte.push(orgCTE) 

        let venueCTE = ''
        if(requiredVenues.length > 0 ) {
          venueCTE = 
          `
            _venue_list as (
              select array_append(children, venue_id) as venue_id from "Venue" where venue_id in (${requiredVenues.join(',')}) and is_active = true
            ) 
            ,
            venue_list as (
              select distinct(unnest(venue_id)) venue_id from _venue_list
            )
          `
        // Add venue cte only if venue filter is passed
          cte.push(venueCTE)
        }

      let tableName = status == 'open' ? 'alerts' : 'closed_alerts'
      
        let responseObj:any = {} 
        let actionableCountQuery   = 
        children == false ?
        `
        select count(*),
        count(*) filter (where alert_impact = 0)  as "minor",
        count(*) filter (where alert_impact = 1)  as "major",
	      count(*) filter (where alert_impact = 2) as "critical"
        from alerts al 
        left join "Organization" org on (al.org_id = org.org_id)
        left join "Venue" on ("Venue".venue_id = al.venue_id) where al.org_id = ${org_id} ${allowedVenueListQuery} and alert_status = 'open'
        ${venueIdQuery}
        ${infraIdQuery}
        ${searchQuery}
        ${selectedAlertTypeQuery}
        ${selectedImpact}
        ${createDateQuery}
        ${updateDateQuery}
        `
        :
        `
        with ${cte.join(',')}
        select count(*),
        count(*) filter (where alert_impact = 0)  as "minor",
        count(*) filter (where alert_impact = 1)  as "major",
	      count(*) filter (where alert_impact = 2) as "critical"
        from alerts al 
        left join "Organization" org on (al.org_id = org.org_id)
        left join "Venue" on ("Venue".venue_id = al.venue_id) where al.org_id in (select org_id from org_list) ${allowedVenueListQuery} and alert_status = 'open'
        ${venueIdQuery}
        ${infraIdQuery}
        ${searchQuery}
        ${selectedAlertTypeQuery}
        ${selectedImpact}
        ${createDateQuery}
        ${updateDateQuery}
        `
        

        let historicalCountQuery = 
        children == false ?
        `
        select count(*),
        count(*) filter (where alert_impact = 0)  as "minor",
        count(*) filter (where alert_impact = 1)  as "major",
	      count(*) filter (where alert_impact = 2) as "critical"
        from closed_alerts al 
        left join "Organization" org on (al.org_id = org.org_id)
        left join "Venue" on ("Venue".venue_id = al.venue_id) where al.org_id = ${org_id} ${allowedVenueListQuery} and alert_status = 'acknowledge'
        ${venueIdQuery}
        ${infraIdQuery}
        ${searchQuery}
        ${selectedAlertTypeQuery}
        ${selectedImpact}
        ${createDateQuery}
        ${updateDateQuery}
        `
        :
        `
        with ${cte.join(',')}
        select count(*),
        count(*) filter (where alert_impact = 0)  as "minor",
        count(*) filter (where alert_impact = 1)  as "major",
	      count(*) filter (where alert_impact = 2) as "critical"
        from closed_alerts al 
        left join "Organization" org on (al.org_id = org.org_id)
        left join "Venue" on ("Venue".venue_id = al.venue_id) where al.org_id in (select org_id from org_list) ${allowedVenueListQuery} and alert_status = 'acknowledge'
        ${venueIdQuery}
        ${infraIdQuery}
        ${searchQuery}
        ${selectedAlertTypeQuery}
        ${selectedImpact}
        ${createDateQuery}
        ${updateDateQuery}
        `

        let res = await Promise.all([
          await this.DataSource.execute(actionableCountQuery),
          await this.DataSource.execute(historicalCountQuery)
        ])
        responseObj["totalCount"] = Number(res[0][0].count)
        responseObj["historicalCount"] = Number(res[1][0].count)
        if(status == 'open') {
          responseObj["critical"]=Number(res[0][0]?.critical)
          responseObj["major"]=Number(res[0][0]?.major)
          responseObj["minor"]=Number(res[0][0]?.minor)
        } else {
          responseObj["critical"]=Number(res[1][0]?.critical)
          responseObj["major"]=Number(res[1][0]?.major)
          responseObj["minor"]=Number(res[1][0]?.minor)
        }
      return responseObj;

    } catch (e) {
      this.error(`org_id: ${org_id} Error: `,e)
      Util.throwInternalError(e)
    }
  }
}