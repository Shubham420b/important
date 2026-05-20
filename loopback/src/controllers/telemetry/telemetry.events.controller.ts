/*
- Telemtery Events APIs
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
} from '../../services';

import {
  deviceEventsProperty,
  venueEventsProperty,
  orgEventsProperty,
  deviceHealthProperty,
  venueHealthProperty,
  orgHealthProperty,
  deviceRebootProperty,
  venueRebootProperty,
  orgRebootProperty,
  deviceTimelineProperty,
  venueTimelineProperty,
  deviceLoadProperty,
  deviceMemoryProperty,
  infraUptimeProperty,
  venueUptimeProperty,
  orgUptimeProperty,
  deviceAlarmsCountProperty,
  infraStatisticsProperty,
  eventsOrderByProperty,
  eventsOrderProperty,
  channelUtilizationProperty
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
import { cachedDataVersionTag } from 'v8';
import { InfraGraphQueryBuilder, OrgGraphQueryBuilder, VenueGraphQueryBuilder } from '../../services/datagrid/graph-queries';
import { CacheBindings, InfraTimelineCache, RedisBindings, RedisClientHandler, VenueTimelineCache } from '../../components';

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
  schema: { type: 'number' }
}


async function isPrivateIP(ipAddress: string) {
  // Split the IP address into octets
  const octets = ipAddress.split('.');

  // Check if the IP address falls within the private IP ranges
  const firstOctet = parseInt(octets[0]);
  const secondOctet = parseInt(octets[1]);

  if (firstOctet === 10) {
      return true;
  } else if (firstOctet === 172 && secondOctet >= 16 && secondOctet <= 31) {
      return true;
  } else if (firstOctet === 192 && secondOctet === 168) {
      return true;
  } else {
      return false;
  }
}

export class TelemetryEventsController extends BaseLogger {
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
    @inject(AuthenticationBindings.CURRENT_USER, { optional: true }) private currentUser: IdentityContext,
    @inject(RedisBindings.CLIENT_HANDLER) private RedisClient: RedisClientHandler,
  ) {
    currentUser = currentUser || {}
    super({method: currentUser.method, identifier:`${currentUser.tokenType} user:${currentUser?.identityId || 'unknown'}`, url: currentUser.url, os: currentUser.os, browser: currentUser.browser})
  }

  // Infrastructure Events API
  @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.INFRA.VIEW, PERMISSION.INFRA_STATS.VIEW] } })
  @get('/events/device/{macAddress}')
  @tags("APIs")
  @response(200, {
    description: 'successful operation',
    content: {
      'application/json': {
        schema: {
          title: 'InfrastructureEvents',
          description: 'Events trend for an infrastructure',
          type: 'object',
          properties: {
            eventsTrend: {
              type: 'array',
              items: {
                type: 'object',
                properties: deviceEventsProperty
              }
            }
          }
        },
      },
    }
  })

  async getInfraEventsData(
    @param.path.string('macAddress', { description: 'MAC Address of AP that need to be fetch' }) device_serial: string,
    @param.query.string('startDate', { required: true, description: 'Start date for data', schema: { type: 'string', format: 'date' } }) startDate: string,
    @param.query.string('endDate', { required: true, description: 'End date for data', schema: { type: 'string', format: 'date' } }) endDate: string,
    @param.query.string('timezoneOffset', { required: true, description: 'Timezone offset of user' }) timezone_Offset: string,
    @param(eventsOrderByProperty) orderBy: string,
    @param(eventsOrderProperty) order: string,
  ): Promise<any | null> {
    const identId = this.currentUser?.identityId;
    try {
      let diffDays
      let responseObj = {} as any;
      let graphDataQuery: string
      let re = new RegExp("[0-9a-fA-F]{12}");
      let result: any = Util.processDate(startDate, endDate, parseInt(timezone_Offset) || 0)
      startDate = result.startDate
      endDate = result.endDate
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
      await this.orgUtil.verifyParent(org_id);

      if (infra_details?.enabled == false) {
        responseObj["eventsTrend"] = [];
        return responseObj;
      }

      //   if (diffDays == 0) {  // Fetch single-day events for infrastructure
      //     graphDataQuery =
      //       `
      //         select format('%s/%s/%s %s:%s:%s', extract('month' from timestamp), extract('day' from timestamp),extract('year' from timestamp),extract('hour' from timestamp),extract('minute' from timestamp),extract('second' from timestamp)) as label, display_name from (
      //             select display_name, timestamp from events where device_serial = '${device_serial}' and timestamp >= '${startDate} 00:00:00' and timestamp <= '${startDate} 23:59:59' 
      //         ) as graph_data;
      //       `
      //     let graphDataResponse = await this.DataSource.execute(graphDataQuery)
      //     responseObj["eventsTrend"] = graphDataResponse;
      //   } else {
      // Fetch multi-day events for infrastructure
      
      orderBy = eventsOrderByProperty.schema.enum.includes(orderBy) ? orderBy : eventsOrderByProperty.schema.default
      order = eventsOrderProperty.schema.enum.includes(order) ? order : eventsOrderProperty.schema.default

      orderBy = (orderBy == 'event') ? 'display_name' : (orderBy == 'timestamp') ? `timestamp ${order}, ingestion_timestamp` : orderBy

      graphDataQuery =
        `
            select timestamp as label, display_name, payload->'cause' as reason, impact, description, event_type, payload from events where device_serial = '${device_serial}' and venue_id = ${infra_details?.venueId} and org_id = ${org_id} and timestamp >= '${startDate}' and timestamp <= '${endDate}' order by ${orderBy} ${order}
          `
      //console.log(graphDataQuery)
      let graphDataResponse = await this.DataSource.execute(graphDataQuery)
      responseObj["eventsTrend"] = graphDataResponse;
      //  }
      return responseObj;
    } catch (error) {
      this.error(` macAddress: ${device_serial} Error: `,error)
      Util.throwInternalError(error)
    }
  }

  // Venue Events API
  @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.VENUE.VIEW, PERMISSION.VENUE_STATS.VIEW] } })
  @get('/events/venue/{id}')
  @tags("APIs")
  @response(200, {
    description: 'successful operation',
    content: {
      'application/json': {
        schema: {
          title: 'VenueEvents',
          description: 'Events trend for a venue',
          type: 'object',
          properties: {
            eventsTrend: {
              type: 'array',
              items: {
                type: 'object',
                properties: venueEventsProperty
              }
            }
          }
        },
      },
    }
  }
  )
  async getVenueEventsData(
    @param.path.number('id', { description: 'ID of venue that need to be fetch' }) venue_id: number,
    @param.query.string('startDate', { required: true, description: 'Start date for data', schema: { type: 'string', format: 'date' } }) startDate: string,
    @param.query.string('endDate', { required: true, description: 'End date for data', schema: { type: 'string', format: 'date' } }) endDate: string,
    @param.query.boolean('children', { required: true, description: 'Set if child venues should be included or not' }) children: boolean,
    @param.query.string('timezoneOffset', { required: true, description: 'Timezone offset of user' }) timezone_Offset: string,
    @param(eventsOrderByProperty) orderBy: string,
    @param(eventsOrderProperty) order: string,
    @param({
      name: 'impact',
      in: 'query',
      description: 'impact',
      schema: { type: 'string', enum : ['All', 'Minor', 'Major', 'Critical'] }
    })
    impact: string,
    @param({
    name: 'search',
    in: 'query',
    description: 'Search by event, description, event and date',
    schema: { type: 'string', minimum: 3 },
    })
    search: string,
    @param({
      name: 'impactFilter',
      in: 'query',
      description: 'impact (Minor, Major, Critical) must be comma seperated',
      schema: { type: 'string', maxLength: 100}
    })
    impactFilter: string,
    @param({
      name: 'eventFilter',
      in: 'query',
      description: 'event must be comma seperated',
      schema: { type: 'string', maxLength: 1000 }
    })
    eventFilter: string,
  ): Promise<any | null> {
    const identId = this.currentUser?.identityId;
    try {
      let diffDays
      let responseObj = {} as any;
      let currentUserQuery: string
      let graphDataQuery: string
      let result: any = Util.processDate(startDate, endDate, parseInt(timezone_Offset) || 0)
      startDate = result.startDate
      endDate = result.endDate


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

      orderBy = eventsOrderByProperty.schema.enum.includes(orderBy) ? orderBy : eventsOrderByProperty.schema.default
      order = eventsOrderProperty.schema.enum.includes(order) ? order : eventsOrderProperty.schema.default
      search = search ? search.trim().toLowerCase() : search;
      orderBy = (orderBy == 'event') ? 'display_name' : orderBy

      var impactQuery = '';
      var searchQuery = '';
      var impactfilterQuery = '';
      var eventfilterQuery = '';
      if(impact && impact != 'All')  {
         impactQuery = `and impact  = '${impact}'`
      }

      if (impact == 'All') {
        var requiredImpact: any = Util.toArray(impactFilter, false)
        if (requiredImpact?.length) {
          impactfilterQuery = `and impact in(${requiredImpact.map((it: any) => `'${it}'`).join(',')})`;
        }

        var requiredEvent: any = Util.toArray(eventFilter, false)
        if (requiredEvent?.length) {
          eventfilterQuery = `and event_type in(${requiredEvent.map((it: any) => `'${it}'`).join(',')})`;
        }
      }
      
      if(search) {
         searchQuery = ` and (lower(impact) ilike '%${search}%' or display_name ilike '%${search}%' or description ilike '%${search}%'
         or to_char(timestamp, 'dd mon yyyy') ilike '%${search}%')`
      }
      /*
      
              with recursive venue_list as (
                  select venue_id, parent_venue_id from public."Venue" where venue_id = ${venue_id} and is_active = true
                  union all
                  select venue_table.venue_id, venue_table.parent_venue_id from public."Venue" as venue_table inner join venue_list on (
                      venue_list.venue_id = venue_table.parent_venue_id and is_active = true
                  ) 
              )

              select format('%s/%s/%s %s:%s:%s', extract('month' from timestamp), extract('day' from timestamp),extract('year' from timestamp),extract('hour' from timestamp),extract('minute' from timestamp),extract('second' from timestamp)) as label, display_name from (
                select display_name, timestamp from events where venue_id in (
                  select venue_id from venue_list
                ) and timestamp >= '${startDate}' and timestamp <= '${endDate}' 
              ) as graph_data;
      */
      // if (diffDays == 0) {  // Fetch single-day events for venue
      if (children) {
        graphDataQuery =
          // `
          //     with recursive venue_list as (
          //         select venue_id, parent_venue_id from public."Venue" where venue_id = ${venue_id} and is_active = true
          //         union all
          //         select venue_table.venue_id, venue_table.parent_venue_id from public."Venue" as venue_table inner join venue_list on (
          //             venue_list.venue_id = venue_table.parent_venue_id and is_active = true
          //         ) 
          //     )

          `
          with venue_list as (
            select unnest(children) as venue_id from public."Venue" where venue_id = ${venue_id} and is_active = true
            union
            select ${venue_id} as venue_id
          )

          select timestamp as label, display_name, impact, description, event_type, payload, case when source = 'Cloud Web UI' then 'Web UI' when source = 'AP' then 'Controller' end as source from events event
          left join (select mac_address, enabled from "Infrastructure" where is_active = true) infra
	        on event.device_serial = infra.mac_address
          where venue_id in (select venue_id from venue_list) and timestamp >= '${startDate}' and timestamp <= '${endDate}' and (device_serial is null or 
          (event_type = any(Array['shasta.location_place','shasta.ap_image_upload','shasta.initialize','shasta.validation']) and infra.enabled = true)) 
          ${impactQuery} ${impactfilterQuery} ${eventfilterQuery} ${searchQuery} order by ${orderBy} ${order}

      `
      } else {
        graphDataQuery =
          `
            select timestamp as label, display_name, impact, description, event_type, payload, case when source = 'Cloud Web UI' then 'Web UI' when source = 'AP' then 'Controller' end as source from events event 
            left join (select mac_address, enabled from "Infrastructure" where is_active = true) infra
		        on event.device_serial = infra.mac_address
            where venue_id = '${venue_id}' and timestamp >= '${startDate}' and timestamp <= '${endDate}' and (device_serial is null or 
            (event_type = any(Array['shasta.location_place','shasta.ap_image_upload','shasta.initialize','shasta.validation']) and infra.enabled = true)) 
            ${impactQuery} ${impactfilterQuery} ${eventfilterQuery} ${searchQuery} order by ${orderBy} ${order}
          `
      }
      //console.log(graphDataQuery)
      let graphDataResponse = await this.DataSource.execute(graphDataQuery)
      responseObj["eventsTrend"] = graphDataResponse;
      //}
      //    else {   // Fetch multi-day events for venue
      //     if (children) {
      //       graphDataQuery =
      //         `
      //           with recursive venue_list as (
      //               select venue_id, parent_venue_id from public."Venue" where venue_id = ${venue_id} and is_active = true
      //               union all
      //               select venue_table.venue_id, venue_table.parent_venue_id from public."Venue" as venue_table inner join venue_list on (
      //                   venue_list.venue_id = venue_table.parent_venue_id and is_active = true
      //               ) 
      //           )

      //           select format('%s/%s/%s %s:%s:%s', extract('month' from timestamp), extract('day' from timestamp),extract('year' from timestamp),extract('hour' from timestamp),extract('minute' from timestamp),extract('second' from timestamp)) as label, display_name from (
      //             select display_name, timestamp from events where venue_id in (
      //               select venue_id from venue_list
      //             ) and timestamp >= '${startDate} 00:00:00' and timestamp <= '${endDate} 23:59:59' 
      //           ) as graph_data;
      //         `
      //     } else {
      //       graphDataQuery =
      //         `
      //           select format('%s/%s/%s %s:%s:%s', extract('month' from timestamp), extract('day' from timestamp),extract('year' from timestamp),extract('hour' from timestamp),extract('minute' from timestamp),extract('second' from timestamp)) as label, display_name from (
      //             select display_name, timestamp from events where venue_id = '${venue_id}' and timestamp >= '${startDate} 00:00:00' and timestamp <= '${endDate} 23:59:59' 
      //           ) as graph_data;
      //         `
      //     }

      //     let graphDataResponse = await this.DataSource.execute(graphDataQuery)
      //     responseObj["eventsTrend"] = graphDataResponse;
      //   }
      return responseObj;
    } catch (error) {
      this.error(` venueID: ${venue_id} includesChildren: ${children} Error: `,error)
      Util.throwInternalError(error)
    }
  }

   // Venue Events Count API
   @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.VENUE.VIEW, PERMISSION.VENUE_STATS.VIEW] } })
   @get('/events/venue/{id}/count')
   @tags("APIs")
   @response(200, {
     description: 'successful operation',
     content: {
       'application/json': {
         schema: {
           title: 'VenueEvents',
           description: 'Events count for a venue',
           type: 'object',
           properties: {
             eventsTrend: {
               type: 'array',
               items: {
                 type: 'object',
                 properties: {
                   all : {type : 'number'},
                   critical : {type : 'number'},
                   major : {type : 'number'},
                   minor : {type : 'number'}
                 }
               }
             }
           }
         },
       },
     }
   }
   )
   async getVenueEventCountData(
     @param.path.number('id', { description: 'ID of venue that need to be fetch' }) venue_id: number,
     @param.query.string('startDate', { required: true, description: 'Start date for data', schema: { type: 'string', format: 'date' } }) startDate: string,
     @param.query.string('endDate', { required: true, description: 'End date for data', schema: { type: 'string', format: 'date' } }) endDate: string,
     @param.query.boolean('children', { required: true, description: 'Set if child venues should be included or not' }) children: boolean,
     @param.query.string('timezoneOffset', { required: true, description: 'Timezone offset of user' }) timezone_Offset: string,
     @param({
     name: 'search',
     in: 'query',
     description: 'Search by event, description, event and date',
     schema: { type: 'string', minimum: 3 },
     })
     search: string,
     @param({
      name: 'impactFilter',
      in: 'query',
      description: 'impact (Minor, Major, Critical) must be comma seperated',
      schema: { type: 'string', maxLength: 100}
    })
    impactFilter: string,
    @param({
      name: 'eventFilter',
      in: 'query',
      description: 'event must be comma seperated',
      schema: { type: 'string', maxLength: 1000 }
    })
    eventFilter: string,
   ): Promise<any | null> {
     try {
       search = search ? search.trim().toLowerCase() : search;
       let responseObj = {} as any;
       let countDataQuery: string
       let result: any = Util.processDate(startDate, endDate, parseInt(timezone_Offset) || 0)
       startDate = result.startDate
       endDate = result.endDate
 
 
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
 
       var searchQuery = '';
       var impactfilterQuery = '';
       var eventfilterQuery = '';


       var requiredImpact: any = Util.toArray(impactFilter, false)
       if (requiredImpact?.length) {
         impactfilterQuery = `and impact in(${requiredImpact.map((it: any) => `'${it}'`).join(',')})`;
       }

       var requiredEvent: any = Util.toArray(eventFilter, false)
       if (requiredEvent?.length) {
         eventfilterQuery = `and event_type in(${requiredEvent.map((it: any) => `'${it}'`).join(',')})`;
       }


       if(search) {
          searchQuery = ` and (lower(impact) ilike '%${search}%' or display_name ilike '%${search}%' or description ilike '%${search}%'
          or to_char(timestamp, 'dd mon yyyy') ilike '%${search}%')`
       }
       
       if (children) {
        countDataQuery =
 
           `
           with venue_list as (
             select unnest(children) as venue_id from public."Venue" where venue_id = ${venue_id} and is_active = true
             union
             select ${venue_id} as venue_id
           ),
 
           res as (select timestamp as label, display_name, impact, description, case when source = 'Cloud Web UI' then 'Web UI' when source = 'AP' then 'Controller' end as source from events event 
           left join (select mac_address, enabled from "Infrastructure" where is_active = true) infra
		       on event.device_serial = infra.mac_address
           where venue_id in (select venue_id from venue_list) and timestamp >= '${startDate}' and timestamp <= '${endDate}' and (device_serial is null or (event_type = any(Array['shasta.location_place','shasta.ap_image_upload','shasta.initialize','shasta.validation']) and infra.enabled = true)) ${impactfilterQuery} ${eventfilterQuery} ${searchQuery})
           select count(*)::int as all,
           count(case when impact = 'Critical' then 1 end)::int as critical,
           count(case when impact = 'Major' then 1 end)::int as major,
           count(case when impact = 'Minor' then 1 end)::int as minor
           from res 
 
       `
       } else {
        countDataQuery =
           `
             with res as (select timestamp as label, display_name, impact, description, case when source = 'Cloud Web UI' then 'Web UI' when source = 'AP' then 'Controller' end as source from events event
             left join (select mac_address, enabled from "Infrastructure" where is_active = true) infra
		         on event.device_serial = infra.mac_address
             where venue_id = '${venue_id}' and timestamp >= '${startDate}' and timestamp <= '${endDate}' and (device_serial is null or (event_type = any(Array['shasta.location_place','shasta.ap_image_upload','shasta.initialize','shasta.validation']) and infra.enabled = true)) ${impactfilterQuery} ${eventfilterQuery} ${searchQuery})
             select count(*)::int as all,
             count(case when impact = 'Critical' then 1 end)::int as critical,
             count(case when impact = 'Major' then 1 end)::int as major,
             count(case when impact = 'Minor' then 1 end)::int as minor
             from res 
           `
       }
       //console.log(countDataQuery)
       let countDataResponse = await this.DataSource.execute(countDataQuery)
       responseObj = countDataResponse[0] ? countDataResponse[0] : {"all": 0, "critical": 0, "major": 0, "minor": 0};
       return responseObj;
     } catch (error) {
       this.error(` venueID: ${venue_id} includesChildren: ${children} Error: `,error)
       Util.throwInternalError(error)
     }
   }

  // // Organization Events API
  // @authenticate({ strategy: 'auth0-jwt', options: { scopes: ['view:organization'] } })
  // @get('/events/organization/{id}')
  // @response(200, {
  //   description: 'successful operation',
  //   content: {
  //     'application/json': {
  //       schema: {
  //         title: 'OrganizationEvents',
  //         description: 'Events trend for an organization',
  //         type: 'object',
  //         properties: {
  //           eventsTrend: {
  //             type: 'array',
  //             items: {
  //               type: 'object',
  //               properties: orgEventsProperty
  //             }
  //           }
  //         }
  //       },
  //     },
  //   }
  // }
  // )
  // async getOrgUserDeviceCountData(
  //   @param.path.number('id', { description: 'ID of organization that need to be fetch' }) org_id: number,
  //   @param.query.string('startDate', { required: true, description: 'Start date for data' }) startDate: string,
  //   @param.query.string('endDate', { required: true, description: 'End date for data' }) endDate: string,
  //   @param.query.boolean('children', { required: true, description: 'Set if child organizations should be included or not' }) children: boolean,
  //   @param.query.string('timezoneOffset', { required: true, description: 'Timezone offset of user' }) timezone_Offset: string
  // ): Promise<any | null> {
  //   const identId = this.currentUser?.identityId;
  //   try {
  //     let diffDays
  //     let currentUserQuery: string
  //     let graphDataQuery: string
  //     let responseObj = {} as any;

  //     startDate = moment.utc(startDate).subtract(timezone_Offset, 'minutes').format('YYYY-MM-DD')
  //     endDate = moment.utc(endDate).subtract(timezone_Offset, 'minutes').format('YYYY-MM-DD')

  //     // Validating date 
  //     await Util.validateDate(startDate, endDate, identId).then((Util.validateDateObj) => {
  //       diffDays = Util.validateDateObj[0]
  //     }).catch((error) => {
  //       let errorString = error.errorString
  //       let errorCode = error.errorCode
  //       this.error(` orgID: ${org_id} Error: ${errorString}}`)
  //       Util.throwCustomError(
  //         400,
  //         errorString,
  //         errorCode
  //       )
  //     })

  //     // Validating if organization exists for request id
  //     const org_details = await this.organizationRepository.findOne({
  //       where: { orgId: org_id, isActive: true },
  //     });
  //     if (org_details == null) {
  //       this.error(` orgID: ${org_id} Error: ${ErrorMessage.ORGANIZATION_NOT_FOUND}`)

  //       Util.throwCustomError(
  //         404,
  //         ErrorMessage.ORGANIZATION_NOT_FOUND,
  //         ErrorCode.ORGANIZATION_NOT_FOUND,
  //       )
  //     }

  //     // Validating organization access
  //     const validateOrg = await this.orgUtil.verifyParent(org_id);
  //     if (!validateOrg) {
  //       this.error(` orgID: ${org_id}  Error: ${ErrorMessage.INVALID_ORGANIZATION} `)
  //       Util.throwCustomError(
  //         403,
  //         ErrorMessage.INVALID_ORGANIZATION,
  //         ErrorCode.INVALID_ORGANIZATION
  //       )
  //     }

  //     if (diffDays == 0) {   // Fetch single-day events for organization
  //       if (children) {
  //         graphDataQuery =
  //           `
  //             with recursive org_list as (
  //                 select org_id, parent_org_id from public."Organization" where org_id = ${org_id} and is_active = true
  //                 union all
  //                 select org_table.org_id, org_table.parent_org_id from public."Organization" as org_table inner join org_list on (
  //                     org_list.org_id = org_table.parent_org_id and is_active = true
  //                 ) 
  //             )

  //             select format('%s/%s/%s %s:%s:%s', extract('month' from timestamp), extract('day' from timestamp),extract('year' from timestamp),extract('hour' from timestamp),extract('minute' from timestamp),extract('second' from timestamp)) as label, display_name from (
  //               select display_name, timestamp from events where org_id in (
  //                 select org_id from org_list
  //               ) and timestamp >= '${startDate} 00:00:00' and timestamp <= '${startDate} 23:59:59' 
  //             ) as graph_data;
  //           `
  //       } else {
  //         graphDataQuery =
  //           `
  //             select format('%s/%s/%s %s:%s:%s', extract('month' from timestamp), extract('day' from timestamp),extract('year' from timestamp),extract('hour' from timestamp),extract('minute' from timestamp),extract('second' from timestamp)) as label, display_name from (
  //               select display_name, timestamp from events where org_id = '${org_id}' and timestamp >= '${startDate} 00:00:00' and timestamp <= '${startDate} 23:59:59' 
  //             ) as graph_data;
  //           `
  //       }

  //       let graphDataResponse = await this.DataSource.execute(graphDataQuery)
  //       responseObj["eventsTrend"] = graphDataResponse;
  //     } else {   // Fetch multi-day events for organization
  //       if (children) {
  //         graphDataQuery =
  //           `
  //             with recursive org_list as (
  //                 select org_id, parent_org_id from public."Organization" where org_id = ${org_id} and is_active = true
  //                 union all
  //                 select org_table.org_id, org_table.parent_org_id from public."Organization" as org_table inner join org_list on (
  //                     org_list.org_id = org_table.parent_org_id and is_active = true
  //                 ) 
  //             )

  //             select format('%s/%s/%s %s:%s:%s', extract('month' from timestamp), extract('day' from timestamp),extract('year' from timestamp),extract('hour' from timestamp),extract('minute' from timestamp),extract('second' from timestamp)) as label, display_name from (
  //               select display_name, timestamp from events where org_id in (
  //                 select org_id from org_list
  //               ) and timestamp >= '${startDate} 00:00:00' and timestamp <= '${endDate} 23:59:59' 
  //           ) as graph_data;
  //         `
  //       } else {
  //         graphDataQuery =
  //           `
  //             select format('%s/%s/%s %s:%s:%s', extract('month' from timestamp), extract('day' from timestamp),extract('year' from timestamp),extract('hour' from timestamp),extract('minute' from timestamp),extract('second' from timestamp)) as label, display_name from (
  //               select display_name, timestamp from events where org_id = '${org_id}' and timestamp >= '${startDate} 00:00:00' and timestamp <= '${endDate} 23:59:59' 
  //             ) as graph_data;
  //           `
  //       }

  //       let graphDataResponse = await this.DataSource.execute(graphDataQuery)
  //       responseObj["eventsTrend"] = graphDataResponse;
  //     }
  //     return responseObj;
  //   } catch (error) {
  //     this.error(` orgID: ${org_id} includesChildren: ${children} Error: `,error)
  //     Util.throwInternalError(error)
  //   }
  // }



  // Infrastructure Avg AP Uptime API
 @authenticate({ strategy: 'auth0-jwt', options: { scopes: ['view:organization'] } })
  @get('/uptime/device/{macAddress}')
  @tags("APIs")
  @response(200, {
    description: 'successful operation',
    content: {
      'application/json': {
        schema: {
          title: 'InfrastructureAvgUpTime',
          description: 'Avg uptime trend for an infrastructure',
          type: 'object',
          properties: {
            eventsTrend: {
              type: 'array',
              items: {
                type: 'object',
                properties: infraUptimeProperty
              }
            }
          }
        },
      },
    }
  })

  async getInfraHealthData(
    @param.path.string('macAddress', { description: 'MAC Address of AP that need to be fetch' }) device_serial: string,
    @param.query.string('startDate', { required: true, description: 'Start date for data', schema:{type: 'string', format:'date'} }) startDate: string,
    @param.query.string('endDate', { required: true, description: 'End date for data',schema:{type: 'string', format:'date'} }) endDate: string,
    @param.query.string('timezoneOffset', { required: true, description: 'Timezone offset of user' }) timezone_Offset: string
  ): Promise<any | null> {
    const identId = this.currentUser?.identityId;
    try {
      let diffDays
      let responseObj = {} as any;
      let re = new RegExp("[0-9a-fA-F]{12}");
      let result = Util.processDate(startDate, endDate, parseInt(timezone_Offset) || 0,true)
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
      const validateOrg = await this.orgUtil.verifyParent(org_id);

      let bucket_name = diffDays == 0 ? 'bucket_30_m' : 'bucket_1_d'

      let table_name = diffDays == 0 ? `uptime_avg_${graphTableSingleDaySuffix}_infra` : `uptime_avg_${graphTableMultiDaySuffix}_infra`
      let frequency = diffDays == 0 ? freqOneDay : freqMultiDay

      let graphDataQuery = this.infraGraphQuery.getUptimeTrendForInfra({diffDays, frequency, bucket_name, table_name, startDate, endDate, device_serial})
      let graphDataResponse = await this.DataSource.execute(graphDataQuery)
      responseObj["uptimeTrend"] = graphDataResponse;
      return responseObj;
    } catch (error) {
      this.error(` macAddress: ${device_serial} Error: `,error)
      Util.throwInternalError(error)
    }
  }



  // Venue Avg AP Uptime API
  @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.VENUE.VIEW, PERMISSION.VENUE_STATS.VIEW] } })
  @get('/uptime/venue/{id}')
  @tags("APIs")
  @response(200, {
    description: 'successful operation',
    content: {
      'application/json': {
        schema: {
          title: 'VenueAvgUpTime',
          description: 'Avg uptime trend for a venue',
          type: 'object',
          properties: {
            eventsTrend: {
              type: 'array',
              items: {
                type: 'object',
                properties: venueUptimeProperty
              }
            }
          }
        },
      },
    }
  })

  async getVenueHealthData(
    @param.path.number('id', { description: 'ID of venue that need to be fetch' }) venue_id: number,
    @param.query.string('startDate', { required: true, description: 'Start date for data',schema:{type: 'string', format:'date'} }) startDate: string,
    @param.query.string('endDate', { required: true, description: 'End date for data',schema:{type: 'string', format:'date'} }) endDate: string,
    @param.query.boolean('children', { required: true, description: 'Set if child venues should be included or not' }) children: boolean,
    @param.query.string('timezoneOffset', { required: true, description: 'Timezone offset of user' }) timezone_Offset: string
  ): Promise<any | null> {
    const identId = this.currentUser?.identityId;
    try {
      let diffDays
      let responseObj = {} as any;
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

    //   let bucket_name = diffDays == 0 ? 'bucket_30_m' : 'bucket_1_d'

    //   let table_name = diffDays == 0 ? `uptime_avg_${graphTableSingleDaySuffix}_venue` : `uptime_avg_${graphTableMultiDaySuffix}_venue`
    //   let frequency = diffDays == 0 ? freqOneDay : freqMultiDay

      let bucket_name = 'bucket_30_m'

      let table_name = `uptime_avg_${graphTableSingleDaySuffix}_venue`
      let frequency = freqOneDay


      
      let graphDataQuery = this.venueGraphQuery.getUptimeTrendForVenue({diffDays, children, venue_id, frequency, bucket_name, table_name, startDate, endDate, timezone_Offset})
      //console.log(graphDataQuery)

      let graphDataResponse = await this.DataSource.execute(graphDataQuery)
      responseObj["uptimeTrend"] = diffDays == 0 ? Util.add30minutesToLabel(graphDataResponse) : graphDataResponse;
      return responseObj;
    } catch (error) {
      this.error(` venueID: ${venue_id} includesChildren: ${children} Error: `,error)
      Util.throwInternalError(error)
    }
  }



  // Organization Avg AP Uptime API
  @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.ORG_STATS.VIEW] } })
  @get('/uptime/organization/{id}')
  @tags("APIs")
  @response(200, {
    description: 'successful operation',
    content: {
      'application/json': {
        schema: {
          title: 'OrganizationAvgUpTime',
          description: 'Avg uptime trend for an organization',
          type: 'object',
          properties: {
            eventsTrend: {
              type: 'array',
              items: {
                type: 'object',
                properties: orgUptimeProperty
              }
            }
          }
        },
      },
    }
  })

  async getOrgHealthData(
    @param.path.number('id', { description: 'ID of organization that need to be fetch' }) org_id: number,
    @param.query.string('startDate', { required: true, description: 'Start date for data',schema:{type:'string', format:'date'} }) startDate: string,
    @param.query.string('endDate', { required: true, description: 'End date for data',schema:{type:'string', format:'date'} }) endDate: string,
    @param.query.boolean('children', { required: true, description: 'Set if child venues should be included or not' }) children: boolean,
    @param.query.string('timezoneOffset', { required: true, description: 'Timezone offset of user' }) timezone_Offset: string
  ): Promise<any | null> {
    const identId = this.currentUser?.identityId;
    try {
      let diffDays
      let responseObj = {} as any;

      let result = Util.processDate(startDate, endDate, parseInt(timezone_Offset) || 0,true)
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

      let bucket_name = diffDays == 0 ? 'bucket_30_m' : 'bucket_1_d'

      let table_name = diffDays == 0 ? `uptime_avg_${graphTableSingleDaySuffix}_org` : `uptime_avg_${graphTableMultiDaySuffix}_org`
      let frequency = diffDays == 0 ? freqOneDay : freqMultiDay

      let graphDataQuery = this.orgGraphQuery.getUptimeTrendForOrg({diffDays, children, org_id, bucket_name, startDate, endDate, frequency, table_name})

      //console.log(graphDataQuery)
      let graphDataResponse = await this.DataSource.execute(graphDataQuery)
      responseObj["uptimeTrend"] = graphDataResponse;

      return responseObj;
    } catch (error) {
      this.error(` orgID: ${org_id} includesChildren: ${children} Error: `,error)
      Util.throwInternalError(error)
    }
  }

  // Infrastructure AP Reboot API
  @authenticate({ strategy: 'auth0-jwt', options: { scopes: ['view:organization'] } })
  @get('/reboot/device/{macAddress}')
  @tags("APIs")
  @response(200, {
    description: 'successful operation',
    content: {
      'application/json': {
        schema: {
          title: 'InfrastructureReboot',
          description: 'Reboot count trend for an infrastructure',
          type: 'object',
          properties: {
            eventsTrend: {
              type: 'array',
              items: {
                type: 'object',
                properties: deviceRebootProperty
              }
            }
          }
        },
      },
    }
  })

  async getInfraRebootData(
    @param.path.string('macAddress', { description: 'MAC Address of AP that need to be fetch' }) device_serial: string,
    @param.query.string('startDate', { required: true, description: 'Start date for data',schema:{type:'string', format:'date'} }) startDate: string,
    @param.query.string('endDate', { required: true, description: 'End date for data',schema:{type:'string', format:'date'} }) endDate: string,
    @param.query.string('timezoneOffset', { required: true, description: 'Timezone offset of user' }) timezone_Offset: string
  ): Promise<any | null> {
    const identId = this.currentUser?.identityId;
    try {
      let diffDays
      let responseObj = {} as any;
      let re = new RegExp("[0-9a-fA-F]{12}");
      let result = Util.processDate(startDate, endDate, parseInt(timezone_Offset) || 0,true)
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
      const validateOrg = await this.orgUtil.verifyParent(org_id);

      let bucket_name = diffDays == 0 ? 'bucket_30_m' : 'bucket_1_d'

      let table_name = diffDays == 0 ? `uptime_avg_${graphTableSingleDaySuffix}_infra` : `uptime_avg_${graphTableMultiDaySuffix}_infra`
      let frequency = diffDays == 0 ? freqOneDay : freqMultiDay

      let graphDataQuery = this.infraGraphQuery.getRebootTrendForInfra({diffDays, frequency, bucket_name, table_name, startDate, endDate, device_serial})
      //console.log(graphDataQuery)
      let graphDataResponse = await this.DataSource.execute(graphDataQuery)
      responseObj["uptimeTrend"] = graphDataResponse;
      return responseObj;
    } catch (error) {
      this.error(` macAddress: ${device_serial} Error: `,error)
      Util.throwInternalError(error)
    }
  }



  // Venue Reboot API
  @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.VENUE.VIEW, PERMISSION.VENUE_STATS.VIEW] } })
  @get('/reboot/venue/{id}')
  @tags("APIs")
  @response(200, {
    description: 'successful operation',
    content: {
      'application/json': {
        schema: {
          title: 'VenueReboot',
          description: 'Reboot count trend for a venue',
          type: 'object',
          properties: {
            eventsTrend: {
              type: 'array',
              items: {
                type: 'object',
                properties: venueRebootProperty
              }
            }
          }
        },
      },
    }
  })

  async getVenueRebootData(
    @param.path.number('id', { description: 'ID of venue that need to be fetch' }) venue_id: number,
    @param.query.string('startDate', { required: true, description: 'Start date for data',schema:{type:'string', format:'date'} }) startDate: string,
    @param.query.string('endDate', { required: true, description: 'End date for data',schema:{type:'string', format:'date'} }) endDate: string,
    @param.query.boolean('children', { required: true, description: 'Set if child venues should be included or not' }) children: boolean,
    @param.query.string('timezoneOffset', { required: true, description: 'Timezone offset of user' }) timezone_Offset: string
  ): Promise<any | null> {
    const identId = this.currentUser?.identityId;
    try {
      let diffDays
      let responseObj = {} as any;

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

    //   let bucket_name = diffDays == 0 ? 'bucket_30_m' : 'bucket_1_d'

    //   let table_name = diffDays == 0 ? `uptime_avg_${graphTableSingleDaySuffix}_venue` : `uptime_avg_${graphTableMultiDaySuffix}_venue`
    //   let frequency = diffDays == 0 ? freqOneDay : freqMultiDay

      let bucket_name = 'bucket_30_m'

      let table_name = `reboots_${graphTableSingleDaySuffix}_venue`// : `uptime_avg_${graphTableMultiDaySuffix}_venue`
      let frequency = "1 hour"

      let isShastaAdmin = this.currentUser.isShastaAdmin ? this.currentUser.isShastaAdmin : false

      let graphDataQuery = this.venueGraphQuery.getRebootTrendForVenue({diffDays, children, venue_id, frequency, bucket_name, table_name, startDate, endDate, timezone_Offset, isShastaAdmin})
      let graphDataResponse = await this.DataSource.execute(graphDataQuery)
      responseObj["rebootTrend"] = diffDays == 0 ? Util.add1hourToLabel(graphDataResponse) : graphDataResponse;

      return responseObj;
    } catch (error) {
      this.error(` venueID: ${venue_id} includesChildren: ${children} Error: `,error)
      Util.throwInternalError(error)
    }
  }



  // Organization Reboot API
  @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.ORG_STATS.VIEW] } })
  @get('/reboot/organization/{id}')
  @tags("APIs")
  @response(200, {
    description: 'successful operation',
    content: {
      'application/json': {
        schema: {
          title: 'OrganizationReboot',
          description: 'Reboot trend for an organization',
          type: 'object',
          properties: {
            eventsTrend: {
              type: 'array',
              items: {
                type: 'object',
                properties: orgRebootProperty
              }
            }
          }
        },
      },
    }
  })

  async getOrgRebootData(
    @param.path.number('id', { description: 'ID of organization that need to be fetch' }) org_id: number,
    @param.query.string('startDate', { required: true, description: 'Start date for data', schema:{type:'string', format:'date'} }) startDate: string,
    @param.query.string('endDate', { required: true, description: 'End date for data',schema:{type:'string', format:'date'} }) endDate: string,
    @param.query.boolean('children', { required: true, description: 'Set if child venues should be included or not' }) children: boolean,
    @param.query.string('timezoneOffset', { required: true, description: 'Timezone offset of user' }) timezone_Offset: string
  ): Promise<any | null> {
    const identId = this.currentUser?.identityId;
    try {
      let diffDays
      let responseObj = {} as any;

      let result = Util.processDate(startDate, endDate, parseInt(timezone_Offset) || 0,true)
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

      let bucket_name = diffDays == 0 ? 'bucket_30_m' : 'bucket_1_d'

      let table_name = diffDays == 0 ? `uptime_avg_${graphTableSingleDaySuffix}_org` : `uptime_avg_${graphTableMultiDaySuffix}_org`
      let frequency = diffDays == 0 ? freqOneDay : freqMultiDay

      let graphDataQuery = this.orgGraphQuery.getRebootTrendForOrg({diffDays, children, org_id, bucket_name, startDate, endDate, frequency, table_name})
        
      //console.log(graphDataQuery)
      let graphDataResponse = await this.DataSource.execute(graphDataQuery)
      responseObj["uptimeTrend"] = graphDataResponse;

      return responseObj;
    } catch (error) {
      this.error(` orgID: ${org_id} includesChildren: ${children} Error: `,error)
      Util.throwInternalError(error)
    }
  }





  // Infrastructure Timeline API
  @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.INFRA.VIEW, PERMISSION.INFRA_STATS.VIEW] } })
  @get('/timeline/device/{macAddress}')
  @tags("APIs")
  @response(200, {
    description: 'successful operation',
    content: {
      'application/json': {
        schema: {
          title: 'InfrastructureTimeline',
          description: 'Timeline for an infrastructure',
          type: 'object',
          properties: {
            timelineTrend: {
              type: 'array',
              items: {
                type: 'object',
                properties: {
                  offline: {
                    type: 'array',
                    items: {
                      type: 'object',
                      properties: deviceTimelineProperty
                    }
                  }
                }
              }
            }
          }
        },
      },
    }
  })

  async getInfraTimelineData(
    @param.path.string('macAddress', { description: 'MAC Address of AP that need to be fetch' }) device_serial: string,
    @param.query.string('startDate', { required: true, description: 'Start date for data', schema: { type: 'string', format: 'date' } }) startDate: string,
    @param.query.string('endDate', { required: true, description: 'End date for data', schema: { type: 'string', format: 'date' } }) endDate: string,
    @param.query.string('timezoneOffset', { required: true, description: 'Timezone offset of user' }) timezone_Offset: string,
    @inject(CacheBindings.INFRA_TIMELINE_CACHE) infraTimelineCache: InfraTimelineCache,
  ): Promise<any | null> {
    const identId = this.currentUser?.identityId;
    try {
      let diffDays
      let responseObj = {} as any;
      let graphDataQuery: string
      let re = new RegExp("[0-9a-fA-F]{12}");

      let result: any = Util.processDate(startDate, endDate, parseInt(timezone_Offset) || 0)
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
        fields: {
          venueId: true,
          orgId: true
        }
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
      const validateOrg = await this.orgUtil.verifyParent(org_id);

      let graphDataResponse = await infraTimelineCache.get(device_serial, infra_details?.venueId!, startDate, endDate, diffDays)
      responseObj["online"] = graphDataResponse != undefined ? graphDataResponse : [];

      return responseObj;
    } catch (error) {
      this.error(` macAddress: ${device_serial} Error: `,error)
      Util.throwInternalError(error)
    }
  }

  @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.ORG.VIEW] } })
  @get('/events-description')
  @tags("APIs")
  @response(200, {
    description: 'successful operation',
    content: {
      'application/json': {
        schema: {
          title: 'Events-Description',
          description: 'Events-Description',
          type: 'object',
          properties: {
            
          }
        },
      },
    }
  })
  async getEventsDescription(
  ): Promise<any | null> {
    try {
        return {
            "pipeline.ap.down": {"description": "The AP (<infra_name>) has lost connection to the Cloud, possibly due to becoming unresponsive or losing its network connection"},
"pipeline.ap.up": {"description": "The AP (<infra_name>) has established a connection to the Cloud"},
"pipeline.switch.down": {"description": "The Switch (<infra_name>) has lost connection to the Cloud, possibly due to becoming unresponsive or losing its network connection"},
"pipeline.switch.up": {"description": "The Switch (<infra_name>) has established a connection to the Cloud"},
"unit.boot-up": {"description": "A user initiated the reboot operation"},
"wired.carrier-down": {"description": "A wired interface (<interface_name>) is offline"},
"wired.carrier-up": {"description": "A wired interface (<interface_name>) is online"},
"shasta.ap_blink": {"description": "LED blink operation initiated by <user_name>"},
"shasta.ap_reboot": {"description": "The reboot operation initiated by <user_name>"},
"shasta.factory_reset": {"description": "The factory reset operation initiated by <user_name>"},
"shasta.rtty": {"description": "A Remote TTY (RTTY) connection to the AP (<infra_name>) initiated by <user_name>"},
"shasta.wifi_scan": {"description": "The Wi-Fi Scan operation initiated by <user_name>"},
"shasta.configuration_fail": {"description": "An updated configuration failed to apply to the <infra_category_name> (<infra_name>). An automatic retry will occur. If this persists, please open a support ticket"},
"shasta.configuration_mismatch_success": {"description": "An updated configuration that failed to apply previously was now successfully applied to the <infra_category_name> (<infra_name>)"},
"shasta.configuration_retry_success": {"description": "An updated configuration that failed to apply previously was now successfully applied to the <infra_category_name> (<infra_name>)"},
"shasta.configuration_success": {"description": "An updated configuration was applied to the <infra_category_name> (<infra_name>)"},
"shasta.venue_configuration": {"description": "An updated configuration was applied to the Venue (<venue_name>)"},
"shasta.firmware_change": {"description": "A firmware update from <previous_version> to <current_version> has been started"},
"shasta.firmware_update_failure": {"description": "A firmware update from <previous_version> to <current_version> has failed for one or more infrastructures"},
"shasta.firmware_update_success": {"description": "A firmware update from <previous_version> to <current_version> was successful"},
"shasta.ap_image_upload": {"description": "An installation photo of the <infra_category_name> (<infra_name>) was added by <user_name>"},
"shasta.initialize": {"description": "The <infra_category_name> (<infra_name>) has connected to the cloud for the first time by <user_name>"},
"shasta.location_place": {"description": "A placement pin was added by <user_name> for the <infra_category_name> (<infra_name>) to <floor plan name>"},
"shasta.text_place": {"description": "A text based placement was added for the <infra_category_name> (<infra_name>) to <floor plan name>, room: <room>, location: <location>"},
"shasta.location_place_update": {"description": "A placement pin was updated by <user_name> for the <infra_category_name> (<infra_name>) to <floor plan name>"},
"shasta.text_place_update": {"description": "A text based placement was updated for the <infra_category_name> (<infra_name>) to <floor plan name>, room: <room>, location: <location>"},
"shasta.validation": {"description": "The AP (<infra_name>) was validated by <user_name>: <upload speed> Mbps up, <download speed> Mbps down, <latency> ms latency, <rssi> rssi, <channel> channel, <band> band"},
"alr_1": {"description": "The <infra_category_name> has lost connection to the Cloud, possibly due to becoming unresponsive or losing its network connection"},
"alr_2": {"description": "The CPU usage of the <infra_category_name> has exceeded 75%. High CPU usage can cause performance degradation and potentially lead to service interruptions"},
"alr_3": {"description": "The memory usage of the <infra_category_name> has exceeded 75%. High memory usage can cause performance degradation and potentially lead to becoming unresponsive"},
"alr_4": {"description": "The AP uplink port speed is <port_speed> Mbps.  This can cause unexpected performance limitations"},
"alr_5": {"description": "Due to a configuration change, there are more than 8 networks associated to this AP which is above the supported limit. Networks <N1>, <N2>…<Nn> were not configured to this AP"},
"alr_6": {"description": "One or more clients failed to connect within the past minute due to the AAA server <aaa_server>:<aaa_port> not responding"},
"alr_7": {"description": "The average response time of the AAA server <aaa_server>:<aaa_port> is above 250 ms over the past minute"},
"alr_8": {"description": "The DNS server <ip_address> is unreachable"},
        } as any
    } catch (error) {
      this.error(`Error: `,error)
      Util.throwInternalError(error)
    }
  }

  @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.ORG.VIEW] } })
  @get('/events-mapping')
  @tags("APIs")
  @response(200, {
    description: 'successful operation',
    content: {
      'application/json': {
        schema: {
          title: 'Events-Mapping',
          description: 'Events-Mapping',
          type: 'object',
          properties: {
            
          }
        },
      },
    }
  })
  async getEventsMapping(
  ): Promise<any | null> {
    try {
        return {
          "Installation Photo Added": {"alert_codes": ["shasta.ap_image_upload"]},
          "Infrastructure Initialized": {"alert_codes": ["shasta.initialize"]},
          "Pin Placed on Floor-Plan": {"alert_codes": ["shasta.location_place", "shasta.location_place_update", "shasta.text_place", "shasta.text_place_update"]},
          "Validation Test Performed": {"alert_codes": ["shasta.validation"]},
          "Firmware Update": {"alert_codes": ["shasta.firmware_change"]},
          "Firmware Update Failure": {"alert_codes": ["shasta.firmware_update_failure"]},
          "Firmware Update Offline": {"alert_codes": ["shasta.firmware_update_offlinee"]},
          "Firmware Update Success": {"alert_codes": ["shasta.firmware_update_success"]},
          "Configuration Updated": {"alert_codes": ["shasta.venue_configuration"]}
        } as any
    } catch (error) {
      this.error(`Error: `,error)
      Util.throwInternalError(error)
    }
  }

  // Venue Timeline API
  @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.VENUE.VIEW, PERMISSION.VENUE_STATS.VIEW] } })
  @get('/timeline/venue/{id}')
  @tags("APIs")
  @response(200, {
    description: 'successful operation',
    content: {
      'application/json': {
        schema: {
          title: 'VenueTimeline',
          description: 'Timeline for a Venue',
          type: 'object',
          properties: {
            timelineTrend: {
              type: 'array',
              items: {
                type: 'object',
                properties: {
                  online: {
                    type: 'array',
                    items: {
                      type: 'object',
                      properties: venueTimelineProperty
                    }
                  }
                }
              }
            }
          }
        },
      },
    }
  })

  async getVenueTimelineData(
    @param.path.string('id', { description: 'Id of venue that need to be fetch' }) venue_id: string,
    @param.query.string('startDate', { required: true, description: 'Start date for data', schema: { type: 'string', format: 'date' } }) startDate: string,
    @param.query.string('endDate', { required: true, description: 'End date for data', schema: { type: 'string', format: 'date' } }) endDate: string,
    @param.query.string('timezoneOffset', { required: true, description: 'Timezone offset of user' }) timezone_Offset: string,
    @inject(CacheBindings.VENUE_TIMELINE_CACHE) venueTimelineCache: VenueTimelineCache,

  ): Promise<any | null> {
    const identId = this.currentUser?.identityId;
    try {
      let diffDays
      let responseObj = {} as any;
      let graphDataQuery: string
      let re = new RegExp("[0-9a-fA-F]{12}");

      let _endDate = endDate;
      let _startDate = startDate;
      let result: any = Util.processDate(startDate, endDate, parseInt(timezone_Offset) || 0)
      startDate = result.startDate
      endDate = result.endDate
      let _startDateTrack = result.startDate;
      
      // Validating if venue exists for request id
      const venue_details = await this.venueRepository.findOne({
        where: { venueId: venue_id, isActive: true },
      });
      if (venue_details == null) {
        this.error(` id: ${venue_id} Error: ${ErrorMessage.VENUE_NOT_FOUND}`)
        Util.throwCustomError(
          404,
          ErrorMessage.VENUE_NOT_FOUND,
          ErrorCode.VENUE_NOT_FOUND,
        )
      }

      // Validating organization access
      const org_id: any = venue_details?.orgId
      await this.orgUtil.verifyParent(org_id);
      const graphDataResponse = await venueTimelineCache.get(Number(venue_id), startDate, endDate, result.diffDays)
      responseObj["online"] = graphDataResponse ?? [];

      return responseObj;
    } catch (error) {
      this.error(`id: ${venue_id} Error: `,error)
      Util.throwInternalError(error)
    }
  }


      // Memory Userdevice API
      @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.INFRA.VIEW, PERMISSION.INFRA_STATS.VIEW] } })
      @get('/infrastructure/{macAddress}/memory')
      @tags("APIs")
      @response(200, {
          description: 'successful operation',
          content: {
              'application/json': {
                  schema: {
                      title: 'InfrastructureMemory',
                      description: 'Memory trend for an infrastructure',
                      type: 'object',
                      properties: {
                          userdeviceTrend: {
                              type: 'array',
                              items: {
                                  type: 'object',
                                  properties: deviceMemoryProperty
                              }
                          },
                      }
                  },
              },
          }
      }
      )
      async getInfraMemoryData(
          @param.path.string('macAddress', {description: 'MAC Address of AP that need to be fetch', schema:{default: '903cb36c40bd'}}) device_serial: string,
          @param.query.string('startDate', { required: false, description: 'Start date for data', schema:{type: 'string', format:'date'} }) startDate: string,
          @param.query.string('endDate', { required: false, description: 'End date for data',schema:{type: 'string', format:'date'} }) endDate: string,
          @param.query.string('timezoneOffset', {required: false, description: 'Timezone offset of user'}) timezone_Offset: string,
          @param.query.string('realTime', {required: false, description: 'Get realtime data', schema:{type:'boolean', default: false}}) realTime: boolean,
          ): Promise<any | null> {
          const identId = this.currentUser?.identityId;
          try {
              let diffDays
              let graphDataQuery: any
              let responseObj = {} as any;
              let re = new RegExp("[0-9a-fA-F]{12}");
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
             // let venue_id: any = infra_details?.venueId
              const validateOrg = await this.orgUtil.verifyParent(org_id);
    
            //   let bucket_name = diffDays == 0 ? 'bucket_30_m' : 'bucket_1_d'

            //   let table_name =  realTime ? `device_state` : ( diffDays == 0 ? `memory_avg_${graphTableSingleDaySuffix}_infra` : `memory_avg_${graphTableMultiDaySuffix}_infra`)
            //   let frequency =  diffDays == 0 ? freqOneDay : freqMultiDay
              let bucket_name = 'bucket_30_m'

              let table_name =  realTime ? `device_state` : (`memory_avg_${graphTableSingleDaySuffix}_infra`)
              let frequency =  freqOneDay
    

              if (diffDays == 0) {  // Fetch bi-hourly aggregated statistics for userdevices connection
                    if(realTime){
                        graphDataQuery = 
                        `
                        select timestamp as label, ROUND(((total::DOUBLE PRECISION-free::DOUBLE PRECISION)/total::DOUBLE PRECISION*100)::numeric,2)::DOUBLE PRECISION as used_memory from (
                          select memory->>'total' as total, memory->> 'free' as free , timestamp from ${table_name} where device_serial = '${device_serial}' and org_id = ${org_id} and venue_id = ${venue_id} and timestamp >= '${startDate}' and timestamp <= '${endDate}'
                        ) as graph_data order by timestamp;
                        `
                        const firstTime = new Date(startDate)
                        const lastTime = new Date(endDate)
                        let graphDataResponse = await this.DataSource.execute(graphDataQuery)
                        if(!graphDataResponse.length){
                            graphDataResponse = [{label: firstTime,used_memory:0.00},{label: lastTime,used_memory:0.00}]
                        }else{
                            const firstValue = graphDataResponse.slice(0,1)[0]
                            const lastValue = graphDataResponse.slice(-1)[0]
                            if(lastValue.label.getTime() < lastTime.getTime()){
                                graphDataResponse.push({label: lastTime,used_memory:0.00})
                            }
                            if(firstValue.label.getTime() > firstTime.getTime()){
                                graphDataResponse.unshift({label: firstTime,used_memory:0.00})
                            }
                        }
                        responseObj["memoryTrend"] = graphDataResponse;
                    }else{
                        graphDataQuery = this.infraGraphQuery.getMemoryTrendForInfra({diffDays, frequency, bucket_name, table_name, startDate, endDate, device_serial, timezone_Offset, org_id, venue_id})

                        let graphDataResponse = await this.DataSource.execute(graphDataQuery)
                        responseObj["memoryTrend"] = Util.add30minutesToLabel(graphDataResponse);
                    }  
                    
                      //console.log(graphDataQuery)
              } else {  // Fetch daily aggregated statistics for userdevices connection
                  
                graphDataQuery = this.infraGraphQuery.getMemoryTrendForInfra({diffDays, frequency, bucket_name, table_name, startDate, endDate, device_serial, timezone_Offset, org_id, venue_id})
                      let graphDataResponse = await this.DataSource.execute(graphDataQuery)
                      responseObj["memoryTrend"] = graphDataResponse;
              }
              return responseObj;
          } catch (error) {
              this.error(` macAddress: ${device_serial} Error: `,error)
              Util.throwInternalError(error)
          }
      }
    
    
    
    // Load Userdevice API
    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.INFRA.VIEW, PERMISSION.INFRA_STATS.VIEW] } })
    @get('/infrastructure/{macAddress}/load')
    @tags("APIs")
    @response(200, {
        description: 'successful operation',
        content: {
            'application/json': {
                schema: {
                    title: 'InfrastructureMemory',
                    description: 'Load trend for an infrastructure',
                    type: 'object',
                    properties: {
                        userdeviceTrend: {
                            type: 'array',
                            items: {
                                type: 'object',
                                properties: deviceLoadProperty
                            }
                        },
                    }
                },
            },
        }
    }
    )
    async getInfraLoadData(
        @param.path.string('macAddress', {description: 'MAC Address of AP that need to be fetch'}) device_serial: string,
        @param.query.string('startDate', { required: false, description: 'Start date for data', schema:{type: 'string', format:'date'} }) startDate: string,
        @param.query.string('endDate', { required: false, description: 'End date for data',schema:{type: 'string', format:'date'} }) endDate: string,
        @param.query.string('timezoneOffset', {required: false, description: 'Timezone offset of user'}) timezone_Offset: string,
        @param.query.string('realTime', {required: false, description: 'Get realtime data', schema:{type:'boolean', default: false}}) realTime: boolean,

        ): Promise<any | null> {
        const identId = this.currentUser?.identityId;
        try {
            let diffDays
            let graphDataQuery: any
            let responseObj = {} as any;
            let re = new RegExp("[0-9a-fA-F]{12}");
            let result = Util.processDatewithGraph(startDate || moment().format(), endDate || moment().format(), parseInt(timezone_Offset) || 0,true,realTime)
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
            let venue_id = infra_details?.venueId
            //let venue_id = infra_details?.venueId
            const validateOrg = await this.orgUtil.verifyParent(org_id);

            // let bucket_name = diffDays == 0 ? 'bucket_30_m' : 'bucket_1_d'

            // let table_name =  realTime ? 'device_state' : ( diffDays == 0 ? `load_avg_${graphTableSingleDaySuffix}_infra` : `load_avg_${graphTableMultiDaySuffix}_infra`)
            // let frequency =  diffDays == 0 ? freqOneDay : freqMultiDay

            let bucket_name = 'bucket_30_m'// : 'bucket_1_d'

            let table_name =  realTime ? 'device_state' :  `load_avg_${graphTableSingleDaySuffix}_infra`
            let frequency =  freqOneDay

            if (diffDays == 0) {  // Fetch bi-hourly aggregated statistics for userdevices connection
                 if(realTime){
                    graphDataQuery = 
                    `
                    select label, case when load > 100 then 100 else load end from (
                      select timestamp as label, coalesce(round(load[1]::numeric,2),0)::DOUBLE PRECISION as load from device_state where device_serial = '${device_serial}' and org_id = ${org_id} and venue_id = ${venue_id} and timestamp >= '${startDate}' and timestamp <= '${endDate}' order by timestamp
                    ) as load_data
                    `
                    const firstTime = new Date(startDate)
                    const lastTime = new Date(endDate)
                    let graphDataResponse = await this.DataSource.execute(graphDataQuery)
                    if(!graphDataResponse.length){
                        graphDataResponse = [{label: firstTime,load:0.00},{label: lastTime,load:0.00}]
                    }else{
                        
                        const firstValue = graphDataResponse.slice(0,1)[0]
                        const lastValue = graphDataResponse.slice(-1)[0]
                        if(lastValue.label.getTime() < lastTime.getTime()){
                            graphDataResponse.push({label: lastTime,load:0.00})
                        }
                        if(firstValue.label.getTime() > firstTime.getTime()){
                            graphDataResponse.unshift({label: firstTime,load:0.00})
                        }
                    }
                    responseObj["loadTrend"] = graphDataResponse;
                 }else{
                    graphDataQuery = this.infraGraphQuery.getLoadTrendForInfra({diffDays, frequency, bucket_name, table_name, startDate, endDate, device_serial, timezone_Offset, org_id, venue_id})

                    let graphDataResponse = await this.DataSource.execute(graphDataQuery)
                    responseObj["loadTrend"] = Util.add30minutesToLabel(graphDataResponse);
                 }
                    //console.log(graphDataQuery)
            } else {  // Fetch daily aggregated statistics for userdevices connection
                
                graphDataQuery = this.infraGraphQuery.getLoadTrendForInfra({diffDays, frequency, bucket_name, table_name, startDate, endDate, device_serial, timezone_Offset, org_id, venue_id})
                
                let graphDataResponse = await this.DataSource.execute(graphDataQuery)
                responseObj["loadTrend"] = graphDataResponse;
            }
            return responseObj;
        } catch (error) {
            this.error(` macAddress: ${device_serial} Error: `,error)
            Util.throwInternalError(error)
        }
    }


    // Infrastructure Alarm API
    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.INFRA.VIEW, PERMISSION.INFRA_STATS.VIEW], checkForVenue: true } })
    @get('/infrastructure/{macAddress}/alarms/count')
    @tags("APIs")
    @response(200, {
        description: 'successful operation',
        content: {
            'application/json': {
                schema: {
                    title: 'InfrastructureAlarm',
                    description: 'Alarm count for an infrastructure',
                    type: 'object',
                    properties: {
                        userdeviceTrend: {
                            type: 'array',
                            items: {
                                type: 'object',
                                properties: deviceAlarmsCountProperty
                            }
                        },
                    }
                },
            },
        }
    }
    )
    async getInfraAlarmsData(
        @param.path.string('macAddress', {description: 'MAC Address of AP that need to be fetch'}) device_serial: string,

        ): Promise<any | null> {
        const identId = this.currentUser?.identityId;
        try {
            let responseObj = {} as any;
            let re = new RegExp("[0-9a-fA-F]{12}");
      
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
            const validateOrg = await this.orgUtil.verifyParent(org_id);
            this.orgUtil.verifyVenueLevel({venueId: infra_details?.venueId, sessionId: org_id})
            let infra_id = infra_details!.infraItemId
            if(!infra_details?.enabled){
                return {active_alarms: 0}
            }
            let currentAlarms:any = await this.DataSource.execute(
            `
              select count(*) from alerts where alert_type = 'alarm' and infra_id = ${infra_id} and alert_status = 'open'
            `)
            responseObj["active_alarms"] = currentAlarms[0].count

            return responseObj;
        } catch (error) {
            this.error(` macAddress: ${device_serial} Error: `,error)
            Util.throwInternalError(error)
        }
    
      }
 

      // Infrastructure Details API
      @authenticate({strategy: "auth0-jwt", options: {scopes: [PERMISSION.INFRA.VIEW], checkForVenue: true }})
      @get("/infrastructure/{macAddress}/statistics")
      @tags("APIs")
      @response(200, {
          description: "Get Dtails for Infrastructure",
          content: {
            'application/json': {
                schema: {
                    title: 'InfrastructureAlarm',
                    description: 'Alarm count for an infrastructure',
                    type: 'object',
                    properties: {
                        infraDetails: {
                            type: 'array',
                            items: {
                                type: 'object',
                                properties: infraStatisticsProperty
                            }
                        },
                    }
                },
            },
        }
      })
      async getInfrastructureDetails(
          @param.path.string('macAddress', {description: 'MAC Address of AP that need to be fetch'}) device_serial: string,

      ): Promise<any> {
          const identId = this.currentUser?.identityId;
          let re = new RegExp("[0-9a-fA-F]{12}");  
          try {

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

              let org_id:any = infra_details?.orgId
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


              if (infra_details?.status?.toLowerCase() != 'connected') {
                // let lastConnectedTimeQuery = await this.DataSource.execute(`select timestamp from device_connection where device_serial = '${device_serial}' and device_status = 'disconnected' order by timestamp desc limit 1`)
                // let lastConnectedTime = lastConnectedTimeQuery.length == 0 ? null : lastConnectedTimeQuery[0].timestamp
                // console.log("last connected time is ", lastConnectedTime)
                this.error(` macAddress: ${device_serial} Error: ${ErrorMessage.INFRASTRUCTURE_OFFLINE}`)
                let data = {
                  load: null,
                  upTime: null,
                  ipv4: null,
                  radios: null,
                  totalMemory: null,
                  usedMemory: null,
                  publicIPAddress: null,
                  // lastConnected: lastConnectedTime
                  lastStatusAt: infra_details?.lastStatusAt
              } as any;
              
              return data

                // Util.throwCustomError(
                //     200,
                //     ErrorMessage.INFRASTRUCTURE_OFFLINE,
                //     ErrorCode.INFRASTRUCTURE_OFFLINE
                // )
              }

              // Validating organization access
              const validateOrg = await this.orgUtil.verifyParent(org_id);
              let infra_id = infra_details!.infraItemId

              const cachedValues = await this.RedisClient.get(device_serial + '_stats')
              // let timestampQuery: any = await this.DataSource.execute(
              //   `
              //     select coalesce(
              //       (
              //         select timestamp from device_connection where device_serial = '${device_serial}' and timestamp > (
              //           select timestamp from device_connection where device_serial = '${device_serial}' and device_status = 'disconnected' order by timestamp desc limit 1
              //           ) order by timestamp asc limit 1
              //       ),
              //       (
              //         select timestamp from device_connection where device_serial = '${device_serial}' order by timestamp asc limit 1
              //       )
              //     ) as timestamp
              //   `
              // )

              // let firstConnectedAt = timestampQuery[0].timestamp
              // let _timestamp_one = moment(firstConnectedAt, 'YYYY-MM-DD HH:mm:ss')
              // let _timestamp_two = moment(latestConnectedAt, 'YYYY-MM-DD HH:mm:ss')
              let _timestamp_two = moment.utc()

              // const differenceInSeconds = _timestamp_two.diff(_timestamp_one, 'seconds');
              var redisRadios = [] as any;
              if (cachedValues.radios) {
                  redisRadios = JSON.parse(cachedValues.radios);
              }
              var radios = [] as any;
  
              var redisMemory = {} as any;
  
              if (cachedValues.memory) {
                  redisMemory = JSON.parse(cachedValues.memory);
              }
  
              var totalMemory = 0;
              var usedMemory = 0;
  
              if (redisRadios.length > 0) {
                  redisRadios.map((radio: any) => {
                      let obj = {
                          band: radio.band,
                          channel: radio.channel,
                          channelWidth: radio.channel_width,
                          txPower: radio.tx_power
                      }
  
                      radios.push(obj);
                  })
              }
  
              if (redisMemory) {
                  totalMemory = redisMemory.total / 1073741824;
                  usedMemory = totalMemory - (redisMemory.free / 1073741824);
              }
  
              var publicIp = cachedValues.public_ip ? cachedValues.public_ip : "";
  
              // if (publicIp) {
              //     if (await isPrivateIP(publicIp)) {
              //         publicIp = "Not Available Yet"
              //     }
              // }
              
              var cachedLoadCPU = cachedValues.cpu_load ? JSON.parse(cachedValues.cpu_load) : []
              let load_cpu = cachedLoadCPU.length > 0 ? cachedLoadCPU[0] : 0

              radios.sort((a: any, b: any) => a.band[0].localeCompare(b.band[0]));
              
              var data = {
                  load: load_cpu,
                  upTime: cachedValues.uptime ? parseInt(cachedValues.uptime) : 0,
                  ipv4: cachedValues.ipv4 ? cachedValues.ipv4 : "",
                  radios: radios,
                  totalMemory: totalMemory,
                  usedMemory: usedMemory,
                  publicIPAddress: publicIp,
                  // lastConnected: null
                  lastStatusAt: infra_details?.lastStatusAt
              } as any;
              
              return data;
          } catch (error) {
              this.error(` macAddress: ${device_serial} Error: `,error)
              Util.throwInternalError(error);
          }
      }

      @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.INFRA.VIEW, PERMISSION.INFRA_STATS.VIEW] } })
      @get('/infrastructure/{macAddress}/channel-utilization')
      @tags("APIs")
      @response(200, {
          description: 'successful operation',
          content: {
              'application/json': {
                  schema: {
                      title: 'InfrastructureAPChannelUtilization',
                      description: 'Channel Utilization trend for infrastructure',
                      type: 'object',
                      properties: {
                          userdeviceTrend: {
                              type: 'array',
                              items: {
                                  type: 'object',
                                  properties: channelUtilizationProperty
                              }
                          },
                      }
                  },
              },
          }
      }
      )
      async getInfraChannelUtilization(
          @param.path.string('macAddress', {description: 'MAC Address of AP'}) macAddress: string,
          @param.query.string('band', {description: 'Band of AP'}) band: string,
          @param.query.string('startDate', { required: false, description: 'Start date', schema:{type: 'string', format:'date'} }) startDate: string,
          @param.query.string('endDate', { required: false, description: 'End date',schema:{type: 'string', format:'date'} }) endDate: string,
          @param.query.string('timezoneOffset', {required: false, description: 'Timezone offset'}) timezone_Offset: string,
          ): Promise<any | null> {
            try {
              // Validating Mac Address
              let re = new RegExp("[0-9a-fA-F]{12}");
              if (!re.test(macAddress) || macAddress.length != 12) {
                this.error(`macAddress: ${macAddress} Error: ${ErrorMessage.INVALID_MAC_ADDRESS}}`)
                Util.throwCustomError(
                    400,
                    ErrorMessage.INVALID_MAC_ADDRESS,
                    ErrorCode.INVALID_MAC_ADDRESS
                )
            }
  
            // Validating if infrastructure exists for request device serial
            const infra_details = await this.infrastructureRepository.findOne({
                where: { macAddress: macAddress, isActive: true },
            });
            if (infra_details == null) {
                this.error(` macAddress: ${macAddress} Error: ${ErrorMessage.INFRASTRUCTURE_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
                    ErrorCode.INFRASTRUCTURE_NOT_FOUND,
                )
            }
  
            // Validating organization access
            let orgId: any = infra_details?.orgId
            await this.orgUtil.verifyParent(orgId);

            let result = Util.processDatewithGraph(startDate, endDate, parseInt(timezone_Offset) || 0,true)
            startDate = result.startDate
            endDate = result.endDate
            let diffDays = result.diffDays

            let query = await this.infraGraphQuery.infraChannelUtilization({macAddress, band, startDate, endDate, diffDays, orgId})
            let res = await this.DataSource.execute(query)
            res = diffDays == 0 ? Util.add30minutesToLabel(res) : res
            return res
            
          } catch (error) {
                this.error(` macAddress: ${macAddress} Error: ${Util.stringifyError(error)}`)
                Util.throwInternalError(error);
            }
          }
}