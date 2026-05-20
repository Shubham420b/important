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
import { PromisePool } from '@supercharge/promise-pool/dist/promise-pool';
import { ClientGraphQueryBuilder } from '../../services/datagrid/graph-queries';
import { APIClient, APIClientBindings, APIClientReq, CGWBindings, RedisBindings, RedisClientHandler, TipBindings, TipRestAPI } from '../../components';
import { EntityBindings, EntityHandler } from '../../components/entity';
import {Base64} from 'js-base64';
import { ipAddressProperty } from '../../models';
const uuid = require("uuid");


export class TelemetryClientsController extends BaseLogger {
    constructor(
        @repository(InfrastructureRepository) public infrastructureRepository: InfrastructureRepository,
        @repository(VenueRepository) public venueRepository: VenueRepository,
        @repository(OrganizationRepository) public organizationRepository: OrganizationRepository,
        @inject(RestBindings.Http.REQUEST) protected req: Request,
        @inject('datasources.db') private DataSource: DbDataSource,
        @inject(APIClientBindings.CLIENT_REQ) private apiClient: APIClientReq,
        @inject('services.org-service') private orgUtil: OrgUtility,
        @inject(RestBindings.Http.RESPONSE) protected response: Response,
        @inject('services.client-graph-query-builder') private clientGraphQuery: ClientGraphQueryBuilder,
        @inject(AuthenticationBindings.CURRENT_USER, { optional: true }) private currentUser: IdentityContext,
        @inject(RedisBindings.CLIENT_HANDLER) private RedisClient: RedisClientHandler,
        @inject(TipBindings.REST_API) private tipService: TipRestAPI,
        @inject(EntityBindings.ENTITY_HANDLER) private entityHandler: EntityHandler,
        @inject(CGWBindings.CGW_ENABLED, {optional: true}) private CGW_ENABLED: boolean,
    ) {
        currentUser = currentUser || {}
        super({method: currentUser.method, identifier:`${currentUser.tokenType} user:${currentUser?.identityId || 'unknown'}`, url: currentUser.url, os: currentUser.os, browser: currentUser.browser})
    }

    //  Organization Client details API
    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.DEVICE.VIEW], checkForVenue: true } })
    @get('/userdevice/organization/{id}/clients1', {
        responses: {
            '200': {
                description: 'Client list retrieved successfully',
                content: {
                    'application/json': {
                        schema: {
                            title: 'OrganizationUserdeviceList',
                            description: 'Paginated client device list for organization',
                            type: 'array',
                            items: {
                                type: 'object',
                                properties: clientListProperty
                            }
                        },
                    },
                }
            }
        },
        summary: "Retrieve paginated client devices for organization",
        description: `Returns a paginated, filterable, and sortable list of client devices (wired and wireless) connected to infrastructure within the specified organization. Supports advanced filtering by connection status, device type, network attributes, and custom column selection.

**Purpose:**
Provides a comprehensive data grid view of all client devices associated with an organization's infrastructure, including connected, historical, and failed authentication attempts.

**Key Validations:**
- Organization with specified \`id\` must exist and be active
- User must have venue access permissions for the organization
- MAC address format validation in search queries
- Date range validation for \`startDate\` parameter
- Comma-separated filter parameters validated for proper format

**Required Fields:**
- \`id\` (path): Organization ID

**Path Parameters:**
- \`id\` (integer, minimum 1): Organization ID to retrieve clients for

**Query Parameters:**
- \`order\` (string, optional): Sorting order - \`DESC\` or \`ASC\`
- \`orderBy\` (string, optional): Sort field - Name, Venue, IP Address, Mac, Band, Channel, Network, Connected, Tried At, Failure Reason, VLAN, RSSI, Download, Upload, Identity, AAA Reply
- \`search\` (string, optional): Full-text search across name, IP, MAC, network, infrastructure, venue, band, type
- \`offset\` (integer, default 0): Pagination offset
- \`limit\` (integer, default 25, max 1000): Number of records per page
- \`timezoneOffset\` (string, optional): Timezone offset in minutes for timestamp conversion
- \`startDate\` (string, optional, format: date): Historical data cutoff date
- \`clientStatus\` (string, optional, enum): \`connected\`, \`disconnected\`, or \`rejected\` - default \`connected\`
- \`clientType\` (string, optional, enum): \`all\`, \`wired\`, or \`wireless\` - default \`wireless\`
- \`children\` (boolean, optional, default false): Include child organizations
- \`columns\` (string, optional): Comma-separated column list to include in response
- \`source\` (string, optional, enum): Filter by \`AP\` or \`Switch\`
- \`type\` (string, optional, enum): \`wired\` or \`wireless\`
- \`band\` (string, optional, maxLength 100): Comma-separated band filters (e.g., 2.4GHz, 5GHz, 6GHz)
- \`venueIds\` (string, optional, maxLength 100): Comma-separated venue IDs
- \`infraIds\` (string, optional, maxLength 100): Comma-separated infrastructure IDs
- \`ssid\` (string,optional, maxLength 100): Comma-separated SSID filters
- \`failureReason\` (string, optional, maxLength 100): Comma-separated failure reason codes (1=key mismatch, 2=no AAA response, 3=AAA rejected)

**Auto-populated Fields:**
- \`clientType\`: Defaults to \`wireless\` if not specified in source data
- Query filters applied based on user's venue access permissions

**Behavior:**
- **Venue Access Control**: Automatically filters results based on user's allowed/restricted venues
- **Column Selection**: Returns only requested columns when \`columns\` parameter is provided
- **Search Flexibility**: Supports MAC address search with colon or dash separators
- **Historical Data**: When \`startDate\` provided, includes disconnected clients within the date range
- **Failed Clients**: Rejected authentication attempts included separately via \`userdevice_events\` table
- **Traffic Data**: Downloaded/uploaded bytes included when Download/Upload columns requested
- **Pagination**: Defaults to offset=0, limit=25; respects user-specified values up to max 1000

**Error Responses:**
- **400**: Invalid parameters (malformed dates, invalid enum values, exceeded length limits)
- **403**: Insufficient venue access permissions
- **404**: Organization not found or inactive
- **500**: Database query errors or internal processing failures`,
    })
    async ClientsForOrg(
        @param({
            name: 'id',
            in: 'path',
            description: 'orgId',
            required: true,
            schema: { type: 'integer', minimum: 1 },
        })
        orgId: number,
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
            schema: { type: 'string', enum: ['Name', 'Organization', 'Infrastructure', 'Venue', 'Mac', 'Band', 'Channel', 'Network', 'Connected', 'Tried At', 'Failure Reason', 'VLAN', 'RSSI', 'Identity', 'AAA Reply'] },
        })
        orderBy: string,
        @param({
            name: 'search',
            in: 'query',
            description: 'Search by name, ip address, mac, network, infra, venue, org, band, type',
            schema: { type: 'string' },
        })
        search: string,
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
            name: 'startDate',
            in: 'query',
            description: 'Start date for data',
            schema: { type: 'string', format: 'date' }
        })
        startDate: string,
        @param({
            name: 'children',
            in: 'query',
            description: 'Set if child organizations should be included or not',
            schema: { type: 'boolean', default: false }
        })
        children: boolean,
        @param({
            name: 'clientStatus',
            in: 'query',
            description: 'Client status',
            schema: { type: 'string', enum: ['connected', 'disconnected', 'rejected'], default: 'connected' },
        })
        clientStatus: string,
        @param({
            name: 'clientType',
            in: 'query',
            description: 'Client type',
            schema: { type: 'string', enum: ['all', 'wired', 'wireless'], default: 'wireless' },
        })
        clientType: string,
        @param({
            name: 'columns',
            in: 'query',
            description: 'List of columns with comma seperated [Name, IP Address, Network, Organization, Infrastructure, Venue, VLAN, Band, Channel, Connected, RSSI, Download, Upload, Tried At, Failure Reason, Identity, AAA Reply]',
            schema: { type: 'string' },
        })
        columns: string,
        @param({
            name: 'source',
            in: 'query',
            description: 'Client source',
            schema: { type: 'string', enum: ['AP', 'Switch'] },
        })
        source: string,
        @param({
            name: 'type',
            in: 'query',
            description: 'Client type',
            schema: { type: 'string', enum: ['wired', 'wireless'] },
        })
        type: string,
        @param({
            name: 'band',
            in: 'query',
            description: 'Band must be comma seperated',
            schema: { type: 'string', maxLength: 100 }
        })
        band: string,
        @param({
            name: 'orgIds',
            in: 'query',
            description: 'Org Ids must be comma seperated',
            schema: { type: 'string', maxLength: 100 }
        })
        orgIds: string,
        @param({
            name: 'venueIds',
            in: 'query',
            description: 'Venue Ids must be comma seperated',
            schema: { type: 'string', maxLength: 100 }
        })
        venueIds: string,
        @param({
            name: 'infraIds',
            in: 'query',
            description: 'Infra Ids must be comma seperated',
            schema: { type: 'string', maxLength: 1000 }
        })
        infraIds: string,
        @param({
            name: 'ssid',
            in: 'query',
            description: 'ssid must be comma seperated',
            schema: { type: 'string', maxLength: 100 }
        })
        ssid: string,
        @param({
            name: 'failureReason',
            in: 'query',
            description: 'failure reason must be comma seperated (1,2,3)',
            schema: { type: 'string', maxLength: 100 }
        })
        failureReason: string
    ): Promise<any | null> {
        try {
            offset = offset ? offset : offsetProperty.schema.default;
            limit = limit ? limit : limitProperty.schema.default;
            orderBy = orderBy ? orderBy : `"clientMac"`;
            order = order ? order : 'ASC';
            search = search ? search.trim().toLowerCase() : search
            clientStatus = clientStatus ? clientStatus : 'connected'
            children = children ? children : false

            startDate = startDate ? startDate : moment().utc().format()
            let result = Util.processDate(startDate, startDate, parseInt(timezoneOffset) || 0)
            let result1 = Util.processDatewithGraph(startDate, startDate, parseInt(timezoneOffset) || 0, true)

            startDate = result.startDate
            let endDate = result.endDate

            let trafficStartDate = result1.startDate
            let trafficEndDate = result1.endDate

            const orgRes = await this.organizationRepository.findOne({ where: { orgId: orgId, isActive: true } });
            if (!orgRes) {
                this.error(`ClientsForOrg: orgID: ${orgId} Error: ${ErrorMessage.ORGANIZATION_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.ORGANIZATION_NOT_FOUND,
                    ErrorCode.ORGANIZATION_NOT_FOUND,
                )
            }

            const validateOrg = await this.orgUtil.verifyParent(orgId);
            let checkVenue: boolean = true

            try {
                this.orgUtil.verifyVenueLevel({ sessionId: orgId })
            } catch (e) {
                if (this.currentUser.permissionId != orgId) throw e
                checkVenue = false
            }

            var orglistQuery, getClientsQuery, clientstatusQuery, infrastatusQuery, switchesjsonQuery, ssidQuery, vlanQuery, infraIdQuery, infraNameQuery, switchesQuery, switchesjoinQuery, rejectedstatusQuery1, rejectedstatusQuery2, rejectedorderQuery, clientTypeQuery,
                bandQuery, channelQuery, rssiQuery, ipaddressQuery, connectedQuery, venueQuery, nameQuery, typeQuery, trafficQuery, bandfilterQuery, whereQuery, venuefilterQuery, infrafilterQuery, networkfilterQuery, venuefilterQuery1, infrafilterQuery1,
                sourcefilterQuery, allowedVenueListQuery, restrictedVenueListQuery, venuejoinQuery, failureReasonQuery, failurefilterQuery, orgQuery, orgjoinQuery, orgfilterQuery, orgfilterQuery1, aaaReplyQuery, identityQuery;
            var nameColumn, ipaddressColumn, venueColumn, bandColumn, channelColumn, connectedColumn, rssiColumn, trafficColumn, triedAtColumn, failureReasonColumn, organizationColumn, aaaReplyColumn, identityColumn;

            orglistQuery = getClientsQuery = clientstatusQuery = infrastatusQuery = switchesjsonQuery = ssidQuery = vlanQuery = infraIdQuery = infraNameQuery = switchesQuery = switchesjoinQuery = rejectedstatusQuery1 = rejectedstatusQuery2 = rejectedorderQuery = clientTypeQuery =
                bandQuery = channelQuery = rssiQuery = ipaddressQuery = connectedQuery = venueQuery = nameQuery = typeQuery = trafficQuery = bandfilterQuery = whereQuery = venuefilterQuery = infrafilterQuery = networkfilterQuery = venuefilterQuery1 = infrafilterQuery1 =
                sourcefilterQuery = allowedVenueListQuery = restrictedVenueListQuery = venuejoinQuery = failureReasonQuery = failurefilterQuery = orgQuery = orgjoinQuery = orgfilterQuery = orgfilterQuery1 = aaaReplyQuery = identityQuery = '';
            nameColumn = ipaddressColumn = venueColumn = bandColumn = channelColumn = connectedColumn = rssiColumn = trafficColumn = triedAtColumn = failureReasonColumn = organizationColumn = aaaReplyColumn = identityColumn = true;
            var where = false;
            var macQueryType1;
            var macQueryType2;

            if (search) {
                var macSearch = search;
                if (macSearch.includes('\'')) {
                    macSearch = macSearch.replace(/'/g, "");
                }
                macQueryType1 = macSearch.match(/.{1,2}/g)!.join(':');
                macQueryType2 = macSearch.split('').reduce((acc: any, char: any, index: any) => (index % 2 === 0 ? acc + char : acc + ':' + char), '');
                if (search?.includes('\'')) {
                    search = search.replace(/'/g, "''");
                }
            }

            if (children) {
                orglistQuery = `org_list as (
                        select unnest(children) as org_id from public."Organization" where org_id = ${orgId} and is_active = true
                        union select ${orgId} as org_id),`

                // rejectedstatusQuery1 = `userdevice_status = 'rejected'`
                // rejectedstatusQuery2 = `"userdeviceStatus" = 'rejected'`
            } else {
                orglistQuery = ` org_list as ( select ${orgId} as org_id ),`
                // rejectedstatusQuery2 = ` ("userdeviceStatus" = 'rejected' or "userdeviceStatus" = 'custom')`
                // rejectedstatusQuery1 = `(userdevice_status = 'rejected' or userdevice_status = 'custom')`
                // rejectedorderQuery = `ORDER BY userdevice_events.mac, userdevice_events.device_serial, userdevice_events.event_type, status, timestamp DESC`
            }

            rejectedstatusQuery2 = ` ("userdeviceStatus" = 'rejected' or "userdeviceStatus" = 'custom')`
            rejectedstatusQuery1 = `(userdevice_status = 'rejected' or userdevice_status = 'custom')`
            rejectedorderQuery = `ORDER BY userdevice_events.mac, userdevice_events.device_serial, userdevice_events.event_type, status, timestamp DESC`

            if (clientStatus == 'connected') {
                clientstatusQuery = ` and connected_devices.userdevice_status = 'connected' `
                //infrastatusQuery = ` and status = 'connected' `
            } else if (clientStatus == 'disconnected') {
                clientstatusQuery = `and connected_devices.userdevice_status = 'disconnected'  `
            }


            switchesjsonQuery = 
            (clientStatus == 'connected' && clientType == 'wireless') ? `
            ,switches as (
				select mac, org_id, switches as updated_switches from device_realtime_clients_new
				where switches is not null and userdevice_status = '${clientStatus}' and org_id in (select org_id from org_list)
			)`: 
            
            `
            ,switches as (select * from (SELECT device_realtime_clients_new.mac,device_realtime_clients_new.org_id, jsonb_agg(
                jsonb_set(
                    switch, 
                    '{name}', 
                    to_jsonb(infras.infra_display_name)::jsonb
                )
            ) AS updated_switches
            FROM device_realtime_clients_new,
                 LATERAL jsonb_array_elements(switches) AS switch,
                 infra_status AS infras
            WHERE (switch->>'infra_id')::int = infras.infra_item_id and org_id in (select org_id from org_list)
            GROUP BY device_realtime_clients_new.mac, device_realtime_clients_new.org_id
            ) AS subquery)`

            if (clientStatus == 'rejected') {
                ssidQuery = `coalesce(userdevice_events.ssid,'-') as ssid,`
            } else {
                ssidQuery = `case when connected_devices.client_type = 'wired' and infra_status.infra_category = 1 then connected_devices.port
                when connected_devices.client_type = 'wireless' and infra_status.infra_category = 1 then connected_devices.ssid
                when infra_status.infra_category = 2 and jsonb_array_length(switches.updated_switches) = 1 then (switches.updated_switches->0->>'port')::text
                else coalesce(connected_devices.ssid,'-') end as ssid,`
            }

            if (clientStatus == 'rejected') {
                vlanQuery = `null as "vlanId", false as radius,`
            } else {
                vlanQuery = `case when connected_devices.infra_id = -1 and  connected_devices.switches IS NOT NULL 
                AND jsonb_typeof(connected_devices.switches) = 'array' and jsonb_array_length(connected_devices.switches) > 1 then null 
                when connected_devices.infra_id = -1 and  connected_devices.switches IS NOT NULL 
                AND jsonb_typeof(connected_devices.switches) = 'array' and jsonb_array_length(connected_devices.switches) = 1 then ((switches.updated_switches->0->>'vlan')::json->>0)::int
                else connected_devices.vlan_id end as "vlanId",
                case when connected_devices.vlan_id = connected_devices.aaa_vlan_id then true else false end as radius,`
            }

            if (clientStatus == 'rejected') {
                infraIdQuery = `(userdevice_events.infra_id)::int as "infraId", infra_status.infra_category as "infraCategory",`
            } else {
                infraIdQuery = `case when connected_devices.infra_id = -1 then (switches.updated_switches->0->>'infra_id')::int
                else infra_status.infra_item_id end as "infraId", infra_status.infra_category as "infraCategory",`
            }

            if (clientStatus == 'rejected') {
                infraNameQuery = `coalesce(infra_status.infra_display_name,'-') as "infraName",`
            } else {
                infraNameQuery = `case when connected_devices.infra_id = -1 then (switches.updated_switches->0->>'name')::text
                else coalesce(infra_status.infra_display_name,'-') end as "infraName",`
            }

            if (clientStatus == 'rejected') {
                switchesQuery = `null as switches,`
            } else {
                switchesQuery = `switches.updated_switches as switches,`
            }

            switchesjoinQuery = `left join switches on(connected_devices.mac = switches.mac and connected_devices.org_id = switches.org_id)`

            if (clientType == 'wired') {
                clientTypeQuery = `where connected_devices.client_type = 'wired' `
                where = true;
            } else if (clientType == 'wireless') {
                clientTypeQuery = `where connected_devices.client_type = 'wireless' `
                where = true;
            }

            if (orderBy == 'Infrastructure' && columns?.includes('Infrastructure')) { orderBy = `case when "infraName" = '-' then 1 else 0 end, lower("infraName")` }
            else if (orderBy == 'Venue' && columns?.includes('Venue')) { orderBy = `case when "venueName" = '-' then 1 else 0 end, lower("venueName")` }
            else if (orderBy == 'Organization' && columns?.includes('Organization')) { orderBy = `case when "orgName" = '-' then 1 else 0 end, lower("orgName")` }
            else if (orderBy == 'Mac') { orderBy = `"clientMac"` }
            else if (orderBy == 'Name' && columns?.includes('Name')) { orderBy = `case when "clientName" is null then 1 else 0 end, lower("clientName")` }
            else if (orderBy == 'Band' && columns?.includes('Band')) { orderBy = `case when band = '-' then 1 else 0 end, band` }
            else if (orderBy == 'Channel' && columns?.includes('Channel')) { orderBy = `case when channel is null then 1 else 0 end, (channel)::int` }
            else if (orderBy == 'Network' && columns?.includes('Network')) { orderBy = `case when ssid = '-' then 1 else 0 end, regexp_replace(lower(ssid), '\\d', '', 'g') ${order}, nullif(regexp_replace(lower(ssid), '\\D', '', 'g'), '')::int` }
            else if (orderBy == 'Connected' && columns?.includes('Connected')) { orderBy = '"lastStatusAt"'; if (order == 'ASC') order = 'DESC'; else if (order == 'DESC') order = 'ASC'; }
            else if (orderBy == 'Tried At' && columns?.includes('Tried At') && clientStatus == 'rejected') { orderBy = '"triedAt"'; if (order == 'ASC') order = 'DESC'; else if (order == 'DESC') order = 'ASC'; }
            else if (orderBy == 'Failure Reason' && columns?.includes('Failure Reason') && clientStatus == 'rejected') { orderBy = '"failureReason"'; }
            else if (orderBy == 'VLAN' && columns?.includes('VLAN')) { orderBy = `case when "vlanId" is null then 1 else 0 end, "vlanId"`; }
            else if (orderBy == 'RSSI' && columns?.includes('RSSI')) { orderBy = `case when rssi is null then 1 else 0 end, rssi` }
            else if (orderBy == 'AAA Reply' && columns?.includes('AAA Reply') && clientStatus == 'rejected') { orderBy = `case when "aaaReplyMessage" is null then 1 else 0 end, lower("aaaReplyMessage")` }
            else if (orderBy == 'Identity' && columns?.includes('Identity')) { orderBy = `case when "aaaUsername" is null then 1 else 0 end, lower("aaaUsername")` }
            else { orderBy = `"clientMac"` }

            let defaultOrderQuery = `,"infraId" ASC`;
            if (orderBy != `"clientMac"`) {
                defaultOrderQuery = `,"clientMac" ASC` + defaultOrderQuery
            }

            if (columns) {
                if (!columns?.includes('Name')) { nameColumn = false; }
                if (!columns?.includes('IP Address')) { ipaddressColumn = false }
                if (!columns?.includes('Infrastructure')) { infraNameQuery = '' }
                if (!columns?.includes('Network')) { ssidQuery = '' }
                if (!columns?.includes('Venue')) { venueColumn = false }
                if (!columns?.includes('Organization')) { organizationColumn = false }
                if (!columns?.includes('VLAN')) { vlanQuery = '' }
                if (!columns?.includes('Band')) { bandColumn = false }
                if (!columns?.includes('Channel')) { channelColumn = false }
                if (!columns?.includes('Connected')) { connectedColumn = false }
                if (!columns?.includes('RSSI')) { rssiColumn = false }
                if (!columns?.includes('Download') && !columns?.includes('Upload')) { trafficColumn = false }
                if (!columns?.includes('Tried At') && clientStatus == 'rejected') { triedAtColumn = false }
                if (!columns?.includes('Failure Reason') && clientStatus == 'rejected') { failureReasonColumn = false }
                if (!columns?.includes('AAA Reply') && clientStatus == 'rejected') { aaaReplyColumn = false }
                if (!columns?.includes('Identity')) { identityColumn = false }
            }

            if (clientType == 'all' || clientType == 'wired' || clientType == 'wireless') {
                if (type) {
                    clientTypeQuery = `where connected_devices.client_type = '${type}' `
                    where = true;
                }

                if (source) {
                    if (where) { whereQuery = 'and' } else { whereQuery = 'where'; where = true; }
                    if (source == 'AP') { sourcefilterQuery = `${whereQuery} connected_devices.infra_id != -1 ` }
                    else if (source == 'Switch') { sourcefilterQuery = `${whereQuery} connected_devices.infra_id = -1 ` }
                }

                var requiredBand: any = Util.toArray(band, false)
                if (requiredBand?.length) {
                    bandColumn = true;
                    bandfilterQuery = `and band in(${requiredBand.map((it: any) => `UPPER('${it}')`).join(',')})`;
                }

                var requiredVenues: any = Util.toArray(venueIds)
                if (requiredVenues?.length) {
                    if (where) { whereQuery = 'and' } else { whereQuery = 'where'; where = true; }
                    venuefilterQuery = `${whereQuery} connected_devices.venue_id in(${requiredVenues.join(',')})`
                    venuefilterQuery1 = `and (userdevice_events.venue_id)::int in(${requiredVenues.join(',')})`
                }

                var requiredOrgs: any = Util.toArray(orgIds)
                if (requiredOrgs?.length) {
                    if (where) { whereQuery = 'and' } else { whereQuery = 'where'; where = true; }
                    orgfilterQuery = `${whereQuery} connected_devices.org_id in(${requiredOrgs.join(',')})`
                    orgfilterQuery1 = `and (userdevice_events.org_id)::int in(${requiredOrgs.join(',')})`
                }

                var requiredInfras: any = Util.toArray(infraIds)
                if (requiredInfras?.length) {
                    if (where) { whereQuery = 'and' } else { whereQuery = 'where'; where = true; }
                    infrafilterQuery = `${whereQuery} (connected_devices.infra_id in(${requiredInfras.join(',')})`
                    infrafilterQuery = ` ${infrafilterQuery} or `
                    for (let i = 0; i < requiredInfras?.length; i++) {
                        if (i == requiredInfras?.length - 1) {
                            var query = `connected_devices.switches @> '[{"infra_id": ${requiredInfras[i]}}]'`
                        } else {
                            var query = `connected_devices.switches @> '[{"infra_id": ${requiredInfras[i]}}]' or `
                        }
                        infrafilterQuery = infrafilterQuery + query;
                    }
                    infrafilterQuery = `${infrafilterQuery})`

                    infrafilterQuery1 = `and (userdevice_events.infra_id)::int in(${requiredInfras.join(',')})`
                }

                var requiredNetworks: any = Util.toArray(ssid, false)
                if (requiredNetworks?.length) {
                    if (clientStatus == 'rejected') {
                        ssidQuery = `coalesce(userdevice_events.ssid,'-') as ssid,`
                    } else {
                        ssidQuery = `case when connected_devices.client_type = 'wired' and infra_status.infra_category = 1 then connected_devices.port
                        when connected_devices.client_type = 'wireless' and infra_status.infra_category = 1 then connected_devices.ssid
                        when infra_status.infra_category = 2 and jsonb_array_length(switches.updated_switches) = 1 then (switches.updated_switches->0->>'port')::text
                        else coalesce(connected_devices.ssid,'-') end as ssid,`
                    }
                    networkfilterQuery = `and ssid in(${requiredNetworks.map((it: any) => `'${it}'`).join(',')})`
                }

                var requiredFailureEvent: any = Util.toArray(failureReason, true)
                if (requiredFailureEvent?.length) {
                    requiredFailureEvent = requiredFailureEvent.map((it: any) => {
                        if (it == 1) it = `'client.key-mismatch'`
                        else if (it == 3) it = `'aaa-rejected'`
                        else if (it == 2) it = `'aaa-no-response'`
                        return it;
                    });
                    failurefilterQuery = `and event_type in (${requiredFailureEvent.join(',')})`
                }
            }

            if (this.currentUser.permissionId == orgId && (this.currentUser.allVenues == false) || checkVenue == false) {
                let allowedVenues = this.currentUser.venues
                let permittedVenues: any = []
                allowedVenues?.map((ele: any) => {
                    if (!ele.permissions.length || ele.permissions.includes("1:device") || ele.permissions.includes("4:device")) {
                        permittedVenues.push(ele.venueId)
                    }
                })
                if (permittedVenues.length) {
                    let allowedVenueList = permittedVenues.join(',')
                    allowedVenueListQuery = `and venue_id in (${allowedVenueList})`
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
                restrictedVenueListQuery = restrictedVenues.length ? `and venue_id not in (${restrictedVenues.join(',')})` : ''
            }

            if (rssiColumn) {
                if (clientStatus == 'rejected') {
                    rssiQuery = `null as rssi, `
                } else {
                    rssiQuery = `connected_devices.rssi, `
                }
            }
            if (nameColumn) {
                nameQuery = `case when userdevice_lookup.client_name is not null then userdevice_lookup.client_name 
                                           else vendor end as "clientName",` }
            if (channelColumn) {
                if (clientStatus == 'rejected') {
                    channelQuery = `userdevice_events.channel as channel, `
                } else {
                    channelQuery = `connected_devices.channel as channel, `
                }
            }
            if (bandColumn) {
                if (clientStatus == 'rejected') {
                    bandQuery = `case when userdevice_events.band is not null then userdevice_events.band else '-' end as band,`
                } else {
                    bandQuery = `case when connected_devices.band is not null then connected_devices.band else '-' end as band,`
                }
            }
            if (ipaddressColumn) {
                if (clientStatus == 'rejected' || clientStatus == 'disconnected') {
                    ipaddressQuery = `null as "ipv4Address", null as "ipv6Address", null as "ipAddressAt",`
                } else if (clientStatus == 'connected') {
                    ipaddressQuery = `case when connected_devices.infra_id = -1 then null else connected_devices.ipv4_addresses end as "ipv4Address", case when connected_devices.infra_id = -1 then null else connected_devices.ipv6_addresses end as "ipv6Address", case when connected_devices.infra_id = -1 then null else connected_devices.ip_address_ts end as "ipAddressAt",`
                }
            }
            if (connectedColumn) {
                if (clientStatus == 'rejected') {
                    connectedQuery = `coalesce(userdevice_events.connected_time,0) as "connectedTime",`
                } else {
                    connectedQuery = `coalesce(connected_devices.connected_time,0) as "connectedTime", connected_devices.last_status_at as "lastStatusAt",`
                }
            }
            if (venueColumn) {
                venueQuery = `coalesce(venues.name,'-') as "venueName",`
                if (clientStatus == 'rejected') {
                    venuejoinQuery = `left join (select name, venue_id from "Venue") venues on(userdevice_events.venue_id = venues.venue_id)`
                } else {
                    venuejoinQuery = `left join (select name, venue_id from "Venue") venues on(connected_devices.venue_id = venues.venue_id)`
                }
            }
            if (organizationColumn) {
                orgQuery = `coalesce(org.display_name,'-') as "orgName",`
                if (clientStatus == 'rejected') {
                    orgjoinQuery = `left join "Organization" org on(userdevice_events.org_id = org.org_id)`
                } else {
                    orgjoinQuery = `left join "Organization" org on(connected_devices.org_id = org.org_id)`
                }
            }
            if (aaaReplyColumn || failureReasonColumn) {
                aaaReplyQuery = `aaa_replymsg as "aaaReplyMessage",`
            }
            if (identityColumn) {
                identityQuery = `aaa_username as "aaaUsername",`
            }
            if (failureReasonColumn) {
                failureReasonQuery = `aaa_server as "aaaServer",
                aaa_port as "aaaPort",
                aaa_rtt as "aaaRTT",
                ${!identityColumn ? `aaa_username as "aaaUsername",` : ''}
                case when event_type = 'client.key-mismatch' then 1
                when event_type = 'aaa-no-response' then 2
                when event_type = 'aaa-rejected' then 3
                end as "failureReason",`
            }

            let search1: any = search
            if (search?.includes('\'')) {
                search = search.replace(/'/g, "''");
            }
            const searchQuery: string = search ? ` and (
                ${ipaddressColumn && clientStatus == 'connected' ? `"ipv4Address"[1] ilike '%${search}%' or` : ``}
                ${ipaddressColumn && clientStatus == 'connected' ? `"ipv6Address"[1] ilike '%${search}%' or` : ``} 
                ${ssidQuery != '' ? ('ethernet').includes(search?.replace(/\d+/g, '')?.trim()) ? `ssid ilike '%Ethernet${search1.match(/(\d+)/) ? search1?.match(/(\d+)/)[0] - 1 : ``}%' or ssid ilike '%${search}%' or` : `ssid ilike '%${search}%' or` : ``}
                ${venueColumn ? `"venueName" ilike '%${search}%' or` : ``}
                ${organizationColumn ? `"orgName" ilike '%${search}%' or` : ``}
                ${infraNameQuery != '' ? `"infraName" ilike '%${search}%' or` : ``}
                ${bandColumn ? `band ilike '%${search}%' or` : ``}
                ${nameColumn ? `"clientName" ilike '%${search}%' or` : ``}
                ${rssiColumn ? `(rssi)::text ilike '%${search}%' or` : ``}
                ${channelColumn ? `channel ilike '%${search}%' or` : ``}
                ${vlanQuery != '' ? `("vlanId")::text ilike '%${search}%' or` : ``}
                ${identityColumn ? `"aaaUsername" ilike '%${search}%' or` : ''}
                "clientType" ilike '%${search}%' or
                vendor ilike '%${search}%' or 
                "clientMac" ilike '%${search}%' or
                "clientMac" ilike '%${macQueryType1}%' or
                "clientMac" ilike '%${macQueryType2}%'
            )` : ''

            const searchRejectedUEQuery: string = search ? ` and (
                ${ssidQuery != '' ? `ssid ilike '%${search}%' or` : ``}
                ${venueColumn ? `"venueName" ilike '%${search}%' or` : ``}
                ${organizationColumn ? `"orgName" ilike '%${search}%' or` : ``}
                ${infraNameQuery != '' ? `"infraName" ilike '%${search}%' or` : ``}
                ${bandColumn ? `band ilike '%${search}%' or` : ``} 
                ${nameColumn ? `"clientName" ilike '%${search}%' or` : ``}
                ${channelColumn ? `channel ilike '%${search}%' or` : ``}
                ${failureReasonColumn && 'no response from aaa server'.includes(search) ? `"failureReason" = 2 or` : ``} 
                ${failureReasonColumn && 'rejected by aaa server'.includes(search) ? `"failureReason" = 3 or` : ``} 
                ${failureReasonColumn && 'key mismatch'.includes(search) ? `"failureReason" = 1 or` : ``}  
                ${failureReasonColumn ? `"aaaServer" ilike '%${search}%' or ("aaaPort")::text ilike '%${search}%' or ("aaaRTT")::text ilike '%${search}%' or "aaaUsername" ilike '%${search}%' or "aaaReplyMessage" ilike '%${search}%' or` : ``}  
                ${aaaReplyColumn ? `"aaaReplyMessage" ilike '%${search}%' or` : ''}
                ${identityColumn ? `"aaaUsername" ilike '%${search}%' or` : ''}
                "clientType" ilike '%${search}%' or
                vendor ilike '%${search}%' or 
                "clientMac" ilike '%${search}%' or
                "clientMac" ilike '%${macQueryType1}%' or
                "clientMac" ilike '%${macQueryType2}%'
            )` : ''

            if (clientStatus == 'connected' || clientStatus == 'disconnected') {
                getClientsQuery = `with 
                ${orglistQuery}
                infra_status as (
                select mac_address, infra_item_id, infra_display_name, infra_category from public."Infrastructure" where org_id in (
                select org_id from org_list) ${allowedVenueListQuery} ${restrictedVenueListQuery} and is_active = true ${infrastatusQuery} ${requiredVenues?.length ? `and venue_id in(${requiredVenues.join(',')})` : ``}
                )
                ${switchesjsonQuery}
                select * from(select  
                    connected_devices.userdevice_status as "userdeviceStatus", 
                    connected_devices.device_serial as "macAddress", 
                    connected_devices.network_id as "networkId",
                    connected_devices.vendor,
                    (connected_devices.org_id)::text as "orgId",
                    (connected_devices.venue_id)::text as "venueId",
                    connected_devices.timestamp as "lastReportedTime",
                    case when connected_devices.client_type is not null then connected_devices.client_type
                    else 'wireless' end as "clientType",
                    ${bandQuery}
                    ${channelQuery}
                    ${ipaddressQuery}
                    ${rssiQuery}
                    ${ssidQuery}
                    ${vlanQuery}
                    ${infraIdQuery}
                    ${infraNameQuery}
                    ${switchesQuery}
                    ${connectedQuery}
                    ${venueQuery}
                    ${orgQuery}
                    ${nameQuery}
                    ${typeQuery}
                    ${identityQuery}
                    connected_devices.mac as "clientMac"
                    from device_realtime_clients_new connected_devices inner join infra_status on(
                    connected_devices.device_serial = infra_status.mac_address 
                    ${clientStatus == 'disconnected' ? `and connected_devices.timestamp >= '${startDate}' 
                    and connected_devices.timestamp <= '${endDate}'` : ``}
                    ${clientstatusQuery}  
                    )  
                    ${switchesjoinQuery}
                    ${venuejoinQuery}
                    ${orgjoinQuery}
                    left join userdevice_lookup on (
                    userdevice_lookup.mac = connected_devices.mac and
                    userdevice_lookup.org_id = connected_devices.org_id
                    ) ${clientTypeQuery} ${sourcefilterQuery} ${orgfilterQuery} ${venuefilterQuery} ${infrafilterQuery} ${where ? `and` : `where`} connected_devices.org_id in (select org_id from org_list)
                ) data
                where "userdeviceStatus" = '${clientStatus}' ${bandfilterQuery} ${networkfilterQuery}
                ${searchQuery}
                order by ${orderBy} ${order} ${defaultOrderQuery}
                ${offset ? ' offset ' + offset : ''}
                ${limit ? ' limit ' + limit : ''}
                `
            } else if (clientStatus == 'rejected') {
                if (type == 'wired' || clientType == 'wired' || source == 'Switch') {
                    return []
                };

                getClientsQuery = `with 
                ${orglistQuery}
                infra_status as (
                select mac_address, infra_item_id, infra_display_name, infra_category from public."Infrastructure" where org_id in (
                select org_id from org_list) ${allowedVenueListQuery} ${restrictedVenueListQuery} and is_active = true ${requiredVenues?.length ? `and venue_id in(${requiredVenues.join(',')})` : ``}
                )
                select * from (
                    select distinct on (userdevice_events.mac, userdevice_events.device_serial, userdevice_events.event_type)
                    userdevice_events.mac as "clientMac", 
                    userdevice_events.device_serial as "macAddress",  
                    coalesce(userdevice_events.vendor,'-') as vendor,
                    userdevice_events.network_id as "networkId", 
                    userdevice_events.org_id as "orgId",
                    userdevice_events.venue_id as "venueId", 
                    ${triedAtColumn ? `userdevice_events.timestamp as "triedAt",` : ``}
                    coalesce(userdevice_events.s3_status,'-') as status,
                    'wireless' as "clientType",
                    ${infraIdQuery} 
                    ${venueQuery}
                    ${orgQuery}
                    ${ssidQuery}
                    ${connectedQuery}
                    ${infraNameQuery}
                    ${nameQuery}
                    ${typeQuery}
                    ${switchesQuery}
                    ${bandQuery}
                    ${channelQuery}
                    ${ipaddressQuery}
                    ${rssiQuery}
                    ${vlanQuery}
                    ${failureReasonQuery}
                    ${aaaReplyQuery}
                    ${identityQuery}
                    userdevice_events.userdevice_status as "userdeviceStatus"
                    from infra_status inner join userdevice_events on (
                    userdevice_events.device_serial = infra_status.mac_address 
                    and userdevice_events.timestamp >= '${startDate}' 
                    and userdevice_events.timestamp <= '${endDate}' 
                    and ${rejectedstatusQuery1}
                    )
                    left join userdevice_lookup on (
                    userdevice_lookup.mac = userdevice_events.mac and
                    userdevice_lookup.org_id = userdevice_events.org_id
                    ) ${venuejoinQuery} 
                     ${orgjoinQuery}
                     where userdevice_events.org_id in (select org_id from org_list)
                     ${orgfilterQuery1}
                     ${venuefilterQuery1} 
                     ${infrafilterQuery1}
                     ${failurefilterQuery}
                    ${rejectedorderQuery}
                ) as rejected_devices 
                where ${rejectedstatusQuery2} ${bandfilterQuery} ${networkfilterQuery}
                ${searchRejectedUEQuery}
                order by ${orderBy} ${order} ${defaultOrderQuery}
                ${offset ? ' offset ' + offset : ''}
                ${limit ? ' limit ' + limit : ''}`
            }

            //console.log(getClientsQuery);
            let clientDataResponse = await this.DataSource.execute(getClientsQuery);

            if((clientStatus == 'connected' && clientType == 'wireless') && clientDataResponse.length){
                clientDataResponse = await this.addNameForSwitches(clientDataResponse);
            }
            
            if (trafficColumn && clientDataResponse?.length > 0) {
                const { } = await PromisePool.withConcurrency(clientDataResponse?.length)
                    .for(clientDataResponse)
                    .process(async (client: any) => {
                        let clientMac = client.clientMac
                        let intervalInSeconds = 24 * 60 * 60
                        trafficQuery = this.clientGraphQuery.getTrafficTrendForClientForOneDay({clientMac, trafficStartDate, trafficEndDate, startDate, endDate, intervalInSeconds})

                        try {
                            let trafficRes = await this.DataSource.execute(trafficQuery);
                            client['traffic'] = Util.add30minutesToLabel(trafficRes)
                        } catch (e) {
                            client['traffic'] = [
                                {
                                    "label": new Date(startDate),
                                    "tx_bytes": 0,
                                    "rx_bytes": 0
                                },
                                {
                                    "label": new Date(endDate),
                                    "tx_bytes": 0,
                                    "rx_bytes": 0
                                }
                            ];
                        }
                    })
            }

            if (clientStatus == 'disconnected' && clientDataResponse?.length > 0) {
                var bannedPayload = {} as any;
                bannedPayload['orgId'] = orgId;
                var clientArr = [] as any;
                const { } = await PromisePool.withConcurrency(clientDataResponse?.length)
                    .for(clientDataResponse)
                    .process(async (client: any) => {
                        client['banned'] = false;
                        client['blockClientId'] = 0;
                        if (client.clientType == 'wireless') {
                            var obj = {} as any;
                            obj['macAddress'] = client.clientMac.replace(new RegExp(':', "g"), "");
                            obj['networkId'] = client.networkId;
                            clientArr.push(obj);
                        }
                    })
                bannedPayload['clients'] = clientArr;

                let bannedRes = await this.apiClient.interMicroServiceCallUsingReq({method: 'POST', url: `${process.env.NETWORK_URL}/blockClients/verify`, data: bannedPayload});
                if (bannedRes) {
                    let res = bannedRes?.data;
                    const { } = await PromisePool.withConcurrency(clientDataResponse?.length)
                        .for(clientDataResponse)
                        .process(async (client: any) => {
                            for (let i = 0; i < res?.length; i++) {
                                if (client.clientMac == res[i]?.macAddress?.match(/.{2}/g).join(':')) {
                                    client['banned'] = res[i]?.banned;
                                    client['blockClientId'] = res[i]?.blockClientId;
                                }
                            }
                        })
                }
            }
            return clientDataResponse;
        } catch (error) {
            this.error(`ClientsForOrg orgID: ${orgId} includesChildren: ${children} Error: `,error)
            Util.throwInternalError(error)
        }
    }

    //  Organization Client count API
    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.DEVICE.VIEW], checkForVenue: true } })
    @get('/userdevice/organization/{id}/clients1/count', {
        responses: {
            '200': {
                description: 'Client counts retrieved successfully',
                content: {
                    'application/json': {
                        schema: {
                            title: 'OrganizationUserdeviceCount',
                            description: 'Aggregated client device counts by status and type',
                            type: 'object',
                            properties: {
                                all: { type: 'string' },
                                connected: { type: 'string' },
                                historical: { type: 'string' },
                                wired: { type: 'string' },
                                wireless: { type: 'string' },
                                failed: { type: 'string' }
                            }
                        },
                    },
                }
            }
        },
        summary: "Get client device counts for organization",
        description: `Returns aggregated counts of client devices connected to the organization's infrastructure, categorized by connection status (connected/historical/failed) and type (wired/wireless). Supports filteringby date range, client type, search criteria, and various network attributes.

**Purpose:**
Provides summary statistics for client devices without returning full device records, useful for dashboard metrics and quick status overview.

**Key Validations:**
- Organization with specified \`id\` must exist and be active
- User must have venue access permissions for the organization
- Date range validation for \`startDate\` parameter
- Comma-separated filter parameters validated for format and length limits

**Required Fields:**
- \`id\` (path): Organization ID

**Path Parameters:**
- \`id\` (integer, minimum 1): Organization ID

**Query Parameters:**
- \`clientType\` (string, optional, enum: \`all\`, \`wired\`, \`wireless\`, default \`wireless\`): Filter by client connection type
- \`children\` (boolean, optional, default false): Include child organizations
- \`search\` (string, optional): Search by name, IP, MAC, network, infra, venue, band, type
- \`timezoneOffset\` (string, optional): Timezone offset for timestamp conversion
- \`startDate\` (string, optional, format: date): Historical data cutoff date
- \`columns\` (string, optional): Comma-separated column list affecting count logic
- \`source\` (string, optional, enum: \`AP\`, \`Switch\`): Filter by device source
- \`type\` (string, optional, enum: \`wired\`, \`wireless\`): Client connection type
- \`band\` (string, optional, maxLength 100): Comma-separated band filters
- \`venueIds\` (string, optional, maxLength 100): Comma-separated venue IDs
- \`infraIds\` (string, optional, maxLength 100): Comma-separated infrastructure IDs
- \`ssid\` (string, optional, maxLength 100): Comma-separated SSID filters
- \`failureReason\` (string, optional, maxLength 100): Comma-separated failure codes (1,2,3)

**Response:**
Returns an object with six count fields:
- \`all\`: Total count of wired + wireless connected clients
- \`connected\`: Currently connected clients
- \`historical\`: Disconnected clients within the \`startDate\` to current date range
- \`wired\`: Connected wired clients
- \`wireless\`: Connected wireless clients
- \`failed\`: Rejected authentication attempts (wireless only)

**Behavior:**
- **Venue Access Control**: Automatically filters counts based on user's venue permissions
- **Historical Counting**: When \`startDate\` provided, \`historical\` includes disconnected clients since that date
- **Failed Clients**: Calculated separately from \`userdevice_events\` table for rejected authentications
- **Wired Filter**: When source=\`Switch\` or type=\`wired\`, \`failed\` count is always 0
- **Efficient Aggregation**: Uses SQL COUNT with CASE conditions for single-query performance

**Error Responses:**
- **400**: Invalid parameters (malformed dates, invalid enum values)
- **403**: Insufficient venue access permissions
- **404**: Organization not found
- **500**: Database errors or internal failures`,
    })
    async ClientCountForOrg(
        @param({
            name: 'id',
            in: 'path',
            description: 'orgId',
            required: true,
            schema: { type: 'integer', minimum: 1 },
        })
        orgId: number,
        @param({
            name: 'clientType',
            in: 'query',
            description: 'Client type',
            schema: { type: 'string', enum: ['all', 'wired', 'wireless'], default: 'wireless' },
        })
        clientType: string,
        @param({
            name: 'search',
            in: 'query',
            description: 'Search by name, ip address, mac, network, infra, venue, org, band, type',
            schema: { type: 'string' },
        })
        search: string,
        @param({
            name: 'timezoneOffset',
            in: 'query',
            description: 'Timezone offset of user',
            schema: { type: 'string' }
        })
        timezoneOffset: string,
        @param({
            name: 'startDate',
            in: 'query',
            description: 'Start date for data',
            schema: { type: 'string', format: 'date' }
        })
        startDate: string,
        @param({
            name: 'children',
            in: 'query',
            description: 'Set if child organizations should be included or not',
            schema: { type: 'boolean', default: false }
        })
        children: boolean,
        @param({
            name: 'columns',
            in: 'query',
            description: 'List of columns with comma seperated [Name, IP Address, Network, Organization, Infrastructure, Venue, VLAN, Band, Channel, Connected, RSSI, Download, Upload, Failure Reason, Identity, AAA Reply]',
            schema: { type: 'string' },
        })
        columns: string,
        @param({
            name: 'source',
            in: 'query',
            description: 'Client source',
            schema: { type: 'string', enum: ['AP', 'Switch'] },
        })
        source: string,
        @param({
            name: 'type',
            in: 'query',
            description: 'Client type',
            schema: { type: 'string', enum: ['wired', 'wireless'] },
        })
        type: string,
        @param({
            name: 'band',
            in: 'query',
            description: 'Band must be comma seperated',
            schema: { type: 'string', maxLength: 100 }
        })
        band: string,
        @param({
            name: 'orgIds',
            in: 'query',
            description: 'Org Ids must be comma seperated',
            schema: { type: 'string', maxLength: 100 }
        })
        orgIds: string,
        @param({
            name: 'venueIds',
            in: 'query',
            description: 'Venue Ids must be comma seperated',
            schema: { type: 'string', maxLength: 100 }
        })
        venueIds: string,
        @param({
            name: 'infraIds',
            in: 'query',
            description: 'Infra Ids must be comma seperated',
            schema: { type: 'string', maxLength: 1000 }
        })
        infraIds: string,
        @param({
            name: 'ssid',
            in: 'query',
            description: 'ssid must be comma seperated',
            schema: { type: 'string', maxLength: 100 }
        })
        ssid: string,
        @param({
            name: 'failureReason',
            in: 'query',
            description: 'failure reason must be comma seperated (1,2,3)',
            schema: { type: 'string', maxLength: 100 }
        })
        failureReason: string
    ): Promise<any | null> {
        try {
            search = search ? search.trim().toLowerCase() : search
            children = children ? children : false

            startDate = startDate ? startDate : moment().utc().format()
            let result = Util.processDate(startDate, startDate, parseInt(timezoneOffset) || 0)
            startDate = result.startDate
            let endDate = result.endDate

            const orgRes = await this.organizationRepository.findOne({ where: { orgId: orgId, isActive: true } });
            if (!orgRes) {
                this.error(`ClientCountForOrg: orgID: ${orgId} Error: ${ErrorMessage.ORGANIZATION_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.ORGANIZATION_NOT_FOUND,
                    ErrorCode.ORGANIZATION_NOT_FOUND,
                )
            }

            const validateOrg = await this.orgUtil.verifyParent(orgId);
            
            let checkVenue: boolean = true

            try {
                this.orgUtil.verifyVenueLevel({ sessionId: orgId })
            } catch (e) {
                if (this.currentUser.permissionId != orgId) throw e
                checkVenue = false
            }

            var orglistQuery, getClientsQuery, getRejectedClientsQuery, switchesjsonQuery, ssidQuery, vlanQuery, infraNameQuery, switchesjoinQuery, rejectedstatusQuery1, rejectedstatusQuery2, rejectedorderQuery, clientTypeQuery,
                bandQuery1, bandQuery2, channelQuery1, channelQuery2, rssiQuery, ipaddressQuery, connectedQuery, venueQuery, nameQuery, bandfilterQuery, whereQuery, venuefilterQuery, infrafilterQuery, networkfilterQuery, venuefilterQuery1, infrafilterQuery1,
                sourcefilterQuery, allowedVenueListQuery, restrictedVenueListQuery, venuejoinQuery, typeQuery, infraNameQuery1, vlanQuery1, ssidQuery1, venuejoinQuery1, connectedQuery1, failureReasonQuery, failurefilterQuery, 
                orgQuery, orgjoinQuery, orgjoinQuery1, orgfilterQuery, orgfilterQuery1, aaaReplyQuery, identityQuery;
            var nameColumn, ipaddressColumn, venueColumn, bandColumn, channelColumn, connectedColumn, rssiColumn, failureReasonColumn, organizationColumn, aaaReplyColumn, identityColumn;

            orglistQuery = getClientsQuery = getRejectedClientsQuery = switchesjsonQuery = ssidQuery = vlanQuery = infraNameQuery = switchesjoinQuery = rejectedstatusQuery1 = rejectedstatusQuery2 = rejectedorderQuery = clientTypeQuery =
                bandQuery1 = bandQuery2 = channelQuery1 = channelQuery2 = rssiQuery = ipaddressQuery = connectedQuery = venueQuery = nameQuery = bandfilterQuery = whereQuery = venuefilterQuery = infrafilterQuery = networkfilterQuery = venuefilterQuery1 = infrafilterQuery1 =
                sourcefilterQuery = allowedVenueListQuery = restrictedVenueListQuery = venuejoinQuery = typeQuery = infraNameQuery1 = vlanQuery1 = ssidQuery1 = venuejoinQuery1 = connectedQuery1 = failureReasonQuery = failurefilterQuery = 
                orgQuery = orgjoinQuery = orgjoinQuery1 = orgfilterQuery = orgfilterQuery1 = aaaReplyQuery = identityQuery = '';
            nameColumn = ipaddressColumn = venueColumn = bandColumn = channelColumn = connectedColumn = rssiColumn = failureReasonColumn = organizationColumn = aaaReplyColumn = identityColumn = true;
            var where = false;
            var where1 = false;
            var where2 = false;
            var whereQuery1 = ``;
            var whereQuery2 = ``;
            var macQueryType1;
            var macQueryType2;

            if (children) {
                orglistQuery = `org_list as (
                        select unnest(children) as org_id from public."Organization" where org_id = ${orgId} and is_active = true
                        union select ${orgId} as org_id),`

                // rejectedstatusQuery1 = `userdevice_status = 'rejected'`
                // rejectedstatusQuery2 = `"userdeviceStatus" = 'rejected'`
            } else {
                orglistQuery = ` org_list as ( select ${orgId} as org_id ),`
                // rejectedstatusQuery2 = ` ("userdeviceStatus" = 'rejected' or "userdeviceStatus" = 'custom')`
                // rejectedstatusQuery1 = `(userdevice_status = 'rejected' or userdevice_status = 'custom')`
                // rejectedorderQuery = `ORDER BY userdevice_events.mac, userdevice_events.device_serial, userdevice_events.event_type, timestamp DESC`
            }

            rejectedstatusQuery2 = ` ("userdeviceStatus" = 'rejected' or "userdeviceStatus" = 'custom')`
            rejectedstatusQuery1 = `(userdevice_status = 'rejected' or userdevice_status = 'custom')`
            rejectedorderQuery = `ORDER BY userdevice_events.mac, userdevice_events.device_serial, userdevice_events.event_type, timestamp DESC`

            if (clientType == 'wired' || clientType == 'wireless') {
                typeQuery = `and "clientType" = '${clientType}'`
            }

            if (search) {
                var macSearch = search;
                if (macSearch.includes('\'')) {
                    macSearch = macSearch.replace(/'/g, "");
                }
                macQueryType1 = macSearch.match(/.{1,2}/g)!.join(':');
                macQueryType2 = macSearch.split('').reduce((acc: any, char: any, index: any) => (index % 2 === 0 ? acc + char : acc + ':' + char), '');
                if (search?.includes('\'')) {
                    search = search.replace(/'/g, "''");
                }
            }

            if (search || clientType == 'all' || clientType == 'wired' || clientType == 'wireless') {

                switchesjsonQuery = (!search) ? `switches as (
				select mac, org_id, switches as updated_switches from device_realtime_clients_new
				where switches is not null and org_id in (select org_id from org_list)
			    ),`
                : `
                switches as (select * from (SELECT device_realtime_clients_new.mac,device_realtime_clients_new.org_id, jsonb_agg(
                    jsonb_set(
                        switch, 
                        '{name}', 
                        to_jsonb(infras.infra_display_name)::jsonb
                    )
                ) AS updated_switches
                FROM device_realtime_clients_new,
                     LATERAL jsonb_array_elements(switches) AS switch,
                     infra_status AS infras
                WHERE (switch->>'infra_id')::int = infras.infra_item_id and org_id in (select org_id from org_list)
                GROUP BY device_realtime_clients_new.mac, device_realtime_clients_new.org_id
                ) AS subquery),`

                ssidQuery1 = `coalesce(userdevice_events.ssid,'-') as ssid,`
                ssidQuery = `case when connected_devices.client_type = 'wired' and infra_status.infra_category = 1 then connected_devices.port
                when connected_devices.client_type = 'wireless' and infra_status.infra_category = 1 then connected_devices.ssid
                when infra_status.infra_category = 2 and jsonb_array_length(switches.updated_switches) = 1 then (switches.updated_switches->0->>'port')::text
                else coalesce(connected_devices.ssid,'-') end as ssid,`

                vlanQuery1 = `null as "vlanId",`
                vlanQuery = `case when connected_devices.infra_id = -1 and  connected_devices.switches IS NOT NULL 
                AND jsonb_typeof(connected_devices.switches) = 'array' and jsonb_array_length(connected_devices.switches) > 1 then null 
                when connected_devices.infra_id = -1 and  connected_devices.switches IS NOT NULL 
                AND jsonb_typeof(connected_devices.switches) = 'array' and jsonb_array_length(connected_devices.switches) = 1 then ((switches.updated_switches->0->>'vlan')::json->>0)::int
                else connected_devices.vlan_id end as "vlanId",`

                infraNameQuery1 = `coalesce(infra_status.infra_display_name,'-') as "infraName",`
                infraNameQuery = search ? `case when connected_devices.infra_id = -1 then (switches.updated_switches->0->>'name')::text
                              else coalesce(infra_status.infra_display_name,'-') end as "infraName",` : `coalesce(infra_status.infra_display_name,'-') as "infraName",`

                switchesjoinQuery = `left join switches on(connected_devices.mac = switches.mac and connected_devices.org_id = switches.org_id)`

            }

            if (columns) {
                if (!columns?.includes('Name')) { nameColumn = false; }
                if (!columns?.includes('IP Address')) { ipaddressColumn = false }
                if (!columns?.includes('Infrastructure')) { infraNameQuery = ''; infraNameQuery1 = '' }
                if (!columns?.includes('Network')) { ssidQuery = ''; ssidQuery1 = '' }
                if (!columns?.includes('Venue')) { venueColumn = false }
                if (!columns?.includes('Organization')) { organizationColumn = false }
                if (!columns?.includes('VLAN')) { vlanQuery = ''; vlanQuery1 = '' }
                if (!columns?.includes('Band')) { bandColumn = false }
                if (!columns?.includes('Channel')) { channelColumn = false }
                if (!columns?.includes('Connected')) { connectedColumn = false }
                if (!columns?.includes('RSSI')) { rssiColumn = false }
                if (!columns?.includes('Failure Reason')) { failureReasonColumn = false }
                if (!columns?.includes('AAA Reply')) { aaaReplyColumn = false }
                if (!columns?.includes('Identity')) { identityColumn = false }
            }

            if (clientType == 'all' || clientType == 'wired' || clientType == 'wireless') {
                if (type) {
                    clientTypeQuery = `where connected_devices.client_type = '${type}' `
                    where = true;
                }

                if (source) {
                    if (where) { whereQuery = 'and' } else { whereQuery = 'where'; where = true; }
                    if (source == 'AP') { sourcefilterQuery = `${whereQuery} connected_devices.infra_id != -1 ` }
                    else if (source == 'Switch') { sourcefilterQuery = `${whereQuery} connected_devices.infra_id = -1 ` }
                }

                var requiredBand: any = Util.toArray(band, false)
                if (requiredBand?.length) {
                    bandColumn = true;
                    if (where1) { whereQuery1 = 'and' } else { whereQuery1 = 'where'; where1 = true; }
                    bandfilterQuery = `${whereQuery1} band in(${requiredBand.map((it: any) => `UPPER('${it}')`).join(',')})`;
                }

                var requiredOrgs: any = Util.toArray(orgIds)
                if (requiredOrgs?.length) {
                    if (where) { whereQuery = 'and' } else { whereQuery = 'where'; where = true; }
                    orgfilterQuery = `${whereQuery} connected_devices.org_id in(${requiredOrgs.join(',')})`
                    orgfilterQuery1 = `and (userdevice_events.org_id)::int in(${requiredOrgs.join(',')})`
                }

                var requiredVenues: any = Util.toArray(venueIds)
                if (requiredVenues?.length) {
                    if (where) { whereQuery = 'and' } else { whereQuery = 'where'; where = true; }
                    venuefilterQuery = `${whereQuery} connected_devices.venue_id in(${requiredVenues.join(',')})`
                    if (where2) { whereQuery2 = 'and' } else { whereQuery2 = 'where'; where2 = true; }
                    venuefilterQuery1 = `and (userdevice_events.venue_id)::int in(${requiredVenues.join(',')})`
                }

                var requiredInfras: any = Util.toArray(infraIds)
                if (requiredInfras?.length) {
                    if (where) { whereQuery = 'and' } else { whereQuery = 'where'; where = true; }
                    infrafilterQuery = `${whereQuery} (connected_devices.infra_id in(${requiredInfras.join(',')})`
                    infrafilterQuery = ` ${infrafilterQuery} or `
                    for (let i = 0; i < requiredInfras?.length; i++) {
                        if (i == requiredInfras?.length - 1) {
                            var query = `connected_devices.switches @> '[{"infra_id": ${requiredInfras[i]}}]'`
                        } else {
                            var query = `connected_devices.switches @> '[{"infra_id": ${requiredInfras[i]}}]' or `
                        }
                        infrafilterQuery = infrafilterQuery + query;
                    }
                    infrafilterQuery = `${infrafilterQuery})`

                    if (where2) { whereQuery2 = 'and' } else { whereQuery2 = 'where'; where2 = true; }
                    infrafilterQuery1 = `and (userdevice_events.infra_id)::int in(${requiredInfras.join(',')})`
                }

                var requiredNetworks: any = Util.toArray(ssid, false)
                if (requiredNetworks?.length) {
                    ssidQuery1 = `coalesce(userdevice_events.ssid,'-') as ssid,`
                    ssidQuery = `case when connected_devices.client_type = 'wired' and infra_status.infra_category = 1 then connected_devices.port
                    when connected_devices.client_type = 'wireless' and infra_status.infra_category = 1 then connected_devices.ssid
                    when infra_status.infra_category = 2 and jsonb_array_length(switches.updated_switches) = 1 then (switches.updated_switches->0->>'port')::text
                    else coalesce(connected_devices.ssid,'-') end as ssid,`
                    if (where1) { whereQuery1 = 'and' } else { whereQuery1 = 'where'; where1 = true; }
                    networkfilterQuery = `${whereQuery1} ssid in(${requiredNetworks.map((it: any) => `'${it}'`).join(',')})`
                }

                var requiredFailureEvent: any = Util.toArray(failureReason, true)
                if (requiredFailureEvent?.length) {
                    requiredFailureEvent = requiredFailureEvent.map((it: any) => {
                        if (it == 1) it = `'client.key-mismatch'`
                        else if (it == 3) it = `'aaa-rejected'`
                        else if (it == 2) it = `'aaa-no-response'`
                        return it;
                    });
                    failurefilterQuery = `and event_type in (${requiredFailureEvent.join(',')})`
                }
            }


            if (this.currentUser.permissionId == orgId && (this.currentUser.allVenues == false) || checkVenue == false) {
                let allowedVenues = this.currentUser.venues
                let permittedVenues: any = []
                allowedVenues?.map((ele: any) => {
                    if (!ele.permissions.length || ele.permissions.includes("1:device") || ele.permissions.includes("4:device")) {
                        permittedVenues.push(ele.venueId)
                    }
                })
                if (permittedVenues.length) {
                    let allowedVenueList = permittedVenues.join(',')
                    allowedVenueListQuery = `and venue_id in (${allowedVenueList})`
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
                restrictedVenueListQuery = restrictedVenues.length ? `and venue_id not in (${restrictedVenues.join(',')})` : ''
            }

            if (rssiColumn) { rssiQuery = `connected_devices.rssi, ` }
            if (nameColumn) {
                nameQuery = `case when userdevice_lookup.client_name is not null then userdevice_lookup.client_name 
                                           else vendor end as "clientName",` }
            if (channelColumn) {
                channelQuery2 = `userdevice_events.channel as channel, `
                channelQuery1 = `connected_devices.channel as channel, `
            }
            if (bandColumn) {
                bandQuery2 = `coalesce(userdevice_events.band,'-') as band,`
                bandQuery1 = `coalesce(connected_devices.band,'-') as band,`
            }
            if (ipaddressColumn) {
                ipaddressQuery = ` case when connected_devices.userdevice_status = 'connected' and connected_devices.infra_id != -1 then connected_devices.ipv4_addresses else null end as "ipv4Address", 
                                   case when connected_devices.userdevice_status = 'connected' and connected_devices.infra_id != -1 then connected_devices.ipv6_addresses else null end as "ipv6Address", 
                                   case when connected_devices.userdevice_status = 'connected' and connected_devices.infra_id != -1 then connected_devices.ip_address_ts else null end as "ipAddressAt",`
            }
            if (connectedColumn) {
                connectedQuery = `coalesce(connected_devices.connected_time,0) as "connectedTime",`
                connectedQuery1 = `coalesce(userdevice_events.connected_time,0) as "connectedTime",`
            }
            if (venueColumn) {
                venueQuery = `coalesce(venues.name,'-') as "venueName",`
                venuejoinQuery = `left join (select name, venue_id from "Venue") venues on(connected_devices.venue_id = venues.venue_id)`
                venuejoinQuery1 = `left join (select name, venue_id from "Venue") venues on(userdevice_events.venue_id = venues.venue_id)`
            }
            if (organizationColumn) {
                orgQuery = `coalesce(org.display_name,'-') as "orgName",`
                orgjoinQuery = `left join "Organization" org on(connected_devices.org_id = org.org_id)`
                orgjoinQuery1= `left join "Organization" org on(userdevice_events.org_id = org.org_id)`
            }
            if (aaaReplyColumn || failureReasonColumn) {
                aaaReplyQuery = `aaa_replymsg as "aaaReplyMessage",`
            }
            if (identityColumn) {
                identityQuery = `aaa_username as "aaaUsername",`
            }
            if (failureReasonColumn) {
                failureReasonQuery = `aaa_server as "aaaServer",
                aaa_port as "aaaPort",
                aaa_rtt as "aaaRTT",
                ${!identityColumn ? `aaa_username as "aaaUsername",` : ''}
                case when event_type = 'client.key-mismatch' then 1
                when event_type = 'aaa-no-response' then 2
                when event_type = 'aaa-rejected' then 3
                end as "failureReason",`
            }

            let search1: any = search;
            const searchQuery: string = search ? ` ${where1 ? `and` : `where`} (
                ${ipaddressColumn ? `"ipv4Address"[1] ilike '%${search}%' or` : ``}
                ${ipaddressColumn ? `"ipv6Address"[1] ilike '%${search}%' or` : ``} 
                ${ssidQuery != '' ? ('ethernet').includes(search?.replace(/\d+/g, '')?.trim()) ? `ssid ilike '%Ethernet${search1.match(/(\d+)/) ? search1?.match(/(\d+)/)[0] - 1 : ``}%' or ssid ilike '%${search}%' or` : `ssid ilike '%${search}%' or` : ``}
                ${venueColumn ? `"venueName" ilike '%${search}%' or` : ``}
                ${organizationColumn ? `"orgName" ilike '%${search}%' or` : ``}
                ${infraNameQuery != '' ? `"infraName" ilike '%${search}%' or` : ``}
                ${bandColumn ? `band ilike '%${search}%' or` : ``}
                ${nameColumn ? `"clientName" ilike '%${search}%' or` : ``}
                ${rssiColumn ? `(rssi)::text ilike '%${search}%' or` : ``}
                ${channelColumn ? `channel ilike '%${search}%' or` : ``}
                ${vlanQuery != '' ? `("vlanId")::text ilike '%${search}%' or` : ``}
                ${identityColumn ? `"aaaUsername" ilike '%${search}%' or` : ''}
                "clientType" ilike '%${search}%' or 
                vendor ilike '%${search}%' or 
                "clientMac" ilike '%${search}%' or
                "clientMac" ilike '%${macQueryType1}%' or
                "clientMac" ilike '%${macQueryType2}%'
            )` : ''

            const searchRejectedUEQuery: string = search ? ` and (
                ${ssidQuery1 != '' ? `ssid ilike '%${search}%' or` : ``}
                ${venueColumn ? `"venueName" ilike '%${search}%' or` : ``}
                ${organizationColumn ? `"orgName" ilike '%${search}%' or` : ``}
                ${infraNameQuery1 != '' ? `"infraName" ilike '%${search}%' or` : ``}
                ${bandColumn ? `band ilike '%${search}%' or` : ``} 
                ${nameColumn ? `"clientName" ilike '%${search}%' or` : ``}
                ${channelColumn ? `channel ilike '%${search}%' or` : ``}
                ${vlanQuery1 != '' ? `("vlanId")::text ilike '%${search}%' or` : ``}
                ${failureReasonColumn && 'no response from aaa server'.includes(search) ? `"failureReason" = 2 or` : ``} 
                ${failureReasonColumn && 'rejected by aaa server'.includes(search) ? `"failureReason" = 3 or` : ``} 
                ${failureReasonColumn && 'key mismatch'.includes(search) ? `"failureReason" = 1 or` : ``} 
                ${failureReasonColumn ? `"aaaServer" ilike '%${search}%' or ("aaaPort")::text ilike '%${search}%' or ("aaaRTT")::text ilike '%${search}%' or "aaaUsername" ilike '%${search}%' or "aaaReplyMessage" ilike '%${search}%' or` : ``}
                ${aaaReplyColumn ? `"aaaReplyMessage" ilike '%${search}%' or` : ''}
                ${identityColumn ? `"aaaUsername" ilike '%${search}%' or` : ''}
                "clientType" ilike '%${search}%' or 
                "clientMac" ilike '%${search}%' or
                "clientMac" ilike '%${macQueryType1}%' or
                "clientMac" ilike '%${macQueryType2}%'
            )` : ''


            getClientsQuery = `with 
                ${orglistQuery}
                infra_status as (
                select mac_address, infra_item_id, infra_display_name, infra_category from public."Infrastructure" where org_id in (
                select org_id from org_list) ${allowedVenueListQuery} ${restrictedVenueListQuery} and is_active = true ${requiredVenues?.length ? `and venue_id in(${requiredVenues.join(',')})` : ``}
                ),
                ${switchesjsonQuery}
                clients as (select * from(select
                    connected_devices.userdevice_status as "userdeviceStatus", 
                    connected_devices.vendor,
                    case when connected_devices.client_type is not null then connected_devices.client_type
                    else 'wireless' end as "clientType",
                    connected_devices.timestamp as "lastReportedTime",
                    ${bandQuery1}
                    ${channelQuery1}
                    ${ipaddressQuery}
                    ${rssiQuery}
                    ${ssidQuery}
                    ${vlanQuery}
                    ${infraNameQuery}
                    ${connectedQuery}
                    ${venueQuery}
                    ${orgQuery}
                    ${nameQuery}
                    ${identityQuery}
                    connected_devices.mac as "clientMac"
                    from device_realtime_clients_new connected_devices inner join infra_status on(
                    connected_devices.device_serial = infra_status.mac_address 
                    )  
                    ${switchesjoinQuery}
                    ${venuejoinQuery}
                    ${orgjoinQuery}
                    left join userdevice_lookup on (
                    userdevice_lookup.mac = connected_devices.mac and
                    userdevice_lookup.org_id  = connected_devices.org_id
                    ) ${clientTypeQuery} ${sourcefilterQuery} ${orgfilterQuery} ${venuefilterQuery} ${infrafilterQuery} ${where ? `and` : `where`} connected_devices.org_id in (select org_id from org_list)
                     and (userdevice_status != 'disconnected' or (userdevice_status = 'disconnected' and connected_devices.timestamp >= '${startDate}'))
                ) as data)
                select
				count(case when "userdeviceStatus" = 'connected' ${typeQuery} then 1 end)::integer as "connected",
				count(case when ("userdeviceStatus" = 'disconnected' and "lastReportedTime" >= '${startDate}' 
                and "lastReportedTime" <= '${endDate}') ${typeQuery} then 1 end)::integer as "historical",
				count(case when "clientType" = 'wired' and "userdeviceStatus" = 'connected' then 1 end)::integer as "wired",
				count(case when "clientType" = 'wireless' and "userdeviceStatus" = 'connected' then 1 end)::integer as "wireless"
				from clients 
                ${bandfilterQuery} ${networkfilterQuery} ${searchQuery}
                `

            getRejectedClientsQuery = `with 
                ${orglistQuery}
                infra_status as (
                select mac_address, infra_item_id,infra_display_name from public."Infrastructure" where org_id in (
                select org_id from org_list) ${allowedVenueListQuery} ${restrictedVenueListQuery} and is_active = true ${requiredVenues?.length ? `and venue_id in(${requiredVenues.join(',')})` : ``}
                ),
                clients as (select * from (
                    select distinct on (userdevice_events.mac, userdevice_events.device_serial, userdevice_events.event_type) 
                    userdevice_events.mac as "clientMac", 
                    coalesce(userdevice_events.vendor,'-') as vendor,
                    userdevice_events.network_id as "networkId",
                    userdevice_events.timestamp as "triedAt",
                    'wireless' as "clientType",
                    ${bandQuery2}
                    ${channelQuery2}
                    ${ssidQuery1}
                    ${vlanQuery1}
                    ${infraNameQuery1}
                    ${connectedQuery1}
                    ${venueQuery}
                    ${orgQuery}
                    ${nameQuery}
                    ${failureReasonQuery}
                    ${aaaReplyQuery}
                    ${identityQuery}
                    userdevice_events.userdevice_status as "userdeviceStatus"
                    from infra_status inner join userdevice_events on (
                    userdevice_events.device_serial = infra_status.mac_address 
                    and userdevice_events.timestamp >= '${startDate}' 
                    and userdevice_events.timestamp <= '${endDate}' 
                    and ${rejectedstatusQuery1}
                    )
                    left join userdevice_lookup on (
                    userdevice_lookup.mac = userdevice_events.mac and
                    userdevice_lookup.org_id = userdevice_events.org_id
                    ) ${venuejoinQuery1} ${orgjoinQuery1}
                    where userdevice_events.org_id in (select org_id from org_list)
                    ${orgfilterQuery1}
                    ${venuefilterQuery1} 
                    ${infrafilterQuery1}
                    ${failurefilterQuery}
                    ${rejectedorderQuery}
                ) as rejected_devices 
                where ${rejectedstatusQuery2} ${searchRejectedUEQuery})
                select count(*)::int as rejected from clients ${bandfilterQuery} ${networkfilterQuery}`

            //console.log(getClientsQuery)
            //console.log(getRejectedClientsQuery)
            let [otherClients, rejectedClients] = await Promise.all([
                this.DataSource.execute(getClientsQuery),
                (type == 'wired' || clientType == 'wired' || source == 'Switch') ? [{ "rejected": 0 }] : this.DataSource.execute(getRejectedClientsQuery)
            ]);

            let clientCountResponse = {
                "all": otherClients[0] ? otherClients[0]?.wired + otherClients[0]?.wireless : 0,
                "connected": otherClients[0] ? otherClients[0]?.connected : 0,
                "historical": otherClients[0] ? otherClients[0]?.historical : 0,
                "wired": otherClients[0] ? otherClients[0]?.wired : 0,
                "wireless": otherClients[0] ? otherClients[0]?.wireless : 0,
                "failed": rejectedClients[0] ? rejectedClients[0]?.rejected : 0
            }

            return clientCountResponse;
        } catch (error) {
            this.error(`ClientCountForOrg orgID: ${orgId} includesChildren: ${children} Error: `,error)
            Util.throwInternalError(error)
        }
    }

    //  Venue Client details API
    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.DEVICE.VIEW], checkForVenue: true } })
    @get('/userdevice/venue/{id}/clients1', {
        responses: {
            '200': {
                description: 'Client list retrieved successfully',
                content: {
                    'application/json': {
                        schema: {
                            title: 'VenueUserdeviceList',
                            description: 'Paginated client device list for venue',
                            type: 'array',
                            items: {
                                type: 'object',
                                properties: clientListProperty
                            }
                        },
                    },
                }
            }
        },
        summary: "Retrieve paginated client devices for venue",
        description: `Returns a paginated, filterable, and sortable list of client devices connected to infrastructure within the specified venue. Optionally includes clients from child/sub-venues when \`children\` parameter is enabled.

**Purpose:**
Provides venue-scoped client device visibility for network administrators managing specific locations, with support for hierarchical venue structures.

**Key Validations:**
- Venue with specified \`id\` must exist and be active
- User must have access permissions for the venue
- When \`children=true\`, validates access to all child venues
- MAC address format validation in search queries
- Date range validation for \`startDate\` parameter

**Required Fields:**
- \`id\` (path): Venue ID

**Path Parameters:**
- \`id\` (integer, minimum 1): Venue ID to retrieve clients for

**Query Parameters:**
- \`order\` (string, optional): Sorting order - \`DESC\` or \`ASC\`
- \`orderBy\` (string, optional): Sort field - Name, IP Address, Mac, Band, Channel, Network, Infrastructure, Connected, Tried At, Failure Reason, VLAN, RSSI, Download, Upload, Identity, AAA Reply
- \`search\` (string, optional): Full-text search across name, IP, MAC, network, infra, venue, band, type
- \`offset\` (integer, default 0): Pagination offset
- \`limit\` (integer, default 25, max 1000): Records per page
- \`timezoneOffset\` (string, optional): Timezone offset in minutes
- \`startDate\` (string, optional, format: date): Historical data cutoff
- \`clientStatus\` (string, optional, enum: \`connected\`, \`disconnected\`, \`rejected\`, default \`connected\`)
- \`clientType\` (string, optional, enum: \`all\`, \`wired\`, \`wireless\`, default \`wireless\`)
- \`children\` (boolean, optional, default false): Include clients from child venues
- \`columns\` (string, optional): Comma-separated column list
- \`source\` (string, optional, enum: \`AP\`, \`Switch\`)
- \`type\` (string, optional, enum: \`wired\`, \`wireless\`)
- \`band\` (string, optional, maxLength 100): Comma-separated band filters
- \`venueIds\` (string, optional, maxLength 100): Additional venue IDs to include
- \`infraIds\` (string, optional, maxLength 100): Comma-separated infrastructure IDs
- \`ssid\` (string, optional, maxLength 100): Comma-separated SSID filters
- \`failureReason\` (string, optional, maxLength 100): Comma-separated failure codes (1,2,3)

**Auto-populated Fields:**
- \`clientType\`: Defaults to \`wireless\` if not in source data
- Child venue IDs automatically gathered when \`children=true\`

**Behavior:**
- **Hierarchical Venues**: When \`children=true\`, recursively includes all descendant venues
- **Venue Access Control**: Filters results based on user's allowed/restricted venue list
- **Column Selection**: Returns only requested columns when \`columns\` parameter provided
- **Search Flexibility**: Supports MAC address with colons or dashes
- **Historical Data**: Includes disconnected clients within \`startDate\` range
- **Failed Clients**: Rejected authentication attempts included from \`userdevice_events\` table

**Error Responses:**
- **400**: Invalid parameters (malformed dates, invalid enums, length exceeded)
- **403**: Insufficient venue access permissions
- **404**: Venue not found or inactive
- **500**: Database query errors or processing failures`,
    })
    async ClientsForVenue(
        @param({
            name: 'id',
            in: 'path',
            description: 'venueId',
            required: true,
            schema: { type: 'integer', minimum: 1 },
        })
        venueId: number,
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
            schema: { type: 'string', enum: ['Name', 'Organization', 'Infrastructure', 'Venue', 'Mac', 'Band', 'Channel', 'Network', 'Connected', 'Tried At', 'Failure Reason', 'VLAN', 'RSSI', 'Identity', 'AAA Reply'] },
        })
        orderBy: string,
        @param({
            name: 'children',
            in: 'query',
            description: 'Set if sub venues should be included or not',
            schema: { type: 'boolean', default: false }
        })
        children: boolean,
        @param({
            name: 'search',
            in: 'query',
            description: 'Search by name, ip address, mac, network, infra, venue, band, type',
            schema: { type: 'string' },
        })
        search: string,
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
            name: 'startDate',
            in: 'query',
            description: 'Start date for data',
            schema: { type: 'string', format: 'date' }
        })
        startDate: string,
        @param({
            name: 'clientStatus',
            in: 'query',
            description: 'Client status',
            schema: { type: 'string', enum: ['connected', 'disconnected', 'rejected'], default: 'connected' },
        })
        clientStatus: string,
        @param({
            name: 'clientType',
            in: 'query',
            description: 'Client type',
            schema: { type: 'string', enum: ['all', 'wired', 'wireless'], default: 'wireless' },
        })
        clientType: string,
        @param({
            name: 'columns',
            in: 'query',
            description: 'List of columns with comma seperated [Name, IP Address, Network, Organization, Infrastructure, Venue, VLAN, Band, Channel, Connected, RSSI, Download, Upload, Tried At, Failure Reason, Identity, AAA Reply]',
            schema: { type: 'string' },
        })
        columns: string,
        @param({
            name: 'source',
            in: 'query',
            description: 'Client source',
            schema: { type: 'string', enum: ['AP', 'Switch'] },
        })
        source: string,
        @param({
            name: 'type',
            in: 'query',
            description: 'Client type',
            schema: { type: 'string', enum: ['wired', 'wireless'] },
        })
        type: string,
        @param({
            name: 'band',
            in: 'query',
            description: 'Band must be comma seperated',
            schema: { type: 'string', maxLength: 100 }
        })
        band: string,
        @param({
            name: 'venueIds',
            in: 'query',
            description: 'Venue Ids must be comma seperated',
            schema: { type: 'string', maxLength: 100 }
        })
        venueIds: string,
        @param({
            name: 'infraIds',
            in: 'query',
            description: 'Infra Ids must be comma seperated',
            schema: { type: 'string', maxLength: 100 }
        })
        infraIds: string,
        @param({
            name: 'ssid',
            in: 'query',
            description: 'ssid must be comma seperated',
            schema: { type: 'string', maxLength: 100 }
        })
        ssid: string,
        @param({
            name: 'failureReason',
            in: 'query',
            description: 'failure reason must be comma seperated (1,2,3)',
            schema: { type: 'string', maxLength: 100 }
        })
        failureReason: string
    ): Promise<any | null> {
        try {
            offset = offset ? offset : offsetProperty.schema.default;
            limit = limit ? limit : limitProperty.schema.default;
            orderBy = orderBy ? orderBy : `"clientMac"`;
            order = order ? order : 'ASC';
            search = search ? search.trim().toLowerCase() : search
            clientStatus = clientStatus ? clientStatus : 'connected'
            children = children ? children : false

            startDate = startDate ? startDate : moment().utc().format()
            let result = Util.processDate(startDate, startDate, parseInt(timezoneOffset) || 0)
            let result1 = Util.processDatewithGraph(startDate, startDate, parseInt(timezoneOffset) || 0, true)

            startDate = result.startDate
            let endDate = result.endDate

            let trafficStartDate = result1.startDate
            let trafficEndDate = result1.endDate

            const venueRes = await this.venueRepository.findOne({
                where: { venueId: venueId, isActive: true },
            });
            if (venueRes == null) {
                this.error(`ClientsForVenue: ${venueId} Error: ${ErrorMessage.VENUE_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.VENUE_NOT_FOUND,
                    ErrorCode.VENUE_NOT_FOUND,
                )
            }

            let venueArr = [] as any;
            if(children) {
                venueArr = venueRes?.children || [];
            }
            venueArr.push(venueId);

            let orgId: any = venueRes?.orgId
            const validateOrg = await this.orgUtil.verifyParent(orgId);
            
            this.orgUtil.verifyVenueLevel({ venueId: venueId, sessionId: orgId })

            var getClientsQuery, clientstatusQuery, infrastatusQuery, switchesjsonQuery, ssidQuery, vlanQuery, infraIdQuery, infraNameQuery, switchesQuery, switchesjoinQuery, clientTypeQuery,
                bandQuery, channelQuery, rssiQuery, ipaddressQuery, connectedQuery, venueQuery, nameQuery, typeQuery, trafficQuery, bandfilterQuery, whereQuery, infrafilterQuery, networkfilterQuery, infrafilterQuery1,
                sourcefilterQuery, venuejoinQuery, failureReasonQuery, failurefilterQuery, venuefilterQuery, venuefilterQuery1, orgQuery, orgjoinQuery, aaaReplyQuery, identityQuery;
            var nameColumn, ipaddressColumn, venueColumn, bandColumn, channelColumn, connectedColumn, rssiColumn, trafficColumn, triedAtColumn, failureReasonColumn, organizationColumn, aaaReplyColumn, identityColumn;

            getClientsQuery = clientstatusQuery = infrastatusQuery = switchesjsonQuery = ssidQuery = vlanQuery = infraIdQuery = infraNameQuery = switchesQuery = switchesjoinQuery = clientTypeQuery =
                bandQuery = channelQuery = rssiQuery = ipaddressQuery = connectedQuery = venueQuery = nameQuery = typeQuery = trafficQuery = bandfilterQuery = whereQuery = infrafilterQuery = networkfilterQuery = infrafilterQuery1 =
                sourcefilterQuery = venuejoinQuery = failureReasonQuery = failurefilterQuery = venuefilterQuery = venuefilterQuery1 = orgQuery = orgjoinQuery = aaaReplyQuery = identityQuery = '';
            nameColumn = ipaddressColumn = venueColumn = bandColumn = channelColumn = connectedColumn = rssiColumn = trafficColumn = triedAtColumn = failureReasonColumn = organizationColumn = aaaReplyColumn = identityColumn = true;
            var where = false;
            var macQueryType1;
            var macQueryType2;

            if (search) {
                var macSearch = search;
                if (macSearch.includes('\'')) {
                    macSearch = macSearch.replace(/'/g, "");
                }
                macQueryType1 = macSearch.match(/.{1,2}/g)!.join(':');
                macQueryType2 = macSearch.split('').reduce((acc: any, char: any, index: any) => (index % 2 === 0 ? acc + char : acc + ':' + char), '');
                if (search?.includes('\'')) {
                    search = search.replace(/'/g, "''");
                }
            }

            if (clientStatus == 'connected') {
                clientstatusQuery = ` and connected_devices.userdevice_status = 'connected' `
                //infrastatusQuery = ` and status = 'connected' `
            } else if (clientStatus == 'disconnected') {
                clientstatusQuery = `and connected_devices.userdevice_status = 'disconnected'  `
            }


            switchesjsonQuery = 
            (clientStatus == 'connected' && clientType == 'wireless') ? `
            ,switches as (
				select mac, venue_id, switches as updated_switches from device_realtime_clients_new
				where switches is not null and userdevice_status = '${clientStatus}' and venue_id in (${venueArr.join(',')})
			)`: 
            `
            ,switches as (select * from (SELECT device_realtime_clients_new.mac,device_realtime_clients_new.venue_id, jsonb_agg(
                jsonb_set(
                    switch, 
                    '{name}', 
                    to_jsonb(infras.infra_display_name)::jsonb
                )
            ) AS updated_switches
            FROM device_realtime_clients_new,
                 LATERAL jsonb_array_elements(switches) AS switch,
                 infra_status AS infras
            WHERE (switch->>'infra_id')::int = infras.infra_item_id and venue_id in (${venueArr.join(',')})
            GROUP BY device_realtime_clients_new.mac, device_realtime_clients_new.venue_id
            ) AS subquery)`

            if (clientStatus == 'rejected') {
                ssidQuery = `coalesce(userdevice_events.ssid,'-') as ssid,`
            } else {
                ssidQuery = `case when connected_devices.client_type = 'wired' and infra_status.infra_category = 1 then connected_devices.port
                when connected_devices.client_type = 'wireless' and infra_status.infra_category = 1 then connected_devices.ssid
                when infra_status.infra_category = 2 and jsonb_array_length(switches.updated_switches) = 1 then (switches.updated_switches->0->>'port')::text
                else coalesce(connected_devices.ssid,'-') end as ssid,`
            }

            if (clientStatus == 'rejected') {
                vlanQuery = `null as "vlanId", false as radius,`
            } else {
                vlanQuery = `case when connected_devices.infra_id = -1 and  connected_devices.switches IS NOT NULL 
                AND jsonb_typeof(connected_devices.switches) = 'array' and jsonb_array_length(connected_devices.switches) > 1 then null 
                when connected_devices.infra_id = -1 and  connected_devices.switches IS NOT NULL 
                AND jsonb_typeof(connected_devices.switches) = 'array' and jsonb_array_length(connected_devices.switches) = 1 then ((switches.updated_switches->0->>'vlan')::json->>0)::int
                else connected_devices.vlan_id end as "vlanId",
                case when connected_devices.vlan_id = connected_devices.aaa_vlan_id then true else false end as radius,`
            }

            if (clientStatus == 'rejected') {
                infraIdQuery = `(userdevice_events.infra_id)::int as "infraId", infra_status.infra_category as "infraCategory",`
            } else {
                infraIdQuery = `case when connected_devices.infra_id = -1 then (switches.updated_switches->0->>'infra_id')::int
                else infra_status.infra_item_id end as "infraId", infra_status.infra_category as "infraCategory",`
            }

            if (clientStatus == 'rejected') {
                infraNameQuery = `coalesce(infra_status.infra_display_name,'-') as "infraName",`
            } else {
                infraNameQuery = `case when connected_devices.infra_id = -1 then (switches.updated_switches->0->>'name')::text
                else coalesce(infra_status.infra_display_name,'-') end as "infraName",`
            }

            if (clientStatus == 'rejected') {
                switchesQuery = `null as switches,`
            } else {
                switchesQuery = `switches.updated_switches as switches,`
            }

            switchesjoinQuery = `left join switches on(connected_devices.mac = switches.mac and connected_devices.venue_id = switches.venue_id)`

            if (clientType == 'wired') {
                clientTypeQuery = `where connected_devices.client_type = 'wired' `
                where = true;
            } else if (clientType == 'wireless') {
                clientTypeQuery = `where connected_devices.client_type = 'wireless' `
                where = true;
            }

            if (orderBy == 'Infrastructure' && columns?.includes('Infrastructure')) { orderBy = `case when "infraName" = '-' then 1 else 0 end, lower("infraName")` }
            else if (orderBy == 'Venue' && columns?.includes('Venue')) { orderBy = `case when "venueName" = '-' then 1 else 0 end, lower("venueName")` }
            else if (orderBy == 'Organization' && columns?.includes('Organization')) { orderBy = `case when "orgName" = '-' then 1 else 0 end, lower("orgName")` }
            else if (orderBy == 'Mac') { orderBy = `"clientMac"` }
            else if (orderBy == 'Name' && columns?.includes('Name')) { orderBy = `case when "clientName" is null then 1 else 0 end, lower("clientName")` }
            else if (orderBy == 'Band' && columns?.includes('Band')) { orderBy = `case when band = '-' then 1 else 0 end, band` }
            else if (orderBy == 'Channel' && columns?.includes('Channel')) { orderBy = `case when channel is null then 1 else 0 end, (channel)::int` }
            else if (orderBy == 'Network' && columns?.includes('Network')) { orderBy = `case when ssid = '-' then 1 else 0 end, regexp_replace(lower(ssid), '\\d', '', 'g') ${order}, nullif(regexp_replace(lower(ssid), '\\D', '', 'g'), '')::int` }
            else if (orderBy == 'Connected' && columns?.includes('Connected')) { orderBy = '"lastStatusAt"'; if (order == 'ASC') order = 'DESC'; else if (order == 'DESC') order = 'ASC'; }
            else if (orderBy == 'Tried At' && columns?.includes('Tried At') && clientStatus == 'rejected') { orderBy = '"triedAt"'; if (order == 'ASC') order = 'DESC'; else if (order == 'DESC') order = 'ASC'; }
            else if (orderBy == 'Failure Reason' && columns?.includes('Failure Reason') && clientStatus == 'rejected') { orderBy = '"failureReason"'; }
            else if (orderBy == 'VLAN' && columns?.includes('VLAN')) { orderBy = `case when "vlanId" is null then 1 else 0 end, "vlanId"`; }
            else if (orderBy == 'RSSI' && columns?.includes('RSSI')) { orderBy = `case when rssi is null then 1 else 0 end, rssi` }
            else if (orderBy == 'AAA Reply' && columns?.includes('AAA Reply') && clientStatus == 'rejected') { orderBy = `case when "aaaReplyMessage" is null then 1 else 0 end, lower("aaaReplyMessage")`; }
            else if (orderBy == 'Identity' && columns?.includes('Identity')) { orderBy = `case when "aaaUsername" is null then 1 else 0 end, lower("aaaUsername")`; }
            else { orderBy = `"clientMac"` }

            let defaultOrderQuery = `,"infraId" ASC`;
            if (orderBy != `"clientMac"`) {
                defaultOrderQuery = `,"clientMac" ASC` + defaultOrderQuery
            }

            if (columns) {
                if (!columns?.includes('Name')) { nameColumn = false; }
                if (!columns?.includes('IP Address')) { ipaddressColumn = false }
                if (!columns?.includes('Infrastructure')) { infraNameQuery = '' }
                if (!columns?.includes('Network')) { ssidQuery = '' }
                if (!columns?.includes('Venue')) { venueColumn = false }
                if (!columns?.includes('Organization')) { organizationColumn = false }
                if (!columns?.includes('VLAN')) { vlanQuery = '' }
                if (!columns?.includes('Band')) { bandColumn = false }
                if (!columns?.includes('Channel')) { channelColumn = false }
                if (!columns?.includes('Connected')) { connectedColumn = false }
                if (!columns?.includes('RSSI')) { rssiColumn = false }
                if (!columns?.includes('Download') && !columns?.includes('Upload')) { trafficColumn = false }
                if (!columns?.includes('Tried At') && clientStatus == 'rejected') { triedAtColumn = false }
                if (!columns?.includes('Failure Reason') && clientStatus == 'rejected') { failureReasonColumn = false }
                if (!columns?.includes('AAA Reply') && clientStatus == 'rejected') { aaaReplyColumn = false }
                if (!columns?.includes('Identity')) { identityColumn = false }
            }

            if (clientType == 'all' || clientType == 'wired' || clientType == 'wireless') {
                if (type) {
                    clientTypeQuery = `where connected_devices.client_type = '${type}' `
                    where = true;
                }

                if (source) {
                    if (where) { whereQuery = 'and' } else { whereQuery = 'where'; where = true; }
                    if (source == 'AP') { sourcefilterQuery = `${whereQuery} connected_devices.infra_id != -1 ` }
                    else if (source == 'Switch') { sourcefilterQuery = `${whereQuery} connected_devices.infra_id = -1 ` }
                }

                var requiredBand: any = Util.toArray(band, false)
                if (requiredBand?.length) {
                    bandColumn = true;
                    if (where) { whereQuery = 'and' } else { whereQuery = 'where'; where = true; }
                    bandfilterQuery = `and band in(${requiredBand.map((it: any) => `UPPER('${it}')`).join(',')})`;
                }

                var requiredVenues: any = Util.toArray(venueIds)
                if (requiredVenues?.length) {
                    if (where) { whereQuery = 'and' } else { whereQuery = 'where'; where = true; }
                    venuefilterQuery = `${whereQuery} connected_devices.venue_id in(${requiredVenues.join(',')})`
                    venuefilterQuery1 = `and (userdevice_events.venue_id)::int in(${requiredVenues.join(',')})`
                }

                var requiredInfras: any = Util.toArray(infraIds)
                if (requiredInfras?.length) {
                    if (where) { whereQuery = 'and' } else { whereQuery = 'where'; where = true; }
                    infrafilterQuery = `${whereQuery} (connected_devices.infra_id in(${requiredInfras.join(',')})`
                    infrafilterQuery = ` ${infrafilterQuery} or `
                    for (let i = 0; i < requiredInfras?.length; i++) {
                        if (i == requiredInfras?.length - 1) {
                            var query = `connected_devices.switches @> '[{"infra_id": ${requiredInfras[i]}}]'`
                        } else {
                            var query = `connected_devices.switches @> '[{"infra_id": ${requiredInfras[i]}}]' or `
                        }
                        infrafilterQuery = infrafilterQuery + query;
                    }
                    infrafilterQuery = `${infrafilterQuery}) and connected_devices.venue_id = ${venueId}`

                    infrafilterQuery1 = `and (userdevice_events.infra_id)::int in(${requiredInfras.join(',')})`
                }

                var requiredNetworks: any = Util.toArray(ssid, false)
                if (requiredNetworks?.length) {
                    if (clientStatus == 'rejected') {
                        ssidQuery = `coalesce(userdevice_events.ssid,'-') as ssid,`
                    } else {
                        ssidQuery = `case when connected_devices.client_type = 'wired' and infra_status.infra_category = 1 then connected_devices.port
                        when connected_devices.client_type = 'wireless' and infra_status.infra_category = 1 then connected_devices.ssid
                        when infra_status.infra_category = 2 and jsonb_array_length(switches.updated_switches) = 1 then (switches.updated_switches->0->>'port')::text
                        else coalesce(connected_devices.ssid,'-') end as ssid,`
                    }
                    networkfilterQuery = `and ssid in(${requiredNetworks.map((it: any) => `'${it}'`).join(',')})`
                }

                var requiredFailureEvent: any = Util.toArray(failureReason, true)
                if (requiredFailureEvent?.length) {
                    requiredFailureEvent = requiredFailureEvent.map((it: any) => {
                        if (it == 1) it = `'client.key-mismatch'`
                        else if (it == 3) it = `'aaa-rejected'`
                        else if (it == 2) it = `'aaa-no-response'`
                        return it;
                    });
                    failurefilterQuery = `and event_type in (${requiredFailureEvent.join(',')})`
                }
            }

            if (rssiColumn) {
                if (clientStatus == 'rejected') {
                    rssiQuery = `null as rssi, `
                } else {
                    rssiQuery = `connected_devices.rssi, `
                }
            }
            if (nameColumn) {
                nameQuery = `case when userdevice_lookup.client_name is not null then userdevice_lookup.client_name 
                                           else vendor end as "clientName",` }
            if (channelColumn) {
                if (clientStatus == 'rejected') {
                    channelQuery = `userdevice_events.channel as channel, `
                } else {
                    channelQuery = `connected_devices.channel as channel, `
                }
            }
            if (bandColumn) {
                if (clientStatus == 'rejected') {
                    bandQuery = `case when userdevice_events.band is not null then userdevice_events.band else '-' end as band,`
                } else {
                    bandQuery = `case when connected_devices.band is not null then connected_devices.band else '-' end as band,`
                }
            }
            if (ipaddressColumn) {
                if (clientStatus == 'rejected' || clientStatus == 'disconnected') {
                    ipaddressQuery = `null as "ipv4Address", null as "ipv6Address", null as "ipAddressAt",`
                } else if (clientStatus == 'connected') {
                    ipaddressQuery = `case when connected_devices.infra_id = -1 then null else connected_devices.ipv4_addresses end as "ipv4Address", case when connected_devices.infra_id = -1 then null else connected_devices.ipv6_addresses end as "ipv6Address", case when connected_devices.infra_id = -1 then null else connected_devices.ip_address_ts end as "ipAddressAt",`
                }
            }
            if (connectedColumn) {
                if (clientStatus == 'rejected') {
                    connectedQuery = `coalesce(userdevice_events.connected_time,0) as "connectedTime",`
                } else {
                    connectedQuery = `coalesce(connected_devices.connected_time,0) as "connectedTime", connected_devices.last_status_at as "lastStatusAt",`
                }
            }
            if (venueColumn) {
                venueQuery = `coalesce(venues.name,'-') as "venueName",`
                if (clientStatus == 'rejected') {
                    venuejoinQuery = `left join (select name, venue_id from "Venue") venues on(userdevice_events.venue_id = venues.venue_id)`
                } else {
                    venuejoinQuery = `left join (select name, venue_id from "Venue") venues on(connected_devices.venue_id = venues.venue_id)`
                }
            }
            if (organizationColumn) {
                orgQuery = `coalesce(org.display_name,'-') as "orgName",`
                if (clientStatus == 'rejected') {
                    orgjoinQuery = `left join "Organization" org on(userdevice_events.org_id = org.org_id)`
                } else {
                    orgjoinQuery = `left join "Organization" org on(connected_devices.org_id = org.org_id)`
                }
            }
            if (aaaReplyColumn || failureReasonColumn) {
               aaaReplyQuery = `aaa_replymsg as "aaaReplyMessage",`
            }
            if (identityColumn) {
                identityQuery = `aaa_username as "aaaUsername",`      
            }
            if (failureReasonColumn) {
                failureReasonQuery = `aaa_server as "aaaServer",
                aaa_port as "aaaPort",
                aaa_rtt as "aaaRTT",
                ${!identityColumn ? `aaa_username as "aaaUsername",` : ''}
                case when event_type = 'client.key-mismatch' then 1
                when event_type = 'aaa-no-response' then 2
                when event_type = 'aaa-rejected' then 3
                end as "failureReason",`
            }

            let search1: any = search
            const searchQuery: string = search ? ` and (
                ${ipaddressColumn && clientStatus == 'connected' ? `"ipv4Address"[1] ilike '%${search}%' or` : ``}
                ${ipaddressColumn && clientStatus == 'connected' ? `"ipv6Address"[1] ilike '%${search}%' or` : ``} 
                ${ssidQuery != '' ? ('ethernet').includes(search?.replace(/\d+/g, '')?.trim()) ? `ssid ilike '%Ethernet${search1.match(/(\d+)/) ? search1?.match(/(\d+)/)[0] - 1 : ``}%' or ssid ilike '%${search}%' or` : `ssid ilike '%${search}%' or` : ``}
                ${infraNameQuery != '' ? `"infraName" ilike '%${search}%' or` : ``}
                ${bandColumn ? `band ilike '%${search}%' or` : ``}
                ${nameColumn ? `"clientName" ilike '%${search}%' or` : ``}
                ${venueColumn ? `"venueName" ilike '%${search}%' or` : ``}
                ${rssiColumn ? `(rssi)::text ilike '%${search}%' or` : ``}
                ${channelColumn ? `channel ilike '%${search}%' or` : ``}
                ${vlanQuery != '' ? `("vlanId")::text ilike '%${search}%' or` : ``}
                ${identityColumn ? `"aaaUsername" ilike '%${search}%' or` : ''}
                "clientType" ilike '%${search}%' or
                vendor ilike '%${search}%' or 
                "clientMac" ilike '%${search}%' or
                "clientMac" ilike '%${macQueryType1}%' or
                "clientMac" ilike '%${macQueryType2}%'
            )` : ''

            const searchRejectedUEQuery: string = search ? ` and (
                ${ssidQuery != '' ? `ssid ilike '%${search}%' or` : ``}
                ${infraNameQuery != '' ? `"infraName" ilike '%${search}%' or` : ``}
                ${bandColumn ? `band ilike '%${search}%' or` : ``}
                ${nameColumn ? `"clientName" ilike '%${search}%' or` : ``}
                ${venueColumn ? `"venueName" ilike '%${search}%' or` : ``}
                ${channelColumn ? `channel ilike '%${search}%' or` : ``}
                ${vlanQuery != '' ? `("vlanId")::text ilike '%${search}%' or` : ``}
                ${failureReasonColumn && 'no response from aaa server'.includes(search) ? `"failureReason" = 2 or` : ``} 
                ${failureReasonColumn && 'rejected by aaa server'.includes(search) ? `"failureReason" = 3 or` : ``} 
                ${failureReasonColumn && 'key mismatch'.includes(search) ? `"failureReason" = 1 or` : ``} 
                ${failureReasonColumn ? `"aaaServer" ilike '%${search}%' or ("aaaPort")::text ilike '%${search}%' or ("aaaRTT")::text ilike '%${search}%' or "aaaUsername" ilike '%${search}%' or "aaaReplyMessage" ilike '%${search}%' or` : ``}
                ${aaaReplyColumn ? `"aaaReplyMessage" ilike '%${search}%' or` : ''}
                ${identityColumn ? `"aaaUsername" ilike '%${search}%' or` : ''}
                "clientType" ilike '%${search}%' or
                vendor ilike '%${search}%' or 
                "clientMac" ilike '%${search}%' or
                "clientMac" ilike '%${macQueryType1}%' or
                "clientMac" ilike '%${macQueryType2}%'
            )` : ''

            if (clientStatus == 'connected' || clientStatus == 'disconnected') {
                getClientsQuery = `with
                infra_status as (
                select mac_address, infra_item_id, infra_display_name, infra_category from public."Infrastructure" 
                where venue_id in (${venueArr.join(',')}) and is_active = true 
                ${infrastatusQuery} 
                )
                ${switchesjsonQuery}
                select * from(select  
                    connected_devices.userdevice_status as "userdeviceStatus", 
                    connected_devices.device_serial as "macAddress", 
                    connected_devices.network_id as "networkId",
                    connected_devices.vendor,
                    (connected_devices.venue_id)::text as "venueId",
                    (connected_devices.org_id)::text as "orgId",
                    connected_devices.timestamp as "lastReportedTime",
                    case when connected_devices.client_type is not null then connected_devices.client_type
                    else 'wireless' end as "clientType",
                    ${bandQuery}
                    ${channelQuery}
                    ${ipaddressQuery}
                    ${rssiQuery}
                    ${ssidQuery}
                    ${vlanQuery}
                    ${infraIdQuery}
                    ${infraNameQuery}
                    ${switchesQuery}
                    ${connectedQuery}
                    ${venueQuery}
                    ${orgQuery}
                    ${nameQuery}
                    ${typeQuery}
                    ${identityQuery}
                    connected_devices.mac as "clientMac"
                    from device_realtime_clients_new connected_devices inner join infra_status on(
                    connected_devices.device_serial = infra_status.mac_address 
                    ${clientstatusQuery}  
                    ${clientStatus == 'disconnected' ? `and connected_devices.timestamp >= '${startDate}' 
                    and connected_devices.timestamp <= '${endDate}'` : ``}
                    )  
                    ${switchesjoinQuery}
                    ${venuejoinQuery}
                    ${orgjoinQuery}
                    left join userdevice_lookup on (
                    userdevice_lookup.mac = connected_devices.mac and
                    userdevice_lookup.org_id = connected_devices.org_id
                    ) ${clientTypeQuery} ${sourcefilterQuery} ${venuefilterQuery} ${infrafilterQuery} ${where ? `and connected_devices.org_id = ${orgId}` : `where connected_devices.org_id = ${orgId}`} and connected_devices.venue_id in (${venueArr.join(',')})
                ) data
                where "userdeviceStatus" = '${clientStatus}' 
                ${searchQuery} ${bandfilterQuery} ${networkfilterQuery}
                order by ${orderBy} ${order} ${defaultOrderQuery}
                ${offset ? ' offset ' + offset : ''}
                ${limit ? ' limit ' + limit : ''}
                `
            } else if (clientStatus == 'rejected') {
                if (type == 'wired' || clientType == 'wired' || source == 'Switch') {
                    return []
                };

                getClientsQuery = `with
                infra_status as (
                select mac_address, infra_item_id, infra_display_name, infra_category from public."Infrastructure" 
                where venue_id in (${venueArr.join(',')}) and is_active = true 
                )
                select * from (
                    select distinct on (userdevice_events.mac, userdevice_events.device_serial, userdevice_events.event_type) 
                    userdevice_events.mac as "clientMac",  
                    userdevice_events.device_serial as "macAddress",  
                    coalesce(userdevice_events.vendor,'-') as vendor, 
                    userdevice_events.network_id as "networkId",
                    userdevice_events.venue_id as "venueId", 
                    userdevice_events.org_id as "orgId",
                    coalesce(userdevice_events.s3_status,'-') as status,
                    ${triedAtColumn ? `userdevice_events.timestamp as "triedAt",` : ``}
                    'wireless' as "clientType",
                    ${infraIdQuery} 
                    ${venueQuery}
                    ${orgQuery}
                    ${ssidQuery}
                    ${connectedQuery}
                    ${infraNameQuery}
                    ${nameQuery}
                    ${typeQuery}
                    ${switchesQuery}
                    ${bandQuery}
                    ${channelQuery}
                    ${ipaddressQuery}
                    ${rssiQuery}
                    ${vlanQuery}
                    ${failureReasonQuery}
                    ${aaaReplyQuery}
                    ${identityQuery}
                    userdevice_events.userdevice_status as "userdeviceStatus"
                    from infra_status inner join userdevice_events on (
                    userdevice_events.device_serial = infra_status.mac_address 
                    and userdevice_events.timestamp >= '${startDate}' 
                    and userdevice_events.timestamp <= '${endDate}' 
                    and (userdevice_status = 'rejected' or userdevice_status = 'custom')
                    )
                    left join userdevice_lookup on (
                    userdevice_lookup.mac = userdevice_events.mac and
                    userdevice_lookup.org_id = userdevice_events.org_id
                    ) ${venuejoinQuery} ${orgjoinQuery}
                    where userdevice_events.org_id = ${orgId} and userdevice_events.venue_id in (${venueArr.join(',')})
                    ${venuefilterQuery1}
                    ${infrafilterQuery1} 
                    ${failurefilterQuery}
                    ORDER BY userdevice_events.mac, userdevice_events.device_serial, userdevice_events.event_type, status, timestamp DESC
                ) as rejected_devices 
                where ("userdeviceStatus" = 'rejected' or "userdeviceStatus" = 'custom') 
                ${searchRejectedUEQuery} ${bandfilterQuery} ${networkfilterQuery}
                order by ${orderBy} ${order} ${defaultOrderQuery}
                ${offset ? ' offset ' + offset : ''}
                ${limit ? ' limit ' + limit : ''}`
            }

           // console.log(getClientsQuery);
            let clientDataResponse = await this.DataSource.execute(getClientsQuery);

            if((clientStatus == 'connected' && clientType == 'wireless') && clientDataResponse.length){
                clientDataResponse = await this.addNameForSwitches(clientDataResponse);
            }
            
            if (trafficColumn && clientDataResponse?.length > 0) {
                const { } = await PromisePool.withConcurrency(clientDataResponse?.length)
                    .for(clientDataResponse)
                    .process(async (client: any) => {
                        let clientMac = client.clientMac
                        let intervalInSeconds = 24 * 60 * 60
                        trafficQuery = this.clientGraphQuery.getTrafficTrendForClientForOneDay({clientMac, trafficStartDate, trafficEndDate, startDate, endDate, intervalInSeconds})

                        try {
                            let trafficRes = await this.DataSource.execute(trafficQuery);
                            client['traffic'] = Util.add30minutesToLabel(trafficRes)
                        } catch (e) {
                            client['traffic'] = [
                                {
                                    "label": new Date(startDate),
                                    "tx_bytes": 0,
                                    "rx_bytes": 0
                                },
                                {
                                    "label": new Date(endDate),
                                    "tx_bytes": 0,
                                    "rx_bytes": 0
                                }
                            ];
                        }
                    })
            }

            if (clientStatus == 'disconnected' && clientDataResponse?.length > 0) {
                var bannedPayload = {} as any;
                bannedPayload['orgId'] = orgId;
                var clientArr = [] as any;
                const { } = await PromisePool.withConcurrency(clientDataResponse?.length)
                    .for(clientDataResponse)
                    .process(async (client: any) => {
                        client['banned'] = false;
                        client['blockClientId'] = 0;
                        if (client.clientType == 'wireless') {
                            var obj = {} as any;
                            obj['macAddress'] = client.clientMac.replace(new RegExp(':', "g"), "");
                            obj['networkId'] = client.networkId;
                            clientArr.push(obj);
                        }
                    })
                bannedPayload['clients'] = clientArr;

                let bannedRes = await this.apiClient.interMicroServiceCallUsingReq({method: 'POST', url: `${process.env.NETWORK_URL}/blockClients/verify`, data: bannedPayload});
                if (bannedRes) {
                    let res = bannedRes?.data;
                    const { } = await PromisePool.withConcurrency(clientDataResponse?.length)
                        .for(clientDataResponse)
                        .process(async (client: any) => {
                            for (let i = 0; i < res?.length; i++) {
                                if (client.clientMac == res[i]?.macAddress?.match(/.{2}/g).join(':')) {
                                    client['banned'] = res[i]?.banned;
                                    client['blockClientId'] = res[i]?.blockClientId;
                                }
                            }
                        })
                }
            }
            return clientDataResponse;
        } catch (error) {
            this.error(`ClientsForVenue venueId: ${venueId} Error: `,error)
            Util.throwInternalError(error)
        }
    }

    //  Venue Client count API
    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.DEVICE.VIEW], checkForVenue: true } })
    @get('/userdevice/venue/{id}/clients1/count', {
        responses: {
            '200': {
                description: 'Client counts retrieved successfully',
                content: {
                    'application/json': {
                        schema: {
                            title: 'VenueUserdeviceCount',
                            description: 'Aggregated client device counts for venue',
                            type: 'object',
                            properties: {
                                all: { type: 'string' },
                                connected: { type: 'string' },
                                historical: { type: 'string' },
                                wired: { type: 'string' },
                                wireless: { type: 'string' },
                                failed: { type: 'string' }
                            }
                        },
                    },
                }
            }
        },
        summary: "Get client device counts for venue",
        description: `Returns aggregated counts of client devices for the specified venue, categorized by connection status and type. Supports optional inclusion of child venue counts and filtering by multiple criteria.

**Purpose:**
Provides venue-level summary statistics for client devices, useful for location-specific dashboards and capacity monitoring.

**Key Validations:**
- Venue with specified \`id\` must exist and be active
- User must have access permissions for the venue
- When \`children=true\`, validates access to child venues
- Date range validation for \`startDate\` parameter
- Comma-separated filter parameters validated for format

**Required Fields:**
- \`id\` (path): Venue ID

**Path Parameters:**
- \`id\` (integer, minimum 1): Venue ID

**Query Parameters:**
- \`clientType\` (string, optional, enum: \`all\`, \`wired\`, \`wireless\`, default \`wireless\`)
- \`children\` (boolean, optional, default false): Include child venue counts
- \`search\` (string, optional): Search filter criteria
- \`timezoneOffset\` (string, optional): Timezone offset for timestamps
- \`startDate\` (string, optional, format: date): Historical data cutoff
- \`columns\` (string, optional): Comma-separated column list
- \`source\` (string, optional, enum: \`AP\`, \`Switch\`)
- \`type\` (string, optional, enum: \`wired\`, \`wireless\`)
- \`band\` (string, optional, maxLength 100): Comma-separated bands
- \`venueIds\` (string, optional, maxLength 100): Additional venue IDs
- \`infraIds\` (string, optional, maxLength 100): Infrastructure IDs
- \`ssid\` (string, optional, maxLength 100): SSID filters
- \`failureReason\` (string, optional, maxLength 100): Failure codes (1,2,3)

**Response:**
Returns an object with six count fields:
- \`all\`: Total wired + wireless connected clients
- \`connected\`: Currently connected clients
- \`historical\`: Disconnected clients since \`startDate\`
- \`wired\`: Connected wired clients
- \`wireless\`: Connected wireless clients
- \`failed\`: Rejected authentication attempts (wireless only)

**Behavior:**
- **Hierarchical Venues**: When \`children=true\`, aggregates counts from all descendant venues
- **Venue Access Control**: Respects user's venue access permissions
- **Historical Counting**: \`historical\` includes disconnected clients within date range
- **Failed Authentication**: Counts rejected clients from \`userdevice_events\` table
- **Wired Filter**: When source=\`Switch\` or type=\`wired\`, \`failed\` is 0
- **Efficient Aggregation**: Single SQL query with conditional counting

**Error Responses:**
- **400**: Invalid parameters (bad dates, invalid enums)
- **403**: Insufficient venue access
- **404**: Venue not found
- **500**: Database or processing errors`,
    })
    async ClientCountForVenue(
        @param({
            name: 'id',
            in: 'path',
            description: 'venueId',
            required: true,
            schema: { type: 'integer', minimum: 1 },
        })
        venueId: number,
        @param({
            name: 'clientType',
            in: 'query',
            description: 'Client type',
            schema: { type: 'string', enum: ['all', 'wired', 'wireless'], default: 'wireless' },
        })
        clientType: string,
        @param({
            name: 'children',
            in: 'query',
            description: 'Set if sub venues should be included or not',
            schema: { type: 'boolean', default: false }
        })
        children: boolean,
        @param({
            name: 'search',
            in: 'query',
            description: 'Search by name, ip address, mac, network, infra, venue, band, type',
            schema: { type: 'string' },
        })
        search: string,
        @param({
            name: 'timezoneOffset',
            in: 'query',
            description: 'Timezone offset of user',
            schema: { type: 'string' }
        })
        timezoneOffset: string,
        @param({
            name: 'startDate',
            in: 'query',
            description: 'Start date for data',
            schema: { type: 'string', format: 'date' }
        })
        startDate: string,
        @param({
            name: 'columns',
            in: 'query',
            description: 'List of columns with comma seperated [Name, IP Address, Network, Infrastructure, Venue, VLAN, Band, Channel, Connected, RSSI, Download, Upload, Failure Reason, Identity, AAA Reply]',
            schema: { type: 'string' },
        })
        columns: string,
        @param({
            name: 'source',
            in: 'query',
            description: 'Client source',
            schema: { type: 'string', enum: ['AP', 'Switch'] },
        })
        source: string,
        @param({
            name: 'type',
            in: 'query',
            description: 'Client type',
            schema: { type: 'string', enum: ['wired', 'wireless'] },
        })
        type: string,
        @param({
            name: 'band',
            in: 'query',
            description: 'Band must be comma seperated',
            schema: { type: 'string', maxLength: 100 }
        })
        band: string,
        @param({
            name: 'venueIds',
            in: 'query',
            description: 'Venue Ids must be comma seperated',
            schema: { type: 'string', maxLength: 100 }
        })
        venueIds: string,
        @param({
            name: 'infraIds',
            in: 'query',
            description: 'Infra Ids must be comma seperated',
            schema: { type: 'string', maxLength: 100 }
        })
        infraIds: string,
        @param({
            name: 'ssid',
            in: 'query',
            description: 'ssid must be comma seperated',
            schema: { type: 'string', maxLength: 100 }
        })
        ssid: string,
        @param({
            name: 'failureReason',
            in: 'query',
            description: 'failure reason must be comma seperated (1,2,3)',
            schema: { type: 'string', maxLength: 100 }
        })
        failureReason: string
    ): Promise<any | null> {
        try {
            search = search ? search.trim().toLowerCase() : search
            children = children ? children : false

            startDate = startDate ? startDate : moment().utc().format()
            let result = Util.processDate(startDate, startDate, parseInt(timezoneOffset) || 0)
            startDate = result.startDate
            let endDate = result.endDate

            const venueRes = await this.venueRepository.findOne({
                where: { venueId: venueId, isActive: true },
            });
            if (venueRes == null) {
                this.error(`ClientCountForVenue: ${venueId} Error: ${ErrorMessage.VENUE_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.VENUE_NOT_FOUND,
                    ErrorCode.VENUE_NOT_FOUND,
                )
            }

            let venueArr = [] as any;
            if(children) {
                venueArr = venueRes?.children || [];
            }
            venueArr.push(venueId);

            let orgId: any = venueRes?.orgId
            const validateOrg = await this.orgUtil.verifyParent(orgId);
            
            this.orgUtil.verifyVenueLevel({ venueId: venueId, sessionId: orgId })

            var getClientsQuery, getRejectedClientsQuery, switchesjsonQuery, ssidQuery, vlanQuery, infraNameQuery, switchesjoinQuery, clientTypeQuery,
                bandQuery1, bandQuery2, channelQuery1, channelQuery2, rssiQuery, ipaddressQuery, connectedQuery, venueQuery, nameQuery, bandfilterQuery, whereQuery, infrafilterQuery, networkfilterQuery, infrafilterQuery1,
                sourcefilterQuery, allowedVenueListQuery, restrictedVenueListQuery, venuejoinQuery, typeQuery, infraNameQuery1, vlanQuery1, ssidQuery1, venuejoinQuery1, connectedQuery1, failureReasonQuery, failurefilterQuery,
                venuefilterQuery, venuefilterQuery1, aaaReplyQuery, identityQuery;
            var nameColumn, ipaddressColumn, venueColumn, bandColumn, channelColumn, connectedColumn, rssiColumn, failureReasonColumn, aaaReplyColumn, identityColumn;

            getClientsQuery = getRejectedClientsQuery = switchesjsonQuery = ssidQuery = vlanQuery = infraNameQuery = switchesjoinQuery = clientTypeQuery =
                bandQuery1 = bandQuery2 = channelQuery1 = channelQuery2 = rssiQuery = ipaddressQuery = connectedQuery = venueQuery = nameQuery = bandfilterQuery = whereQuery = infrafilterQuery = networkfilterQuery = infrafilterQuery1 =
                sourcefilterQuery = allowedVenueListQuery = restrictedVenueListQuery = venuejoinQuery = typeQuery = infraNameQuery1 = vlanQuery1 = ssidQuery1 = venuejoinQuery1 = connectedQuery1 = failureReasonQuery = failurefilterQuery = 
                venuefilterQuery = venuefilterQuery1 = aaaReplyQuery = identityQuery = '';
            nameColumn = ipaddressColumn = venueColumn = bandColumn = channelColumn = connectedColumn = rssiColumn = failureReasonColumn = aaaReplyColumn = identityColumn = true;
            var where = false;
            var where1 = false;
            var whereQuery1 = ``;
            var macQueryType1;
            var macQueryType2;

            if (clientType == 'wired' || clientType == 'wireless') {
                typeQuery = `and "clientType" = '${clientType}'`
            }

            if (search) {
                var macSearch = search;
                if (macSearch.includes('\'')) {
                    macSearch = macSearch.replace(/'/g, "");
                }
                macQueryType1 = macSearch.match(/.{1,2}/g)!.join(':');
                macQueryType2 = macSearch.split('').reduce((acc: any, char: any, index: any) => (index % 2 === 0 ? acc + char : acc + ':' + char), '');
                if (search?.includes('\'')) {
                    search = search.replace(/'/g, "''");
                }
            }

            if (search || clientType == 'all' || clientType == 'wired' || clientType == 'wireless') {
                switchesjsonQuery = (!search) ? ``
                : `
                switches as (select * from (SELECT device_realtime_clients_new.mac,device_realtime_clients_new.venue_id, jsonb_agg(
                    jsonb_set(
                        switch, 
                        '{name}', 
                        to_jsonb(infras.infra_display_name)::jsonb
                    )
                ) AS updated_switches
                FROM device_realtime_clients_new,
                     LATERAL jsonb_array_elements(switches) AS switch,
                     infra_status AS infras
                WHERE (switch->>'infra_id')::int = infras.infra_item_id and venue_id in (${venueArr.join(',')})
                GROUP BY device_realtime_clients_new.mac, device_realtime_clients_new.venue_id
                ) AS subquery),`

                ssidQuery1 = `coalesce(userdevice_events.ssid,'-') as ssid,`
                ssidQuery = `case when connected_devices.client_type = 'wired' and infra_status.infra_category = 1 then connected_devices.port
                when connected_devices.client_type = 'wireless' and infra_status.infra_category = 1 then connected_devices.ssid
                when infra_status.infra_category = 2 and jsonb_array_length(switches.updated_switches) = 1 then (switches.updated_switches->0->>'port')::text
                else coalesce(connected_devices.ssid,'-') end as ssid,`

                vlanQuery1 = `null as "vlanId",`
                vlanQuery = `case when connected_devices.infra_id = -1 and  connected_devices.switches IS NOT NULL 
                AND jsonb_typeof(connected_devices.switches) = 'array' and jsonb_array_length(connected_devices.switches) > 1 then null 
                when connected_devices.infra_id = -1 and  connected_devices.switches IS NOT NULL 
                AND jsonb_typeof(connected_devices.switches) = 'array' and jsonb_array_length(connected_devices.switches) = 1 then ((switches.updated_switches->0->>'vlan')::json->>0)::int
                else connected_devices.vlan_id end as "vlanId",`

                infraNameQuery1 = `coalesce(infra_status.infra_display_name,'-') as "infraName",`
                infraNameQuery = (search) ? `case when connected_devices.infra_id = -1 then (switches.updated_switches->0->>'name')::text
                              else coalesce(infra_status.infra_display_name,'-') end as "infraName",` : `coalesce(infra_status.infra_display_name,'-') as "infraName",`

                switchesjoinQuery = (search) ? `left join switches on(connected_devices.mac = switches.mac and connected_devices.venue_id = switches.venue_id)` : ''

            }

            if (columns) {
                if (!columns?.includes('Name') || !search) { nameColumn = false; }
                if (!columns?.includes('IP Address') || !search) { ipaddressColumn = false }
                if (!columns?.includes('Infrastructure') || !search) { infraNameQuery = ''; infraNameQuery1 = '' }
                if (!columns?.includes('Network') || !search) { ssidQuery = ''; ssidQuery1 = '' }
                if (!columns?.includes('Venue') || !search) { venueColumn = false }
                if (!columns?.includes('VLAN') || !search) { vlanQuery = ''; vlanQuery1 = '' }
                if (!columns?.includes('Band')) { bandColumn = false }
                if (!columns?.includes('Channel')) { channelColumn = false }
                if (!columns?.includes('Connected')) { connectedColumn = false }
                if (!columns?.includes('RSSI')) { rssiColumn = false }
                if (!columns?.includes('Failure Reason') || !search) { failureReasonColumn = false }
                if (!columns?.includes('AAA Reply') || !search) { aaaReplyColumn = false }
                if (!columns?.includes('Identity') || !search) { identityColumn = false }
            }

            let clientNameJoinQuery = '';
            if(nameColumn){
                clientNameJoinQuery = `left join userdevice_lookup on (
                    userdevice_lookup.mac = connected_devices.mac and
                    userdevice_lookup.org_id = connected_devices.org_id
                    )`
            }
            if (clientType == 'all' || clientType == 'wired' || clientType == 'wireless') {
                if (type) {
                    clientTypeQuery = `where connected_devices.client_type = '${type}' `
                    where = true;
                }

                if (source) {
                    if (where) { whereQuery = 'and' } else { whereQuery = 'where'; where = true; }
                    if (source == 'AP') { sourcefilterQuery = `${whereQuery} connected_devices.infra_id != -1 ` }
                    else if (source == 'Switch') { sourcefilterQuery = `${whereQuery} connected_devices.infra_id = -1 ` }
                }

                var requiredBand: any = Util.toArray(band, false)
                if (requiredBand?.length) {
                    bandColumn = true;
                    if (where1) { whereQuery1 = 'and' } else { whereQuery1 = 'where'; where1 = true; }
                    bandfilterQuery = `${whereQuery1} band in(${requiredBand.map((it: any) => `UPPER('${it}')`).join(',')})`;
                }

                var requiredVenues: any = Util.toArray(venueIds)
                if (requiredVenues?.length) {
                    if (where) { whereQuery = 'and' } else { whereQuery = 'where'; where = true; }
                    venuefilterQuery = `${whereQuery} connected_devices.venue_id in(${requiredVenues.join(',')})`
                    venuefilterQuery1 = `and (userdevice_events.venue_id)::int in(${requiredVenues.join(',')})`
                }

                var requiredInfras: any = Util.toArray(infraIds)
                if (requiredInfras?.length) {
                    if (where) { whereQuery = 'and' } else { whereQuery = 'where'; where = true; }
                    infrafilterQuery = `${whereQuery} (connected_devices.infra_id in(${requiredInfras.join(',')})`
                    infrafilterQuery = ` ${infrafilterQuery} or `
                    for (let i = 0; i < requiredInfras?.length; i++) {
                        if (i == requiredInfras?.length - 1) {
                            var query = `connected_devices.switches @> '[{"infra_id": ${requiredInfras[i]}}]'`
                        } else {
                            var query = `connected_devices.switches @> '[{"infra_id": ${requiredInfras[i]}}]' or `
                        }
                        infrafilterQuery = infrafilterQuery + query;
                    }
                    infrafilterQuery = `${infrafilterQuery}) and connected_devices.venue_id = ${venueId}`

                    infrafilterQuery1 = `and (userdevice_events.infra_id)::int in(${requiredInfras.join(',')})`
                }

                var requiredNetworks: any = Util.toArray(ssid, false)
                if (requiredNetworks?.length) {
                    ssidQuery1 = `coalesce(userdevice_events.ssid,'-') as ssid,`
                    ssidQuery = `case when connected_devices.client_type = 'wired' and infra_status.infra_category = 1 then connected_devices.port
                    when connected_devices.client_type = 'wireless' and infra_status.infra_category = 1 then connected_devices.ssid
                    when infra_status.infra_category = 2 and jsonb_array_length(switches.updated_switches) = 1 then (switches.updated_switches->0->>'port')::text
                    else coalesce(connected_devices.ssid,'-') end as ssid,`
                    if (where1) { whereQuery1 = 'and' } else { whereQuery1 = 'where'; where1 = true; }
                    networkfilterQuery = `${whereQuery1} ssid in(${requiredNetworks.map((it: any) => `'${it}'`).join(',')})`
                }

                var requiredFailureEvent: any = Util.toArray(failureReason, true)
                if (requiredFailureEvent?.length) {
                    requiredFailureEvent = requiredFailureEvent.map((it: any) => {
                        if (it == 1) it = `'client.key-mismatch'`
                        else if (it == 3) it = `'aaa-rejected'`
                        else if (it == 2) it = `'aaa-no-response'`
                        return it;
                    });
                    failurefilterQuery = `and event_type in (${requiredFailureEvent.join(',')})`
                }
            }

            if (rssiColumn) { rssiQuery = `connected_devices.rssi, ` }
            if (nameColumn) {
                nameQuery = `case when userdevice_lookup.client_name is not null then userdevice_lookup.client_name 
                                           else vendor end as "clientName",` }
            if (channelColumn) {
                channelQuery2 = `userdevice_events.channel as channel, `
                channelQuery1 = `connected_devices.channel as channel, `
            }
            if (bandColumn) {
                bandQuery2 = `coalesce(userdevice_events.band,'-') as band,`
                bandQuery1 = `coalesce(connected_devices.band,'-') as band,`
            }
            if (ipaddressColumn) {
                ipaddressQuery = ` case when connected_devices.userdevice_status = 'connected' and connected_devices.infra_id != -1 then connected_devices.ipv4_addresses else null end as "ipv4Address", 
                                   case when connected_devices.userdevice_status = 'connected' and connected_devices.infra_id != -1 then connected_devices.ipv6_addresses else null end as "ipv6Address", 
                                   case when connected_devices.userdevice_status = 'connected' and connected_devices.infra_id != -1 then connected_devices.ip_address_ts else null end as "ipAddressAt",`
            }
            if (connectedColumn) {
                connectedQuery = `coalesce(connected_devices.connected_time,0) as "connectedTime",`
                connectedQuery1 = `coalesce(userdevice_events.connected_time,0) as "connectedTime",`
            }
            if (venueColumn) {
                venueQuery = `coalesce(venues.name,'-') as "venueName",`
                venuejoinQuery = `left join (select name, venue_id from "Venue") venues on(connected_devices.venue_id = venues.venue_id)`
                venuejoinQuery1 = `left join (select name, venue_id from "Venue") venues on(userdevice_events.venue_id = venues.venue_id)`
            }
            if (aaaReplyColumn || failureReasonColumn) {
                aaaReplyQuery = `aaa_replymsg as "aaaReplyMessage",`
            }
            if (identityColumn ) {
                identityQuery = `aaa_username as "aaaUsername",`
            }
            if (failureReasonColumn) {
                failureReasonQuery = `aaa_server as "aaaServer",
                aaa_port as "aaaPort",
                aaa_rtt as "aaaRTT",
                ${!identityColumn ? `aaa_username as "aaaUsername",` : ''}
                case when event_type = 'client.key-mismatch' then 1
                when event_type = 'aaa-no-response' then 2
                when event_type = 'aaa-rejected' then 3
                end as "failureReason",`
            }

            let search1: any = search
            const searchQuery: string = search ? ` ${where1 ? 'and' : 'where'} (
                    ${ipaddressColumn ? `"ipv4Address"[1] ilike '%${search}%' or` : ``}
                    ${ipaddressColumn ? `"ipv6Address"[1] ilike '%${search}%' or` : ``} 
                    ${ssidQuery != '' ? ('ethernet').includes(search?.replace(/\d+/g, '')?.trim()) ? `ssid ilike '%Ethernet${search1.match(/(\d+)/) ? search1?.match(/(\d+)/)[0] - 1 : ``}%' or ssid ilike '%${search}%' or` : `ssid ilike '%${search}%' or` : ``}
                    ${venueColumn ? `"venueName" ilike '%${search}%' or` : ``}
                    ${infraNameQuery != '' ? `"infraName" ilike '%${search}%' or` : ``}
                    ${bandColumn ? `band ilike '%${search}%' or` : ``}
                    ${nameColumn ? `"clientName" ilike '%${search}%' or` : ``}
                    ${rssiColumn ? `(rssi)::text ilike '%${search}%' or` : ``}
                    ${channelColumn ? `channel ilike '%${search}%' or` : ``}
                    ${vlanQuery != '' ? `("vlanId")::text ilike '%${search}%' or` : ``}
                    ${identityColumn ? `"aaaUsername" ilike '%${search}%' or` : ''}
                    "clientType" ilike '%${search}%' or 
                    vendor ilike '%${search}%' or 
                    "clientMac" ilike '%${search}%' or
                    "clientMac" ilike '%${macQueryType1}%' or
                    "clientMac" ilike '%${macQueryType2}%'
                )` : ''

            const searchRejectedUEQuery: string = search ? ` and ( 
                    ${ssidQuery1 != '' ? `ssid ilike '%${search}%' or` : ``}
                    ${venueColumn ? `"venueName" ilike '%${search}%' or` : ``}
                    ${infraNameQuery1 != '' ? `"infraName" ilike '%${search}%' or` : ``}
                    ${bandColumn ? `band ilike '%${search}%' or` : ``} 
                    ${nameColumn ? `"clientName" ilike '%${search}%' or` : ``}
                    ${channelColumn ? `channel ilike '%${search}%' or` : ``}
                    ${vlanQuery1 != '' ? `("vlanId")::text ilike '%${search}%' or` : ``}
                    ${failureReasonColumn && 'no response from aaa server'.includes(search) ? `"failureReason" = 2 or` : ``} 
                    ${failureReasonColumn && 'rejected by aaa server'.includes(search) ? `"failureReason" = 3 or` : ``} 
                    ${failureReasonColumn && 'key mismatch'.includes(search) ? `"failureReason" = 1 or` : ``} 
                    ${failureReasonColumn ? `"aaaServer" ilike '%${search}%' or ("aaaPort")::text ilike '%${search}%' or ("aaaRTT")::text ilike '%${search}%' or "aaaUsername" ilike '%${search}%' or "aaaReplyMessage" ilike '%${search}%' or` : ``}
                    ${aaaReplyColumn ? `"aaaReplyMessage" ilike '%${search}%' or` : ''} 
                    ${identityColumn ? `"aaaUsername" ilike '%${search}%' or` : ''}
                    "clientType" ilike '%${search}%' or 
                    "clientMac" ilike '%${search}%' or
                    "clientMac" ilike '%${macQueryType1}%' or
                    "clientMac" ilike '%${macQueryType2}%'
                )` : ''


            getClientsQuery = `with 
                    infra_status as (
                        select mac_address, infra_item_id, infra_display_name, infra_category from public."Infrastructure" where 
                        venue_id in (${venueArr.join(',')}) and is_active = true ${allowedVenueListQuery} ${restrictedVenueListQuery}
                    ),
                    ${switchesjsonQuery}
                    clients as (select * from(select
                        connected_devices.userdevice_status as "userdeviceStatus", 
                        connected_devices.vendor,
                        case when connected_devices.client_type is not null then connected_devices.client_type
                        else 'wireless' end as "clientType",
                        connected_devices.timestamp as "lastReportedTime",
                        ${bandQuery1}
                        ${channelQuery1}
                        ${ipaddressQuery}
                        ${rssiQuery}
                        ${ssidQuery}
                        ${vlanQuery}
                        ${infraNameQuery}
                        ${connectedQuery}
                        ${venueQuery}
                        ${nameQuery}
                        ${identityQuery}
                        connected_devices.mac as "clientMac"
                        from device_realtime_clients_new connected_devices inner join infra_status on(
                        connected_devices.device_serial = infra_status.mac_address 
                        )  
                        ${switchesjoinQuery}
                        ${venuejoinQuery}
                        ${clientNameJoinQuery}
                        ${clientTypeQuery} ${sourcefilterQuery} ${venuefilterQuery} ${infrafilterQuery} ${where ? `and connected_devices.org_id = ${orgId}` : `where connected_devices.org_id = ${orgId}`} and connected_devices.venue_id in (${venueArr.join(',')})
                         and (userdevice_status != 'disconnected' or (userdevice_status = 'disconnected' and connected_devices.timestamp >= '${startDate}'))
                    ) as data)
                    select
                    count(case when "userdeviceStatus" = 'connected' ${typeQuery} then 1 end)::integer as "connected",
                    count(case when ("userdeviceStatus" = 'disconnected' and "lastReportedTime" >= '${startDate}' 
                    and "lastReportedTime" <= '${endDate}') ${typeQuery} then 1 end)::integer as "historical",
                    count(case when "clientType" = 'wired' and "userdeviceStatus" = 'connected' then 1 end)::integer as "wired",
                    count(case when "clientType" = 'wireless' and "userdeviceStatus" = 'connected' then 1 end)::integer as "wireless"
                    from clients 
                    ${bandfilterQuery} ${networkfilterQuery} ${searchQuery}
                    `

            getRejectedClientsQuery = `with 
                    infra_status as (
                        select mac_address, infra_item_id,infra_display_name from public."Infrastructure" 
                        where venue_id in (${venueArr.join(',')}) and is_active = true 
                    ),
                    clients as (select * from (
                        select distinct on (userdevice_events.mac, userdevice_events.device_serial, userdevice_events.event_type) 
                        userdevice_events.mac as "clientMac", 
                        coalesce(userdevice_events.vendor,'-') as vendor,
                        userdevice_events.network_id as "networkId",
                        userdevice_events.timestamp as "triedAt",
                        'wireless' as "clientType",
                        ${bandQuery2}
                        ${channelQuery2}
                        ${ssidQuery1}
                        ${vlanQuery1}
                        ${infraNameQuery1}
                        ${connectedQuery1}
                        ${venueQuery}
                        ${nameQuery}
                        ${failureReasonQuery}
                        ${aaaReplyQuery}
                        ${identityQuery}
                        userdevice_events.userdevice_status as "userdeviceStatus"
                        from infra_status inner join userdevice_events on (
                        userdevice_events.device_serial = infra_status.mac_address 
                        and userdevice_events.timestamp >= '${startDate}' 
                        and userdevice_events.timestamp <= '${endDate}' 
                        and (userdevice_status = 'rejected' or userdevice_status = 'custom')
                        )
                        left join userdevice_lookup on (
                        userdevice_lookup.mac = userdevice_events.mac and
                        userdevice_lookup.org_id = userdevice_events.org_id
                        ) ${venuejoinQuery1} 
                        where userdevice_events.org_id = ${orgId} and userdevice_events.venue_id in (${venueArr.join(',')})
                        ${venuefilterQuery1}
                        ${infrafilterQuery1}
                        ${failurefilterQuery}
                        ORDER BY userdevice_events.mac, userdevice_events.device_serial, userdevice_events.event_type, timestamp DESC
                    ) as rejected_devices 
                    where ("userdeviceStatus" = 'rejected' or "userdeviceStatus" = 'custom') ${searchRejectedUEQuery})
                    select count(*)::int as rejected from clients ${bandfilterQuery} ${networkfilterQuery}`

           // console.log(getClientsQuery)
            //console.log(getRejectedClientsQuery)
            let [otherClients, rejectedClients] = await Promise.all([
                this.DataSource.execute(getClientsQuery),
                (type == 'wired' || clientType == 'wired' || source == 'Switch') ? [{ "rejected": 0 }] : this.DataSource.execute(getRejectedClientsQuery)
            ]);

            let clientCountResponse = {
                "all": otherClients[0] ? otherClients[0]?.wired + otherClients[0]?.wireless : 0,
                "connected": otherClients[0] ? otherClients[0]?.connected : 0,
                "historical": otherClients[0] ? otherClients[0]?.historical : 0,
                "wired": otherClients[0] ? otherClients[0]?.wired : 0,
                "wireless": otherClients[0] ? otherClients[0]?.wireless : 0,
                "failed": rejectedClients[0] ? rejectedClients[0]?.rejected : 0
            }

            return clientCountResponse;
        } catch (error) {
            this.error(`ClientCountForVenue venueId: ${venueId} Error: `,error)
            Util.throwInternalError(error)
        }
    }

    //  Infrastructure Client details API
    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.DEVICE.VIEW], checkForVenue: true } })
    @get('/userdevice/infrastructure/{id}/clients1', {
        responses: {
            '200': {
                description: 'Client list retrieved successfully',
                content: {
                    'application/json': {
                        schema: {
                            title: 'InfrastructureUserdeviceList',
                            description: 'Paginated client device list for infrastructure',
                            type: 'array',
                            items: {
                                type: 'object',
                                properties: clientListProperty
                            }
                        },
                    },
                }
            }
        },
        summary: "Retrieve paginated client devices for infrastructure",
        description: `Returns a paginated, filterable, and sortable list of client devices connected to the specified infrastructure device (Access Point or Switch). Includes connected, historical (disconnected), and failed authentication clients.

**Purpose:**
Provides infrastructure-scoped client visibility for troubleshooting and monitoring specific network devices.

**Key Validations:**
- Infrastructure with specified \`id\` must existand be active
- User must have venue access permissions for infrastructure's venue
- Infrastructure must belong to a venue accessible to the user
- MAC address format validation in search queries
- Date range validation for \`startDate\` parameter

**Required Fields:**
- \`id\` (path): Infrastructure ID

**Path Parameters:**
- \`id\` (integer, minimum 1): Infrastructure device ID

**Query Parameters:**
- \`order\` (string, optional): Sorting order - \`DESC\` or \`ASC\`
- \`orderBy\` (string, optional): Sort field - Name, Venue, Mac, Band, Channel, Network, Connected, Tried At, Failure Reason, VLAN, RSSI, Identity, AAA Reply
- \`search\` (string, optional): Full-text search across name, IP, MAC, network, infra, venue, band, type
- \`offset\` (integer, default 0): Pagination offset
- \`limit\` (integer, default 25, max 1000): Records per page
- \`timezoneOffset\` (string, optional): Timezone offset in minutes
- \`startDate\` (string, optional, format: date): Historical data cutoff
- \`clientStatus\` (string, optional, enum: \`connected\`, \`disconnected\`, \`rejected\`, default \`connected\`)
- \`clientType\` (string, optional, enum: \`all\`, \`wired\`, \`wireless\`, default \`wireless\`)
- \`columns\` (string, optional): Comma-separated column list
- \`source\` (string, optional, enum: \`AP\`, \`Switch\`)
- \`type\` (string, optional, enum: \`wired\`, \`wireless\`)
- \`band\` (string, optional,maxLength 100): Comma-separated band filters
- \`ssid\` (string, optional, maxLength 100): Comma-separated SSID filters
- \`failureReason\` (string, optional, maxLength 100): Comma-separated failure codes (1,2,3)

**Auto-populated Fields:**
- \`clientType\`: Defaults to \`wireless\` if not in source data

**Behavior:**
- **Multi-hop Switches**: When infrastructure is an AP connected through switches, includes clients from downstream switches
- **Venue Access Control**: Respects user's venue access permissions
- **Column Selection**: Returns only requested columns when \`columns\` parameter provided
- **Search Flexibility**: Supports MAC addresses with colons or dashes
- **Historical Data**: Includes disconnected clients within \`startDate\` range
- **Failed Clients**: Rejected authentication attempts from \`userdevice_events\` table
- **Traffic Data**: Includes download/upload bytes when requested in columns

**Error Responses:**
- **400**: Invalid parameters (malformed dates, invalid enums, length limits)
- **403**: Insufficient venue access permissions
- **404**: Infrastructure not found, inactive, or venue access denied
- **500**: Database query errors or internal failures`,
    })
    async ClientsForInfra(
        @param({
            name: 'id',
            in: 'path',
            description: 'infraId',
            required: true,
            schema: { type: 'integer', minimum: 1 },
        })
        infraId: number,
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
            schema: { type: 'string', enum: ['Name', 'Venue', 'Mac', 'Band', 'Channel', 'Network', 'Connected', 'Tried At', 'Failure Reason', 'VLAN', 'RSSI', 'Identity', 'AAA Reply'] },
        })
        orderBy: string,
        @param({
            name: 'search',
            in: 'query',
            description: 'Search by name, ip address, mac, network, infra, venue, band, type',
            schema: { type: 'string' },
        })
        search: string,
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
            name: 'startDate',
            in: 'query',
            description: 'Start date for data',
            schema: { type: 'string', format: 'date' }
        })
        startDate: string,
        @param({
            name: 'clientStatus',
            in: 'query',
            description: 'Client status',
            schema: { type: 'string', enum: ['connected', 'disconnected', 'rejected'], default: 'connected' },
        })
        clientStatus: string,
        @param({
            name: 'clientType',
            in: 'query',
            description: 'Client type',
            schema: { type: 'string', enum: ['all', 'wired', 'wireless'], default: 'wireless' },
        })
        clientType: string,
        @param({
            name: 'columns',
            in: 'query',
            description: 'List of columns with comma seperated [Name, IP Address, Network, Venue, VLAN, Band, Channel, Connected, RSSI, Download, Upload, Tried At, Failure Reason, Identity, AAA Reply]',
            schema: { type: 'string' },
        })
        columns: string,
        @param({
            name: 'source',
            in: 'query',
            description: 'Client source',
            schema: { type: 'string', enum: ['AP', 'Switch'] },
        })
        source: string,
        @param({
            name: 'type',
            in: 'query',
            description: 'Client type',
            schema: { type: 'string', enum: ['wired', 'wireless'] },
        })
        type: string,
        @param({
            name: 'band',
            in: 'query',
            description: 'Band must be comma seperated',
            schema: { type: 'string', maxLength: 100 }
        })
        band: string,
        @param({
            name: 'ssid',
            in: 'query',
            description: 'ssid must be comma seperated',
            schema: { type: 'string', maxLength: 100 }
        })
        ssid: string,
        @param({
            name: 'failureReason',
            in: 'query',
            description: 'failure reason must be comma seperated (1,2,3)',
            schema: { type: 'string', maxLength: 100 }
        })
        failureReason: string
    ): Promise<any | null> {
        try {
            offset = offset ?? offsetProperty.schema.default;
            limit = limit ?? limitProperty.schema.default;
            orderBy = orderBy ?? `"clientMac"`;
            order = order ?? 'ASC';
            search = search ? search.trim().toLowerCase() : search
            clientStatus = clientStatus ?? 'connected'

            startDate = startDate ?? moment().utc().format()
            let result = Util.processDate(startDate, startDate, parseInt(timezoneOffset) || 0)
            let result1 = Util.processDatewithGraph(startDate, startDate, parseInt(timezoneOffset) || 0, true)

            startDate = result.startDate
            let endDate = result.endDate

            let trafficStartDate = result1.startDate
            let trafficEndDate = result1.endDate

            const infraRes = await this.infrastructureRepository.findOne({
                where: { infraItemId: infraId, isActive: true },
            });
            if (infraRes == null) {
                this.error(`ClientsForInfra: ${infraId} Error: ${ErrorMessage.INFRASTRUCTURE_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
                    ErrorCode.INFRASTRUCTURE_NOT_FOUND,
                )
            }

            let orgId: any = infraRes?.orgId
            const validateOrg = await this.orgUtil.verifyParent(orgId);
            
            this.orgUtil.verifyVenueLevel({ sessionId: orgId })

            var venuelistQuery, getClientsQuery, clientstatusQuery, infrastatusQuery, switchesjsonQuery, ssidQuery, vlanQuery, infraIdQuery, switchesQuery, switchesjoinQuery, clientTypeQuery,
                bandQuery, channelQuery, rssiQuery, ipaddressQuery, connectedQuery, venueQuery, nameQuery, typeQuery, trafficQuery, bandfilterQuery, whereQuery, networkfilterQuery,
                sourcefilterQuery, venuejoinQuery, failureReasonQuery, failurefilterQuery, aaaReplyQuery, identityQuery;
            var nameColumn, ipaddressColumn, venueColumn, bandColumn, channelColumn, connectedColumn, rssiColumn, trafficColumn, triedAtColumn, failureReasonColumn, aaaReplyColumn, identityColumn;

            venuelistQuery = getClientsQuery = clientstatusQuery = infrastatusQuery = switchesjsonQuery = ssidQuery = vlanQuery = infraIdQuery = switchesQuery = switchesjoinQuery = clientTypeQuery =
                bandQuery = channelQuery = rssiQuery = ipaddressQuery = connectedQuery = venueQuery = nameQuery = typeQuery = trafficQuery = bandfilterQuery = whereQuery = networkfilterQuery =
                sourcefilterQuery = venuejoinQuery = failureReasonQuery = failurefilterQuery = aaaReplyQuery = identityQuery = '';
            nameColumn = ipaddressColumn = venueColumn = bandColumn = channelColumn = connectedColumn = rssiColumn = trafficColumn = triedAtColumn = failureReasonColumn = aaaReplyColumn = identityColumn = true;
            var where = false;
            var macQueryType1;
            var macQueryType2;

            if (search) {
                var macSearch = search;
                if (macSearch.includes('\'')) {
                    macSearch = macSearch.replace(/'/g, "");
                }
                macQueryType1 = macSearch.match(/.{1,2}/g)!.join(':');
                macQueryType2 = macSearch.split('').reduce((acc: any, char: any, index: any) => (index % 2 === 0 ? acc + char : acc + ':' + char), '');
                if (search?.includes('\'')) {
                    search = search.replace(/'/g, "''");
                }
            }

            if (clientStatus == 'connected') {
                clientstatusQuery = ` and connected_devices.userdevice_status = 'connected' `
                //infrastatusQuery = ` and status = 'connected' `
            } else if (clientStatus == 'disconnected') {
                clientstatusQuery = `and connected_devices.userdevice_status = 'disconnected'  `
            }

            switchesjsonQuery = 
            (clientStatus == 'connected' && clientType == 'wireless') ? 
            `
            ,switches as (
				select mac, infra_id, switches as updated_switches from device_realtime_clients_new
				where switches is not null and userdevice_status = '${clientStatus}' and infra_id = ${infraId}
			)`
            : 
            `
            ,switches as (
            select
            device_realtime_clients_new.mac,
            jsonb_agg(switch) as updated_switches
            from device_realtime_clients_new
            left join lateral jsonb_array_elements(device_realtime_clients_new.switches) as switch on (switch->>'infra_id')::int is not null
            left join infra_status infra
            on (switch->>'infra_id')::int = infra.infra_item_id
            where (switch->>'infra_id')::int = infra.infra_item_id and device_realtime_clients_new.org_id = ${orgId} 
            group by device_realtime_clients_new.mac
            )`

            if (clientStatus == 'rejected') {
                ssidQuery = `coalesce(userdevice_events.ssid,'-') as ssid,`
            } else {
                ssidQuery = `case when connected_devices.client_type = 'wired' and infra_status.infra_category = 1 then connected_devices.port
                when connected_devices.client_type = 'wireless' and infra_status.infra_category = 1 then connected_devices.ssid
                when infra_status.infra_category = 2 and jsonb_array_length(switches.updated_switches) = 1 then (switches.updated_switches->0->>'port')::text
                else coalesce(connected_devices.ssid,'-') end as ssid,`
            }

            if (clientStatus == 'rejected') {
                vlanQuery = `null as "vlanId",false as radius,`
            } else {
                vlanQuery = `case when connected_devices.infra_id = -1 and  connected_devices.switches IS NOT NULL 
                AND jsonb_typeof(connected_devices.switches) = 'array' and jsonb_array_length(connected_devices.switches) > 1 then null 
                when connected_devices.infra_id = -1 and  connected_devices.switches IS NOT NULL 
                AND jsonb_typeof(connected_devices.switches) = 'array' and jsonb_array_length(connected_devices.switches) = 1 then ((switches.updated_switches->0->>'vlan')::json->>0)::int
                else connected_devices.vlan_id end as "vlanId",
                case when connected_devices.vlan_id = connected_devices.aaa_vlan_id then true else false end as radius,`
            }

            if (clientStatus == 'rejected') {
                infraIdQuery = `(userdevice_events.infra_id)::int as "infraId", infra_status.infra_category as "infraCategory",`
            } else {
                infraIdQuery = `case when connected_devices.infra_id = -1 then (switches.updated_switches->0->>'infra_id')::int
                else infra_status.infra_item_id end as "infraId", infra_status.infra_category as "infraCategory",`
            }

            // if (clientStatus == 'rejected') {
            //     infraNameQuery = `coalesce(infra_status.infra_display_name,'-') as "infraName",`
            // } else {
            //     infraNameQuery = `case when connected_devices.infra_id = -1 then (switches.updated_switches->0->>'name')::text
            //     else coalesce(infra_status.infra_display_name,'-') end as "infraName",`
            // }

            if (clientStatus == 'rejected') {
                switchesQuery = `null as switches,`
            } else {
                switchesQuery = `switches.updated_switches as switches,`
            }

            switchesjoinQuery = `left join switches on(connected_devices.mac = switches.mac)`

            if (clientType == 'wired') {
                clientTypeQuery = `where connected_devices.client_type = 'wired' `
                where = true;
            } else if (clientType == 'wireless') {
                clientTypeQuery = `where connected_devices.client_type = 'wireless' `
                where = true;
            }

            if (orderBy == 'Venue' && columns?.includes('Venue')) { orderBy = `case when "venueName" = '-' then 1 else 0 end, lower("venueName")` }
            else if (orderBy == 'Mac') { orderBy = `"clientMac"` }
            else if (orderBy == 'Name' && columns?.includes('Name')) { orderBy = `case when "clientName" is null then 1 else 0 end, lower("clientName")` }
            else if (orderBy == 'Band' && columns?.includes('Band')) { orderBy = `case when band = '-' then 1 else 0 end, band` }
            else if (orderBy == 'Channel' && columns?.includes('Channel')) { orderBy = `case when channel is null then 1 else 0 end, (channel)::int` }
            else if (orderBy == 'Network' && columns?.includes('Network')) { orderBy = `case when ssid = '-' then 1 else 0 end, regexp_replace(lower(ssid), '\\d', '', 'g') ${order}, nullif(regexp_replace(lower(ssid), '\\D', '', 'g'), '')::int` }
            else if (orderBy == 'Connected' && columns?.includes('Connected')) { orderBy = '"lastStatusAt"'; if (order == 'ASC') order = 'DESC'; else if (order == 'DESC') order = 'ASC'; }
            else if (orderBy == 'Tried At' && columns?.includes('Tried At') && clientStatus == 'rejected') { orderBy = '"triedAt"'; if (order == 'ASC') order = 'DESC'; else if (order == 'DESC') order = 'ASC'; }
            else if (orderBy == 'Failure Reason' && columns?.includes('Failure Reason') && clientStatus == 'rejected') { orderBy = '"failureReason"'; }
            else if (orderBy == 'VLAN' && columns?.includes('VLAN')) { orderBy = `case when "vlanId" is null then 1 else 0 end, "vlanId"`; }
            else if (orderBy == 'RSSI' && columns?.includes('RSSI')) { orderBy = `case when rssi is null then 1 else 0 end, rssi` }
            else if (orderBy == 'AAA Reply' && columns?.includes('AAA Reply') && clientStatus == 'rejected') { orderBy = `case when "aaaReplyMessage" is null then 1 else 0 end, lower("aaaReplyMessage")`; }
            else if (orderBy == 'Identity' && columns?.includes('Identity')) { orderBy = `case when "aaaUsername" is null then 1 else 0 end, lower("aaaUsername")`; }
            else { orderBy = `"clientMac"` }

            let defaultOrderQuery = `,"infraId" ASC`;
            if (orderBy != `"clientMac"`) {
                defaultOrderQuery = `,"clientMac" ASC` + defaultOrderQuery
            }

            if (columns) {
                if (!columns?.includes('Name')) { nameColumn = false; }
                if (!columns?.includes('IP Address')) { ipaddressColumn = false }
                if (!columns?.includes('Network')) { ssidQuery = '' }
                if (!columns?.includes('Venue')) { venueColumn = false }
                if (!columns?.includes('VLAN')) { vlanQuery = '' }
                if (!columns?.includes('Band')) { bandColumn = false }
                if (!columns?.includes('Channel')) { channelColumn = false }
                if (!columns?.includes('Connected')) { connectedColumn = false }
                if (!columns?.includes('RSSI')) { rssiColumn = false }
                if (!columns?.includes('Download') && !columns?.includes('Upload')) { trafficColumn = false }
                if (!columns?.includes('Tried At') && clientStatus == 'rejected') { triedAtColumn = false }
                if (!columns?.includes('Failure Reason') && clientStatus == 'rejected') { failureReasonColumn = false }
                if (!columns?.includes('AAA Reply') && clientStatus == 'rejected') { aaaReplyColumn = false }
                if (!columns?.includes('Identity')) { identityColumn = false }
            }

            if (clientType == 'all' || clientType == 'wired' || clientType == 'wireless') {
                if (type) {
                    clientTypeQuery = `where connected_devices.client_type = '${type}' `
                    where = true;
                }

                if (source) {
                    if (where) { whereQuery = 'and' } else { whereQuery = 'where'; where = true; }
                    if (source == 'AP') { sourcefilterQuery = `${whereQuery} connected_devices.infra_id != -1 ` }
                    else if (source == 'Switch') { sourcefilterQuery = `${whereQuery} connected_devices.infra_id = -1 ` }
                }

                var requiredBand: any = Util.toArray(band, false)
                if (requiredBand?.length) {
                    bandColumn = true;
                    if (where) { whereQuery = 'and' } else { whereQuery = 'where'; where = true; }
                    bandfilterQuery = `and band in(${requiredBand.map((it: any) => `UPPER('${it}')`).join(',')})`;
                }

                var requiredNetworks: any = Util.toArray(ssid, false)
                if (requiredNetworks?.length) {
                    if (clientStatus == 'rejected') {
                        ssidQuery = `coalesce(userdevice_events.ssid,'-') as ssid,`
                    } else {
                        ssidQuery = `case when connected_devices.client_type = 'wired' and infra_status.infra_category = 1 then connected_devices.port
                        when connected_devices.client_type = 'wireless' and infra_status.infra_category = 1 then connected_devices.ssid
                        when infra_status.infra_category = 2 and jsonb_array_length(switches.updated_switches) = 1 then (switches.updated_switches->0->>'port')::text
                        else coalesce(connected_devices.ssid,'-') end as ssid,`
                    }
                    networkfilterQuery = `and ssid in(${requiredNetworks.map((it: any) => `'${it}'`).join(',')})`
                }

                var requiredFailureEvent: any = Util.toArray(failureReason, true)
                if (requiredFailureEvent?.length) {
                    requiredFailureEvent = requiredFailureEvent.map((it: any) => {
                        if (it == 1) it = `'client.key-mismatch'`
                        else if (it == 3) it = `'aaa-rejected'`
                        else if (it == 2) it = `'aaa-no-response'`
                        return it;
                    });
                    failurefilterQuery = `and event_type in (${requiredFailureEvent.join(',')})`
                }
            }

            if (rssiColumn) {
                if (clientStatus == 'rejected') {
                    rssiQuery = `null as rssi, `
                } else {
                    rssiQuery = `connected_devices.rssi, `
                }
            }
            if (nameColumn) {
                nameQuery = `case when userdevice_lookup.client_name is not null then userdevice_lookup.client_name 
                                           else vendor end as "clientName",` }
            if (channelColumn) {
                if (clientStatus == 'rejected') {
                    channelQuery = `userdevice_events.channel as channel, `
                } else {
                    channelQuery = `connected_devices.channel as channel, `
                }
            }
            if (bandColumn) {
                if (clientStatus == 'rejected') {
                    bandQuery = `case when userdevice_events.band is not null then userdevice_events.band else '-' end as band,`
                } else {
                    bandQuery = `case when connected_devices.band is not null then connected_devices.band else '-' end as band,`
                }
            }
            if (ipaddressColumn) {
                if (clientStatus == 'rejected' || clientStatus == 'disconnected') {
                    ipaddressQuery = `null as "ipv4Address", null as "ipv6Address", null as "ipAddressAt",`
                } else if (clientStatus == 'connected') {
                    ipaddressQuery = `case when connected_devices.infra_id = -1 then null else connected_devices.ipv4_addresses end as "ipv4Address", case when connected_devices.infra_id = -1 then null else connected_devices.ipv6_addresses end as "ipv6Address", case when connected_devices.infra_id = -1 then null else connected_devices.ip_address_ts end as "ipAddressAt",`
                }
            }
            if (connectedColumn) {
                if (clientStatus == 'rejected') {
                    connectedQuery = `coalesce(userdevice_events.connected_time,0) as "connectedTime",`
                } else {
                    connectedQuery = `coalesce(connected_devices.connected_time,0) as "connectedTime", connected_devices.last_status_at as "lastStatusAt",`
                }
            }
            if (venueColumn) {
                venueQuery = `coalesce(venues.name,'-') as "venueName",`
                if (clientStatus == 'rejected') {
                    venuejoinQuery = `left join (select name, venue_id from "Venue") venues on(userdevice_events.venue_id = venues.venue_id)`
                } else {
                    venuejoinQuery = `left join (select name, venue_id from "Venue") venues on(connected_devices.venue_id = venues.venue_id)`
                }
            }
            if (aaaReplyColumn || failureReasonColumn) {
               aaaReplyQuery = `aaa_replymsg as "aaaReplyMessage",`
            }
            if (identityColumn) {
                identityQuery = `aaa_username as "aaaUsername",`        
            }
            if (failureReasonColumn) {
                failureReasonQuery = `aaa_server as "aaaServer",
                aaa_port as "aaaPort",
                aaa_rtt as "aaaRTT",
                ${!identityColumn ? `aaa_username as "aaaUsername",` : ''}
                case when event_type = 'client.key-mismatch' then 1
                when event_type = 'aaa-no-response' then 2
                when event_type = 'aaa-rejected' then 3
                end as "failureReason",`
            }

            let search1: any = search
            const searchQuery: string = search ? ` and (
                ${ipaddressColumn && clientStatus == 'connected' ? `"ipv4Address"[1] ilike '%${search}%' or` : ``}
                ${ipaddressColumn && clientStatus == 'connected' ? `"ipv6Address"[1] ilike '%${search}%' or` : ``} 
                ${ssidQuery != '' ? ('ethernet').includes(search?.replace(/\d+/g, '')?.trim()) ? `ssid ilike '%Ethernet${search1.match(/(\d+)/) ? search1?.match(/(\d+)/)[0] - 1 : ``}%' or ssid ilike '%${search}%' or` : `ssid ilike '%${search}%' or` : ``}
                ${venueColumn ? `"venueName" ilike '%${search}%' or` : ``}
                ${bandColumn ? `band ilike '%${search}%' or` : ``}
                ${nameColumn ? `"clientName" ilike '%${search}%' or` : ``}
                ${rssiColumn ? `(rssi)::text ilike '%${search}%' or` : ``}
                ${channelColumn ? `channel ilike '%${search}%' or` : ``}
                ${vlanQuery != '' ? `("vlanId")::text ilike '%${search}%' or` : ``}
                ${identityColumn ? `"aaaUsername" ilike '%${search}%' or` : ''}
                "clientType" ilike '%${search}%' or
                vendor ilike '%${search}%' or 
                "clientMac" ilike '%${search}%' or
                "clientMac" ilike '%${macQueryType1}%' or
                "clientMac" ilike '%${macQueryType2}%'
            )` : ''

            const searchRejectedUEQuery: string = search ? ` and (
                ${ssidQuery != '' ? `ssid ilike '%${search}%' or` : ``}
                ${venueColumn ? `"venueName" ilike '%${search}%' or` : ``}
                ${bandColumn ? `band ilike '%${search}%' or` : ``}
                ${nameColumn ? `"clientName" ilike '%${search}%' or` : ``}
                ${channelColumn ? `channel ilike '%${search}%' or` : ``}
                ${vlanQuery != '' ? `("vlanId")::text ilike '%${search}%' or` : ``}
                ${failureReasonColumn && 'no response from aaa server'.includes(search) ? `"failureReason" = 2 or` : ``} 
                ${failureReasonColumn && 'rejected by aaa server'.includes(search) ? `"failureReason" = 3 or` : ``} 
                ${failureReasonColumn && 'key mismatch'.includes(search) ? `"failureReason" = 1 or` : ``} 
                ${failureReasonColumn ? `"aaaServer" ilike '%${search}%' or ("aaaPort")::text ilike '%${search}%' or ("aaaRTT")::text ilike '%${search}%' or "aaaUsername" ilike '%${search}%' or "aaaReplyMessage" ilike '%${search}%' or` : ``}
                ${aaaReplyColumn ? `"aaaReplyMessage" ilike '%${search}%' or` : ''}
                ${identityColumn ? `"aaaUsername" ilike '%${search}%' or` : ''}
                "clientType" ilike '%${search}%' or
                vendor ilike '%${search}%' or 
                "clientMac" ilike '%${search}%' or
                "clientMac" ilike '%${macQueryType1}%' or
                "clientMac" ilike '%${macQueryType2}%'
            )` : ''

            if (clientStatus == 'connected' || clientStatus == 'disconnected') {
                getClientsQuery = `with 
                ${venuelistQuery}
                infra_status as (
                select mac_address, infra_item_id, infra_display_name, infra_category from public."Infrastructure" where 
                infra_item_id = ${infraId} and is_active = true ${infrastatusQuery}
                )
                ${switchesjsonQuery}
                select * from(select  
                    connected_devices.userdevice_status as "userdeviceStatus", 
                    connected_devices.device_serial as "macAddress", 
                    connected_devices.network_id as "networkId",
                    connected_devices.vendor,
                    (connected_devices.venue_id)::text as "venueId",
                    (connected_devices.org_id)::text as "orgId",
                    connected_devices.timestamp as "lastReportedTime",
                    case when connected_devices.client_type is not null then connected_devices.client_type
                    else 'wireless' end as "clientType",
                    ${bandQuery}
                    ${channelQuery}
                    ${ipaddressQuery}
                    ${rssiQuery}
                    ${ssidQuery}
                    ${vlanQuery}
                    ${infraIdQuery}
                    ${switchesQuery}
                    ${connectedQuery}
                    ${venueQuery}
                    ${nameQuery}
                    ${typeQuery}
                    ${identityQuery}
                    connected_devices.mac as "clientMac"
                    from device_realtime_clients_new connected_devices 
                    ${switchesjoinQuery}
                    inner join infra_status on(
                    (connected_devices.device_serial = infra_status.mac_address 
                    or connected_devices.switches @> json_build_array(json_build_object('mac_address', infra_status.mac_address))::jsonb)
                    and connected_devices.org_id = ${orgId}
                    ${clientstatusQuery}  
                    ${clientStatus == 'disconnected' ? `and connected_devices.timestamp >= '${startDate}' 
                    and connected_devices.timestamp <= '${endDate}'` : ``}
                    )
                    ${venuejoinQuery}
                    left join userdevice_lookup on (
                    userdevice_lookup.mac = connected_devices.mac and
                    userdevice_lookup.org_id = connected_devices.org_id
                    ) ${clientTypeQuery} ${sourcefilterQuery} ${where ? `and connected_devices.org_id = ${orgId}` : `where connected_devices.org_id = ${orgId}`}
                ) data
                where "userdeviceStatus" = '${clientStatus}'
                ${searchQuery} ${bandfilterQuery} ${networkfilterQuery}
                order by ${orderBy} ${order} ${defaultOrderQuery}
                ${offset ? ' offset ' + offset : ''}
                ${limit ? ' limit ' + limit : ''}
                `
            } else if (clientStatus == 'rejected') {
                if (type == 'wired' || clientType == 'wired' || source == 'Switch') {
                    return []
                };

                getClientsQuery = `with 
                ${venuelistQuery}
                infra_status as (
                select mac_address, infra_item_id, infra_display_name, infra_category from public."Infrastructure" where 
                infra_item_id = ${infraId} and is_active = true
                )
                select * from (
                    select distinct on (userdevice_events.mac, userdevice_events.device_serial, userdevice_events.event_type) 
                    userdevice_events.mac as "clientMac",  
                    userdevice_events.device_serial as "macAddress",  
                    coalesce(userdevice_events.vendor,'-') as vendor, 
                    userdevice_events.network_id as "networkId",
                    userdevice_events.venue_id as "venueId", 
                    userdevice_events.org_id as "orgId", 
                    coalesce(userdevice_events.s3_status,'-') as status,
                    ${triedAtColumn ? `userdevice_events.timestamp as "triedAt",` : ``}
                    'wireless' as "clientType",
                    ${infraIdQuery} 
                    ${venueQuery}
                    ${ssidQuery}
                    ${connectedQuery}
                    ${nameQuery}
                    ${typeQuery}
                    ${switchesQuery}
                    ${bandQuery}
                    ${channelQuery}
                    ${ipaddressQuery}
                    ${rssiQuery}
                    ${vlanQuery}
                    ${failureReasonQuery}
                    ${aaaReplyQuery}
                    ${identityQuery}
                    userdevice_events.userdevice_status as "userdeviceStatus"
                    from infra_status inner join userdevice_events on (
                    userdevice_events.infra_id = (infra_status.infra_item_id)::text
                    and userdevice_events.timestamp >= '${startDate}' 
                    and userdevice_events.timestamp <= '${endDate}' 
                    and (userdevice_status = 'rejected' or userdevice_status = 'custom')
                    )
                    left join userdevice_lookup on (
                    userdevice_lookup.mac = userdevice_events.mac and
                    userdevice_lookup.org_id = userdevice_events.org_id
                    ) ${venuejoinQuery}
                    where userdevice_events.org_id = ${orgId} 
                    ${failurefilterQuery}
                    ORDER BY userdevice_events.mac, userdevice_events.device_serial, userdevice_events.event_type, status, timestamp DESC
                ) as rejected_devices 
                where ("userdeviceStatus" = 'rejected' or "userdeviceStatus" = 'custom') 
                ${searchRejectedUEQuery} ${bandfilterQuery} ${networkfilterQuery}
                order by ${orderBy} ${order} ${defaultOrderQuery}
                ${offset ? ' offset ' + offset : ''}
                ${limit ? ' limit ' + limit : ''}`
            }

            //console.log(getClientsQuery);
            let clientDataResponse = await this.DataSource.execute(getClientsQuery);

            // if ((clientStatus == 'connected' && clientType == 'wireless') && clientDataResponse.length) {
            //     clientDataResponse = await this.addNameForSwitches(clientDataResponse);
            // }
            
            if (trafficColumn && clientDataResponse?.length > 0) {
                const { } = await PromisePool.withConcurrency(clientDataResponse?.length)
                    .for(clientDataResponse)
                    .process(async (client: any) => {
                        let clientMac = client.clientMac
                        let intervalInSeconds = 24 * 60 * 60
                        trafficQuery = this.clientGraphQuery.getTrafficTrendForClientForOneDay({clientMac, trafficStartDate, trafficEndDate, startDate, endDate, intervalInSeconds})
                        try {
                            let trafficRes = await this.DataSource.execute(trafficQuery);
                            client['traffic'] = Util.add30minutesToLabel(trafficRes)
                        } catch (e) {
                            client['traffic'] = [
                                {
                                    "label": new Date(startDate),
                                    "tx_bytes": 0,
                                    "rx_bytes": 0
                                },
                                {
                                    "label": new Date(endDate),
                                    "tx_bytes": 0,
                                    "rx_bytes": 0
                                }
                            ];
                        }
                    })
            }

            if (clientStatus == 'disconnected' && clientDataResponse?.length > 0) {
                var bannedPayload = {} as any;
                bannedPayload['orgId'] = orgId;
                var clientArr = [] as any;
                const { } = await PromisePool.withConcurrency(clientDataResponse?.length)
                    .for(clientDataResponse)
                    .process(async (client: any) => {
                        client['banned'] = false;
                        client['blockClientId'] = 0;
                        if (client.clientType == 'wireless') {
                            var obj = {} as any;
                            obj['macAddress'] = client.clientMac.replace(new RegExp(':', "g"), "");
                            obj['networkId'] = client.networkId;
                            clientArr.push(obj);
                        }
                    })
                bannedPayload['clients'] = clientArr;

                let bannedRes = await this.apiClient.interMicroServiceCallUsingReq({method: 'POST', url: `${process.env.NETWORK_URL}/blockClients/verify`, data: bannedPayload});
                if (bannedRes) {
                    let res = bannedRes?.data;
                    const { } = await PromisePool.withConcurrency(clientDataResponse?.length)
                        .for(clientDataResponse)
                        .process(async (client: any) => {
                            for (let i = 0; i < res?.length; i++) {
                                if (client.clientMac == res[i]?.macAddress?.match(/.{2}/g).join(':')) {
                                    client['banned'] = res[i]?.banned;
                                    client['blockClientId'] = res[i]?.blockClientId;
                                }
                            }
                        })
                }
            }
            return clientDataResponse;
        } catch (error) {
            this.error(`ClientsForInfra: infraId: ${infraId} Error: `,error)
            Util.throwInternalError(error)
        }
    }


        //  Infrastructure Client count API
    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.DEVICE.VIEW], checkForVenue: true } })
    @get('/userdevice/infrastructure/{id}/clients1/count', {
        responses: {
            '200': {
                description: 'Client counts retrieved successfully',
                content: {
                    'application/json': {
                        schema: {
                            title: 'InfrastructureUserdeviceCount',
                            description: 'Aggregated client device counts for infrastructure',
                            type: 'object',
                            properties: {
                                all: { type: 'string' },
                                connected: { type: 'string' },
                                historical: { type: 'string' },
                                wired: { type: 'string' },
                                wireless: { type: 'string' },
                                failed: { type: 'string' }
                            }
                        },
                    },
                }
            }
        },
        summary: "Get client device counts for infrastructure",
        description: `Returns aggregated counts of client devices for the specified infrastructure device, categorized by connection status and type. Useful for infrastructure-level monitoring and capacity tracking.

**Purpose:**
Provides summary statistics for clients connected to a specific infrastructure device without returning full records.

**Key Validations:**
- Infrastructure with specified \`id\` must exist and be active
- User must have venue access permissions for infrastructure's venue
- Date range validation for \`startDate\` parameter
- Comma-separated filter parameters validated for format

**Required Fields:**
- \`id\` (path): Infrastructure ID

**Path Parameters:**
- \`id\` (integer, minimum 1): Infrastructure device ID

**Query Parameters:**
- \`clientType\` (string, optional, enum: \`all\`, \`wired\`, \`wireless\`, default \`wireless\`)
- \`search\` (string, optional): Search filter criteria
- \`timezoneOffset\` (string, optional): Timezone offset for timestamps
- \`startDate\` (string, optional, format: date): Historical data cutoff
- \`columns\` (string, optional): Comma-separated column list
- \`source\` (string, optional, enum: \`AP\`, \`Switch\`)
- \`type\` (string, optional, enum: \`wired\`, \`wireless\`)
- \`band\` (string, optional, maxLength 100): Comma-separated bands
- \`ssid\` (string, optional, maxLength 100): SSID filters
- \`failureReason\` (string, optional, maxLength 100): Failure codes (1,2,3)

**Response:**
Returns an object with six count fields:
- \`all\`: Total wired + wireless connected clients
- \`connected\`: Currently connected clients
- \`historical\`: Disconnected clients since \`startDate\`
- \`wired\`: Connected wired clients
- \`wireless\`: Connected wireless clients
- \`failed\`: Rejected authentication attempts (wireless only)

**Behavior:**
- **Multi-hop Switches**: Includes clients from downstream switches when infrastructure is an AP
- **Venue Access Control**: Respects user's venue permissions
- **Historical Counting**: \`historical\` includes disconnected clients within date range
- **Failed Authentication**: Counts rejected clients from \`userdevice_events\` table
- **Wired Filter**: When source=\`Switch\` or type=\`wired\`, \`failed\` is 0
- **Efficient Aggregation**: Single SQL query with conditional counting

**Error Responses:**
- **400**: Invalid parameters (bad dates, invalid enums)
- **403**: Insufficient venue access
- **404**: Infrastructure not found or inactive
- **500**: Database or processing errors`,
    })
    async ClientCountForInfra(
        @param({
            name: 'id',
            in: 'path',
            description: 'infraId',
            required: true,
            schema: { type: 'integer', minimum: 1 },
        })
        infraId: number,
        @param({
            name: 'clientType',
            in: 'query',
            description: 'Client type',
            schema: { type: 'string', enum: ['all', 'wired', 'wireless'], default: 'wireless' },
        })
        clientType: string,
        @param({
            name: 'search',
            in: 'query',
            description: 'Search by name, ip address, mac, network, infra, venue, band, type',
            schema: { type: 'string' },
        })
        search: string,
        @param({
            name: 'timezoneOffset',
            in: 'query',
            description: 'Timezone offset of user',
            schema: { type: 'string' }
        })
        timezoneOffset: string,
        @param({
            name: 'startDate',
            in: 'query',
            description: 'Start date for data',
            schema: { type: 'string', format: 'date' }
        })
        startDate: string,
        @param({
            name: 'columns',
            in: 'query',
            description: 'List of columns with comma seperated [Name, IP Address, Network, Venue, VLAN, Band, Channel, Connected, RSSI, Download, Upload, Failure Reason, Identity, AAA Reply]',
            schema: { type: 'string' },
        })
        columns: string,
        @param({
            name: 'source',
            in: 'query',
            description: 'Client source',
            schema: { type: 'string', enum: ['AP', 'Switch'] },
        })
        source: string,
        @param({
            name: 'type',
            in: 'query',
            description: 'Client type',
            schema: { type: 'string', enum: ['wired', 'wireless'] },
        })
        type: string,
        @param({
            name: 'band',
            in: 'query',
            description: 'Band must be comma seperated',
            schema: { type: 'string', maxLength: 100 }
        })
        band: string,
        @param({
            name: 'ssid',
            in: 'query',
            description: 'ssid must be comma seperated',
            schema: { type: 'string', maxLength: 100 }
        })
        ssid: string,
        @param({
            name: 'failureReason',
            in: 'query',
            description: 'failure reason must be comma seperated (1,2,3)',
            schema: { type: 'string', maxLength: 100 }
        })
        failureReason: string
    ): Promise<any | null> {
        try {
            search = search ? search.trim().toLowerCase() : search

            startDate = startDate ? startDate : moment().utc().format()
            let result = Util.processDate(startDate, startDate, parseInt(timezoneOffset) || 0)
            startDate = result.startDate
            let endDate = result.endDate

            const infraRes = await this.infrastructureRepository.findOne({
                where: { infraItemId: infraId, isActive: true },
            });
            if (infraRes == null) {
                this.error(`ClientCountForInfra: ${infraId} Error: ${ErrorMessage.INFRASTRUCTURE_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
                    ErrorCode.INFRASTRUCTURE_NOT_FOUND,
                )
            }

            let orgId: any = infraRes?.orgId
            const validateOrg = await this.orgUtil.verifyParent(orgId);
            
            this.orgUtil.verifyVenueLevel({ sessionId: orgId })

            var getClientsQuery, getRejectedClientsQuery, switchesjsonQuery, ssidQuery, vlanQuery, switchesjoinQuery, clientTypeQuery,
                bandQuery1, bandQuery2, channelQuery1, channelQuery2, rssiQuery, ipaddressQuery, connectedQuery, venueQuery, nameQuery, bandfilterQuery, whereQuery, networkfilterQuery,
                sourcefilterQuery, allowedVenueListQuery, restrictedVenueListQuery, venuejoinQuery, typeQuery, vlanQuery1, ssidQuery1, connectedQuery1, venuejoinQuery1, 
                failureReasonQuery, failurefilterQuery, aaaReplyQuery, identityQuery;
            var nameColumn, ipaddressColumn, venueColumn, bandColumn, channelColumn, connectedColumn, rssiColumn, failureReasonColumn, aaaReplyColumn, identityColumn;

            getClientsQuery = getRejectedClientsQuery = switchesjsonQuery = ssidQuery = vlanQuery  = switchesjoinQuery = clientTypeQuery =
                bandQuery1 = bandQuery2 = channelQuery1 = channelQuery2 = rssiQuery = ipaddressQuery = connectedQuery = venueQuery = nameQuery = bandfilterQuery = whereQuery = networkfilterQuery =
                sourcefilterQuery = allowedVenueListQuery = restrictedVenueListQuery = venuejoinQuery = typeQuery = vlanQuery1 = ssidQuery1 = connectedQuery1 = venuejoinQuery1 = 
                failureReasonQuery = failurefilterQuery = aaaReplyQuery = identityQuery = '';
            nameColumn = ipaddressColumn = venueColumn = bandColumn = channelColumn = connectedColumn = rssiColumn = failureReasonColumn = aaaReplyColumn = identityColumn = true;
            var where = false;
            var where1 = false;
            var whereQuery1 = ``;
            var macQueryType1;
            var macQueryType2;

            if (clientType == 'wired' || clientType == 'wireless') {
                typeQuery = `and "clientType" = '${clientType}'`
            }

            if (search) {
                var macSearch = search;
                if (macSearch.includes('\'')) {
                    macSearch = macSearch.replace(/'/g, "");
                }
                macQueryType1 = macSearch.match(/.{1,2}/g)!.join(':');
                macQueryType2 = macSearch.split('').reduce((acc: any, char: any, index: any) => (index % 2 === 0 ? acc + char : acc + ':' + char), '');
                if (search?.includes('\'')) {
                    search = search.replace(/'/g, "''");
                }
            }


            switchesjsonQuery =  `
            switches as (
            select
            device_realtime_clients_new.mac,
            jsonb_agg(switch) as updated_switches
            from device_realtime_clients_new
            left join lateral jsonb_array_elements(device_realtime_clients_new.switches) as switch on (switch->>'infra_id')::int is not null
            left join infra_status infra
            on (switch->>'infra_id')::int = infra.infra_item_id
            where (switch->>'infra_id')::int = infra.infra_item_id and device_realtime_clients_new.org_id = ${orgId} 
            group by device_realtime_clients_new.mac
            ),`
 
            switchesjoinQuery = `left join switches on(connected_devices.mac = switches.mac)`

            if (search || clientType == 'all' || clientType == 'wired' || clientType == 'wireless') {

                ssidQuery1 = `coalesce(userdevice_events.ssid,'-') as ssid,`
                ssidQuery = `case when connected_devices.client_type = 'wired' and infra_status.infra_category = 1 then connected_devices.port
                when connected_devices.client_type = 'wireless' and infra_status.infra_category = 1 then connected_devices.ssid
                when infra_status.infra_category = 2 and jsonb_array_length(switches.updated_switches) = 1 then (switches.updated_switches->0->>'port')::text
                else coalesce(connected_devices.ssid,'-') end as ssid,`

                vlanQuery1 = `null as "vlanId",`
                vlanQuery = `case when connected_devices.infra_id = -1 and  connected_devices.switches IS NOT NULL 
                AND jsonb_typeof(connected_devices.switches) = 'array' and jsonb_array_length(connected_devices.switches) > 1 then null 
                when connected_devices.infra_id = -1 and  connected_devices.switches IS NOT NULL 
                AND jsonb_typeof(connected_devices.switches) = 'array' and jsonb_array_length(connected_devices.switches) = 1 then ((switches.updated_switches->0->>'vlan')::json->>0)::int
                else connected_devices.vlan_id end as "vlanId",`

                // infraNameQuery1 = `coalesce(infra_status.infra_display_name,'-') as "infraName",`
                // infraNameQuery = `case when connected_devices.infra_id = -1 then (switches.updated_switches->0->>'name')::text
                //               else coalesce(infra_status.infra_display_name,'-') end as "infraName",`

            }

            if (columns) {
                if (!columns?.includes('Name')) { nameColumn = false; }
                if (!columns?.includes('IP Address')) { ipaddressColumn = false }
                if (!columns?.includes('Network')) { ssidQuery = ''; ssidQuery1 }
                if (!columns?.includes('Venue')) { venueColumn = false }
                if (!columns?.includes('VLAN')) { vlanQuery = ''; vlanQuery1 = '' }
                if (!columns?.includes('Band')) { bandColumn = false }
                if (!columns?.includes('Channel')) { channelColumn = false }
                if (!columns?.includes('Connected')) { connectedColumn = false }
                if (!columns?.includes('RSSI')) { rssiColumn = false }
                if (!columns?.includes('Failure Reason')) { failureReasonColumn = false }
                if (!columns?.includes('AAA Reply')) { aaaReplyColumn = false }
                if (!columns?.includes('Identity')) { identityColumn = false }
            }

            if (clientType == 'all' || clientType == 'wired' || clientType == 'wireless') {
                if (type) {
                    clientTypeQuery = `where connected_devices.client_type = '${type}' `
                    where = true;
                }

                if (source) {
                    if (where) { whereQuery = 'and' } else { whereQuery = 'where'; where = true; }
                    if (source == 'AP') { sourcefilterQuery = `${whereQuery} connected_devices.infra_id != -1 ` }
                    else if (source == 'Switch') { sourcefilterQuery = `${whereQuery} connected_devices.infra_id = -1 ` }
                }

                var requiredBand: any = Util.toArray(band, false)
                if (requiredBand?.length) {
                    bandColumn = true;
                    if (where1) { whereQuery1 = 'and' } else { whereQuery1 = 'where'; where1 = true; }
                    bandfilterQuery = `${whereQuery1} band in(${requiredBand.map((it: any) => `UPPER('${it}')`).join(',')})`;
                }

                var requiredNetworks: any = Util.toArray(ssid, false)
                if (requiredNetworks?.length) {
                    ssidQuery1 = `coalesce(userdevice_events.ssid,'-') as ssid,`
                    ssidQuery = `case when connected_devices.client_type = 'wired' and infra_status.infra_category = 1 then connected_devices.port
                    when connected_devices.client_type = 'wireless' and infra_status.infra_category = 1 then connected_devices.ssid
                    when infra_status.infra_category = 2 and jsonb_array_length(switches.updated_switches) = 1 then (switches.updated_switches->0->>'port')::text
                    else coalesce(connected_devices.ssid,'-') end as ssid,`
                    if (where1) { whereQuery1 = 'and' } else { whereQuery1 = 'where'; where1 = true; }
                    networkfilterQuery = `${whereQuery1} ssid in(${requiredNetworks.map((it: any) => `'${it}'`).join(',')})`
                }

                var requiredFailureEvent: any = Util.toArray(failureReason, false)
                if (requiredFailureEvent?.length) {
                    requiredFailureEvent = requiredFailureEvent.map((it: any) => {
                        if (it == 1) it = `'client.key-mismatch'`
                        else if (it == 3) it = `'aaa-rejected'`
                        else if (it == 2) it = `'aaa-no-response'`
                        return it;
                    });
                    failurefilterQuery = `and event_type in (${requiredFailureEvent.join(',')})`
                }
            }

            if (rssiColumn) { rssiQuery = `connected_devices.rssi, ` }
            if (nameColumn) {
                nameQuery = `case when userdevice_lookup.client_name is not null then userdevice_lookup.client_name 
                                           else vendor end as "clientName",` }
            if (channelColumn) {
                channelQuery2 = `userdevice_events.channel as channel, `
                channelQuery1 = `connected_devices.channel as channel, `
            }
            if (bandColumn) {
                bandQuery2 = `coalesce(userdevice_events.band,'-') as band,`
                bandQuery1 = `coalesce(connected_devices.band,'-') as band,`
            }
            if (ipaddressColumn) {
                ipaddressQuery = ` case when connected_devices.userdevice_status = 'connected' and connected_devices.infra_id != -1 then connected_devices.ipv4_addresses else null end as "ipv4Address", 
                                   case when connected_devices.userdevice_status = 'connected' and connected_devices.infra_id != -1 then connected_devices.ipv6_addresses else null end as "ipv6Address", 
                                   case when connected_devices.userdevice_status = 'connected' and connected_devices.infra_id != -1 then connected_devices.ip_address_ts else null end as "ipAddressAt",`
            }
            if (connectedColumn) {
                connectedQuery = `coalesce(connected_devices.connected_time,0) as "connectedTime",`
                connectedQuery1 = `coalesce(userdevice_events.connected_time,0) as "connectedTime",`
            }
            if (venueColumn) {
                venueQuery = `coalesce(venues.name,'-') as "venueName",`
                venuejoinQuery = `left join (select name, venue_id from "Venue") venues on(connected_devices.venue_id = venues.venue_id)`
                venuejoinQuery1 = `left join (select name, venue_id from "Venue") venues on(userdevice_events.venue_id = venues.venue_id)`
            }
            if (aaaReplyColumn || failureReasonColumn) {
                aaaReplyQuery = `aaa_replymsg as "aaaReplyMessage",`
            }
            if (identityColumn ) {
                identityQuery = `aaa_username as "aaaUsername",`
            }
            if (failureReasonColumn) {
                failureReasonQuery = `aaa_server as "aaaServer",
                aaa_port as "aaaPort",
                aaa_rtt as "aaaRTT",
                ${!identityColumn ? `aaa_username as "aaaUsername",` : ''}
                case when event_type = 'client.key-mismatch' then 1
                when event_type = 'aaa-no-response' then 2
                when event_type = 'aaa-rejected' then 3
                end as "failureReason",`
            }

            let search1: any = search
            const searchQuery: string = search ? ` ${where1 ? 'and' : 'where'} (
                    ${ipaddressColumn ? `"ipv4Address"[1] ilike '%${search}%' or` : ``}
                    ${ipaddressColumn ? `"ipv6Address"[1] ilike '%${search}%' or` : ``} 
                    ${ssidQuery != '' ? ('ethernet').includes(search?.replace(/\d+/g, '')?.trim()) ? `ssid ilike '%Ethernet${search1.match(/(\d+)/) ? search1?.match(/(\d+)/)[0] - 1 : ``}%' or ssid ilike '%${search}%' or` : `ssid ilike '%${search}%' or` : ``}
                    ${venueColumn ? `"venueName" ilike '%${search}%' or` : ``}
                    ${bandColumn ? `band ilike '%${search}%' or` : ``}
                    ${nameColumn ? `"clientName" ilike '%${search}%' or` : ``}
                    ${rssiColumn ? `(rssi)::text ilike '%${search}%' or` : ``}
                    ${channelColumn ? `channel ilike '%${search}%' or` : ``}
                    ${vlanQuery != '' ? `("vlanId")::text ilike '%${search}%' or` : ``}
                    ${identityColumn ? `"aaaUsername" ilike '%${search}%' or` : ''}
                    "clientType" ilike '%${search}%' or 
                    vendor ilike '%${search}%' or 
                    "clientMac" ilike '%${search}%' or
                    "clientMac" ilike '%${macQueryType1}%' or
                    "clientMac" ilike '%${macQueryType2}%'
                )` : ''

            const searchRejectedUEQuery: string = search ? ` and (
                    ${ssidQuery1 != '' ? `ssid ilike '%${search}%' or` : ``}
                    ${venueColumn ? `"venueName" ilike '%${search}%' or` : ``}
                    ${bandColumn ? `band ilike '%${search}%' or` : ``} 
                    ${nameColumn ? `"clientName" ilike '%${search}%' or` : ``}
                    ${channelColumn ? `channel ilike '%${search}%' or` : ``}
                    ${vlanQuery1 != '' ? `("vlanId")::text ilike '%${search}%' or` : ``}
                    ${failureReasonColumn && 'no response from aaa server'.includes(search) ? `"failureReason" = 2 or` : ``} 
                    ${failureReasonColumn && 'rejected by aaa server'.includes(search) ? `"failureReason" = 3 or` : ``} 
                    ${failureReasonColumn && 'key mismatch'.includes(search) ? `"failureReason" = 1 or` : ``} 
                    ${failureReasonColumn ? `"aaaServer" ilike '%${search}%' or ("aaaPort")::text ilike '%${search}%' or ("aaaRTT")::text ilike '%${search}%' or "aaaUsername" ilike '%${search}%' or "aaaReplyMessage" ilike '%${search}%' or` : ``}
                    ${aaaReplyColumn ? `"aaaReplyMessage" ilike '%${search}%' or` : ''}
                    ${identityColumn ? `"aaaUsername" ilike '%${search}%' or` : ''}
                    "clientType" ilike '%${search}%' or 
                    "clientMac" ilike '%${search}%' or
                    "clientMac" ilike '%${macQueryType1}%' or
                    "clientMac" ilike '%${macQueryType2}%'
                )` : ''


            getClientsQuery = `with 
                    infra_status as (
                        select mac_address, infra_item_id, infra_display_name, infra_category from public."Infrastructure" where 
                        infra_item_id = ${infraId} and is_active = true ${allowedVenueListQuery} ${restrictedVenueListQuery}
                    ),
                    ${switchesjsonQuery}
                    clients as (select * from(select
                        connected_devices.userdevice_status as "userdeviceStatus", 
                        connected_devices.vendor,
                        case when connected_devices.client_type is not null then connected_devices.client_type
                        else 'wireless' end as "clientType",
                        connected_devices.timestamp as "lastReportedTime",
                        ${bandQuery1}
                        ${channelQuery1}
                        ${ipaddressQuery}
                        ${rssiQuery}
                        ${ssidQuery}
                        ${vlanQuery}
                        ${connectedQuery}
                        ${venueQuery}
                        ${nameQuery}
                        ${identityQuery}
                        connected_devices.mac as "clientMac"
                        from device_realtime_clients_new connected_devices 
                        ${switchesjoinQuery}
                        inner join infra_status on(
                            connected_devices.device_serial = infra_status.mac_address 
                            or connected_devices.switches @> json_build_array(json_build_object('mac_address', infra_status.mac_address))::jsonb
                            and connected_devices.org_id = ${orgId}
                        )  
                        ${venuejoinQuery}
                        left join userdevice_lookup on (
                        userdevice_lookup.mac = connected_devices.mac and
                        userdevice_lookup.org_id = connected_devices.org_id
                        ) ${clientTypeQuery} ${sourcefilterQuery} ${where ? `and connected_devices.org_id = ${orgId}` : `where connected_devices.org_id = ${orgId}`} 
                         and (userdevice_status != 'disconnected' or (userdevice_status = 'disconnected' and connected_devices.timestamp >= '${startDate}'))
                    ) as data)
                    select
                    count(case when "userdeviceStatus" = 'connected' ${typeQuery} then 1 end)::integer as "connected",
                    count(case when ("userdeviceStatus" = 'disconnected' and "lastReportedTime" >= '${startDate}' 
                    and "lastReportedTime" <= '${endDate}') ${typeQuery} then 1 end)::integer as "historical",
                    count(case when "clientType" = 'wired' and "userdeviceStatus" = 'connected' then 1 end)::integer as "wired",
                    count(case when "clientType" = 'wireless' and "userdeviceStatus" = 'connected' then 1 end)::integer as "wireless"
                    from clients 
                    ${bandfilterQuery} ${networkfilterQuery} ${searchQuery} 
                    `

            getRejectedClientsQuery = `with 
                    infra_status as (
                        select mac_address, infra_item_id,infra_display_name from public."Infrastructure" where 
                        infra_item_id = ${infraId} and is_active = true
                    ),
                    clients as (select * from (
                        select distinct on (userdevice_events.mac, userdevice_events.device_serial, userdevice_events.event_type) 
                        userdevice_events.mac as "clientMac", 
                        coalesce(userdevice_events.vendor,'-') as vendor,
                        userdevice_events.network_id as "networkId",
                        userdevice_events.timestamp as "triedAt",
                        'wireless' as "clientType",
                        ${bandQuery2}
                        ${channelQuery2}
                        ${ssidQuery1}
                        ${vlanQuery1}
                        ${connectedQuery1}
                        ${venueQuery}
                        ${nameQuery}
                        ${failureReasonQuery}
                        ${aaaReplyQuery}
                        ${identityQuery}
                        userdevice_events.userdevice_status as "userdeviceStatus"
                        from infra_status inner join userdevice_events on (
                        userdevice_events.infra_id = (infra_status.infra_item_id)::text
                        and userdevice_events.timestamp >= '${startDate}' 
                        and userdevice_events.timestamp <= '${endDate}' 
                        and (userdevice_status = 'rejected' or userdevice_status = 'custom')
                        )
                        left join userdevice_lookup on (
                        userdevice_lookup.mac = userdevice_events.mac and
                        userdevice_lookup.org_id = userdevice_events.org_id
                        ) ${venuejoinQuery1}
                        where userdevice_events.org_id = ${orgId} 
                        ${failurefilterQuery}
                        ORDER BY userdevice_events.mac, userdevice_events.device_serial, userdevice_events.event_type, timestamp DESC
                    ) as rejected_devices 
                    where ("userdeviceStatus" = 'rejected' or "userdeviceStatus" = 'custom') ${searchRejectedUEQuery})
                    select count(*)::int as rejected from clients ${bandfilterQuery} ${networkfilterQuery}`

            let [otherClients, rejectedClients] = await Promise.all([
                this.DataSource.execute(getClientsQuery),
                (type == 'wired' || clientType == 'wired' || source == 'Switch') ? [{ "rejected": 0 }] : this.DataSource.execute(getRejectedClientsQuery)
            ]);

            let clientCountResponse = {
                "all": otherClients[0] ? otherClients[0]?.wired + otherClients[0]?.wireless : 0,
                "connected": otherClients[0] ? otherClients[0]?.connected : 0,
                "historical": otherClients[0] ? otherClients[0]?.historical : 0,
                "wired": otherClients[0] ? otherClients[0]?.wired : 0,
                "wireless": otherClients[0] ? otherClients[0]?.wireless : 0,
                "failed": rejectedClients[0] ? rejectedClients[0]?.rejected : 0
            }

            return clientCountResponse;
        } catch (error) {
            this.error(`ClientCountForInfra infraId: ${infraId} Error: `,error)
            Util.throwInternalError(error)
        }
    }

    private async createScriptBody(macAddress: string, client_mac: string[]): Promise<any> {

        let embededParams = JSON.stringify(client_mac);

        let script = `#!/usr/bin/ucode
push(REQUIRE_SEARCH_PATH, '/usr/share/ucentral/*.uc');

import * as fs from  'fs';

let ubus = require("ubus");
let uci = require("uci");

let ctx = ubus.connect();
if (!ctx) {
        printf("[]\n");
        return 1;
}

let cursor = uci.cursor();
if (!cursor)
	printf("[]\n");

let requested_macs = ${embededParams};
if (!length(requested_macs)) {
	printf("[]\n");
	return 1;
}

let wifiiface  = require("wifi.iface");
let wifistatus = ctx.call("network.wireless", "status") || {};
let wireless   = cursor.get_all("wireless") || {};

let ip4leases = {};
try {
        let fd = fs.open("/tmp/dhcp.leases");
        if (fd) {
                let line;
                while (line = fd.read("line")) {
                        let tokens = split(line, " ");

                        if (length(tokens) < 4)
                                continue;

                        ip4leases[lc(tokens[1])] = {
                                assigned: tokens[0],
                                mac: tokens[1],
                                address: tokens[2],
                                hostname: tokens[3]
                        };
                }
                fd.close();
        }
}
catch (e) {
}

let snoop = ctx.call("dhcpsnoop", "dump") || {};

function getipfromdhcp(mac) {
        let m = lc(mac);
        if (snoop && snoop.dhcp) {
                for (let device in snoop.dhcp) {
                        if (lc(device["mac"]) == m)
                                return device;
                }
        }
        return "";
}

let topology = ctx.call("topology", "mac") || {};
let topo_by_mac = {};
for (let mac, t in topology)
        topo_by_mac[lc(mac)] = t;

let stations = ctx.call("client-sm", "wifistations") || {};
let station_by_mac = {};
for (let ifname, list in stations) {
        for (let assoc in list) {
                if (!assoc.station)
                        continue;
                let m = lc(assoc.station);
                if (!station_by_mac[m])
                        station_by_mac[m] = assoc;
        }
}

let vap_meta = {};
let bssid_to_iface = {};

for (let radio, data in wifistatus) {
	if (!length(data.interfaces))
		continue;

	for (let _, v in data.interfaces) {
		if (!v?.ifname || !wifiiface[v.ifname])
			continue;

		let vap = wifiiface[v.ifname];
		vap_meta[v.ifname] = {
			iface: v.ifname,
                        bssid: vap.bssid,
                        ssid: vap.ssid,
                        channel: vap.channel ? vap.channel[0] : 0,
                        channel_width: vap.ch_width ? +vap.ch_width : null,
                        band: data.config?.band ? uc(data.config.band) : null,
                        network_id: wireless[v.section]?.cloud_id || null
                };

                if (vap.bssid)
                        bssid_to_iface[lc(vap.bssid)] = v.ifname;
        }
}

let station_dyn_vlan = {};

for (let key, list in stations) {
        let parts = split(key, '-v');
        if (!parts || length(parts) < 2)
                continue;

        let vid = int(parts[1]);
        if (!vid)
                continue;

        for (let assoc in list) {
                if (!assoc.station)
                        continue;
                station_dyn_vlan[lc(assoc.station)] = vid;
        }
}

function get_client_stats(mac_in) {
        let mac = mac_in;
        let m   = lc(mac_in);

        let topo = topo_by_mac[m];
        let st   = station_by_mac[m];

        if (!topo && !st && !ip4leases[m] && !length(getipfromdhcp(mac))) {
                return {
                        error: "Client not associated",
                        mac
                };
        }

        let c = {
                client_mac: mac,
                client_name: null,
                ipv4_addresses: [],
                ipv6_addresses: [],
                last_seen: 0,
                bssid: null,
                ssid: null,
                connected: 0,
                inactive: 0,
                tx_duration: 0,
                rx_duration: 0,
                rssi: 0,
                ack_signal: 0,
                ack_signal_avg: 0,
                rx_packets: 0,
                tx_packets: 0,
                rx_bytes: 0,
                tx_bytes: 0,
                tx_retries: 0,
                tx_failed: 0,
                tx_rate:0,
                rx_rate:0,
                client_type: null,
                client_status: null,
                dynamic_vlan: null,
                port: null,
                channel: 0,
                band: null,
                network_id: 0,
                aaa_username: null,
        };

        if (topo) {
                if (length(topo.ipv4))
                        c.ipv4_addresses = topo.ipv4;

                if (length(topo.ipv6))
                        c.ipv6_addresses = topo.ipv6;

                if (topo.last_seen != null)
                        c.last_seen = topo.last_seen;
        }

        if (!length(c.ipv4_addresses)) {
            if (ip4leases[m]?.address)
                push(c.ipv4_addresses, ip4leases[m].address);
            else {
                let ip = getipfromdhcp(mac);
                if (length(ip)) {
                    c.ipv4_addresses = ip.ipaddr;
                    c.client_name = ip.hostname;
                }
            }
        }

        if (st) {
                c.client_status = "connected";
                c.client_type   = "wireless";

                if (st.bssid)
                        c.bssid = st.bssid;

                if (st.hostname && !c.client_name)
                        c.client_name = st.hostname;

                if (st.connected != null)
                        c.connected = st.connected;

                if (st.inactive != null)
                        c.inactive = st.inactive;

                if (st.tx_duration != null)
                        c.tx_duration = st.tx_duration;
                if (st.rx_duration != null)
                        c.rx_duration = st.rx_duration;

                if (st.rssi != null)
                        c.rssi = st.rssi;

                if (st.ack_signal != null)
                        c.ack_signal = st.ack_signal;
                if (st.ack_signal_avg != null)
                        c.ack_signal_avg = st.ack_signal_avg;

                if (st.rx_packets != null)
                        c.rx_packets = st.rx_packets;
                if (st.tx_packets != null)
                        c.tx_packets = st.tx_packets;
                if (st.rx_bytes != null)
                        c.rx_bytes = st.rx_bytes;
                if (st.tx_bytes != null)
                        c.tx_bytes = st.tx_bytes;
                if (st.tx_retries != null)
                        c.tx_retries = st.tx_retries;
                if (st.tx_failed != null)
                        c.tx_failed = st.tx_failed;

                if (st.rx_rate)
                        c.rx_rate = st.rx_rate.bitrate;

                if (st.tx_rate)
                        c.tx_rate = st.tx_rate.bitrate;

                if (station_dyn_vlan[m])
                    c.dynamic_vlan = station_dyn_vlan[m];

                if (st.aaa_username)
                        c.aaa_username = st.aaa_username;

                let iface = st.iface || bssid_to_iface[lc(st.bssid)];
                let vm = iface ? vap_meta[iface] : null;

                if (vm) {
                        c.bssid = vm.bssid;
                        c.channel = vm.channel;
                        c.channel_width = vm.channel_width;
                        c.band = vm.band;
                        c.network_id = int(vm.network_id);
                        c.ssid = vm.ssid;
                }
        }

        if (!st && topo) {
                c.client_type   = "wired";
                c.client_status = "connected";
        }

        return c;
}

let out;

for (let mac in requested_macs) {
        if (!mac || !length(trim(mac)))
                continue;
        out = get_client_stats(mac);
}

printf('%s\n', out);`

        let scrptBody = {
            script: Base64.encode(script),
            serialNumber: macAddress,
            type: "shell",
            timeout: 300,
            when: 0,
            deferred: false
        }

        return scrptBody
    }

    // Client details API
    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.DEVICE.VIEW], checkForVenue: true } })
    @get('/userdevice/{mac}/details', {
        responses: {
            '200': {
                description: 'Client details retrieved successfully',
                content: {
                    'application/json': {
                        schema: {
                            title: 'ClientDetails',
                            description: 'Comprehensive client device information',
                            type: 'object',
                            properties: {
                                ...Util._objectWithoutProperties(clientListProperty, [
                                    "traffic", "vlan", "userdeviceStatus"
                                ]),
                                infraStatus: { type: 'string' },
                                clientStatus: { type: 'string' },
                                port: { type: 'string' },
                                vlan: { type: 'number' },
                                publicIP: { type: 'string' }
                            }
                        },
                    },
                }
            }
        },
        summary: "Get comprehensive details for specific client device",
        description: `Returns detailed information about a specific client device identified by MAC address, including current connection status, infrastructure details, network attributes, signal quality, and session information. Optionally fetches real-time data directly from the infrastructure device.

**Purpose:**
Provides comprehensive client device information for troubleshooting, monitoring, and detailed analysis of individual client connections.

**Key Validations:**
- MAC address must match valid format (XX:XX:XX:XX:XX:XX with hex digits)
- Organization with specified \`orgId\` must exist and user must have access
- User must have venue access permissions for client's associated venue
- Client must be associated with the specified organization

**Required Fields:**
- \`mac\` (path): Client device MAC address
- \`orgId\` (query): Organization ID

**Path Parameters:**
- \`mac\` (string, pattern: [a-fA-F0-9]{2}(:[a-fA-F0-9]{2}){5}): Client MAC address in colon-separated format

**Query Parameters:**
- \`orgId\` (integer, required): Organization ID the client belongs to
- \`realtime\` (boolean, optional): When \`true\`, triggers real-time data fetch directly from infrastructure device via script execution

**Response:**
Returns a detailed client object including:
- \`clientMac\`: Client MAC address
- \`clientName\`: Device hostname or custom name
- \`clientType\`: \`wired\` or \`wireless\`
- \`clientStatus\`: \`connected\` or \`disconnected\`
- \`macAddress\`: Infrastructure device MAC address
- \`infraId\`, \`infraName\`, \`infraStatus\`, \`infraCategory\`: Connected infrastructure details
- \`ipv4Address\`, \`ipv6Address\`: IP addresses (only when connected)
- \`orgId\`, \`venueId\`, \`venueName\`: Organizational hierarchy
- \`vendor\`: Client device manufacturer
- \`ssid\`: Connected network name (wireless only)
- \`networkId\`: Network/VLAN identifier
- \`channel\`, \`channelWidth\`, \`band\`: RF channel information (wireless only)
- \`rssi\`: Signal strength in dBm (wireless only)
- \`connectedTime\`: Duration connected in seconds
- \`lastStatusAt\`, \`lastReportedTime\`: Timestamps
- \`port\`: Switch port (wired only)
- \`vlan\`: VLAN ID
- \`switches\`: Array of switch hop information (multi-hop topology)
- \`rxphyRate\`, \`txphyRate\`: PHY layer rates in Mbps
- \`aaaUsername\`: RADIUS/AAA authentication identity
- \`publicIP\`: Public IP address from external servicewhen available

**Behavior:**
- **Venue Access Control**: Automatically filters by user's allowed/restricted venues
- **Real-time Data**: When \`realtime=true\`, executes uCode script on infrastructure to fetch live clientstatus, bypassing cached data
- **IP Address Filtering**: IPv4/IPv6 addresses only shown when client status is \`connected\`
- **Switch Topology**: For wired clients through switches, enriches switch hop data with infrastructure names
- **Public IP Lookup**: Optionally retrieves public IP from external service for comprehensive diagnostics

**Error Responses:**
- **400**: Invalid MAC address format
- **403**: Insufficient venue access or organization permissions
- **404**: Client not found, organization not found, or venue access denied
- **500**: Database errors, script execution failures, or external service errors`,
    })
    @tags("APIs")
    async ClientData(
        @param({
            name: 'mac',
            in: 'path',
            description: 'Client mac address',
            required: true,
            schema: { type: 'string' },
        })
        mac: string,
        @param({
            name: 'orgId',
            in: 'query',
            description: 'orgId',
            required: true,
            schema: { type: 'number' },
        })
        orgId: number,
        @param({
            name: 'realtime',
            in: 'query',
            description: 'Fetch real-time data for client troubleshooting',
            required: false,
            schema: { type: 'boolean' },
        })
        realtime?: boolean,
    ): Promise<any | null> {
        try {
            const identId = this.currentUser.identityId!;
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

            //Validating venue access
            let checkVenue: boolean = true

            try {
                this.orgUtil.verifyVenueLevel({ sessionId: orgId })
            } catch (e) {
                if (this.currentUser.permissionId != orgId) throw e
                checkVenue = false
            }

            let allowedVenueListQuery = '';
            let restrictedVenueListQuery = '';
            let userDeviceQuery: string;
            let responseObj = {} as any;

            //Gathering allowed venue list
            if (this.currentUser.permissionId == orgId && (this.currentUser.allVenues == false) || checkVenue == false) {
                let allowedVenues = this.currentUser.venues
                let permittedVenues: any = []
                allowedVenues?.map((ele: any) => {
                    if (!ele.permissions.length || ele.permissions.includes("1:device") || ele.permissions.includes("4:device")) {
                        permittedVenues.push(ele.venueId)
                    }
                })
                if (permittedVenues.length) {
                    let allowedVenueList = permittedVenues.join(',')
                    allowedVenueListQuery = `and venue_id in (${allowedVenueList})`
                } else return []
            } // Gather restricted venue list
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
                restrictedVenueListQuery = restrictedVenues.length ? `and venue_id not in (${restrictedVenues.join(',')})` : ''
            }

            // Fetch userdevice data for MAC address
            userDeviceQuery =
                `
                with base as (
                    select *
                    from device_realtime_clients_new
                    where mac = '${mac}' AND org_id = ${orgId}
                    ${allowedVenueListQuery} ${restrictedVenueListQuery}
                ), 
                
                switches as (
                    select 
                        b.mac,
                        b.org_id,
                        jsonb_agg(
                            jsonb_set(
                                sw,
                                '{name}',
                                to_jsonb(i.infra_display_name)
                            )
                        ) AS updated_switches
                    from base b
                    left join lateral jsonb_array_elements(COALESCE(b.switches, '[]'::jsonb)) sw on TRUE
                    left join "Infrastructure" i
                        on i.infra_item_id = (sw->>'infra_id')::int
                    and i.org_id = ${orgId}
                    and i.is_active = true
                    group by b.mac, b.org_id
                )

                select 
                    b.mac AS "clientMac",
                    b.device_serial AS "macAddress",

                    infra.infra_item_id AS "infraId",
                    infra.infra_display_name AS "infraName",
                    infra.status AS "infraStatus",
                    infra.infra_category AS "infraCategory",

                    CASE WHEN b.userdevice_status = 'connected' THEN b.ipv4_addresses END AS "ipv4Address",
                    CASE WHEN b.userdevice_status = 'connected' THEN b.ipv6_addresses END AS "ipv6Address",
                    CASE WHEN b.userdevice_status = 'connected' THEN b.ip_address_ts END AS "ipAddressAt",

                    b.org_id::text AS "orgId",
                    b.venue_id::text AS "venueId",
                    v.name AS "venueName",

                    b.vendor,
                    b.ssid,
                    b.network_id AS "networkId",
                    b.channel,
                    b.channel_width AS "channelWidth",
                    b.band,
                    b.rssi,
                    b.userdevice_status AS "clientStatus",

                    COALESCE(b.client_type, 'wireless') AS "clientType",
                    COALESCE(b.connected_time, 0) AS "connectedTime",

                    b.last_status_at AS "lastStatusAt",
                    b.timestamp AS "lastReportedTime",

                    b.port,
                    b.vlan_id AS vlan,

                    s.updated_switches AS switches,

                    b.rx_phy_rate AS "rxphyRate",
                    b.tx_phy_rate AS "txphyRate",
                    b.aaa_username AS "aaaUsername",

                    u.client_name AS "clientName"

                FROM base b

                LEFT JOIN userdevice_lookup u
                    ON u.mac = b.mac
                    AND u.org_id = ${orgId}

                LEFT JOIN "Venue" v
                    ON v.venue_id = b.venue_id

                LEFT JOIN "Infrastructure" infra
                    ON infra.mac_address = b.device_serial
                    AND infra.is_active = true

                LEFT JOIN switches s
                    ON s.mac = b.mac
                    AND s.org_id = b.org_id
                `
            //console.log(userDeviceQuery)
            let userDeviceResponse = await this.DataSource.execute(userDeviceQuery)

            if (realtime) {
                const ue = userDeviceResponse?.[0];
                if (!ue || !ue.clientMac) {
                    Util.throwCustomError(
                        404,
                        ErrorMessage.MAC_NOT_FOUND,
                        ErrorCode.MAC_NOT_FOUND
                    );
                }

                if (!ue.infraId || !ue.macAddress) {
                    Util.throwCustomError(
                        400,
                        ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
                        ErrorCode.INFRASTRUCTURE_NOT_FOUND
                    );
                }

                if (ue.infraStatus !== 'connected' || ue.clientStatus !== 'connected') {
                    Util.throwCustomError(
                        409,
                        ErrorMessage.INFRASTRUCTURE_OFFLINE,
                        ErrorCode.INFRASTRUCTURE_OFFLINE
                    );
                }

                const _scriptBody = await this.createScriptBody(userDeviceResponse[0]?.macAddress, [mac]);

                var payload:any = {
                    macAddress: userDeviceResponse[0]?.macAddress,
                    siteId: Number(userDeviceResponse[0]?.venueId),
                    script: _scriptBody,
                    infraItemId: userDeviceResponse[0]?.infraId,
                    email: this.currentUser?.email,
                    userName: this.currentUser?.userName,
                    identityId: identId,
                    createdAt: new Date().toISOString(),
                    completedAt: new Date().toISOString(),
                    executedAt: new Date().toISOString(),
                    orgId: orgId,
                    venueId: userDeviceResponse[0]?.venueId
                }

                this.debug(`Script Body: ${JSON.stringify(_scriptBody)}`);
                let scriptResponse: any;
                try {
                    scriptResponse = await this.entityHandler.executeTrigger(payload, {
                        ignoreFirstSuccessResponse: true
                    });

                } catch(err) {
                    this.error('Script execution failed', err);
                }

                if(scriptResponse.data){
                    this.debug(`Script response: ${JSON.stringify(scriptResponse?.data)}`);
                } else {
                    this.error(`Error: ${Util.stringifyError(scriptResponse.error)}`);
                    let cerr = Util.getTipGTWError(scriptResponse.error)

                    Util.throwCustomError(
                        cerr.statusCode || 500,
                        cerr.message || 'Error executing troubleshooting script',
                        cerr.code
                    );
                }
            
                const triggerData = scriptResponse?.data;
                let data: any = {};
                let now = Date.now();
                if (triggerData["payload"]) {
                    const parsedPayload = JSON.parse(triggerData.payload);
        
                    if(parsedPayload?.result && parsedPayload?.result?.status){
                        const statusResult = parsedPayload?.result?.status?.result;
                        data = JSON.parse(statusResult);
                    }
                }
                else if (triggerData?.status?.result != 'pending') {
                    data = JSON.parse(triggerData?.status?.result);

                } else {
                    this.debug(`Returning data from telemetry database.`);
                }

                responseObj = {
                    clientName: ue.clientName,
                    clientMac: data?.mac || ue.clientMac,
                    clientStatus: data?.client_status || ue.clientStatus,
                    clientType: data?.client_type || ue.clientType,
                    infraId: ue.infraId,
                    infraName: ue.infraName,
                    infraStatus: ue.infraStatus,
                    infraCategory: ue.infraCategory,
                    macAddress: ue.macAddress,
                    orgId: ue.orgId,
                    venueId: ue.venueId,
                    venueName: ue.venueName,
                    vendor: ue.vendor,
                    port:  data?.port || ue.port,
                    vlan: typeof data?.dynamic_vlan === 'number' ? data.dynamic_vlan : ue.vlan,
                    connectedTime: data?.connected,
                    networkId: Number(data?.network_id) || ue.networkId,
                    ssid: data?.ssid || ue.ssid,
                    band: data?.band || ue.band, 
                    ipv4Address: data?.ipv4_addresses || ue?.ipv4Address,
                    ipv6Address: data?.ipv6_addresses || ue?.ipv6Address,
                    ipAddressAt: new Date(now).toISOString(),
                    lastStatusAt: typeof data?.connected === 'number' ? new Date(now - data?.connected * 1000).toISOString() : null,
                    txphyRate: typeof data?.tx_rate === 'number' ? data.tx_rate : ue.txphyRate,
                    rxphyRate: typeof data?.rx_rate === 'number' ? data.rx_rate : ue.rxphyRate,  
                    channel: typeof data?.channel === 'number' ? data.channel : ue.channel,
                    channelWidth: typeof data?.channel_width === 'number' ? data.channel_width : ue.channelWidth,
                    rssi: typeof data?.rssi === 'number' ? data.rssi : ue.rssi,
                    ackSignal: typeof data?.ack_signal === 'number' ? data.ack_signal : null,
                    ackSignalAvg: typeof data?.ack_signal_avg === 'number' ? data.ack_signal_avg : null,
                    txDuration: typeof data?.tx_duration === 'number' ? data.tx_duration : null,
                    rxDuration: typeof data?.rx_duration === 'number' ? data.rx_duration : null,
                    rxPackets: typeof data?.rx_packets === 'number' ? data.rx_packets : null,
                    txPackets: typeof data?.tx_packets === 'number' ? data.tx_packets : null,
                    rxBytes: typeof data?.rx_bytes === 'number' ? data.rx_bytes : null,
                    txBytes: typeof data?.tx_bytes === 'number' ? data.tx_bytes : null,
                    txRetries: typeof data?.tx_retries === 'number' ? data.tx_retries : null,
                    txFailed: typeof data?.tx_failed === 'number' ? data.tx_failed : null,
                    aaaUsername: data?.aaa_username || ue?.aaaUsername,
                    switches: ue.switches || []
                };
            }
            else {

                if (userDeviceResponse[0]?.clientMac == null) {

                    // get details for new failed client
                    let failedQuery = `select ue.mac as "clientMac", 
                    ue.device_serial as "macAddress",
                    infra.infra_item_id as "infraId",
                    infra.infra_display_name as "infraName",
                    infra.status as "infraStatus",
                    infra.infra_category as "infraCategory",
                    (ue.org_id)::text as "orgId",
                    (ue.venue_id)::text as "venueId",
                    venue.name as "venueName",
                    ue.vendor,
                    ue.ssid, 
                    ue.network_id as "networkId",
                    ue.channel,
                    ue.band,
                    ue.rssi,
                    'rejected' as "clientStatus",
                    'wireless' as "clientType",
                    coalesce(ue.connected_time,0) as "connectedTime",
                    ue.timestamp as "lastStatusAt",
                    ue.timestamp as "lastReportedTime",
                    ue.port as port,
                    ue.vlan[1]::int as vlan,
                    ue.aaa_username as "aaaUsername",
                    client_name as "clientName"
                    from (select * from userdevice_events where mac = '${mac}' and org_id = ${orgId} ${allowedVenueListQuery} ${restrictedVenueListQuery} order by timestamp desc, ingestion_timestamp desc) as ue
                    left join userdevice_lookup on ( userdevice_lookup.mac = ue.mac and userdevice_lookup.org_id = ${orgId}) 
                    left join (select venue_id, name from "Venue") venue on (ue.venue_id = venue.venue_id)
                    left join (select mac_address, infra_item_id, infra_display_name, status, infra_category from "Infrastructure" where is_active = true) infra on (ue.device_serial = infra.mac_address)
                `

                    let failedRes = await this.DataSource.execute(failedQuery);

                    if (failedRes == null || !failedRes?.length) {
                        this.error(` Error: ${ErrorMessage.MAC_NOT_FOUND} `)
                        Util.throwCustomError(
                            400,
                            ErrorMessage.MAC_NOT_FOUND,
                            ErrorCode.MAC_NOT_FOUND
                        )
                    } else {
                        userDeviceResponse[0] = failedRes[0];
                    }
                }

                if (userDeviceResponse[0]?.clientType == 'wireless') {
                    const cachedValues = await this.RedisClient.get(userDeviceResponse[0]?.deviceSerial + '_stats');
                    userDeviceResponse[0]['publicIP'] = cachedValues.public_ip ? cachedValues.public_ip : null;
                } else {
                    userDeviceResponse[0]['publicIP'] = null;
                }

                responseObj = userDeviceResponse[0];

                if (responseObj?.infraCategory == 2 && responseObj?.switches?.length > 0 && responseObj?.clientStatus == 'connected') {
                    var minLastConnected = null;
                    
                    for (let i = 0; i < responseObj.switches.length; i++) {
                        if (responseObj.switches[i].last_connected) {
                            let curr = responseObj.switches[i].last_connected;
                            if (minLastConnected === null || curr < minLastConnected) {
                                minLastConnected = curr;
                            }
                        }
                    }
                    
                    responseObj.lastReportedTime = minLastConnected != null ? new Date(minLastConnected) : responseObj.lastReportedTime;

                    let lastConnected = minLastConnected;
                    if (lastConnected != null) {
                        lastConnected = new Date(lastConnected)
                        responseObj.lastStatusAt = lastConnected;

                        let currentDate = new Date()
                        let timeDiff = Math.abs(currentDate.getTime() - lastConnected.getTime());
                        let timeDiffInSecond = Math.ceil(timeDiff / 1000);
                        responseObj.connectedTime = timeDiffInSecond ? `${timeDiffInSecond}` : responseObj.connectedTime
                    }
                }

                const rejectedRes = await this.DataSource.execute(`select userdevice_status, channel, band, ssid from userdevice_events where mac = $1 and org_id = $2 and userdevice_status != 'custom' order by timestamp desc, ingestion_timestamp desc limit 1;`, [mac, orgId])
                if (rejectedRes != null && rejectedRes?.length && rejectedRes[0].userdevice_status == 'rejected') {
                    responseObj.channel = rejectedRes[0].channel;
                    responseObj.channelWidth = null;
                    responseObj.band = rejectedRes[0].band;
                    responseObj.ssid = rejectedRes[0].ssid;
                    responseObj.networkId = null;
                    responseObj.vlan = null;
                }

            }
            
            return responseObj;

        } catch (error) {
            this.error(`ClientData: MAC_Address: ${mac} Error: `,error)
            Util.throwInternalError(error)
        }
    }

    searchBySeverity(severityArr: any) {
        try {
            let arr = [];
            let keys = Object.keys(severityMapping)
            for (let i = 0; i < severityArr?.length; i++) {
                if (severityMapping[severityArr[i]] != undefined) {
                    arr.push(severityMapping[severityArr[i]])
                }
            }
            return arr;
        } catch (e) {
            return []
        }
    }



    // Client events API
    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.DEVICE.VIEW], checkForVenue: true } })
    @get('/userdevice/{mac}/events', {
        responses: {
            '200': {
                description: 'Client event list retrieved successfully',
                content: {
                    'application/json': {
                        schema: {
                            title: 'ClientEventList',
                            description: 'Paginated list of client activity events',
                            type: 'object',
                            properties: {
                                ...Util._objectWithProperties(clientListProperty, [
                                    "connectedTime", "lastReportedTime", "infraId", "infraName", "ssid", "channel", "band"
                                ]),
                                event: { type: 'string' },
                                severity: { type: 'string' }
                            }
                        },
                    },
                }
            }
        },
        summary: "Get paginated event history for client device",
        description: `Returns a paginated, filterable, and sortable list of events for the specified client device. Events include connections, disconnections, roaming, authentication failures, and ban/unban actions.

**Purpose:**
Provides detailed event timeline for troubleshooting client connectivity issues, analyzing roaming patterns, and investigating authentication failures.

**Key Validations:**
- MAC address must match valid format (XX:XX:XX:XX:XX:XX)
- Organization with specified \`orgId\` must exist
- User must have venue access for client's associated venues
- Date range validation for \`startDate\` and \`endDate\` parameters

**Required Fields:**
- \`mac\` (path): Client MAC address
- \`orgId\` (query): Organization ID

**Path Parameters:**
- \`mac\` (string): Client MAC address in colon-separated format

**Query Parameters:**
- \`orgId\` (integer, required): Organization ID
- \`offset\` (integer, default 0): Pagination offset
- \`limit\` (integer, default 25, max 1000): Records per page
- \`startDate\` (string, format: date): Event history start date
- \`endDate\` (string, format: date): Event history end date
- \`timezoneOffset\` (string, optional): Timezone offset in minutes
- \`eventType\` (string, optional, enum: \`all\`, \`failures\`, \`roaming\`, default \`all\`): Filter by event category
- \`severity\` (string, optional, maxLength 100): Comma-separated severity levels (1,2,3)
- \`event\` (string, optional, maxLength 1000): Comma-separated event names (Connect, Reconnect, Disconnect, Roaming, PSK/Passphrase Mismatch, AAA Server not Responding, AAA Server Rejected Authentication, Banned, Unbanned)
- \`search\` (string, optional): Search across all event fields including infra name, ssid, channel, band, severity, event type, VLAN, port, RSSI, AAA details, roaming attributes, disconnect reason, RADIUS attributes
- \`orderBy\` (string, optional, enum: \`severity\`, \`event\`, \`timestamp\`): Sort field
- \`order\` (string, optional, enum: \`DESC\`, \`ASC\`): Sort order
- \`lastHour\` (boolean, optional): When \`true\`, returns only events from the last hour

**Event Types:**
1. **Connection Events**: Connect, Reconnect, Disconnect
2. **Roaming Events**: Roaming (includes old/new band, channel, RSSI, SSID, VLAN)
3. **Failure Events**: PSK/Passphrase Mismatch (severity 1), AAA Server not Responding (severity 2), AAA Server Rejected Authentication (severity 3)
4. **Management Events**: Banned, Unbanned

**Response Fields:**
- \`connectedTime\`: Duration of connection in seconds
- \`lastReportedTime\`: Event timestamp
- \`infraId\`, \`infraName\`: Infrastructure details
- \`ssid\`, \`channel\`, \`band\`: Network attributes
- \`event\`: Event type/name
- \`severity\`: Event severity level (1=low, 2=medium, 3=high)
- Additional fields based on event type (VLAN, port, RSSI, AAA details, roaming old/new values)

**Behavior:**
- **Date Range**: When \`lastHour=true\`, overrides \`startDate\`/\`endDate\` with last 60 minutes
- **Event Filtering**: \`eventType=failures\` shows only authentication failure events; \`eventType=roaming\` shows only roaming events
- **Severity Mapping**: 1=Key Mismatch, 2=AAA No Response, 3=AAA Rejected
- **Search Coverage**: Searches across all event attributes including AAA server, port, username, RTT, reply message, roaming attributes
- **Venue Access Control**: Respects user's venue access permissions

**Error Responses:**
- **400**: Invalid MAC format, invalid date range, invalid enum values
- **403**: Insufficient venue or organization access
- **404**: Client not found or organization not found
- **500**: Database errors or query failures`,
    })
    @tags("APIs")
    async ClientEvents(
        @param({
            name: 'mac',
            in: 'path',
            description: 'Client mac address',
            required: true,
            schema: { type: 'string' },
        })
        mac: string,
        @param({
            name: 'orgId',
            in: 'query',
            description: 'orgId',
            required: true,
            schema: { type: 'number' },
        })
        orgId: number,
        @param(offsetProperty) offset: number,
        @param(limitProperty) limit: number,
        @param({
            name: 'startDate',
            in: 'query',
            description: 'Start date for data',
            schema: { type: 'string', format: 'date' }
        })
        startDate: string,
        @param({
            name: 'endDate',
            in: 'query',
            description: 'End date for data',
            schema: { type: 'string', format: 'date' }
        })
        endDate: string,
        @param({
            name: 'timezoneOffset',
            in: 'query',
            description: 'Timezone offset of user',
            schema: { type: 'string' }
        })
        timezoneOffset: string,
        @param({
            name: 'eventType',
            in: 'query',
            description: 'Client event type',
            schema: { type: 'string', enum: ['all', 'failures', 'roaming'], default: 'all' },
        })
        eventType: string,
        @param({
            name: 'severity',
            in: 'query',
            description: 'severity must be comma seperated (1,2,3)',
            schema: { type: 'string', maxLength: 100 }
        })
        severity: string,
        @param({
            name: 'event',
            in: 'query',
            description: 'event must be comma seperated (Connect, Reconnect, Disconnect, Roaming, PSK/Passphrase Mismatch, AAA Server not Responding, AAA Server Rejected Authentication, Banned, Unbanned)',
            schema: { type: 'string', maxLength: 1000 }
        })
        event: string,
        @param({
            name: 'search',
            in: 'query',
            description: 'Search across all event fields including infra name, ssid, channel, band, severity, event type, VLAN, port, RSSI, AAA authentication details (server, port, username, RTT, reply message), roaming attributes (old/new values for band, channel, signal, ssid, VLAN), disconnect reason, and RADIUS attributes',
            schema: { type: 'string' },
        })
        search: string,
        @param({
            name: 'orderBy',
            in: 'query',
            description: 'Sorting key',
            schema: { type: 'string', enum: ['severity', 'event', 'timestamp'] },
        })
        orderBy: string,
        @param({
            name: 'order',
            in: 'query',
            description: 'Sorting order',
            schema: { type: 'string', enum: ['DESC', 'ASC'] },
        })
        order: string,
        @param.query.boolean('lastHour', {required: false, description: 'Set if last hour data required'}) lastHour: boolean
    ): Promise<any | null> {
        try {
            offset = offset ? offset : offsetProperty.schema.default;
            limit = limit ? limit : limitProperty.schema.default;
            search = search ? search.trim().toLowerCase() : search;
            orderBy = orderBy ? orderBy : `timestamp`;
            order = order ? order : 'DESC';

            let re = new RegExp("^[a-fA-F0-9]{2}(:[a-fA-F0-9]{2}){5}$");
            // Validating MAC address
            if (!re.test(mac.toLowerCase())) {
                this.error(`ClientEvents: MAC_Address: ${mac} Error: ${ErrorMessage.INVALID_MAC_ADDRESS}}`)
                Util.throwCustomError(
                    400,
                    ErrorMessage.INVALID_MAC_ADDRESS,
                    ErrorCode.INVALID_MAC_ADDRESS
                )
            }

            //Validating venue access
            let checkVenue: boolean = true

            try {
                this.orgUtil.verifyVenueLevel({ sessionId: orgId })
            } catch (e) {
                if (this.currentUser.permissionId != orgId) throw e
                checkVenue = false
            }

            let allowedVenueListQuery = '';
            let restrictedVenueListQuery = '';
            let eventTypeQuery = '';
            let severityfilterQuery = '';
            let eventfilterQuery = '';
            let clientEventsQuery: string;

            let result = Util.processDateWithInputEndDate(startDate, endDate, parseInt(timezoneOffset) || 0)
            startDate = result.startDate
            endDate = result.endDate

            //Gathering allowed venue list
            if (this.currentUser.permissionId == orgId && (this.currentUser.allVenues == false) || checkVenue == false) {
                let allowedVenues = this.currentUser.venues
                let permittedVenues: any = []
                allowedVenues?.map((ele: any) => {
                    if (!ele.permissions.length || ele.permissions.includes("1:device") || ele.permissions.includes("4:device")) {
                        permittedVenues.push(ele.venueId)
                    }
                })
                if (permittedVenues.length) {
                    let allowedVenueList = permittedVenues.join(',')
                    allowedVenueListQuery = `and venue_id in (${allowedVenueList})`
                } else return []
            } // Gather restricted venue list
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
                restrictedVenueListQuery = restrictedVenues.length ? `and venue_id not in (${restrictedVenues.join(',')})` : ''
            }

            if (eventType == 'failures') {
                eventTypeQuery = `and (event_type in ('client.key-mismatch','aaa-rejected','aaa-no-response'))`
            } else if (eventType == 'roaming') {
                eventTypeQuery = `and event_type = 'client.roaming.pipeline'`
            }

            if (eventType == 'all') {
                var requiredSeverity: any = Util.toArray(severity)
                if (requiredSeverity?.length) {
                    requiredSeverity = this.searchBySeverity(requiredSeverity)
                    severityfilterQuery = `and impact in(${requiredSeverity.map((it: any) => `'${it}'`).join(',')})`
                }

                var requiredEvent: any = Util.toArray(event, false)
                if (requiredEvent?.length) {
                    requiredEvent = requiredEvent.map((it: any) => {
                        if (it == 'Connect') return `'client.join','client.join.pipeline'`;
                        else if (it == 'Reconnect') return `'client.reconnect.pipeline'`;
                        else if (it == 'Disconnect') return `'client.leave','client.leave.pipeline','pipeline.ap.down','pipeline.switch.down'`;
                        else if (it == 'Roaming') return `'client.roaming.pipeline'`;
                        else if (it == 'PSK/Passphrase Mismatch') return `'client.key-mismatch'`;
                        else if (it == 'AAA Server Rejected Authentication') return `'aaa-rejected'`;
                        else if (it == 'AAA Server not Responding') return `'aaa-no-response'`;
                        else if (it == 'Banned') return `'client.banned.pipeline'`;
                        else if (it == 'Unbanned') return `'client.unbanned.pipeline'`;
                        else return null;
                    }).filter((it: any) => it !== null && it !== undefined && it !== '');
                    if (requiredEvent.length) {
                        eventfilterQuery = `and event_type in (${requiredEvent.join(',')})`
                    }
                }
            }

            if (search?.includes('\'')) {
                search = search.replace(/'/g, "''");
            }
            const searchQuery: string = search ? ` and (
                ssid ilike '%${search}%' or
                infra.infra_display_name ilike '%${search}%' or
                band ilike '%${search}%' or
                channel ilike '%${search}%' or
                '${search}' ilike any(vlan) or
                port ilike '%${search}%' or
                (rssi)::text ilike '%${search}%' or
                ${'connect'.includes(search) ? `event_type = 'client.join' or event_type = 'client.join.pipeline' or` : ``}
                ${'reconnect'.includes(search) ? `event_type = 'client.reconnect.pipeline' or` : ``}
                ${'disconnect'.includes(search) ? `event_type = 'client.leave' or event_type = 'client.leave.pipeline' or event_type = 'pipeline.ap.down' or event_type = 'pipeline.switch.down' or` : ``}
                ${'roaming'.includes(search) ? `event_type = 'client.roaming.pipeline' or` : ``}
                ${'key mismatch'.includes(search) || 'psk/passphrase mismatch'.includes(search) ? `event_type = 'client.key-mismatch' or` : ''}
                ${'aaa server not responding'.includes(search) ? `event_type = 'aaa-no-response' or` : ``}
                ${'aaa server rejected authentication'.includes(search) ? `event_type = 'aaa-rejected' or` : ``}
                ${'banned'.includes(search) ? `event_type = 'client.banned.pipeline' or` : ''}
                ${'unbanned'.includes(search) ? `event_type = 'client.unbanned.pipeline' or` : ''}
                oldinfra.infra_display_name ilike '%${search}%' or
				payload::json->>'old_band' ilike '%${search}%' or
				payload::json->>'new_band' ilike '%${search}%' or
				payload::json->>'old_channel' ilike '%${search}%' or
				payload::json->>'new_channel' ilike '%${search}%' or
				payload::json->>'old_signal' ilike '%${search}%' or
				payload::json->>'new_signal' ilike '%${search}%' or
                payload::json->>'old_ssid' ilike '%${search}%' or
				payload::json->>'new_ssid' ilike '%${search}%' or
                (payload::json->>'old_vlan_id')::text ilike '%${search}%' or
                (payload::json->>'new_vlan_id')::text ilike '%${search}%' or
				payload::json->>'new_aaa_server' ilike '%${search}%' or
				payload::json->>'new_aaa_port' ilike '%${search}%' or
				payload::json->>'new_aaa_rtt' ilike '%${search}%' or
                payload::json->>'new_aaa_username' ilike '%${search}%' or
                payload::json->>'new_aaa_replymsg' ilike '%${search}%' or
                payload::json->>'disconnect_reason' ilike '%${search}%' or
                aaa_server ilike '%${search}%' or
                (aaa_port)::text ilike '%${search}%' or
                (aaa_rtt)::text ilike '%${search}%' or
                aaa_username ilike '%${search}%' or
                aaa_replymsg ilike '%${search}%' or
                lower(impact) ilike '%${search}%' or 
                exists ( select 1 from jsonb_to_recordset(CASE WHEN jsonb_typeof(ue.aaa_attributes) = 'array' THEN ue.aaa_attributes ELSE '[]'::jsonb END) 
                as att(attr int, attr_name text, attr_decoded_value text)
                where att.attr_decoded_value ilike '%${search}%' or (att.attr)::text ilike '%${search}%' or att.attr_name ilike '%${search}%')
            )` : ''

            // check added to list connect/disconnect in proper order when both have same timestamp
            var eventOrderQuery = ''
            // if(eventType == 'all' && orderBy == 'timestamp') {
            //     const statusRes = await this.DataSource.execute(`select userdevice_status as status from device_realtime_clients_new where mac = '${macAddress}'`);
            //     if(statusRes[0]?.status == 'connected') {
            //        eventOrderQuery = `, event ${order == 'ASC' ? 'DESC' : 'ASC'}`
            //     }
            // }

            // Latest client events for MAC address
            clientEventsQuery =
                `select connected_time as "connectedTime",
                timestamp as "lastReportedTime",
                impact as severity,
                case when event_type = 'client.join' or event_type = 'client.join.pipeline' then 'Connect'
                when event_type = 'client.leave' or event_type = 'client.leave.pipeline' or event_type = 'pipeline.ap.down' or event_type = 'pipeline.switch.down' then 'Disconnect'
                when event_type = 'client.key-mismatch' then 'PSK/Passphrase Mismatch' 
                when event_type = 'client.roaming.pipeline' then 'Roaming' 
                when event_type = 'client.reconnect.pipeline' then 'Reconnect'
                when event_type = 'aaa-no-response' then 'AAA Server not Responding' 
                when event_type = 'aaa-rejected' then 'AAA Server Rejected Authentication'
                when event_type = 'client.banned.pipeline' then 'Banned'
                when event_type = 'client.unbanned.pipeline' then 'Unbanned'
                else 'Unknown' end as event,
                (infra_id)::int as "infraId",
                infra.infra_display_name as "infraName",
                infra.infra_category as "infraCategory",
                ssid,
                channel,
                band,
                port,
                vlan,
                rssi,
                aaa_server as "aaaServer",
                aaa_port as "aaaPort",
                aaa_rtt as "aaaRTT",
                aaa_username as "aaaUsername",
                aaa_replymsg as "aaaReplyMessage",
                case when event_type = 'client.banned.pipeline' or event_type = 'client.unbanned.pipeline' then (payload::json->>'network_id')::int
				else null end as "networkId",
                case when event_type = 'client.roaming.pipeline' then (payload::json->>'old_infra_id')::int
				else null end as "oldInfraId",
				oldinfra.infra_display_name as "oldInfraName",
                case when event_type = 'client.roaming.pipeline' then payload::json->>'old_band'
				else null end as "oldBand",
                case when event_type = 'client.roaming.pipeline' then payload::json->>'new_band'
				else null end as "newBand",
                case when event_type = 'client.roaming.pipeline' then payload::json->>'old_channel'
				else null end as "oldChannel",
                case when event_type = 'client.roaming.pipeline' then payload::json->>'new_channel'
				else null end as "newChannel",
                case when event_type = 'client.roaming.pipeline' then payload::json->>'old_signal'
				else null end as "oldSignal",
                case when event_type = 'client.roaming.pipeline' then payload::json->>'new_signal'
				else null end as "newSignal",
                case when event_type = 'client.roaming.pipeline' then payload::json->>'old_ssid'
				else null end as "oldSsid",
                case when event_type = 'client.roaming.pipeline' then payload::json->>'new_ssid'
				else null end as "newSsid",
                case when event_type = 'client.roaming.pipeline' then payload::json->>'old_vlan_id'
				else null end as "oldVlanId",
                case when event_type = 'client.roaming.pipeline' then payload::json->>'new_vlan_id'
				else null end as "newVlanId",
                case when event_type = 'client.roaming.pipeline' then payload::json->>'new_aaa_server'
				else null end as "newAaaServer",
                case when event_type = 'client.roaming.pipeline' then payload::json->>'new_aaa_port'
				else null end as "newAaaPort",
                case when event_type = 'client.roaming.pipeline' then payload::json->>'new_aaa_rtt'
				else null end as "newAaaRtt",
                case when event_type = 'client.roaming.pipeline' then payload::json->>'old_aaa_username'
				else null end as "oldAaaUsername",
                case when event_type = 'client.roaming.pipeline' then payload::json->>'new_aaa_username'
				else null end as "newAaaUsername",
                case when event_type = 'client.roaming.pipeline' then payload::json->>'old_aaa_replymsg'
				else null end as "oldAaaReplyMessage",
                case when event_type = 'client.roaming.pipeline' then payload::json->>'new_aaa_replymsg'
				else null end as "newAaaReplyMessage",
                payload::json->>'disconnect_reason' as "disconnectReason",
                attr.radius
                from userdevice_events ue
                left join lateral (
                select jsonb_agg(
                jsonb_build_object(
                    'attribute', att.attr, 
                    'attributeName', att.attr_name, 
                    'attributeValue', att.attr_decoded_value
                ) order by att.attr asc
                ) as radius
                from jsonb_to_recordset(CASE WHEN jsonb_typeof(ue.aaa_attributes) = 'array' THEN ue.aaa_attributes ELSE '[]'::jsonb END) 
                as att(attr int, attr_name text, attr_decoded_value text)
                ) attr on true
                left join (select infra_item_id, infra_display_name, infra_category from "Infrastructure") infra
                on (infra.infra_item_id = (infra_id)::int)
                left join (select infra_item_id, infra_display_name from "Infrastructure") oldinfra
                on (oldinfra.infra_item_id = (payload::json->>'old_infra_id')::int)
                where mac = '${mac}' and org_id = ${orgId} and 
                ${lastHour ? `timestamp >= now() - interval '1 hour' and` : `timestamp >= '${startDate}' and timestamp <= '${endDate}' and`}
                userdevice_status != 'custom' and event_type is not null ${eventTypeQuery} ${severityfilterQuery} ${eventfilterQuery} ${allowedVenueListQuery} ${restrictedVenueListQuery} ${searchQuery}
                order by ${orderBy == 'timestamp' ? `timestamp ${order}, ingestion_timestamp` : orderBy} ${order} ${orderBy == 'timestamp' ? `,userdevice_status ${order == 'ASC' ? 'DESC' : 'ASC'}` : ``} ${eventOrderQuery}
                ${offset ? ' offset ' + offset : ''}
                ${limit ? ' limit ' + limit : ''}`
            //console.log(clientEventsQuery)
            let clientEventsResponse = await this.DataSource.execute(clientEventsQuery)

            return clientEventsResponse;

        } catch (error) {
            this.error(`ClientEvents: MAC_Address: ${mac} Error: `,error)
            Util.throwInternalError(error)
        }
    }

    // Client events count API
    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.DEVICE.VIEW], checkForVenue: true } })
    @get('/userdevice/{mac}/events/count', {
        responses: {
            '200': {
                description: 'Event counts retrieved successfully',
                content: {
                    'application/json': {
                        schema: {
                            title: 'ClientEventCount',
                            description: 'Event counts by category',
                            type: 'object',
                            properties: {
                                all: { type: 'number' },
                                failures: { type: 'number' },
                                roaming: { type: 'number' }
                            }
                        },
                    },
                }
            }
        },
        summary: "Get event counts by category for client device",
        description: `Returns aggregated event counts for the specified client device, categorized by event type (all, failures, roaming). Supports filtering by date range, severity, event names, and search criteria.

**Purpose:**
Provides summary statistics of client activity events for dashboard metrics and quick overview without returning full event records.

**Key Validations:**
- MAC address must match valid format
- Organization with specified \`orgId\` must exist
- User must have venue access for client's venues
- Date range validation for \`startDate\` and \`endDate\`

**Required Fields:**
- \`mac\` (path): Client MAC address
- \`orgId\` (query): Organization ID

**Path Parameters:**
- \`mac\` (string): Client MAC address in colon-separated format

**Query Parameters:**
- \`orgId\` (integer, required): Organization ID
- \`startDate\` (string, format: date): Event history start date
- \`endDate\` (string, format: date): Event history end date
- \`timezoneOffset\` (string, optional): Timezone offset in minutes
- \`severity\` (string, optional, maxLength 100): Comma-separated severity levels (1,2,3)
- \`event\` (string, optional, maxLength 1000): Comma-separated event names to filter
- \`search\` (string, optional): Search filter across event fields
- \`lastHour\` (boolean, optional): When \`true\`, counts only events from last hour

**Response:**
Returns an object with three count fields:
- \`all\`: Total count of all events (connections, disconnections, roaming, failures, bans/unbans)
- \`failures\`: Count of authentication failure events (PSK mismatch, AAA no response, AAA rejected)
- \`roaming\`: Count of roaming events between APs or bands

**Behavior:**
- **Date Range**: When \`lastHour=true\`, overrides date parameters with last 60 minutes
- **Failure Counting**: Includes events with \`userdevice_status='rejected'\` or \`'custom'\`
- **Roaming Counting**: Specifically counts \`event_type='roaming'\` events
- **Search Filter**: Applied across all event attributes when provided
- **Severity Filter**: Filters events matching specified severity levels
- **Efficient Aggregation**: Uses SQL conditional counting for single-query performance

**Error Responses:**
- **400**: Invalid MAC format, invalid date range
- **403**: Insufficient venue or organization access
- **404**: Client or organization not found
- **500**: Database errors`,
    })
    @tags("APIs")
    async ClientEventCount(
        @param({
            name: 'mac',
            in: 'path',
            description: 'Client mac address',
            required: true,
            schema: { type: 'string' },
        })
        mac: string,
        @param({
            name: 'orgId',
            in: 'query',
            description: 'orgId',
            required: true,
            schema: { type: 'number' },
        })
        orgId: number,
        @param({
            name: 'startDate',
            in: 'query',
            description: 'Start date for data',
            schema: { type: 'string', format: 'date' }
        })
        startDate: string,
        @param({
            name: 'endDate',
            in: 'query',
            description: 'End date for data',
            schema: { type: 'string', format: 'date' }
        })
        endDate: string,
        @param({
            name: 'timezoneOffset',
            in: 'query',
            description: 'Timezone offset of user',
            schema: { type: 'string' }
        })
        timezoneOffset: string,
        @param({
            name: 'severity',
            in: 'query',
            description: 'severity must be comma seperated (1, 2, 3)',
            schema: { type: 'string', maxLength: 100 }
        })
        severity: string,
        @param({
            name: 'event',
            in: 'query',
            description: 'event must be comma seperated (Connect, Reconnect, Disconnect, Roaming, PSK/Passphrase Mismatch, AAA Server not Responding, AAA Server Rejected Authentication, Banned, Unbanned)',
            schema: { type: 'string', maxLength: 1000 }
        })
        event: string,
        @param({
            name: 'search',
            in: 'query',
            description: 'Search across all event fields including infra name, ssid, channel, band, severity, event type, VLAN, port, RSSI, AAA authentication details (server, port, username, reply message, RTT), roaming attributes (old/new values for band, channel, signal, ssid, VLAN), disconnect reason, and RADIUS attributes',
            schema: { type: 'string' },
        })
        search: string,
        @param.query.boolean('lastHour', {required: false, description: 'Set if last hour data required'}) lastHour: boolean
    ): Promise<any | null> {
        try {
            let re = new RegExp("^[a-fA-F0-9]{2}(:[a-fA-F0-9]{2}){5}$");
            search = search ? search.trim().toLowerCase() : search;

            // Validating MAC address
            if (!re.test(mac.toLowerCase())) {
                this.error(`ClientEventCount: MAC_Address: ${mac} Error: ${ErrorMessage.INVALID_MAC_ADDRESS}}`)
                Util.throwCustomError(
                    400,
                    ErrorMessage.INVALID_MAC_ADDRESS,
                    ErrorCode.INVALID_MAC_ADDRESS
                )
            }

            //Validating venue access
            let checkVenue: boolean = true

            try {
                this.orgUtil.verifyVenueLevel({ sessionId: orgId })
            } catch (e) {
                if (this.currentUser.permissionId != orgId) throw e
                checkVenue = false
            }

            let allowedVenueListQuery = '';
            let restrictedVenueListQuery = '';
            let severityfilterQuery = '';
            let eventfilterQuery = '';
            let clientEventCountQuery: string;

            let result = Util.processDateWithInputEndDate(startDate, endDate, parseInt(timezoneOffset) || 0)
            startDate = result.startDate
            endDate = result.endDate

            //Gathering allowed venue list
            if (this.currentUser.permissionId == orgId && (this.currentUser.allVenues == false) || checkVenue == false) {
                let allowedVenues = this.currentUser.venues
                let permittedVenues: any = []
                allowedVenues?.map((ele: any) => {
                    if (!ele.permissions.length || ele.permissions.includes("1:device") || ele.permissions.includes("4:device")) {
                        permittedVenues.push(ele.venueId)
                    }
                })
                if (permittedVenues.length) {
                    let allowedVenueList = permittedVenues.join(',')
                    allowedVenueListQuery = `and venue_id in (${allowedVenueList})`
                } else return []
            } // Gather restricted venue list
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
                restrictedVenueListQuery = restrictedVenues.length ? `and venue_id not in (${restrictedVenues.join(',')})` : ''
            }


            var requiredSeverity: any = Util.toArray(severity)
            if (requiredSeverity?.length) {
                requiredSeverity = this.searchBySeverity(requiredSeverity)
                severityfilterQuery = `and impact in(${requiredSeverity.map((it: any) => `'${it}'`).join(',')})`
            }

            var requiredEvent: any = Util.toArray(event, false)
            if (requiredEvent?.length) {
                requiredEvent = requiredEvent.map((it: any) => {
                    if (it == 'Connect') return `'client.join','client.join.pipeline'`;
                    else if (it == 'Reconnect') return `'client.reconnect.pipeline'`;
                    else if (it == 'Disconnect') return `'client.leave','client.leave.pipeline','pipeline.ap.down','pipeline.switch.down'`;
                    else if (it == 'Roaming') return `'client.roaming.pipeline'`;
                    else if (it == 'PSK/Passphrase Mismatch') return `'client.key-mismatch'`;
                    else if (it == 'AAA Server Rejected Authentication') return `'aaa-rejected'`;
                    else if (it == 'AAA Server not Responding') return `'aaa-no-response'`;
                    else if (it == 'Banned') return `'client.banned.pipeline'`;
                    else if (it == 'Unbanned') return `'client.unbanned.pipeline'`;
                    else return null;
                }).filter((it: any) => it !== null && it !== undefined && it !== '');
                if (requiredEvent.length) {
                    eventfilterQuery = `and event_type in (${requiredEvent.join(',')})`
                }
            }

            if (search?.includes('\'')) {
                search = search.replace(/'/g, "''");
            }
            const searchQuery: string = search ? ` and (
                    ssid ilike '%${search}%' or
                    infra.infra_display_name ilike '%${search}%' or
                    band ilike '%${search}%' or
                    channel ilike '%${search}%' or
                    '${search}' ilike any(vlan) or
                    port ilike '%${search}%' or
                    (rssi)::text ilike '%${search}%' or
                    ${'connect'.includes(search) ? `event_type = 'client.join' or event_type = 'client.join.pipeline' or` : ``}
                    ${'reconnect'.includes(search) ? `event_type = 'client.reconnect.pipeline' or` : ``}
                    ${'disconnect'.includes(search) ? `event_type = 'client.leave' or event_type = 'client.leave.pipeline' or event_type = 'pipeline.ap.down' or event_type = 'pipeline.switch.down' or` : ``}
                    ${'roaming'.includes(search) ? `event_type = 'client.roaming.pipeline' or` : ``}
                    ${'key mismatch'.includes(search) || 'psk/passphrase mismatch'.includes(search) ? `event_type = 'client.key-mismatch' or` : ''}
                    ${'aaa server not responding'.includes(search) ? `event_type = 'aaa-no-response' or` : ``}
                    ${'aaa server rejected authentication'.includes(search) ? `event_type = 'aaa-rejected' or` : ``}
                    ${'banned'.includes(search) ? `event_type = 'client.banned.pipeline' or` : ``}
                    ${'unbanned'.includes(search) ? `event_type = 'client.unbanned.pipeline' or` : ``}
                    oldinfra.infra_display_name ilike '%${search}%' or
				    payload::json->>'old_band' ilike '%${search}%' or
				    payload::json->>'new_band' ilike '%${search}%' or
				    payload::json->>'old_channel' ilike '%${search}%' or
				    payload::json->>'new_channel' ilike '%${search}%' or
				    payload::json->>'old_signal' ilike '%${search}%' or
				    payload::json->>'new_signal' ilike '%${search}%' or
                    payload::json->>'old_ssid' ilike '%${search}%' or
                    payload::json->>'new_ssid' ilike '%${search}%' or
                    (payload::json->>'old_vlan_id')::text ilike '%${search}%' or
                    (payload::json->>'new_vlan_id')::text ilike '%${search}%' or
                    payload::json->>'new_aaa_server' ilike '%${search}%' or
                    payload::json->>'new_aaa_port' ilike '%${search}%' or
                    payload::json->>'new_aaa_rtt' ilike '%${search}%' or
                    payload::json->>'new_aaa_username' ilike '%${search}%' or
                    payload::json->>'new_aaa_replymsg' ilike '%${search}%' or
                    payload::json->>'disconnect_reason' ilike '%${search}%' or
                    aaa_server ilike '%${search}%' or
                    (aaa_port)::text ilike '%${search}%' or
                    (aaa_rtt)::text ilike '%${search}%' or
                    aaa_username ilike '%${search}%' or
                    aaa_replymsg ilike '%${search}%' or
                    lower(impact) ilike '%${search}%' or 
                    exists ( select 1 from jsonb_to_recordset(CASE WHEN jsonb_typeof(ue.aaa_attributes) = 'array' THEN ue.aaa_attributes ELSE '[]'::jsonb END) 
                    as att(attr int, attr_name text, attr_decoded_value text)
                    where att.attr_decoded_value ilike '%${search}%' or (att.attr)::text ilike '%${search}%' or att.attr_name ilike '%${search}%')
                )` : ''

            // Latest client events for MAC address
            clientEventCountQuery =
                `with clients as (select connected_time as "connectedTime",
                timestamp as "lastReportedTime",
                impact as severity,
                case when event_type = 'client.join' or event_type = 'client.join.pipeline' then 'Connect'
                when event_type = 'client.leave' or event_type = 'client.leave.pipeline' or event_type = 'pipeline.ap.down' or event_type = 'pipeline.switch.down' then 'Disconnect'
                when event_type = 'client.key-mismatch' then 'PSK/Passphrase Mismatch' 
                when event_type = 'client.roaming.pipeline' then 'Roaming' 
                when event_type = 'client.reconnect.pipeline' then 'Reconnect' 
                when event_type = 'aaa-no-response' then 'AAA Server not Responding' 
                when event_type = 'aaa-rejected' then 'AAA Server Rejected Authentication'
                when event_type = 'client.banned.pipeline' then 'Banned'
                when event_type = 'client.unbanned.pipeline' then 'Unbanned'
                else 'Unknown' end as event,
                (infra_id)::int as "infraId",
                infra.infra_display_name as "infraName",
                ssid,
                channel,
                band,
                port,
                vlan,
                rssi,
                aaa_server,
                aaa_port,
                aaa_rtt,
                aaa_username,
                aaa_replymsg,
                case when event_type = 'client.banned.pipeline' or event_type = 'client.unbanned.pipeline' then (payload::json->>'network_id')::int
				else null end as "networkId",
                case when event_type = 'client.roaming.pipeline' then (payload::json->>'old_infra_id')::int
				else null end as "oldInfraId",
				oldinfra.infra_display_name as "oldInfraName",
                case when event_type = 'client.roaming.pipeline' then payload::json->>'old_band'
				else null end as "oldBand",
                case when event_type = 'client.roaming.pipeline' then payload::json->>'new_band'
				else null end as "newBand",
                case when event_type = 'client.roaming.pipeline' then payload::json->>'old_channel'
				else null end as "oldChannel",
                case when event_type = 'client.roaming.pipeline' then payload::json->>'new_channel'
				else null end as "newChannel",
                case when event_type = 'client.roaming.pipeline' then payload::json->>'old_signal'
				else null end as "oldSignal",
                case when event_type = 'client.roaming.pipeline' then payload::json->>'new_signal'
				else null end as "newSignal",
                case when event_type = 'client.roaming.pipeline' then payload::json->>'old_ssid'
				else null end as "oldSsid",
                case when event_type = 'client.roaming.pipeline' then payload::json->>'new_ssid'
				else null end as "newSsid",
                case when event_type = 'client.roaming.pipeline' then payload::json->>'old_vlan_id'
				else null end as "oldVlanId",
                case when event_type = 'client.roaming.pipeline' then payload::json->>'new_vlan_id'
				else null end as "newVlanId",
                case when event_type = 'client.roaming.pipeline' then payload::json->>'new_aaa_server'
				else null end as "newAaaServer",
                case when event_type = 'client.roaming.pipeline' then payload::json->>'new_aaa_port'
				else null end as "newAaaPort",
                case when event_type = 'client.roaming.pipeline' then payload::json->>'new_aaa_rtt'
				else null end as "newAaaRtt",
                case when event_type = 'client.roaming.pipeline' then payload::json->>'old_aaa_username'
				else null end as "oldAaaUsername",
                case when event_type = 'client.roaming.pipeline' then payload::json->>'new_aaa_username'
				else null end as "newAaaUsername",
                case when event_type = 'client.roaming.pipeline' then payload::json->>'old_aaa_replymsg'
				else null end as "oldAaaReplyMessage",
                case when event_type = 'client.roaming.pipeline' then payload::json->>'new_aaa_replymsg'
				else null end as "newAaaReplyMessage",
                payload::json->>'disconnect_reason' as "disconnectReason"
                from userdevice_events ue
                left join (select infra_item_id, infra_display_name from "Infrastructure") infra
                on (infra.infra_item_id = (infra_id)::int)
                left join (select infra_item_id, infra_display_name from "Infrastructure") oldinfra
                on (oldinfra.infra_item_id = (payload::json->>'old_infra_id')::int)
                where mac = '${mac}' and org_id = ${orgId} and 
                ${lastHour ? `timestamp >= now() - interval '1 hour' and` : `timestamp >= '${startDate}' and timestamp <= '${endDate}' and`}
                userdevice_status != 'custom' and event_type is not null ${severityfilterQuery} ${eventfilterQuery} ${allowedVenueListQuery} ${restrictedVenueListQuery} ${searchQuery}
                order by timestamp desc, ingestion_timestamp desc, userdevice_status asc)
                select count(*)::int as all,
				count(case when event = 'PSK/Passphrase Mismatch' or event = 'AAA Server Rejected Authentication' or event = 'AAA Server not Responding' then 1 end)::int as failures,
				count(case when event = 'Roaming' then 1 end)::int as roaming 
				from clients
                `
            //console.log(clientEventCountQuery)
            let clientEventCountResponse = await this.DataSource.execute(clientEventCountQuery)

            return clientEventCountResponse[0] ? clientEventCountResponse[0] : { "all": 0, "failures": 0, "roaming": 0 };

        } catch (error) {
            this.error(`ClientEventCount: MAC_Address: ${mac} Error: `,error)
            Util.throwInternalError(error)
        }
    }

    // Venue client events API
    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.DEVICE.VIEW], checkForVenue: true } })
    @tags("APIs")
    @get('/venue/{id}/userdevice/events', {
        summary: 'Get client events for a venue',
        description: `Returns a paginated list of client events for the specified venue, with optional inclusion of child venue events.

**Event types returned:**
- \`Connect\` — client joined the network
- \`Reconnect\` — client reconnected
- \`Disconnect\` — client left, or AP/switch went down
- \`Roaming\` — client roamed between access points; includes old/new values for band, channel, signal, SSID, VLAN, and AAA attributes
- \`PSK/Passphrase Mismatch\` — pre-shared key authentication failed
- \`AAA Server not Responding\` — RADIUS server did not respond
- \`AAA Server Rejected Authentication\` — RADIUS server rejected the client
- \`Banned\` / \`Unbanned\` — client was banned or unbanned from a network

**Filtering:**
- \`eventType\`: \`all\` (default), \`failures\` (AAA errors and key mismatches), or \`roaming\`
- \`severity\`: comma-separated numeric values — \`1\`=Minor, \`2\`=Major, \`3\`=Critical (only applicable when \`eventType=all\`)
- \`event\`: comma-separated event name filter (only applicable when \`eventType=all\`)
- \`search\`: full-text match across MAC, SSID, infra name, band, channel, VLAN, port, RSSI, severity, AAA details, roaming attributes, disconnect reason, and RADIUS attributes

**Date range:** Required unless \`lastHour=true\`. When \`lastHour=true\`, returns events from the last 60 minutes and \`startDate\`/\`endDate\` are ignored.

**Sorting:** Defaults to \`timestamp DESC\`. Supported \`orderBy\` values: \`timestamp\`, \`severity\`, \`event\`.

**Pagination:** Uses \`offset\` (default \`0\`) and \`limit\` (default \`10\`).

**Business rules:**
- Returns 404 if the venue does not exist or is inactive.
- When \`children=true\`, events from all direct child venues are included.`,
        responses: {
            '200': {
                description: 'List of client events for the venue',
                content: {
                    'application/json': {
                        schema: {
                            title: 'VenueClientEventList',
                            type: 'array',
                            items: {
                                type: 'object',
                                properties: {
                                    ...Util._objectWithProperties(clientListProperty, [
                                        "clientMac", "connectedTime", "lastReportedTime", "infraId", "infraName", "ssid", "channel", "band"
                                    ]),
                                    event: { type: 'string' },
                                    severity: { type: 'string' },
                                    infraCategory: { type: 'string' },
                                    port: { type: 'string', nullable: true },
                                    vlan: { type: 'array', items: { type: 'string' } },
                                    rssi: { type: 'number', nullable: true },
                                    aaaServer: { type: 'string', nullable: true },
                                    aaaPort: { type: 'integer', nullable: true },
                                    aaaRTT: { type: 'number', nullable: true },
                                    aaaUsername: { type: 'string', nullable: true },
                                    aaaReplyMessage: { type: 'string', nullable: true },
                                    networkId: { type: 'integer', nullable: true },
                                    oldInfraId: { type: 'integer', nullable: true },
                                    oldInfraName: { type: 'string', nullable: true },
                                    oldBand: { type: 'string', nullable: true },
                                    newBand: { type: 'string', nullable: true },
                                    oldChannel: { type: 'string', nullable: true },
                                    newChannel: { type: 'string', nullable: true },
                                    oldSignal: { type: 'string', nullable: true },
                                    newSignal: { type: 'string', nullable: true },
                                    oldSsid: { type: 'string', nullable: true },
                                    newSsid: { type: 'string', nullable: true },
                                    oldVlanId: { type: 'string', nullable: true },
                                    newVlanId: { type: 'string', nullable: true },
                                    newAaaServer: { type: 'string', nullable: true },
                                    newAaaPort: { type: 'string', nullable: true },
                                    newAaaRtt: { type: 'string', nullable: true },
                                    oldAaaUsername: { type: 'string', nullable: true },
                                    newAaaUsername: { type: 'string', nullable: true },
                                    oldAaaReplyMessage: { type: 'string', nullable: true },
                                    newAaaReplyMessage: { type: 'string', nullable: true },
                                    disconnectReason: { type: 'string', nullable: true },
                                    radius: {
                                        type: 'array',
                                        nullable: true,
                                        items: {
                                            type: 'object',
                                            properties: {
                                                attribute: { type: 'integer' },
                                                attributeName: { type: 'string' },
                                                attributeValue: { type: 'string' },
                                            }
                                        }
                                    },
                                },
                                example: {
                                    clientMac: 'aa:bb:cc:dd:ee:ff',
                                    connectedTime: '2024-10-01T08:30:00.000Z',
                                    lastReportedTime: '2024-10-01T09:15:00.000Z',
                                    severity: 'Minor',
                                    event: 'Connect',
                                    infraId: 101,
                                    infraName: 'AP-Floor1',
                                    infraCategory: 'ap',
                                    ssid: 'Corp-WiFi',
                                    channel: '6',
                                    band: '2.4GHz',
                                    port: null,
                                    vlan: ['10'],
                                    rssi: -65,
                                    aaaServer: null,
                                    aaaPort: null,
                                    aaaRTT: null,
                                    aaaUsername: null,
                                    aaaReplyMessage: null,
                                    networkId: null,
                                    oldInfraId: null,
                                    oldInfraName: null,
                                    oldBand: null,
                                    newBand: null,
                                    oldChannel: null,
                                    newChannel: null,
                                    oldSignal: null,
                                    newSignal: null,
                                    oldSsid: null,
                                    newSsid: null,
                                    oldVlanId: null,
                                    newVlanId: null,
                                    newAaaServer: null,
                                    newAaaPort: null,
                                    newAaaRtt: null,
                                    oldAaaUsername: null,
                                    newAaaUsername: null,
                                    oldAaaReplyMessage: null,
                                    newAaaReplyMessage: null,
                                    disconnectReason: null,
                                    radius: null,
                                }
                            }
                        },
                    },
                }
            },
            '400': {
                description: 'Bad request — invalid query parameter value',
                content: {
                    'application/json': {
                        schema: {
                            type: 'object',
                            example: { error: { statusCode: 400, message: 'Invalid query parameter value' } }
                        }
                    }
                }
            },
            '401': {
                description: 'Unauthorized — missing or invalid authentication token',
                content: {
                    'application/json': {
                        schema: {
                            type: 'object',
                            example: { error: { statusCode: 401, message: 'Unauthorized' } }
                        }
                    }
                }
            },
            '403': {
                description: 'Forbidden — caller does not have access to this venue or its parent organization',
                content: {
                    'application/json': {
                        schema: {
                            type: 'object',
                            example: { error: { statusCode: 403, message: 'Forbidden' } }
                        }
                    }
                }
            },
            '404': {
                description: 'Not found — venue does not exist or is inactive',
                content: {
                    'application/json': {
                        schema: {
                            type: 'object',
                            example: { error: { statusCode: 404, message: 'Venue not found' } }
                        }
                    }
                }
            },
            '500': {
                description: 'Internal server error',
                content: {
                    'application/json': {
                        schema: {
                            type: 'object',
                            example: { error: { statusCode: 500, message: 'Internal Server Error' } }
                        }
                    }
                }
            },
        },
    })
    async ClientEventsForVenue(
        @param({
            name: 'id',
            in: 'path',
            description: 'venueId',
            required: true,
            schema: { type: 'integer', minimum: 1 },
        })
        venueId: number,
        @param(offsetProperty) offset: number,
        @param(limitProperty) limit: number,
        @param({
            name: 'startDate',
            in: 'query',
            description: 'Start date for data',
            schema: { type: 'string', format: 'date' }
        })
        startDate: string,
        @param({
            name: 'endDate',
            in: 'query',
            description: 'End date for data',
            schema: { type: 'string', format: 'date' }
        })
        endDate: string,
        @param({
            name: 'timezoneOffset',
            in: 'query',
            description: 'Timezone offset of user',
            schema: { type: 'string' }
        })
        timezoneOffset: string,
        @param({
            name: 'eventType',
            in: 'query',
            description: 'Client event type',
            schema: { type: 'string', enum: ['all', 'failures', 'roaming'], default: 'all' },
        })
        eventType: string,
        @param({
            name: 'severity',
            in: 'query',
            description: 'severity must be comma seperated (1,2,3)',
            schema: { type: 'string', maxLength: 100 }
        })
        severity: string,
        @param({
            name: 'event',
            in: 'query',
            description: 'event must be comma seperated (Connect, Reconnect, Disconnect, Roaming, PSK/Passphrase Mismatch, AAA Server not Responding, AAA Server Rejected Authentication, Banned, Unbanned)',
            schema: { type: 'string', maxLength: 1000 }
        })
        event: string,
        @param({
            name: 'search',
            in: 'query',
            description: 'Search across all event fields including client mac, infra name, ssid, channel, band, severity, event type, VLAN, port, RSSI, AAA authentication details (server, port, username, RTT, reply message), roaming attributes (old/new values for band, channel, signal, ssid, VLAN), disconnect reason, and RADIUS attributes',
            schema: { type: 'string' },
        })
        search: string,
        @param({
            name: 'orderBy',
            in: 'query',
            description: 'Sorting key',
            schema: { type: 'string', enum: ['severity', 'event', 'timestamp'] },
        })
        orderBy: string,
        @param({
            name: 'order',
            in: 'query',
            description: 'Sorting order',
            schema: { type: 'string', enum: ['DESC', 'ASC'] },
        })
        order: string,
        @param.query.boolean('lastHour', {required: false, description: 'Set if last hour data required'}) lastHour: boolean,
        @param({
            name: 'children',
            in: 'query',
            description: 'Set if sub venues should be included or not',
            schema: { type: 'boolean', default: false }
        })
        children: boolean
    ): Promise<any | null> {
        try {
            offset = offset ? offset : offsetProperty.schema.default;
            limit = limit ? limit : limitProperty.schema.default;
            search = search ? search.trim().toLowerCase() : search;
            orderBy = orderBy ? orderBy : `timestamp`;
            order = order ? order : 'DESC';
            children = children ? children : false;

            // Look up venue metadata
            const venueRes = await this.venueRepository.findOne({
                where: { venueId: venueId, isActive: true },
            });
            if (venueRes == null) {
                this.error(`ClientEventsForVenue: ${venueId} Error: ${ErrorMessage.VENUE_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.VENUE_NOT_FOUND,
                    ErrorCode.VENUE_NOT_FOUND,
                )
            }

            let orgId: any = venueRes?.orgId
            // Verify org and venue level access
            await this.orgUtil.verifyParent(orgId);
            this.orgUtil.verifyVenueLevel({ venueId: venueId, sessionId: orgId })

            let venueArr = [] as any;
            if (children) {
                venueArr = venueRes?.children || [];
            }
            venueArr.push(venueId);

            // Parameterized query building
            const params: any[] = [];
            const addParam = (val: any): string => { params.push(val); return `$${params.length}`; };

            let eventTypeQuery = '';
            let severityfilterQuery = '';
            let eventfilterQuery = '';
            let clientEventsQuery: string;

            let result = Util.processDateWithInputEndDate(startDate, endDate, parseInt(timezoneOffset) || 0)
            startDate = result.startDate
            endDate = result.endDate

            // Parameterize venue, org, dates
            const venueParam = addParam(venueArr);
            const orgParam = addParam(orgId);

            let dateFilter: string;
            if (lastHour) {
                dateFilter = `timestamp >= now() - interval '1 hour'`;
            } else {
                dateFilter = `timestamp >= ${addParam(startDate)} and timestamp <= ${addParam(endDate)}`;
            }

            if (eventType == 'failures') {
                eventTypeQuery = `and (event_type in ('client.key-mismatch','aaa-rejected','aaa-no-response'))`
            } else if (eventType == 'roaming') {
                eventTypeQuery = `and event_type = 'client.roaming.pipeline'`
            }

            if (eventType == 'all') {
                let requiredSeverity: any = Util.toArray(severity)
                if (requiredSeverity?.length) {
                    requiredSeverity = this.searchBySeverity(requiredSeverity)
                    severityfilterQuery = `and impact in(${requiredSeverity.map((it: any) => `'${it}'`).join(',')})`
                }

                let requiredEvent: any = Util.toArray(event, false)
                if (requiredEvent?.length) {
                    requiredEvent = requiredEvent.map((it: any) => {
                        if (it == 'Connect') return `'client.join','client.join.pipeline'`;
                        else if (it == 'Reconnect') return `'client.reconnect.pipeline'`;
                        else if (it == 'Disconnect') return `'client.leave','client.leave.pipeline','pipeline.ap.down','pipeline.switch.down'`;
                        else if (it == 'Roaming') return `'client.roaming.pipeline'`;
                        else if (it == 'PSK/Passphrase Mismatch') return `'client.key-mismatch'`;
                        else if (it == 'AAA Server Rejected Authentication') return `'aaa-rejected'`;
                        else if (it == 'AAA Server not Responding') return `'aaa-no-response'`;
                        else if (it == 'Banned') return `'client.banned.pipeline'`;
                        else if (it == 'Unbanned') return `'client.unbanned.pipeline'`;
                        else return null;
                    }).filter((it: any) => it !== null && it !== undefined && it !== '');
                    if (requiredEvent.length) {
                        eventfilterQuery = `and event_type in (${requiredEvent.join(',')})`
                    }
                }
            }

            // Parameterize search — single $N referenced across all ilike clauses
            let searchQuery = '';
            if (search) {
                const sp = addParam(search);
                searchQuery = ` and (
                mac ilike '%' || ${sp} || '%' or
                replace(mac, ':', '') ilike '%' || ${sp} || '%' or
                ssid ilike '%' || ${sp} || '%' or
                infra.infra_display_name ilike '%' || ${sp} || '%' or
                band ilike '%' || ${sp} || '%' or
                channel ilike '%' || ${sp} || '%' or
                ${sp} ilike any(vlan) or
                port ilike '%' || ${sp} || '%' or
                (rssi)::text ilike '%' || ${sp} || '%' or
                ${'connect'.includes(search) ? `event_type = 'client.join' or event_type = 'client.join.pipeline' or` : ``}
                ${'reconnect'.includes(search) ? `event_type = 'client.reconnect.pipeline' or` : ``}
                ${'disconnect'.includes(search) ? `event_type = 'client.leave' or event_type = 'client.leave.pipeline' or event_type = 'pipeline.ap.down' or event_type = 'pipeline.switch.down' or` : ``}
                ${'roaming'.includes(search) ? `event_type = 'client.roaming.pipeline' or` : ``}
                ${'key mismatch'.includes(search) || 'psk/passphrase mismatch'.includes(search) ? `event_type = 'client.key-mismatch' or` : ''}
                ${'aaa server not responding'.includes(search) ? `event_type = 'aaa-no-response' or` : ``}
                ${'aaa server rejected authentication'.includes(search) ? `event_type = 'aaa-rejected' or` : ``}
                ${'banned'.includes(search) ? `event_type = 'client.banned.pipeline' or` : ''}
                ${'unbanned'.includes(search) ? `event_type = 'client.unbanned.pipeline' or` : ''}
                oldinfra.infra_display_name ilike '%' || ${sp} || '%' or
                payload::json->>'old_band' ilike '%' || ${sp} || '%' or
                payload::json->>'new_band' ilike '%' || ${sp} || '%' or
                payload::json->>'old_channel' ilike '%' || ${sp} || '%' or
                payload::json->>'new_channel' ilike '%' || ${sp} || '%' or
                payload::json->>'old_signal' ilike '%' || ${sp} || '%' or
                payload::json->>'new_signal' ilike '%' || ${sp} || '%' or
                payload::json->>'old_ssid' ilike '%' || ${sp} || '%' or
                payload::json->>'new_ssid' ilike '%' || ${sp} || '%' or
                (payload::json->>'old_vlan_id')::text ilike '%' || ${sp} || '%' or
                (payload::json->>'new_vlan_id')::text ilike '%' || ${sp} || '%' or
                payload::json->>'new_aaa_server' ilike '%' || ${sp} || '%' or
                payload::json->>'new_aaa_port' ilike '%' || ${sp} || '%' or
                payload::json->>'new_aaa_rtt' ilike '%' || ${sp} || '%' or
                payload::json->>'new_aaa_username' ilike '%' || ${sp} || '%' or
                payload::json->>'new_aaa_replymsg' ilike '%' || ${sp} || '%' or
                payload::json->>'disconnect_reason' ilike '%' || ${sp} || '%' or
                aaa_server ilike '%' || ${sp} || '%' or
                (aaa_port)::text ilike '%' || ${sp} || '%' or
                (aaa_rtt)::text ilike '%' || ${sp} || '%' or
                aaa_username ilike '%' || ${sp} || '%' or
                aaa_replymsg ilike '%' || ${sp} || '%' or
                lower(impact) ilike '%' || ${sp} || '%' or
                exists ( select 1 from jsonb_to_recordset(CASE WHEN jsonb_typeof(ue.aaa_attributes) = 'array' THEN ue.aaa_attributes ELSE '[]'::jsonb END)
                as att(attr int, attr_name text, attr_decoded_value text)
                where att.attr_decoded_value ilike '%' || ${sp} || '%' or (att.attr)::text ilike '%' || ${sp} || '%' or att.attr_name ilike '%' || ${sp} || '%')
            )`;
            }

            // Parameterize offset/limit
            const offsetClause = offset ? ` offset ${addParam(offset)}` : '';
            const limitClause = limit ? ` limit ${addParam(limit)}` : '';

            // Latest client events for venue
            clientEventsQuery =
                `select mac as "clientMac",
                connected_time as "connectedTime",
                timestamp as "lastReportedTime",
                impact as severity,
                case when event_type = 'client.join' or event_type = 'client.join.pipeline' then 'Connect'
                when event_type = 'client.leave' or event_type = 'client.leave.pipeline' or event_type = 'pipeline.ap.down' or event_type = 'pipeline.switch.down' then 'Disconnect'
                when event_type = 'client.key-mismatch' then 'PSK/Passphrase Mismatch'
                when event_type = 'client.roaming.pipeline' then 'Roaming'
                when event_type = 'client.reconnect.pipeline' then 'Reconnect'
                when event_type = 'aaa-no-response' then 'AAA Server not Responding'
                when event_type = 'aaa-rejected' then 'AAA Server Rejected Authentication'
                when event_type = 'client.banned.pipeline' then 'Banned'
                when event_type = 'client.unbanned.pipeline' then 'Unbanned'
                else 'Unknown' end as event,
                (infra_id)::int as "infraId",
                infra.infra_display_name as "infraName",
                infra.infra_category as "infraCategory",
                ssid,
                channel,
                band,
                port,
                vlan,
                rssi,
                aaa_server as "aaaServer",
                aaa_port as "aaaPort",
                aaa_rtt as "aaaRTT",
                aaa_username as "aaaUsername",
                aaa_replymsg as "aaaReplyMessage",
                case when event_type = 'client.banned.pipeline' or event_type = 'client.unbanned.pipeline' then (payload::json->>'network_id')::int
				else null end as "networkId",
                case when event_type = 'client.roaming.pipeline' then (payload::json->>'old_infra_id')::int
				else null end as "oldInfraId",
				oldinfra.infra_display_name as "oldInfraName",
                case when event_type = 'client.roaming.pipeline' then payload::json->>'old_band'
				else null end as "oldBand",
                case when event_type = 'client.roaming.pipeline' then payload::json->>'new_band'
				else null end as "newBand",
                case when event_type = 'client.roaming.pipeline' then payload::json->>'old_channel'
				else null end as "oldChannel",
                case when event_type = 'client.roaming.pipeline' then payload::json->>'new_channel'
				else null end as "newChannel",
                case when event_type = 'client.roaming.pipeline' then payload::json->>'old_signal'
				else null end as "oldSignal",
                case when event_type = 'client.roaming.pipeline' then payload::json->>'new_signal'
				else null end as "newSignal",
                case when event_type = 'client.roaming.pipeline' then payload::json->>'old_ssid'
				else null end as "oldSsid",
                case when event_type = 'client.roaming.pipeline' then payload::json->>'new_ssid'
				else null end as "newSsid",
                case when event_type = 'client.roaming.pipeline' then payload::json->>'old_vlan_id'
				else null end as "oldVlanId",
                case when event_type = 'client.roaming.pipeline' then payload::json->>'new_vlan_id'
				else null end as "newVlanId",
                case when event_type = 'client.roaming.pipeline' then payload::json->>'new_aaa_server'
				else null end as "newAaaServer",
                case when event_type = 'client.roaming.pipeline' then payload::json->>'new_aaa_port'
				else null end as "newAaaPort",
                case when event_type = 'client.roaming.pipeline' then payload::json->>'new_aaa_rtt'
				else null end as "newAaaRtt",
                case when event_type = 'client.roaming.pipeline' then payload::json->>'old_aaa_username'
				else null end as "oldAaaUsername",
                case when event_type = 'client.roaming.pipeline' then payload::json->>'new_aaa_username'
				else null end as "newAaaUsername",
                case when event_type = 'client.roaming.pipeline' then payload::json->>'old_aaa_replymsg'
				else null end as "oldAaaReplyMessage",
                case when event_type = 'client.roaming.pipeline' then payload::json->>'new_aaa_replymsg'
				else null end as "newAaaReplyMessage",
                payload::json->>'disconnect_reason' as "disconnectReason",
                attr.radius
                from userdevice_events ue
                left join lateral (
                select jsonb_agg(
                jsonb_build_object(
                    'attribute', att.attr,
                    'attributeName', att.attr_name,
                    'attributeValue', att.attr_decoded_value
                ) order by att.attr asc
                ) as radius
                from jsonb_to_recordset(CASE WHEN jsonb_typeof(ue.aaa_attributes) = 'array' THEN ue.aaa_attributes ELSE '[]'::jsonb END)
                as att(attr int, attr_name text, attr_decoded_value text)
                ) attr on true
                left join (select infra_item_id, infra_display_name, infra_category from "Infrastructure") infra
                on (infra.infra_item_id = (infra_id)::int)
                left join (select infra_item_id, infra_display_name from "Infrastructure") oldinfra
                on (oldinfra.infra_item_id = (payload::json->>'old_infra_id')::int)
                where venue_id = ANY(${venueParam}::int[]) and org_id = ${orgParam} and
                ${dateFilter} and
                userdevice_status != 'custom' and event_type is not null ${eventTypeQuery} ${severityfilterQuery} ${eventfilterQuery} ${searchQuery}
                order by mac ${order}, ${orderBy == 'timestamp' ? `timestamp ${order}, ingestion_timestamp` : orderBy} ${order} ${orderBy == 'timestamp' ? `,userdevice_status ${order == 'ASC' ? 'DESC' : 'ASC'}` : ``}
                ${offsetClause}
                ${limitClause}`

            let clientEventsResponse = await this.DataSource.execute(clientEventsQuery, params)

            return clientEventsResponse;

        } catch (error) {
            this.error(`ClientEventsForVenue: venueId: ${venueId} Error: `,error)
            Util.throwInternalError(error)
        }
    }

    async addNameForSwitches(clientDataResponse: any) {
        const infraids = Array.from(new Set(clientDataResponse.reduce((acc: any, it: any) => {
            if (it?.switches && Array.isArray(it.switches) && it.switches?.length)
                acc = acc.concat(it?.switches?.map((its: any) => its.infra_id));
            return acc;
        }, [])))

        if (infraids.length) {
            const infraNameRes = await this.DataSource.execute(`select infra_display_name as name, infra_item_id from "Infrastructure" where infra_item_id in (${infraids.join(',')}) and is_active = true`)
            if (infraNameRes.length) {
                clientDataResponse = clientDataResponse.map((it: any) => {
                    if (it?.switches && Array.isArray(it.switches) && it.switches?.length) {
                        it.switches = it?.switches.map((sw: any) => {
                            const infra = infraNameRes.find((inr: any) => inr.infra_item_id == sw.infra_id);
                            if (infra) {
                                sw.name = infra.name;
                            }
                            return sw;
                        })
                    }
                    return it;
                })
            }
        }
        
        return clientDataResponse;
    }
}
