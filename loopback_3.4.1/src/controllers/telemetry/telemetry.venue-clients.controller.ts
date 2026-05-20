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
    response,
    tags
} from '@loopback/rest';

import {
    BaseLogger
} from '../../logging';

import {
    OrgUtility
} from '../../services/validateorg.service';

import {
    VenueRepository,
} from '../../repositories';
import { clientListProperty } from '../properties';
import { offsetProperty, limitProperty } from './telemetry.userdevices.controller';
import { VenueClientFlatGrid } from '../../services/datagrid/client';



export class TelemetryVenueClientsController extends BaseLogger {
    constructor(
        @repository(VenueRepository) public venueRepository: VenueRepository,
        @inject('services.org-service') private orgUtil: OrgUtility,
        @inject(AuthenticationBindings.CURRENT_USER, { optional: true }) private currentUser: IdentityContext,
        @inject('services.venue-client-flat-grid') private venueClientFlatGrid: VenueClientFlatGrid,

    ) {
        currentUser = currentUser || {}
        super({ method: currentUser.method, identifier: `${currentUser.tokenType} user:${currentUser?.identityId || 'unknown'}`, url: currentUser.url, os: currentUser.os, browser: currentUser.browser })
    }





    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.DEVICE.VIEW], checkForVenue: true } })
    @get('/userdevice/venue/{id}/clients', {
        summary: 'Get paginated client device data grid for venue',
        description: `Returns a paginated, filterable, and sortable data grid of client devices at the specified venue with extensive filtering options, column selection, and venue-level access control.

**Purpose:**
- Retrieve comprehensive client device list for venue with advanced filtering
- Support data grid operations: pagination, sorting, searching, column selection
- Enable multi-dimensional filtering by status, type, band, network, infrastructure, failure reason
- Provide hierarchical venue aggregation with child venue inclusion
- Support both connected and rejected client views

**Key Validations:**
- Venue must exist and be active
- User must have access to the venue's organization
- User must have venue-level access permissions for the specific venue
- Search input sanitized (trimmed and lowercased)
- Column names validated against allowed list

**Path Parameters:**
- \`id\` (number, required): Venue ID

**Query Parameters:**
- \`order\` (string, optional): Sorting order (\`DESC\` or \`ASC\`, default: \`ASC\`)
- \`orderBy\` (string, optional): Sorting column (options: Name, Organization, Infrastructure, Venue, Mac, Band, Channel, Network, Connected, Tried At, Failure Reason, VLAN, RSSI, Identity, AAA Reply, First Connected At; default: \`clientMac\`)
- \`children\` (boolean, optional): Include child venues in results (default: \`false\`)
- \`search\` (string, optional): Search across name, IP address, MAC, network, infrastructure, venue, band, type
- \`offset\` (number, optional): Pagination offset (default: \`0\`)
- \`limit\` (number, optional): Page size (default: \`10\`, minimum: \`1\`)
- \`timezoneOffset\` (string, optional): User's timezone offset for date formatting
- \`startDate\` (string, optional): Start date filter (format: date)
- \`clientStatus\` (string, optional): Filter by status (\`all\`, \`connected\`, \`disconnected\`, \`rejected\`; default: \`connected\`)
- \`clientType\` (string, optional): Filter by type (\`all\`, \`wired\`, \`wireless\`; default: \`wireless\`)
- \`columns\` (string, optional): Comma-separated column list (options: Name, IP Address, Network, Organization, Infrastructure, Venue, VLAN, Band, Channel, Connected, RSSI, Download, Upload, Tried At, Failure Reason, Identity, AAA Reply, First Connected At, Traces Status)
- \`source\` (string, optional): Filter by source (\`AP\` or \`Switch\`)
- \`type\` (string, optional): Filter by connection type (\`wired\` or \`wireless\`)
- \`band\` (string, optional): Comma-separated band filter (e.g., \`2.4GHz,5GHz\`)
- \`venueIds\` (string, optional): Comma-separated venue IDs filter
- \`infraIds\` (string, optional): Comma-separated infrastructure IDs filter
- \`ssid\` (string, optional): Comma-separated SSID/network filter
- \`failureReason\` (string, optional): Comma-separated failure reason codes filter (e.g., \`1,2,3\`)

**Response:**
- Returns array of client device objects with properties based on selected columns
- Default properties include: MAC address, name, IP address, infrastructure, venue, network, band, channel, connection status, RSSI, etc.
- Column selection allows customizing returned fields
- Pagination metadata may be included

**Behavior:**
- Venue access validated through \`verifyVenueLevel\` check
- When \`children=true\`: includes clients from descendant venues
- When \`clientStatus='rejected'\`: routes to rejected clients grid with filtered columns
  - Excluded columns for rejected clients: IP Address, VLAN, RSSI, Connected, First Connected At
- When \`clientStatus\` is not \`rejected\`: routes to standard clients grid
- Search performed across multiple fields (case-insensitive)
- Comma-separated filters support multi-value selection
- Banned validation callback enforced for security
- Default sorting by \`clientMac\` in ascending order
- Default pagination: offset \`0\`, limit \`10\`
- Default filters: \`clientStatus='connected'\`, \`clientType='wireless'\`, \`children=false\`

**Error Responses:**
- \`404\`: Venue not found
- \`403\`: Access denied to organization or venue
- \`500\`: Internal server error`,
        responses: {
            '200': {
                description: 'successful operation',
                content: {
                    'application/json': {
                        schema: {
                            title: 'VenueUserdeviceList',
                            description: 'Client list for a venue',
                            type: 'array',
                            items: {
                                type: 'object',
                                properties: clientListProperty
                            }
                        },
                    },
                }
            }
        }
    })
    @tags("APIs")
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
            schema: { type: 'string', enum: ['Name', 'Organization', 'Infrastructure', 'Venue', 'Mac', 'Band', 'Channel', 'Network', 'Connected', 'Tried At', 'Failure Reason', 'VLAN', 'RSSI', 'Identity', 'AAA Reply', 'First Connected At'] },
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
            schema: { type: 'string', enum: ['all', 'connected', 'disconnected', 'rejected'], default: 'connected' },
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
            description: 'List of columns with comma seperated [Name, IP Address, Network, Organization, Infrastructure, Venue, VLAN, Band, Channel, Connected, RSSI, Download, Upload, Tried At, Failure Reason, Identity, AAA Reply, First Connected At, Traces Status]',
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
            clientStatus =  clientStatus ?? 'connected'
            children = children ?? false
            clientType = clientType ?? 'wireless'
            const _columns = Util.toArray(columns ? columns.trim() : '', false) as string[];

            const venueRes = await this.venueRepository.findOne({
                where: { venueId: venueId, isActive: true },
                fields: { orgId: true }
            });
            if (!venueRes) {
                this.error(`ClientsForVenue: ${venueId} Error: ${ErrorMessage.VENUE_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.VENUE_NOT_FOUND,
                    ErrorCode.VENUE_NOT_FOUND,
                )
            }

            await this.orgUtil.verifyParent(venueRes?.orgId!);

            this.orgUtil.verifyVenueLevel({ venueId: venueId, sessionId: venueRes?.orgId! })
            

            const params = {
                venueId,
                order,
                orderBy,
                search,
                offset,
                limit,
                timezoneOffset,
                clientStatus,
                clientType,
                columns:_columns,
                source,
                type,
                band,
                ssid,
                failureReason,
                orgId: venueRes?.orgId,
                infraIds,
                venueIds,
                children,
                bannedValidationCallback: (options: any) => this.orgUtil.bannedValidationCallback(options)
            }
            if(clientStatus == 'rejected'){
                return this.venueClientFlatGrid.getRejectedClients({...params,columns:_columns.filter((it: string) => !['IP Address', 'VLAN', 'RSSI','Connected','First Connected At'].includes(it))})
            }
            return this.venueClientFlatGrid.getClients(params)
           
            
        } catch (error) {
            this.error(`ClientsForVenue venueId: ${venueId} Error: `, error)
            Util.throwInternalError(error)
        }
    }


    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.DEVICE.VIEW], checkForVenue: true } })
    @get('/userdevice/venue/{id}/clients/count', {
        summary: 'Get filtered client device counts for venue',
        description: `Returns aggregated counts of client devices at the specified venue broken down by status and type categories with extensive filtering support.

**Purpose:**
- Retrieve client device count metrics for venue across multiple dimensions
- Support filtering to provide counts matching specific search/filter criteria
- Enable hierarchical venue aggregation with child venue inclusion
- Provide combined counts for connected and rejected clients
- Support data grid synchronization with count totals

**Key Validations:**
- Venue must exist and be active
- User must have access to the venue's organization
- User must have venue-level access permissions for the specific venue
- Search input sanitized (trimmed and lowercased)
- Column names validated against allowed list

**Path Parameters:**
- \`id\` (number, required): Venue ID

**Query Parameters:**
- \`children\` (boolean, optional): Include child venues in count aggregation (default: \`false\`)
- \`search\` (string, optional): Search filter across name, IP address, MAC, network, infrastructure, venue, band, type
- \`columns\` (string, optional): Comma-separated column list (options: Name, IP Address, Network, Infrastructure, Venue, VLAN, Band, Channel, Connected, RSSI, Download, Upload, Failure Reason, Identity, AAA Reply, First Connected At)
- \`source\` (string, optional): Filter by source (\`AP\` or \`Switch\`)
- \`type\` (string, optional): Filter by connection type (\`wired\` or \`wireless\`)
- \`band\` (string, optional): Comma-separated band filter (e.g., \`2.4GHz,5GHz\`)
- \`venueIds\` (string, optional): Comma-separated venue IDs filter
- \`infraIds\` (string, optional): Comma-separated infrastructure IDs filter
- \`ssid\` (string, optional): Comma-separated SSID/network filter
- \`failureReason\` (string, optional): Comma-separated failure reason codes filter (e.g., \`1,2,3\`)

**Response:**
- Returns object with count breakdown properties:
- \`all\` (string): Total count of all clients matching filters
- \`connected\` (string): Count of currently connected clients
- \`historical\` (string): Count of historical/disconnected clients
- \`wired\` (string): Count of wired clients
- \`wireless\` (string): Count of wireless clients
- \`failed\` (string): Count of rejected/failed connection attempts
- All counts respect applied filters and search criteria

**Behavior:**
- Venue access validated through \`verifyVenueLevel\` check
- When \`children=true\`: includes counts from descendant venues
- Parallel execution of two count queries:
  - Standard clients count with \`clientStatus='all'\` and \`clientType='all'\`
  - Rejected clients count with \`clientStatus='rejected'\` and filtered columns
- Rejected clients count excludes columns: IP Address, VLAN, RSSI, Connected, First Connected At
- Results merged from both queries to provide comprehensive breakdown
- Search and all filters applied to both count queries
- Counts reflect exact same filters available in clients list endpoint
- Default: \`children=false\`

**Error Responses:**
- \`404\`: Venue not found
- \`403\`: Access denied to organization or venue
- \`500\`: Internal server error`,
        responses: {
            '200': {
                description: 'successful operation',
                content: {
                    'application/json': {
                        schema: {
                            title: 'VenueUserdeviceCount',
                            description: 'Client count for an venue',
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
        }
    })
    @tags("APIs")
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
            name: 'columns',
            in: 'query',
            description: 'List of columns with comma seperated [Name, IP Address, Network, Infrastructure, Venue, VLAN, Band, Channel, Connected, RSSI, Download, Upload, Failure Reason, Identity, AAA Reply, First Connected At]',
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
            children = children ?? false
            const _columns = Util.toArray(columns ? columns.trim() : '', false) as string[];

            const venueRes = await this.venueRepository.findOne({
                where: { venueId: venueId, isActive: true },
                fields: { orgId: true }
            });
            if (!venueRes) {
                this.error(`ClientsForVenue: ${venueId} Error: ${ErrorMessage.VENUE_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.VENUE_NOT_FOUND,
                    ErrorCode.VENUE_NOT_FOUND,
                )
            }

            await this.orgUtil.verifyParent(venueRes?.orgId!);

            this.orgUtil.verifyVenueLevel({ venueId: venueId, sessionId: venueRes?.orgId! })
            

            const params = {
                venueId,
                search,
                clientStatus: 'all',
                clientType: 'all',
                columns:_columns,
                source,
                type,
                band,
                ssid,
                failureReason,
                orgId: venueRes?.orgId,
                infraIds,
                venueIds,
                children
            }
            
            const [clientClount, failedCount] = await Promise.all([
                this.venueClientFlatGrid.getClientsCount(params),
                this.venueClientFlatGrid.getRejectedClientsCount({ ...params, clientStatus: 'rejected', columns: _columns.filter((it: string) => !['IP Address', 'VLAN', 'RSSI', 'Connected','First Connected At'].includes(it)) })
            ])
            return { ...clientClount, ...failedCount }
        } catch (error) {
            this.error(`ClientCountForVenue venueId: ${venueId} Error: `, error)
            Util.throwInternalError(error)
        }
    }

}
