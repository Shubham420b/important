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
    OrganizationRepository,
} from '../../repositories';
import { clientListProperty } from '../properties';
import { offsetProperty, limitProperty } from './telemetry.userdevices.controller';
import { OrgClientFlatGrid } from '../../services/datagrid/client';



export class TelemetryOrgClientsController extends BaseLogger {
    constructor(
        @repository(OrganizationRepository) public organizationRepository: OrganizationRepository,
        @inject('services.org-service') private orgUtil: OrgUtility,
        @inject(AuthenticationBindings.CURRENT_USER, { optional: true }) private currentUser: IdentityContext,
        @inject('services.org-client-flat-grid') private orgClientFlatGrid: OrgClientFlatGrid,

    ) {
        currentUser = currentUser || {}
        super({ method: currentUser.method, identifier: `${currentUser.tokenType} user:${currentUser?.identityId || 'unknown'}`, url: currentUser.url, os: currentUser.os, browser: currentUser.browser })
    }





    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.DEVICE.VIEW], checkForVenue: true } })
    @get('/userdevice/organization/{id}/clients', {
        summary: 'Get clients data grid with filters for organization',
        description: `Returns a comprehensive, paginated, and filterable list of client devices (wired and wireless) connected to the specified organization with support for multiple status filters, column selection, and hierarchical organization inclusion.

**Purpose:**
- Retrieve client devices with detailed connection information for dashboard display
- Support multiple client statuses: connected, disconnected, rejected
- Enable filtering by client type (wired/wireless), band, SSID, and infrastructure
- Provide column-based data projection for optimized queries
- Support hierarchical organization queries with child organization inclusion

**Key Validations:**
- Organization must exist and be active
- User must have access to the organization
- Venue-level permissions are enforced for restricted users

**Path Parameters:**
- \`id\` (number, required): Organization ID

**Query Parameters:**
- \`offset\` (number): Pagination offset (default: \`0\`)
- \`limit\` (number): Number of records to return (default: \`50\`)
- \`order\` (string): Sorting order - \`ASC\` or \`DESC\` (default: \`ASC\`)
- \`orderBy\` (string): Sort field - Name, Organization, Infrastructure, Venue, Mac, Band, Channel, Network, Connected, Tried At, Failure Reason, VLAN, RSSI, Identity, AAA Reply, First Connected At (default: \`clientMac\`)
- \`search\` (string): Search by name, IP address, MAC, network, infrastructure, venue, organization, band, type
- \`timezoneOffset\` (string): User's timezone offset for date formatting
- \`children\` (boolean): Include child organizations in results (default: \`false\`)
- \`clientStatus\` (string): Client status filter - \`all\`, \`connected\`, \`disconnected\`, \`rejected\` (default: \`connected\`)
- \`clientType\` (string): Client type filter - \`all\`, \`wired\`, \`wireless\` (default: \`wireless\`)
- \`columns\` (string): Comma-separated column list - Name, IP Address, Network, Organization, Infrastructure, Venue, VLAN, Band, Channel, Connected, RSSI, Download, Upload, Tried At, Failure Reason, Identity, AAA Reply, First Connected At, Traces Status
- \`source\` (string): Client source - \`AP\` or \`Switch\`
- \`type\` (string): Connection type - \`wired\` or \`wireless\`
- \`band\` (string): Comma-separated band filter (max 100 characters)
- \`orgIds\` (string): Comma-separated organization IDs to filter (max 100 characters)
- \`venueIds\` (string): Comma-separated venue IDs to filter (max 100 characters)
- \`infraIds\` (string): Comma-separated infrastructure IDs to filter (max 1000 characters)
- \`ssid\` (string): Comma-separated SSID filter (max 100 characters)
- \`failureReason\` (string): Comma-separated failure reason codes (1, 2, 3) for rejected clients (max 100 characters)

**Response:**
- Returns array of client device objects with selected columns
- Each client includes connection details, network information, and status
- For rejected clients: excludes IP Address, VLAN, RSSI, Connected, and First Connected At columns

**Behavior:**
- Routes to rejected clients grid when \`clientStatus=rejected\`
- Column selection optimizes query performance
- Permission-based filtering restricts data to accessible organizations and venues
- Hierarchical queries include all descendant organizations when \`children=true\`
- Search performs case-insensitive matching across multiple fields

**Error Responses:**
- \`404\`: Organization not found
- \`403\`: Access denied to organization or venues
- \`500\`: Internal server error`,
        responses: {
            '200': {
                description: 'successful operation',
                content: {
                    'application/json': {
                        schema: {
                            title: 'OrganizationUserdeviceList',
                            description: 'Client list for an organization',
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
            schema: { type: 'string', enum: ['Name', 'Organization', 'Infrastructure', 'Venue', 'Mac', 'Band', 'Channel', 'Network', 'Connected', 'Tried At', 'Failure Reason', 'VLAN', 'RSSI', 'Identity', 'AAA Reply','First Connected At'] },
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
            name: 'vlan', 
            in: 'query', 
            description: 'VLAN must be comma separated', 
            schema: { type: 'string', maxLength: 100 } 
        }) 
        vlan: string,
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
            clientStatus = clientStatus ?? 'connected'
            clientType = clientType ?? 'wireless'
            children = children ?? false
            const _columns = Util.toArray(columns ? columns.trim() : '', false) as string[];

            const orgRes = await this.organizationRepository.findOne({ where: { orgId: orgId, isActive: true },fields: ['orgId'] });
            if (!orgRes) {
                this.error(`ClientsForOrg: orgID: ${orgId} Error: ${ErrorMessage.ORGANIZATION_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.ORGANIZATION_NOT_FOUND,
                    ErrorCode.ORGANIZATION_NOT_FOUND,
                )
            }

            await this.orgUtil.verifyParent(orgId);
            let checkVenue: boolean = true

            try {
                this.orgUtil.verifyVenueLevel({ sessionId: orgId })
            } catch (e) {
                if (this.currentUser.permissionId != orgId) throw e
                checkVenue = false
            }
            const params = {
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
                vlan,
                failureReason,
                orgId,
                infraIds,
                venueIds,
                children,
                orgIds,
                bannedValidationCallback: (options: any) => this.orgUtil.bannedValidationCallback(options)
            }
            if(clientStatus == 'rejected'){
                return this.orgClientFlatGrid.getRejectedClients({...params,columns:_columns.filter((it: string) => !['IP Address', 'VLAN', 'RSSI','Connected','First Connected At'].includes(it))})
            }
            return this.orgClientFlatGrid.getClients(params)
           
        } catch (error) {
            this.error(`ClientsForOrg orgID: ${orgId} includesChildren: ${children} Error: `, error)
            Util.throwInternalError(error)
        }
    }


    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.DEVICE.VIEW], checkForVenue: true } })
    @get('/userdevice/organization/{id}/clients/count', {
        summary: 'Get client counts by status and type for organization',
        description: `Returns aggregated counts of client devices grouped by connection status (connected, disconnected, failed) and type (wired, wireless) for the specified organization.

**Purpose:**
- Provide client device filter counts for dashboard UI
- Support counts for all clients, connected, historical (disconnected), wired, wireless, and failed/rejected
- Enable filtering by same criteria as client list endpoint

**Key Validations:**
- Organization must exist and be active
- User must have access to the organization
- Venue-level permissions are enforced for restricted users

**Path Parameters:**
- \`id\` (number, required): Organization ID

**Query Parameters:**
- \`search\` (string): Search filter by name, IP address, MAC, network, infrastructure, venue, organization, band, type
- \`children\` (boolean): Include child organizations in counts (default: \`false\`)
- \`columns\` (string): Comma-separated column list (affects query optimization) - Name, IP Address, Network, Organization, Infrastructure, Venue, VLAN, Band, Channel, Connected, RSSI, Download, Upload, Failure Reason, Identity, AAA Reply, First Connected At
- \`source\` (string): Client source filter - \`AP\` or \`Switch\`
- \`type\` (string): Connection type filter - \`wired\` or \`wireless\`
- \`band\` (string): Comma-separated band filter (max 100 characters)
- \`orgIds\` (string): Comma-separated organization IDs to filter (max 100 characters)
- \`venueIds\` (string): Comma-separated venue IDs to filter (max 100 characters)
- \`infraIds\` (string): Comma-separated infrastructure IDs to filter (max 1000 characters)
- \`ssid\` (string): Comma-separated SSID filter (max 100 characters)
- \`failureReason\` (string): Comma-separated failure reason codes (1, 2, 3) for rejected clients (max 100 characters)

**Response:**
- Returns object with count properties: \`all\`, \`connected\`, \`historical\` (disconnected), \`wired\`, \`wireless\`, \`failed\` (rejected)
- All counts are returned as strings

**Behavior:**
- Makes parallel queries for regular client counts and rejected client counts
- Aggregates clients based on connection status and type
- Permission-based filtering restricts counts to accessible organizations and venues
- Hierarchical queries include all descendant organizations when \`children=true\`
- Failed count excludes IP Address, VLAN, RSSI, Connected, and First Connected At from query optimization

**Error Responses:**
- \`404\`: Organization not found
- \`403\`: Access denied to organization or venues
- \`500\`: Internal server error`,
        responses: {
            '200': {
                description: 'successful operation',
                content: {
                    'application/json': {
                        schema: {
                            title: 'OrganizationUserdeviceCount',
                            description: 'Client count for an organization',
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
            name: 'search',
            in: 'query',
            description: 'Search by name, ip address, mac, network, infra, venue, org, band, type',
            schema: { type: 'string' },
        })
        search: string,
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
            description: 'List of columns with comma seperated [Name, IP Address, Network, Organization, Infrastructure, Venue, VLAN, Band, Channel, Connected, RSSI, Download, Upload, Failure Reason, Identity, AAA Reply, First Connected At]',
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
            name: 'vlan', 
            in: 'query', 
            description: 'VLAN must be comma separated', 
            schema: { type: 'string', maxLength: 100 } 
        }) 
        vlan: string,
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
            children = children ?? false
            const _columns = Util.toArray(columns ? columns.trim() : '', false) as string[];

            const orgRes = await this.organizationRepository.findOne({ where: { orgId: orgId, isActive: true },fields: ['orgId'] });
            if (!orgRes) {
                this.error(`ClientsForOrg: orgID: ${orgId} Error: ${ErrorMessage.ORGANIZATION_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.ORGANIZATION_NOT_FOUND,
                    ErrorCode.ORGANIZATION_NOT_FOUND,
                )
            }

            await this.orgUtil.verifyParent(orgId);
            let checkVenue: boolean = true

            try {
                this.orgUtil.verifyVenueLevel({ sessionId: orgId })
            } catch (e) {
                if (this.currentUser.permissionId != orgId) throw e
                checkVenue = false
            }
            const params = {
                search,
                clientStatus:'all',
                clientType:'all',
                columns:_columns,
                source,
                type,
                band,
                vlan,
                ssid,
                failureReason,
                orgId,
                infraIds,
                venueIds,
                children,
                orgIds,
            }
            
            const [clientClount, failedCount] = await Promise.all([
                this.orgClientFlatGrid.getClientsCount(params),
                this.orgClientFlatGrid.getRejectedClientsCount({ ...params, clientStatus: 'rejected', columns: _columns.filter((it: string) => !['IP Address', 'VLAN', 'RSSI', 'Connected','First Connected At'].includes(it)) })
            ])
            return { ...clientClount, ...failedCount }
           } catch (error) {
            this.error(`ClientCountForOrg orgID: ${orgId} includesChildren: ${children} Error: `, error)
            Util.throwInternalError(error)
        }
    }

}
