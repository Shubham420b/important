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
    DbDataSource,
} from '../../datasources';

import {
    OrgUtility
} from '../../services/validateorg.service';

import {
    InfrastructureRepository,
} from '../../repositories';
import { clientListProperty } from '../properties';
import { offsetProperty, limitProperty } from './telemetry.userdevices.controller';
import { InfraClientFlatGrid } from '../../services/datagrid/client';



export class TelemetryInfraClientsController extends BaseLogger {
    constructor(
        @repository(InfrastructureRepository) public infrastructureRepository: InfrastructureRepository,
        @inject('services.org-service') private orgUtil: OrgUtility,
        @inject(AuthenticationBindings.CURRENT_USER, { optional: true }) private currentUser: IdentityContext,
        @inject('services.infra-client-flat-grid') private infraClientFlatGrid: InfraClientFlatGrid,

    ) {
        currentUser = currentUser || {}
        super({method: currentUser.method, identifier:`${currentUser.tokenType} user:${currentUser?.identityId || 'unknown'}`, url: currentUser.url, os: currentUser.os, browser: currentUser.browser})
    }


 


    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.DEVICE.VIEW], checkForVenue: true } })
    @get('/userdevice/infrastructure/{id}/clients', {
        responses: {
            '200': {
                description: 'successful operation',
                content: {
                    'application/json': {
                        schema: {
                            title: 'InfrastructureUserdeviceList',
                            description: 'Client list for an infrastructure',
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
        summary: 'Get clients connected to infrastructure',
        description: `Returns a paginated list of client devices currently connected to the specified infrastructure device with filtering, sorting, and search capabilities.

**Purpose:**
Retrieve detailed client device information for a specific infrastructure device (access point or switch), enabling network administrators to monitor active connections, analyze client distribution, troubleshoot connectivity issues, and track wireless/wired client status at the device level.

**Key Validations:**
- Validates that \`infraId\` exists and is active
- Verifies user has parent organization access
- Verifies venue-level access permissions for the infrastructure's venue
- Validates \`orderBy\` is one of: 'Name', 'Venue', 'Mac', 'Band', 'Channel', 'Network', 'Connected', 'Tried At', 'Failure Reason', 'VLAN', 'RSSI', 'Identity', 'AAA Reply', 'First Connected At'
- Validates \`order\` is either 'DESC' or 'ASC'
- Validates \`clientStatus\` is one of: 'all', 'connected', 'disconnected', 'rejected'
- Validates \`clientType\` is one of: 'all', 'wired', 'wireless'
- Validates \`source\` is either 'AP' or 'Switch'
- Validates \`type\` is either 'wired' or 'wireless'
- Validates \`band\`, \`ssid\`, \`failureReason\` are properly formatted comma-separated strings

**Required Fields:**
- Path parameter \`id\` (infraId): Infrastructure device identifier

**Query Parameters:**
- \`order\`: Sort order ('DESC'/'ASC', defaults to 'ASC')
- \`orderBy\`: Column to sort by (defaults to 'clientMac')
- \`search\`: Search filter across name, IP address, MAC, network, infrastructure, venue, band, type
- \`offset\`: Pagination offset (defaults to 0)
- \`limit\`: Number of results per page (defaults to system-defined limit)
- \`timezoneOffset\`: User's timezone offset for timestamp conversion
- \`clientStatus\`: Filter by connection status ('all'/'connected'/'disconnected'/'rejected', defaults to 'connected')
- \`clientType\`: Filter by client type ('all'/'wired'/'wireless', defaults to 'wireless')
- \`columns\`: Comma-separated list of columns to include: Name, IP Address, Network, Venue, VLAN, Band, Channel, Connected, RSSI, Download, Upload, Tried At, Failure Reason, Identity, AAA Reply, First Connected At, Traces Status
- \`source\`: Filter by client source ('AP'/'Switch')
- \`type\`: Filter by connection type ('wired'/'wireless')
- \`band\`: Comma-separated band filter (e.g., '2.4GHz,5GHz')
- \`ssid\`: Comma-separated SSID names to filter
- \`failureReason\`: Comma-separated failure reason codes (1=PSK/Passphrase Mismatch, 2=AAA Server Not Responding, 3=AAA Server Rejected)

**Response:**
- Returns array of client device objects
- Each object contains properties defined in \`clientListProperty\` schema
- Includes client details: name, IP, network, venue, userdeviceStatus, clientType, etc.

**Behavior:**
- Search term is trimmed and converted to lowercase for case-insensitive matching
- For \`clientStatus\` = 'rejected': Filters out columns 'IP Address', 'VLAN', 'RSSI', 'Connected', 'First Connected At' from response
- For \`clientStatus\` = 'rejected': Calls \`getRejectedClients\` method instead of standard \`getClients\` method
- Columns parameter is parsed into array and passed to appropriate service method
- Banned client validation callback is injected for access control

**Error Responses:**
- \`404\`: Infrastructure device not found or inactive
- \`403\`: Insufficient permissions (parent organization or venue-level access denied)
- \`500\`: Internal server error during data retrieval or processing`
    })
    @tags("APIs")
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
            schema: { type: 'string', enum: ['Name', 'Venue', 'Mac', 'Band', 'Channel', 'Network', 'Connected', 'Tried At', 'Failure Reason', 'VLAN', 'RSSI', 'Identity', 'AAA Reply','First Connected At'] },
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
            name: 'clientStatus',
            in: 'query',
            description: 'Client status',
            schema: { type: 'string', enum: ['all','connected', 'disconnected', 'rejected'], default: 'connected' },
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
            description: 'List of columns with comma seperated [Name, IP Address, Network, Venue, VLAN, Band, Channel, Connected, RSSI, Download, Upload, Tried At, Failure Reason, Identity, AAA Reply, First Connected At, Traces Status]',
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
        failureReason: string,
    ): Promise<any | null> {
        try {
            offset = offset ?? offsetProperty.schema.default;
            limit = limit ?? limitProperty.schema.default;
            orderBy = orderBy ?? `"clientMac"`;
            order = order ?? 'ASC';
            search = search ? search.trim().toLowerCase() : search
            clientStatus = clientStatus ?? 'connected'
            clientType = clientType ?? 'wireless';
            const _columns = Util.toArray(columns ? columns.trim() : '', false) as string[];

            const infraRes = await this.infrastructureRepository.findOne({
                where: { infraItemId: infraId, isActive: true }, fields: ['infraItemId', 'orgId', 'status', 'venueId','infraCategory']
            });
            if (!infraRes) {
                this.debug(`ClientsForInfra: ${infraId} Error: ${ErrorMessage.INFRASTRUCTURE_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
                    ErrorCode.INFRASTRUCTURE_NOT_FOUND,
                )
            }

            let orgId: any = infraRes?.orgId
            await this.orgUtil.verifyParent(orgId);
            this.orgUtil.verifyVenueLevel({venueId: infraRes?.venueId, sessionId: orgId })
            

            const params = {
                infraId,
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
                orgId: infraRes?.orgId,
                infraCategory: infraRes?.infraCategory,
                bannedValidationCallback: (options: any) => this.orgUtil.bannedValidationCallback(options)
            }
            if(clientStatus == 'rejected'){
                return this.infraClientFlatGrid.getRejectedClients({...params,columns:_columns.filter((it: string) => !['IP Address', 'VLAN', 'RSSI','Connected','First Connected At'].includes(it))})
            }
            return this.infraClientFlatGrid.getClients(params)
        } catch (error) {
            this.error(`ClientsForInfra: infraId: ${infraId} Error: `,error)
            Util.throwInternalError(error)
        }
    }


    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.DEVICE.VIEW], checkForVenue: true } })
    @get('/userdevice/infrastructure/{id}/clients/count', {
        responses: {
            '200': {
                description: 'successful operation',
                content: {
                    'application/json': {
                        schema: {
                            title: 'InfrastructureUserdeviceCount',
                            description: 'Client count for an infrastructure',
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
        summary: 'Get client count for infrastructure',
        description: `Returns aggregated count of client devices across different status categories (all, connected, historical, wired, wireless, failed) for the specified infrastructure device with filtering capabilities.

**Purpose:**
Provide quick summary statistics of client devices connected to a specific infrastructure device, enabling network administrators to monitor device capacity, assess connection distribution between wired/wireless clients, and track failure rates without retrieving full client details.

**Key Validations:**
- Validates that \`infraId\` exists and is active
- Verifies user has parent organization access
- Verifies venue-level access permissions for the infrastructure's venue
- Validates \`source\` is either 'AP' or 'Switch'
- Validates \`type\` is either 'wired' or 'wireless'
- Validates \`band\`, \`ssid\`, \`failureReason\` are properly formatted comma-separated strings

**Required Fields:**
- Path parameter \`id\` (infraId): Infrastructure device identifier

**Query Parameters:**
- \`search\`: Search filter across name, IP address, MAC, network, infrastructure, venue, band, type
- \`columns\`: Comma-separated list of columns to include in count calculation: Name, IP Address, Network, Venue, VLAN, Band, Channel, Connected, RSSI, Download, Upload, Failure Reason, Identity, AAA Reply, First Connected At
- \`source\`: Filter by client source ('AP'/'Switch')
- \`type\`: Filter by connection type ('wired'/'wireless')
- \`band\`: Comma-separated band filter (e.g., '2.4GHz,5GHz')
- \`ssid\`: Comma-separated SSID names to filter
- \`failureReason\`: Comma-separated failure reason codes (1=PSK/Passphrase Mismatch, 2=AAA Server Not Responding, 3=AAA Server Rejected)

**Response:**
- Returns object with count properties:
  - \`all\`: Total count of all clients
  - \`connected\`: Count of currently connected clients
  - \`historical\`: Count of historical/disconnected clients
  - \`wired\`: Count of wired clients
  - \`wireless\`: Count of wireless clients
  - \`failed\`: Count of clients with connection failures/rejections

**Behavior:**
- Search term is trimmed and converted to lowercase for case-insensitive matching
- Fetches both standard client counts and failed client counts in parallel using \`Promise.all\` for performance
- For failed count calculation: Filters out columns 'IP Address', 'VLAN', 'RSSI', 'Connected', 'First Connected At'
- Merges client count results and failed count results into single response object
- Internally sets \`clientStatus\` to 'all' and \`clientType\` to 'all' for comprehensive counting
- Columns parameter is parsed into array for filtering

**Error Responses:**
- \`404\`: Infrastructure device not found or inactive
- \`403\`: Insufficient permissions (parent organization or venue-level access denied)
- \`500\`: Internal server error during count calculation or processing`
    })
    @tags("APIs")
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
            name: 'search',
            in: 'query',
            description: 'Search by name, ip address, mac, network, infra, venue, band, type',
            schema: { type: 'string' },
        })
        search: string,
        
        @param({
            name: 'columns',
            in: 'query',
            description: 'List of columns with comma seperated [Name, IP Address, Network, Venue, VLAN, Band, Channel, Connected, RSSI, Download, Upload, Failure Reason, Identity, AAA Reply, First Connected At]',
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
            const _columns = Util.toArray(columns ? columns.trim() : '', false);

            const infraRes = await this.infrastructureRepository.findOne({
                where: { infraItemId: infraId, isActive: true },fields:{orgId: true,infraCategory: true,venueId: true}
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
            await this.orgUtil.verifyParent(orgId);
            
            this.orgUtil.verifyVenueLevel({venueId: infraRes?.venueId, sessionId: orgId })
            const params = {
                infraId,
                search,
                clientStatus:'all',
                clientType: 'all',
                columns: _columns,
                source,
                type,
                band,
                ssid,
                failureReason,
                orgId: infraRes?.orgId,
                infraCategory: infraRes?.infraCategory,
            }
            const [clientClount, failedCount] = await Promise.all([
                this.infraClientFlatGrid.getClientsCount(params),
                this.infraClientFlatGrid.getRejectedClientsCount({...params, clientStatus: 'rejected', columns: _columns.filter((it: string) => !['IP Address', 'VLAN', 'RSSI','Connected','First Connected At'].includes(it))})
            ])
            return {...clientClount, ...failedCount}
        } catch (error) {
            this.error(`ClientCountForInfra infraId: ${infraId} Error: `,error)
            Util.throwInternalError(error)
        }
    }

}
