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
    @get('/userdevice/venue/{id}/clients')
    @tags("APIs")
    @response(200, {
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
    )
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
    @get('/userdevice/venue/{id}/clients/count')
    @tags("APIs")
    @response(200, {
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
    )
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
