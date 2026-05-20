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
    @get('/userdevice/organization/{id}/clients')
    @tags("APIs")
    @response(200, {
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
    )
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
    @get('/userdevice/organization/{id}/clients/count')
    @tags("APIs")
    @response(200, {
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
    )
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
