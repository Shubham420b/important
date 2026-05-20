import { authenticate, AuthenticationBindings } from "@loopback/authentication"
import { inject } from "@loopback/core"
import { get, param, response, tags } from '@loopback/rest';
import { BaseLogger } from "../../logging"
import { orgIdsQueryProperty, operationsQueryProperty, firmwareVersionQueryProperty, infraCategoryPathProperty, infraStatusQueryProperty, tasksQueryProperty, infraTypeQueryProperty, macAddressQueryProperty, venueIdsQueryProperty, listResponseProperty, viewTypeProperty, infraColumnProperty, timezoneOffsetProperty, infraQuickFilterProperty, venueIdPathProperty, orderProperty, orderInfrasProperty, orderByInfraProperty, searchInfraProperty, forAssociationQueryProperty, infraIdsQueryProperty, exportQueryProperty, billingFlagProperty, firmwareVersionTypeProperty, firmwareStatusQueryProperty } from "../../models";
import { OrgUtility } from "../../services"
import { offsetProperty, limitProperty } from "./telemetry.userdevices.controller";
import { InfraAssociationGrid, InfraFlatGrid, InfraTreeGrid } from "../../services/datagrid";
import { orgIdPathProperty } from "../properties";
import { CacheBindings, OrgCache } from "../../components";

export const searchWithVWHInfraProperty = {
    name: 'searchWithVWHInfra',
    in: 'query' as const,
    description: 'Include VWH infra in the search',
    schema: { type: 'boolean' as const, default: false }
};

export class TelemetryInfraOrgController extends BaseLogger {


    constructor(
        @inject('services.org-service') private orgUtil: OrgUtility,
        @inject(CacheBindings.ORG_CACHE) private orgCache: OrgCache,
        @inject(AuthenticationBindings.CURRENT_USER, { optional: true }) private currentUser: IdentityContext = {} as IdentityContext,
    ) {
        super({ method: currentUser.method, identifier: `${currentUser.tokenType} user:${currentUser?.identityId || 'unknown'}`, url: currentUser.url, os: currentUser.os, browser: currentUser.browser })
    }


    @authenticate({
        strategy: 'auth0-jwt',
        options: { scopes: [PERMISSION.INFRA.VIEW], checkForVenue: true }
    })
    @get('/organization/{id}/infrastructure')
    @tags("APIs")
    @response(200, {
        description: 'get infras for organization',
        content: {
            'application/json': {
                schema: {
                    title: 'OrganizationInfras',
                    description: 'Infra data for organization',
                    type: 'object'
                },
            },
        }
    }
    )
    async getInfras(
        @param(orgIdPathProperty) orgId: number,
        @param(offsetProperty) offset: number,
        @param(limitProperty) limit: number,
        @param(listResponseProperty) response: string,
        @param(viewTypeProperty) viewType: string,
        @param(timezoneOffsetProperty) timezoneOffset: string,
        @param(infraColumnProperty) columns: string,
        @param(billingFlagProperty) billingMode: boolean,
        @param(infraQuickFilterProperty) filter: string,
        @param(orderProperty) order: string,
        @param(orderByInfraProperty) orderBy: string,
        @param(searchInfraProperty) search: string,
        @param(orgIdsQueryProperty) orgIds: string,
        @param(venueIdsQueryProperty) venueIds: string,
        @param(infraIdsQueryProperty) infraIds: string,
        @param(firmwareVersionQueryProperty) firmwareVersion: string,
        @param(firmwareVersionTypeProperty) firmwareVersionType: string,
        @param(firmwareStatusQueryProperty) firmwareStatus: string,
        @param(infraCategoryPathProperty) infraCategory: string,
        @param(infraStatusQueryProperty) status: string,
        @param(infraTypeQueryProperty) infraType: string,
        @param(macAddressQueryProperty) macAddress: string,
        @param(operationsQueryProperty) operations: string,
        @param(tasksQueryProperty) tasks: string,
        @param(orderInfrasProperty) orderInfras: string,
        @param(forAssociationQueryProperty) forAssociation: boolean,
        @param(exportQueryProperty) exportData: boolean,
        @param({
            name: 'includeCurrentOrg',
            in: 'query',
            description: 'Include current organization in the list',
            schema: { type: 'boolean', default: false }
        })
        includeCurrentOrg: boolean,
        @param({
            name: 'getApModels',
            in: 'query',
            description: 'Include ap models in the list',
            schema: { type: 'boolean', default: false }
        })
        getApModels: boolean,
        @param(searchWithVWHInfraProperty)
        searchWithVWHInfra: boolean,
        @param({
            name: 'venueCategory',
            in: 'query',
            description: 'Filter out venue based on legacy or vstack',
            schema: { type: 'string', default: 'all', enum: ['all','legacy','vstack'] }
        })
        venueCategory: string,
        @inject("services.infra-tree-grid") infraTreeGrid: InfraTreeGrid,
        @inject("services.infra-association-grid") infraAssociationGrid: InfraAssociationGrid,
        @inject("services.infra-flat-grid") infraFlatGrid: InfraFlatGrid,

    ): Promise<any | null> {
        try {
            offset = offset ? offset : offsetProperty.schema.default;
            limit = limit ? limit : limitProperty.schema.default;
            exportData = exportData ?? false;
            filter = filter ? filter : 'All';
            venueCategory = venueCategory ?? 'all';
            viewType = viewType ? viewType : 'Network'
            columns = Util.toArray(columns ? columns?.trim() : '', false);
            order = order ? order : 'ASC';
            search = (() => {
                search = search?.trim()?.toLowerCase() ?? '';
                return search?.includes('\'') ? search.replace(/'/g, "''") : search;
            })();
            response = response ? response.trim() : 'Flat'
           
            var orgPermission = true;

            await this.orgUtil.verifyParent(orgId);
            try {
                this.orgUtil.verifyVenueLevel({ sessionId: orgId });
            } catch (e) {
                this.error(`getInfras: orgID: ${orgId} Org level permission is not given for the user`);
                if (this.currentUser.permissionId != orgId) {
                    throw e
                }
                orgPermission = false;
            }
            const { excludeOrg, allowedVenues } = this.getValidVenues(orgId);
            if(excludeOrg){
                return [];
            }
            let params: any = {orgId, infraIds, exportData, offset, venueIds, orderInfras, orgPermission, macAddress, tasks, operations, limit, viewType, timezoneOffset, infraType, columns, filter, order, orderBy, search, orgIds, firmwareVersion, firmwareVersionType, firmwareStatus, infraCategory, status, allowedVenues, identityLevel: this.currentUser.level, billingMode,includeCurrentOrg, venueCategory, getApModels, searchWithVWHInfra };

            // Validate orgTypeId if searchWithVWHInfra is true
            if (searchWithVWHInfra) {
                try {
                    const orgData = await this.orgCache.get(orgId);
                    if (orgData && orgData.orgTypeId !== 1) {
                        this.warn(`searchWithVWHInfra is true but orgTypeId is ${orgData.orgTypeId}, expected 1. Disabling searchWithVWHInfra.`);
                        params.searchWithVWHInfra = false;
                    }
                } catch (error) {
                    this.warn(`Failed to get orgTypeId for orgId ${orgId}:`, error);
                    params.searchWithVWHInfra = false;
                }
            }

            switch (true) {
                case response === 'Flat':
                    return await this.executeWithTiming(
                        'infraFlatGrid.getInfras',
                        () => infraFlatGrid.getInfras(params),
                        'orgId',
                        orgId
                    );
                case forAssociation:
                    return await this.executeWithTiming(
                        'infraAssociationGrid.getInfras',
                        () => infraAssociationGrid.getInfras(params),
                        'orgId',
                        orgId
                    );
                default:
                    return await this.executeWithTiming(
                        'infraTreeGrid.getInfras',
                        () => infraTreeGrid.getInfras(params),
                        'orgId',
                        orgId
                    );
            }

        } catch (err) {
            this.error(`Error: `, err)
            Util.throwInternalError(err)
        }
    }
    @authenticate({
        strategy: 'auth0-jwt',
        options: { scopes: [PERMISSION.VENUE.VIEW], checkForVenue: true }
    })
    @get('/organization/{id}/infrastructure/count')
    @tags("APIs")
    @response(200, {
        description: 'get venues for organization',
        content: {
            'application/json': {
                schema: {
                    title: 'OrganizationVenues',
                    description: 'Venue data for organization',
                    type: 'object',
                    properties: {
                        all: { type: 'number' },
                        issues: { type: 'number' },
                        offline: { type: 'number' },
                        online: { type: 'number' },
                        installPending: { type: 'number' },
                        initializePending: { type: 'number' },
                        photosPending: { type: 'number' },
                        validatePending: { type: 'number' },
                        //
                    }
                },
            },
        }
    }
    )
    async getCounts(
        @param(orgIdPathProperty) orgId: number,
        @param(searchInfraProperty) search: string,
        @param(infraColumnProperty) columns: string,
        @param(infraCategoryPathProperty) infraCategory: string,
        @param(infraTypeQueryProperty) infraType: string,
        @param(venueIdsQueryProperty) venueIds: string,
        @param(infraIdsQueryProperty) infraIds: string,
        @param(orgIdsQueryProperty) orgIds: string,
        @param(infraStatusQueryProperty) status: string,
        @param(macAddressQueryProperty) macAddress: string,
        @param(operationsQueryProperty) operations: string,
        @param(firmwareVersionQueryProperty) firmwareVersion: string,
        @param(firmwareVersionTypeProperty) firmwareVersionType: string,
        @param(firmwareStatusQueryProperty) firmwareStatus: string,
        @param(tasksQueryProperty) tasks: string,
        @param(forAssociationQueryProperty) forAssociation: boolean,
        @param({
            name: 'venueCategory',
            in: 'query',
            description: 'Filter out venue based on legacy or vstack',
            schema: { type: 'string', default: 'all', enum: ['all','legacy','vstack'] }
        })
        venueCategory: string,
        @param(searchWithVWHInfraProperty)
        searchWithVWHInfra: boolean,
        @inject("services.infra-flat-grid") infraFlatGrid: InfraFlatGrid,

    ): Promise<any | null> {
        try {
            venueCategory = venueCategory ?? 'all';
            search = (() => {
                search = search?.trim()?.toLowerCase() ?? '';
                return search?.includes('\'') ? search.replace(/'/g, "''") : search;
            })();
            columns = Util.toArray(columns ? columns?.trim() : '', false);

            await this.orgUtil.verifyParent(orgId);
            try {
                this.orgUtil.verifyVenueLevel({ sessionId: orgId });
            } catch (e) {
                this.error(`getInfras: orgID: ${orgId} Org level permission is not given for the user`);
                if (this.currentUser.permissionId != orgId) {
                    throw e
                }
            }

            const { excludeOrg, allowedVenues } = this.getValidVenues(orgId);
            if(excludeOrg){
                return {};
            }
            let params: any = { orgId, venueIds, forAssociation, infraIds, macAddress, tasks, operations, infraType, columns, search, orgIds, firmwareVersion, firmwareVersionType, firmwareStatus, infraCategory, status, allowedVenues, venueCategory, searchWithVWHInfra }
               // Validate orgTypeId if searchWithVWHInfra is true
            if (searchWithVWHInfra) {
                try {
                    const orgData = await this.orgCache.get(orgId);
                    if (orgData && orgData.orgTypeId !== 1) {
                        this.warn(`searchWithVWHInfra is true but orgTypeId is ${orgData.orgTypeId}, expected 1. Disabling searchWithVWHInfra.`);
                        params.searchWithVWHInfra = false;
                    }
                } catch (error) {
                    this.warn(`Failed to get orgTypeId for orgId ${orgId}:`, error);
                    params.searchWithVWHInfra = false;
                }
            }
            return await infraFlatGrid.getInfrasCount(params);

        } catch (error: any) {
            this.error(`Error: `, error)
            Util.throwInternalError(error)
        }
    }


    getValidVenues = (orgId: number) => {
        if (this.currentUser.permissionId == orgId && this.currentUser.allVenues == false && this.currentUser.orgTypeId == CONSTANT.LEVEL_TYPE.BUSINESS.ID) {
            var venueList = this.orgUtil.allowedVenues(orgId);
            if (venueList.length == 0) {
                return { excludeOrg: true, allowedVenues: [] };
            } else {
                venueList = venueList.reduce((acc: number[], venueid: number) => {
                    try {
                        this.orgUtil.verifyVenueLevel({ venueId: venueid, sessionId: orgId });
                        acc.push(venueid);
                    } catch {
                    }
                    return acc;
                }, [])
                return { excludeOrg: venueList?.length == 0, allowedVenues: venueList };
            }
        } else {
            return { excludeOrg: false, allowedVenues: [] }
        }
    }

    private executeWithTiming = async (gridName: string, gridMethod: () => Promise<any>, context: string, contextId: number) => {
        const startTime = Date.now();
        const result = await gridMethod();
        const executionTime = Date.now() - startTime;
        this.inspect(`${gridName} execution time: ${executionTime}ms for ${context}: ${contextId}`);
        return result;
    };
}

