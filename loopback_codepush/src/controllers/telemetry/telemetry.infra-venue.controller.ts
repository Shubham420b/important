import { authenticate, AuthenticationBindings } from "@loopback/authentication"
import { inject } from "@loopback/core"
import { get, param, response, tags } from '@loopback/rest';
import { DbDataSource } from "../../datasources"
import { BaseLogger } from "../../logging"
import { operationsQueryProperty, firmwareVersionQueryProperty, infraCategoryPathProperty, infraStatusQueryProperty, tasksQueryProperty, infraTypeQueryProperty, macAddressQueryProperty, venueIdsQueryProperty, listResponseProperty, viewTypeProperty, infraColumnProperty, timezoneOffsetProperty, infraQuickFilterProperty, venueIdPathProperty, orderProperty, orderInfrasProperty, orderByInfraProperty, searchInfraProperty, forAssociationQueryProperty, infraIdsQueryProperty, exportQueryProperty, billingFlagProperty, firmwareVersionTypeProperty, firmwareStatusQueryProperty } from "../../models";
import { OrgUtility } from "../../services"
import { offsetProperty, limitProperty } from "./telemetry.userdevices.controller";
import { InfraAssociationGrid, InfraFlatGrid, InfraTreeGrid } from "../../services/datagrid";
import { CacheBindings } from "../../components/cache/keys";
import { APIClient, APIClientBindings, VenueCache } from "../../components";

export class TelemetryInfraVenueController extends BaseLogger {


    constructor(
        @inject('services.org-service') private orgUtil: OrgUtility,
        @inject("services.infra-flat-grid") private infraFlatGrid: InfraFlatGrid,
        @inject("services.infra-tree-grid") private infraTreeGrid: InfraTreeGrid,
        @inject("services.infra-association-grid") private infraAssociationGrid: InfraAssociationGrid,
        @inject(AuthenticationBindings.CURRENT_USER, { optional: true }) private currentUser: IdentityContext = {} as IdentityContext,
        @inject(CacheBindings.VENUE_CACHE) private venueCache: VenueCache,
    ) {
        super({ method: currentUser.method, identifier: `${currentUser.tokenType} user:${currentUser?.identityId || 'unknown'}`, url: currentUser.url, os: currentUser.os, browser: currentUser.browser })
    }


@authenticate({
        strategy: 'auth0-jwt',
        options: { scopes: [PERMISSION.VENUE.VIEW], checkForVenue: true }
    })
    @get('/venues/{id}/vstack/infra')
    @tags("APIs")
    @response(200, {
        description: 'get vstack infras for venue',
        content: {
            'application/json': {
                schema: {
                    title: 'VenueInfras',
                    description: 'Infra data for venue',
                    type: 'object'
                },
            },
        }
    }
    )
    async getVstackInfraForVenue(
        @param(venueIdPathProperty) venueId: number,
        @param(offsetProperty) offset: number,
        @param(limitProperty) limit: number,
        @param(viewTypeProperty) viewType: string,
        @param(timezoneOffsetProperty) timezoneOffset: string,
        @param(infraColumnProperty) columns: string,
        @param(searchInfraProperty) search: string,
        @inject(APIClientBindings.CLIENT)  apiClient: APIClient,
        
        
    ): Promise<any | null> {
        try {
            offset = offset ? offset : offsetProperty.schema.default;
            limit = limit ? limit : limitProperty.schema.default;
            const filter = 'All';
            const exportData = false;
            viewType = viewType ? viewType : 'Network'
            const response = 'Flat';
            columns = Util.toArray(columns ? columns.trim() : '', false);
            const order = 'ASC';
            const includeCurrentVenue = false;
            const search = '';
            const venueRes = await this.venueCache.get(venueId)

            if (!venueRes) {
                this.error(`Error: ${ErrorMessage.VENUE_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.VENUE_NOT_FOUND,
                    ErrorCode.VENUE_NOT_FOUND,
                )
                return;
            }
            var orgPermission = true;

            await this.orgUtil.verifyParent(venueRes.orgId);
            this.orgUtil.verifyVenueLevel({ sessionId: venueRes.orgId, venueId });

            const vstackInfo = await apiClient.interMicroServiceCallWithSingleFlight({
                method: 'GET',
                url: `${process.env.INFRA_URL}/internal/venues/${venueId}/vstack/order`,
                requestTimeoutMS: 1000
            });
            if(vstackInfo.error){
                this.error(`Error fetching vstack info:`, vstackInfo.error);
                Util.throwInternalError(vstackInfo.error);
            }
            this.info(`vstackInfo:`, JSON.stringify(vstackInfo));
            const stackOrder = (vstackInfo.data?.stackOrder || []).slice(offset, offset + limit);

            this.info(`stackOrder:`, JSON.stringify(stackOrder));
            if (!Array.isArray(stackOrder) || stackOrder.length === 0) {
                this.info(`No stack order found for venue: ${venueId}`);
                return [];
            }
            const { excludeOrg, allowedVenues }: any = this.getValidVenues(venueRes.orgId);

            if (excludeOrg) {
                return [];
            }
            let params: any = { ...venueRes, allowedVenues, exportData, includeCurrentVenue, offset, orderInfras: stackOrder.join(','), orgPermission, limit, viewType, timezoneOffset, columns, filter, order, orderBy:'Name', search,infraCategory: 'SWITCH', infraIds: stackOrder.join(',') }
            return this.infraFlatGrid.getInfrasForVenue(params);
        } catch (err) {
            this.error(`Error: `, err)
            Util.throwInternalError(err)
        }
    }
    @authenticate({
        strategy: 'auth0-jwt',
        options: { scopes: [PERMISSION.INFRA.VIEW], checkForVenue: true }
    })
    @get('/venues/{id}/infrastructure')
    @tags("APIs")
    @response(200, {
        description: 'get infras for venue',
        content: {
            'application/json': {
                schema: {
                    title: 'VenueInfras',
                    description: 'Infra data for venue',
                    type: 'object'
                },
            },
        }
    }
    )
    async getInfraForVenue(
        @param(venueIdPathProperty) venueId: number,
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
        @param(firmwareVersionQueryProperty) firmwareVersion: string,
        @param(firmwareVersionTypeProperty) firmwareVersionType: string,
        @param(firmwareStatusQueryProperty) firmwareStatus: string,
        @param(infraCategoryPathProperty) infraCategory: string,
        @param(infraStatusQueryProperty) status: string,       
        @param(infraTypeQueryProperty) infraType: string,
        @param(macAddressQueryProperty) macAddress: string,
        @param(operationsQueryProperty) operations: string,
        @param(tasksQueryProperty) tasks: string,
        @param(venueIdsQueryProperty) venueIds: string,
        @param({
            name: 'includeCurrentVenue',
            in: 'query',
            description: 'Include current venue in the list',
            schema: { type: 'boolean', default: false }
        })
        includeCurrentVenue: boolean,
        @param({
            name: 'getSwitchesOnly',
            in: 'query',
            description: 'Include only switches in the list',
            schema: { type: 'boolean', default: false }
        })
        getSwitchesOnly: boolean,
        @param({
            name: 'getApModels',
            in: 'query',
            description: 'Include only sub venues with ap models in the list',
            schema: { type: 'boolean', default: false }
        })
        getApModels: boolean,
        @param({
            name: 'subVenueOnly',
            in: 'query',
            description: 'Include only sub venues in the list',
            schema: { type: 'boolean', default: false }
        })
        subVenueOnly: boolean,
        @param(forAssociationQueryProperty) forAssociation: boolean,
        @param(orderInfrasProperty) orderInfras: string,
        @param(exportQueryProperty) exportData: boolean,

    ): Promise<any | null> {
        try {
            offset = offset ? offset : offsetProperty.schema.default;
            limit = limit ? limit : limitProperty.schema.default;
            filter = filter ? filter : 'All';
            exportData = exportData ?? false;
            viewType = viewType ? viewType : 'Network'
            response = response?.trim() ?? 'Flat'
            columns = Util.toArray(columns ? columns.trim() : '', false);
            order = order ? order : 'ASC';
            includeCurrentVenue = includeCurrentVenue ?? false;
            search = (() => {
                search = search?.trim()?.toLowerCase() ?? '';
                return search?.includes('\'') ? search.replace(/'/g, "''") : search;
            })();
            const venueRes = await this.venueCache.get(venueId)

            if (!venueRes) {
                this.error(`Error: ${ErrorMessage.VENUE_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.VENUE_NOT_FOUND,
                    ErrorCode.VENUE_NOT_FOUND,
                )
                return;
            }
            var orgPermission = true;

            await this.orgUtil.verifyParent(venueRes.orgId);
            this.orgUtil.verifyVenueLevel({ sessionId: venueRes.orgId, venueId });

            const { excludeOrg, allowedVenues }: any = this.getValidVenues(venueRes.orgId);

            if (excludeOrg) {
                return [];
            }
            let params: any = { ...venueRes, allowedVenues, exportData, includeCurrentVenue, venueIds, offset, orderInfras, orgPermission, macAddress, tasks, operations, limit, viewType, timezoneOffset, infraType, columns, filter, order, orderBy, search, firmwareVersion, firmwareVersionType, firmwareStatus, infraCategory, status, billingMode, getSwitchesOnly, getApModels, subVenueOnly }

            switch (true) {
                case response === 'Flat':
                    return await this.executeWithTiming(
                        'infraFlatGrid.getInfrasForVenue',
                        () => this.infraFlatGrid.getInfrasForVenue(params),
                        'venueId',
                        venueId
                    );
                case forAssociation:
                    return await this.executeWithTiming(
                        'infraAssociationGrid.getInfrasForVenue',
                        () => this.infraAssociationGrid.getInfrasForVenue(params),
                        'venueId',
                        venueId
                    );
                default:
                    return await this.executeWithTiming(
                        'infraTreeGrid.getInfrasForVenue',
                        () => this.infraTreeGrid.getInfrasForVenue(params),
                        'venueId',
                        venueId
                    );
            }
        } catch (err) {
            this.error(`Error: `, err)
            Util.throwInternalError(err)
        }
    }
    @authenticate({
        strategy: 'auth0-jwt',
        options: { scopes: [PERMISSION.INFRA.VIEW], checkForVenue: true }
    })
    @get('/venues/{id}/infrastructure/count')
    @tags("APIs")
    @response(200, {
        description: 'get infras for venue',
        content: {
            'application/json': {
                schema: {
                    title: 'VenueInfras',
                    description: 'Infra data for venue',
                    type: 'object'
                },
            },
        }
    }
    )
    async getInfraCountForVenue(
        @param(venueIdPathProperty) venueId: number,
        @param(infraColumnProperty) columns: string,
        @param(searchInfraProperty) search: string,
        @param(firmwareVersionQueryProperty) firmwareVersion: string,
        @param(firmwareVersionTypeProperty) firmwareVersionType: string,
        @param(firmwareStatusQueryProperty) firmwareStatus: string,
        @param(infraCategoryPathProperty) infraCategory: string,
        @param(infraStatusQueryProperty) status: string,
        @param(infraTypeQueryProperty) infraType: string,
        @param(macAddressQueryProperty) macAddress: string,
        @param(operationsQueryProperty) operations: string,
        @param(tasksQueryProperty) tasks: string,
        @param(venueIdsQueryProperty) venueIds: string,
    ): Promise<any | null> {
        try {
            columns = Util.toArray(columns ? columns.trim() : '', false);
            search = (() => {
                search = search?.trim()?.toLowerCase() ?? '';
                return search?.includes('\'') ? search.replace(/'/g, "''") : search;
            })();
            let venueRes = await this.venueCache.get(venueId)

            if (!venueRes) {
                this.error(`Error: ${ErrorMessage.VENUE_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.VENUE_NOT_FOUND,
                    ErrorCode.VENUE_NOT_FOUND,
                )
                return;
            }
            var orgPermission = true;

            const validateOrg = await this.orgUtil.verifyParent(venueRes?.orgId);
            this.orgUtil.verifyVenueLevel({ sessionId: venueRes?.orgId, venueId });

            const { excludeOrg, allowedVenues }: any = this.getValidVenues(venueRes?.orgId);
            if (excludeOrg) {
                return {};
            }
            let params: any = { ...venueRes, allowedVenues, venueIds, orgPermission, macAddress, tasks, operations, infraType, columns, search, firmwareVersion, firmwareVersionType, firmwareStatus, infraCategory, status }
            return await this.infraFlatGrid.getInfraCountForVenue(params);



        } catch (err) {
            this.error(`Error: `, err)
            Util.throwInternalError(err)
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

