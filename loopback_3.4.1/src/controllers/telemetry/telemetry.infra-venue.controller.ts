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
    @get('/venues/{id}/vstack/infra', {
        responses: {
            '200': {
                description: 'vStack infrastructure list retrieved successfully',
                content: {
                    'application/json': {
                        schema: {
                            title: 'VenueInfras',
                            description: 'Infra data for venue',
                            type: 'array',
                            items: {
                                type: 'object'
                            },
                            example: [
                                {
                                    infraId: 1001,
                                    name: 'Switch-01',
                                    macAddress: '00:11:22:33:44:55',
                                    model: 'S2500-24P',
                                    firmwareVersion: '2.1.5',
                                    status: 'connected',
                                    stackPosition: 1
                                },
                                {
                                    infraId: 1002,
                                    name: 'Switch-02',
                                    macAddress: '00:11:22:33:44:66',
                                    model: 'S2500-24P',
                                    firmwareVersion: '2.1.5',
                                    status: 'connected',
                                    stackPosition: 2
                                }
                            ]
                        },
                    },
                }
            }
        },
        summary: "Retrieve vStack switch infrastructure for venue",
        description: `Returns infrastructure devices (switches) associated with the vStack appliance at the specified venue, ordered according to the physical stack configuration. Queries the infrastructure microservice to retrieve the stack order and fetches corresponding switch details.

**Purpose:**
Provides the list of switches in a vStack deployment at a specific venue, maintaining the physical stack order for accurate network topology visualization and management. Used for managing stacked switch configurations where multiple switches operate as a single logical unit.

**Key Validations:**
- Venue ID must exist in the system
- User must have parent-level access to the venue's organization
- Venue-level permissions are validated for the authenticated user
- Stack order must be retrieved successfully from infrastructure microservice with 1-second timeout
- If user has venue restrictions, only allowed venues are accessible

**Required Fields:**
- \`id\` (path parameter): Venue ID

**Path Parameters:**
- \`id\` (number, required): Venue identifier

**Query Parameters:**
- \`offset\` (number, optional, default: 0): Pagination offset for result set
- \`limit\` (number, optional, default: 10): Maximum number of switches to return
- \`viewType\` (string, optional, default: 'Network'): Data view perspective
- \`timezoneOffset\` (string, optional): Timezone offset in minutes for timestamp conversion
- \`columns\` (string, optional): Comma-separated list of columns to include in response
- \`search\` (string, optional): Search term (not used in this endpoint, overridden to empty string)

**Response:**
Returns an array of switch infrastructure devices in the vStack, ordered according to the physical stack configuration. Each switch object includes device details such as ID, name, MAC address, model, firmware version, status, and stack position.

If no stack order is found or if the user has no venue access, returns an empty array \`[]\`.

**Behavior:**
- **Stack Order Retrieval**: Makes inter-microservice call to infrastructure service endpoint \`/internal/venues/{venueId}/vstack/order\` with 1-second timeout using singleflight pattern
- **Pagination on Stack Order**: Applies \`offset\` and \`limit\` to the stack order array before fetching device details
- **Forced Filtering**: Automatically sets \`infraCategory='SWITCH'\` and \`infraIds\` to stack order IDs
- **Fixed Parameters**: Ignores \`search\` parameter, sets \`response='Flat'\`, \`filter='All'\`, \`order='ASC'\`, \`orderBy='Name'\`
- **Custom Ordering**: Uses \`orderInfras\` parameter to maintain stack order from infrastructure service
- **Permission-based Access**: Users with venue restrictions only see switches if they have access to the venue
- **Singleflight Call**: Uses request coalescing to prevent duplicate concurrent requests

**Error Responses:**
- **404**: Venue not found (\`ErrorCode.VENUE_NOT_FOUND\`)
- **401**: Authentication required or token invalid
- **403**: Insufficient permissions (requires \`PERMISSION.VENUE.VIEW\` scope) or user lacks access to venue
- **500**: Infrastructure microservice call failure, database query errors, or internal processing errors`,
    })
    @tags("APIs")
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
    @get('/venues/{id}/infrastructure', {
        responses: {
            '200': {
                description: 'Infrastructure list retrieved successfully',
                content: {
                    'application/json': {
                        schema: {
                            title: 'VenueInfras',
                            description: 'Infra data for venue',
                            type: 'object',
                            example: {
                                data: [
                                    {
                                        infraId: 1001,
                                        name: 'AP-Floor1-01',
                                        macAddress: '00:11:22:33:44:55',
                                        model: 'AP-505',
                                        firmwareVersion: '8.10.0.0',
                                        status: 'connected',
                                        venueId: 456,
                                        venueName: 'Building A'
                                    }
                                ],
                                total: 45
                            }
                        },
                    },
                }
            }
        },
        summary: "Retrieve infrastructure devices for venue",
        description: `Returns a paginated, filterable, and sortable list of infrastructure devices (access points, switches, routers) deployed at the specified venue and optionally its child sub-venues. Supports multiple view types (Tree, Flat), advanced filtering, search capabilities, and optional data export.

**Purpose:**
Provides comprehensive infrastructure device inventory management for a specific venue, enabling administrators to monitor network equipment deployed at the venue level, filter by various criteria (firmware version, status, type, device category), search devices, and view hierarchical or flat representations of venue infrastructure.

**Key Validations:**
- Venue ID must exist in the system
- User must have parent-level access to the venue's organization
- Venue-level permissions are validated for the authenticated user and specified venue
- If user has venue restrictions and lacks access to this venue, returns empty array
- MAC address format validation if \`macAddress\` filter is provided

**Required Fields:**
- \`id\` (path parameter): Venue ID

**Path Parameters:**
- \`id\` (number, required): Venue identifier

**Query Parameters:**
- \`offset\` (number, optional, default: 0): Pagination offset for result set
- \`limit\` (number, optional, default: 10): Maximum number of records per page
- \`response\` (string, optional, default: 'Flat'): Response format type - \`'Flat'\`, \`'Tree'\`, or \`'Network'\`
- \`viewType\` (string, optional, default: 'Network'): Data view perspective
- \`timezoneOffset\` (string, optional): Timezone offset in minutes for timestamp conversion
- \`columns\` (string, optional): Comma-separated list of columns to include in response
- \`billingMode\` (boolean, optional): Enable billing-specific data retrieval mode
- \`filter\` (string, optional, default: 'All'): Quick filter category (e.g., 'All', 'Online', 'Offline', 'Issues')
- \`order\` (string, optional, default: 'ASC'): Sort order - \`'ASC'\` or \`'DESC'\`
- \`orderBy\` (string, optional): Field name to sort by
- \`search\` (string, optional): Search term to filter devices by name, MAC, model, or other text fields (automatically handles SQL escaping for single quotes)
- \`firmwareVersion\` (string, optional): Filter by specific firmware version
- \`firmwareVersionType\` (string, optional): Firmware version type filter
- \`firmwareStatus\` (string, optional): Firmware status filter (e.g., 'outdated', 'current')
- \`infraCategory\` (string, optional): Infrastructure category filter (e.g., 'AP', 'Switch')
- \`status\` (string, optional): Device status filter (e.g., 'online', 'offline')
- \`infraType\` (string, optional): Infrastructure type filter
- \`macAddress\` (string, optional): Filter by specific MAC address
- \`operations\` (string, optional): Filter by operations status
- \`tasks\` (string, optional): Filter by pending tasks
- \`venueIds\` (string, optional): Comma-separated list of venue IDs to filter by (for multi-venue queries)
- \`includeCurrentVenue\` (boolean, optional, default: false): Include devices directly assigned to current venue level
- \`getSwitchesOnly\` (boolean, optional, default: false): Return only switch devices, excluding other infrastructure types
- \`getApModels\` (boolean, optional, default: false): Include access point model information for sub-venues
- \`subVenueOnly\` (boolean, optional, default: false): Return only infrastructure from child sub-venues, excluding current venue devices
- \`forAssociation\` (boolean, optional, default: false): Return data formatted for association operations
- \`orderInfras\` (string, optional): Custom infrastructure ordering (comma-separated device IDs)
- \`exportData\` (boolean, optional, default: false): Enable data export mode (bypasses pagination limits)

**Response:**
Returns an object containing infrastructure device data for the venue. The exact structure depends on the \`response\` parameter:

- **Flat response** (\`response='Flat'\`): Array or object with flat list of infrastructure devices at the venue
- **Tree response** (default or \`response='Tree'\`): Hierarchical structure with parent venue and child sub-venue relationships
- **Association response** (\`forAssociation=true\`): Formatted for device association workflows

Each infrastructure device typically includes: device ID, name, MAC address, model, firmware version, status (online/offline), venue assignment, connectivity metrics, last seen timestamp, and configuration details. Actual fields vary based on \`columns\` parameter and \`viewType\`.

If the venue is not found or if the user has no access, returns empty array \`[]\`.

**Behavior:**
- **Venue Validation**: Retrieves venue details from cache to validate existence and get organization ID
- **Permission-based Filtering**: Users with venue-level restrictions only see infrastructure in their allowed venues
- **Empty Results for Restricted Users**: Returns empty array if user has no valid venue access
- **Search String Escaping**: Automatically escapes single quotes in search terms to prevent SQL injection
- **Grid Service Routing**: Routes request to \`infraFlatGrid\`, \`infraAssociationGrid\`, or \`infraTreeGrid\` based on \`response\` and \`forAssociation\` parameters
- **Performance Timing**: Logs execution time for performance monitoring
- **Export Mode**: When \`exportData=true\`, pagination limits may be bypassed for full data export
- **Sub-venue Control**: \`subVenueOnly\` flag controls whether only child venues' infrastructure is returned
- **Device Type Filtering**: \`getSwitchesOnly\` provides quick switch-only filtering without requiring \`infraCategory\` parameter

**Error Responses:**
- **404**: Venue not found (\`ErrorCode.VENUE_NOT_FOUND\`)
- **400**: Invalid venue ID, MAC address format, or parameter validation failures
- **401**: Authentication required or token invalid
- **403**: Insufficient permissions (requires \`PERMISSION.INFRA.VIEW\` scope) or user lacks access to specified venue
- **500**: Database query errors, grid service failures, or internal processing errors`,
    })
    @tags("APIs")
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
    @get('/venues/{id}/infrastructure/count', {
        responses: {
            '200': {
                description: 'Infrastructure counts retrieved successfully',
                content: {
                    'application/json': {
                        schema: {
                            title: 'VenueInfras',
                            description: 'Infra data for venue',
                            type: 'object',
                            properties: {
                                all: { type: 'number' },
                                online: { type: 'number' },
                                offline: { type: 'number' },
                                issues: { type: 'number' },
                                installPending: { type: 'number' },
                                initializePending: { type: 'number' },
                                photosPending: { type: 'number' },
                                validatePending: { type: 'number' }
                            },
                            example: {
                                all: 45,
                                online: 42,
                                offline: 3,
                                issues: 2,
                                installPending: 0,
                                initializePending: 1,
                                photosPending: 0,
                                validatePending: 0
                            }
                        },
                    },
                }
            }
        },
        summary: "Get aggregated infrastructure device counts for venue",
        description: `Returns aggregated counts of infrastructure devices grouped by status, operational state, and task completion stages for the specified venue. Provides quick summary statistics for venue-level infrastructure monitoring dashboards and health overview widgets.

**Purpose:**
Provides high-level infrastructure inventory statistics for the venue without retrieving full device details. Enables dashboard displays showing total device counts, online/offline status distribution, devices with issues, and devices awaiting installation or configuration tasks at the venue level.

**Key Validations:**
- Venue ID must exist in the system
- User must have parent-level access to the venue's organization
- Venue-level permissions are validated for the authenticated user and specified venue
- If user has venue restrictions and lacks access to this venue, returns empty object

**Required Fields:**
- \`id\` (path parameter): Venue ID

**Path Parameters:**
- \`id\` (number, required): Venue identifier

**Query Parameters:**
- \`columns\` (string, optional): Comma-separated list of columns to consider in count logic
- \`search\` (string, optional): Search term to filter devices before counting (automatically handles SQL escaping for single quotes)
- \`firmwareVersion\` (string, optional): Filter counts by firmware version
- \`firmwareVersionType\` (string, optional): Firmware version type filter
- \`firmwareStatus\` (string, optional): Firmware status filter (e.g., 'outdated', 'current')
- \`infraCategory\` (string, optional): Filter counts by infrastructure category (e.g., 'AP', 'Switch')
- \`status\` (string, optional): Device status filter (e.g., 'online', 'offline') to apply before counting
- \`infraType\` (string, optional): Filter counts by infrastructure type
- \`macAddress\` (string, optional): Filter by specific MAC address before counting
- \`operations\` (string, optional): Filter by operations status before counting
- \`tasks\` (string, optional): Filter by pending task types before counting
- \`venueIds\` (string, optional): Comma-separated list of venue IDs to include in counts (for multi-venue queries)

**Response:**
Returns an object with aggregated count properties for infrastructure devices at the venue. Typical count categories include:

- \`all\` (number): Total count of all infrastructure devices matching the filters
- \`online\` (number): Count of devices currently online and connected
- \`offline\` (number): Count of devices currently offline or disconnected
- \`issues\` (number): Count of devices reporting issues, errors, or requiring attention
- \`installPending\` (number): Count of devices awaiting physical installation
- \`initializePending\` (number): Count of devices awaiting initialization or first-time configuration
- \`photosPending\` (number): Count of devices awaiting site photo documentation
- \`validatePending\` (number): Count of devices awaiting validation or approval

If the venue is not found or if user has no venue access, returns empty object \`{}\`.

**Behavior:**
- **Venue Validation**: Retrieves venue details from cache to validate existence and get organization ID
- **Permission-based Filtering**: Users with venue-level restrictions only see counts for infrastructure in their allowed venues
- **Empty Object for Restricted Users**: Returns \`{}\` if user has no valid venue access to the specified venue
- **Search String Escaping**: Automatically escapes single quotes in search terms to prevent SQL injection
- **Pre-count Filtering**: All query parameter filters are applied before aggregation counts are calculated
- **Efficient Counting**: Uses optimized database queries to count devices without retrieving full device details

**Error Responses:**
- **404**: Venue not found (\`ErrorCode.VENUE_NOT_FOUND\`)
- **400**: Invalid venue ID or parameter validation failures
- **401**: Authentication required or token invalid
- **403**: Insufficient permissions (requires \`PERMISSION.INFRA.VIEW\` scope) or user lacks access to specified venue
- **500**: Database query errors or internal processing errors`,
    })
    @tags("APIs")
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

