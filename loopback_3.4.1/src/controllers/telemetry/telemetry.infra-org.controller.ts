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
    @get('/organization/{id}/infrastructure', {
        responses: {
            '200': {
                description: 'Infrastructure list retrieved successfully',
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
        },
        summary: "Retrieve infrastructure devices for organization",
        description: `Returns a paginated, filterable, and sortable list of infrastructure devices (access points, switches, routers) belonging to the specified organization and its child venues. Supports multiple view types (Tree, Flat, Network), advanced filtering, search capabilities, and optional data export.

**Purpose:**
Provides comprehensive infrastructure device inventory management for a given organization, enabling administrators to monitor network equipment, filter by various criteria (firmware version, status, type, venue), search devices, and view hierarchical or flat representations of the infrastructure topology.

**Key Validations:**
- Organization ID must be valid and accessible to the authenticated user
- User must have parent-level access to the specified organization
- Venue-level permissions are validated; restricted users only see allowed venues
- If user has no venue access, returns empty array
- MAC address format validation if \`macAddress\` filter is provided
- \`searchWithVWHInfra\` is only enabled when organization \`orgTypeId\` equals \`1\`, otherwise automatically disabled with warning log

**Required Fields:**
- \`id\` (path parameter): Organization ID

**Path Parameters:**
- \`id\` (number, required): Organization identifier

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
- \`orgIds\` (string, optional): Comma-separated list of organization IDs to filter by
- \`venueIds\` (string, optional): Comma-separated list of venue IDs to filter by
- \`infraIds\` (string, optional): Comma-separated list of infrastructure IDs to filter by
- \`firmwareVersion\` (string, optional): Filter by specific firmware version
- \`firmwareVersionType\` (string, optional): Firmware version type filter
- \`firmwareStatus\` (string, optional): Firmware status filter (e.g., 'outdated', 'current')
- \`infraCategory\` (string, optional): Infrastructure category filter (e.g., 'AP', 'Switch')
- \`status\` (string, optional): Device status filter (e.g., 'online', 'offline')
- \`infraType\` (string, optional): Infrastructure type filter
- \`macAddress\` (string, optional): Filter by specific MAC address
- \`operations\` (string, optional): Filter by operations status
- \`tasks\` (string, optional): Filter by pending tasks
- \`orderInfras\` (string, optional): Custom infrastructure ordering
- \`forAssociation\` (boolean, optional, default: false): Return data formatted for association operations
- \`exportData\` (boolean, optional, default: false): Enable data export mode (bypasses pagination limits)
- \`includeCurrentOrg\` (boolean, optional, default: false): Include devices directly assigned to current organization level
- \`getApModels\` (boolean, optional, default: false): Include access point model information in response
- \`searchWithVWHInfra\` (boolean, optional, default: false): Include Virtual Warehouse infrastructure in search (only if \`orgTypeId=1\`)
- \`venueCategory\` (string, optional, default: 'all'): Filter venues by category - \`'all'\`, \`'legacy'\`, or \`'vstack'\`

**Response:**
Returns an object containing infrastructure device data. The exact structure depends on the \`response\` parameter:

- **Flat response** (\`response='Flat'\`): Array or object with flat list of infrastructure devices
- **Tree response** (default or \`response='Tree'\`): Hierarchical structure with parent-child venue relationships
- **Association response** (\`forAssociation=true\`): Formatted for device association workflows

Each infrastructure device typically includes: device ID, name, MAC address, model, firmware version, status (online/offline), venue assignment, connectivity metrics, last seen timestamp, and configuration details. Actual fields vary based on \`columns\` parameter and \`viewType\`.

**Behavior:**
- **Permission-based Filtering**: Users with venue-level restrictions only see infrastructure in their allowed venues
- **Empty Results for Restricted Users**: Returns empty array if user has no valid venue access
- **Search String Escaping**: Automatically escapes single quotes in search terms to prevent SQL injection
- **Grid Service Routing**: Routes request to \`infraFlatGrid\`, \`infraAssociationGrid\`, or \`infraTreeGrid\` based on \`response\` and \`forAssociation\` parameters
- **Performance Timing**: Logs execution time for performance monitoring
- **Export Mode**: When \`exportData=true\`, pagination limits may be bypassed for full data export
- **Conditional VWH Search**: \`searchWithVWHInfra\` is validated against organization \`orgTypeId\` and automatically disabled if not applicable

**Error Responses:**
- **400**: Invalid organization ID, MAC address format, or parameter validation failures
- **401**: Authentication required or token invalid
- **403**: Insufficient permissions (requires \`PERMISSION.INFRA.VIEW\` scope) or user lacks access to specified organization/venues
- **404**: Organization not found or not accessible to user
- **500**: Database query errors, grid service failures, or internal processing errors`,
    })
    @tags("APIs")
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
    @get('/organization/{id}/infrastructure/count', {
        responses: {
            '200': {
                description: 'Infrastructure counts retrieved successfully',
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
        },
        summary: "Get aggregated infrastructure device counts",
        description: `Returns aggregated counts of infrastructure devices grouped by status, operational state, and task completion stages for the specified organization. Provides quick summary statistics for infrastructure monitoring dashboards and health overview widgets.

**Purpose:**
Provides high-level infrastructure inventory statistics for the organization without retrieving full device details. Enables dashboard displays showing total device counts, online/offline status distribution, devices with issues, and devices awaiting installation or configuration tasks.

**Key Validations:**
- Organization ID must be valid and accessible to the authenticated user
- User must have parent-level access to the specified organization
- Venue-level permissions are validated; restricted users only see counts for allowed venues
- If user has no venue access, returns empty object
- \`searchWithVWHInfra\` is only enabled when organization \`orgTypeId\` equals \`1\`, otherwise automatically disabled with warning log

**Required Fields:**
- \`id\` (path parameter): Organization ID

**Path Parameters:**
- \`id\` (number, required): Organization identifier

**Query Parameters:**
- \`search\` (string, optional): Search term to filter devices before counting (automatically handles SQL escaping for single quotes)
- \`columns\` (string, optional): Comma-separated list of columns to consider in count logic
- \`infraCategory\` (string, optional): Filter counts by infrastructure category (e.g., 'AP', 'Switch')
- \`infraType\` (string, optional): Filter counts by infrastructure type
- \`venueIds\` (string, optional): Comma-separated list of venue IDs to limit counts to specific venues
- \`infraIds\` (string, optional): Comma-separated list of infrastructure IDs to include in counts
- \`orgIds\` (string, optional): Comma-separated list of organization IDs to filter counts by
- \`status\` (string, optional): Device status filter (e.g., 'online', 'offline') to apply before counting
- \`macAddress\` (string, optional): Filter by specific MAC address before counting
- \`operations\` (string, optional): Filter by operations status before counting
- \`firmwareVersion\` (string, optional): Filter by firmware version before counting
- \`firmwareVersionType\` (string, optional): Firmware version type filter
- \`firmwareStatus\` (string, optional): Firmware status filter (e.g., 'outdated', 'current')
- \`tasks\` (string, optional): Filter by pending task types before counting
- \`forAssociation\` (boolean, optional, default: false): Apply association-specific filtering logic
- \`venueCategory\` (string, optional, default: 'all'): Filter venues by category before counting - \`'all'\`, \`'legacy'\`, or \`'vstack'\`
- \`searchWithVWHInfra\` (boolean, optional, default: false): Include Virtual Warehouse infrastructure in counts (only if \`orgTypeId=1\`)

**Response:**
Returns an object with aggregated count properties:

- \`all\` (number): Total count of all infrastructure devices matching the filters
- \`online\` (number): Count of devices currently online and connected
- \`offline\` (number): Count of devices currently offline or disconnected
- \`issues\` (number): Count of devices reporting issues, errors, or requiring attention
- \`installPending\` (number): Count of devices awaiting physical installation
- \`initializePending\` (number): Count of devices awaiting initialization or first-time configuration
- \`photosPending\` (number): Count of devices awaiting site photo documentation
- \`validatePending\` (number): Count of devices awaiting validation or approval

If user has no venue access, returns empty object \`{}\`.

**Behavior:**
- **Permission-based Filtering**: Users with venue-level restrictions only see counts for infrastructure in their allowed venues
- **Empty Object for Restricted Users**: Returns \`{}\` if user has no valid venue access
- **Search String Escaping**: Automatically escapes single quotes in search terms to prevent SQL injection
- **Pre-count Filtering**: All query parameter filters are applied before aggregation counts are calculated
- **Efficient Counting**: Uses optimized database queries to count devices without retrieving full device details
- **Conditional VWH Inclusion**: \`searchWithVWHInfra\` is validated against organization \`orgTypeId\` and automatically disabled if not applicable

**Error Responses:**
- **400**: Invalid organization ID or parameter validation failures
- **401**: Authentication required or token invalid
- **403**: Insufficient permissions (requires \`PERMISSION.VENUE.VIEW\` scope) or user lacks access to specified organization/venues
- **404**: Organization not found or not accessible to user
- **500**: Database query errors or internal processing errors`,
    })
    @tags("APIs")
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

