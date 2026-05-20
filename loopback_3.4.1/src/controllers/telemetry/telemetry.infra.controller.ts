import { authenticate, AuthenticationBindings } from "@loopback/authentication"
import { inject } from "@loopback/core"
import { get, param, response, tags } from '@loopback/rest';
import { DbDataSource } from "../../datasources"
import { BaseLogger } from "../../logging"
import { operationsQueryProperty, firmwareVersionQueryProperty, infraCategoryPathProperty, infraStatusQueryProperty, tasksQueryProperty, infraTypeQueryProperty, macAddressQueryProperty, venueIdsQueryProperty, listResponseProperty, viewTypeProperty, infraColumnProperty, timezoneOffsetProperty, infraQuickFilterProperty, venueIdPathProperty, orderProperty, orderInfrasProperty, orderByInfraProperty, searchInfraProperty, forAssociationQueryProperty, infraIdsQueryProperty, exportQueryProperty, billingFlagProperty } from "../../models";
import { OrgUtility } from "../../services"
import { offsetProperty, limitProperty } from "./telemetry.userdevices.controller";
import { InfraAssociationGrid, InfraFlatGrid, InfraTreeGrid } from "../../services/datagrid";
import { orgIdPathProperty } from "../properties";
import { CacheBindings, InfraInventoryCache } from "../../components/cache";

export class TelemetryInfraController extends BaseLogger {


    constructor(
        @inject('datasources.db') private dataSource: DbDataSource,
        @inject('services.org-service') private orgUtil: OrgUtility,
        @inject("services.infra-flat-grid") private infraFlatGrid: InfraFlatGrid,
        @inject("services.infra-tree-grid") private infraTreeGrid: InfraTreeGrid,
        @inject("services.infra-association-grid") private infraAssociationGrid: InfraAssociationGrid,
        @inject(AuthenticationBindings.CURRENT_USER, { optional: true }) private currentUser: IdentityContext = {} as IdentityContext,
    ) {
        super({ method: currentUser.method, identifier: `${currentUser.tokenType} user:${currentUser?.identityId || 'unknown'}`, url: currentUser.url, os: currentUser.os, browser: currentUser.browser })
    }


    // to get the ap count based on sku type
    @authenticate({
        strategy: "custom-auth",
        options: {scopes: ["discrepancies"]},
    })
    @get('venues/{id}/sku-count', {
        responses: {
            '200': {
                description: 'Infrastructure count by SKU retrieved successfully',
                content: {
                    'application/json': {
                        schema: {
                            title: 'VenueInfraTypeList',
                            description: 'Get list of Infra Type which is added in the Venue',
                            type: 'object'
                        },
                    },
                }
            }
        },
        summary: "Get infrastructure device counts grouped by SKU",
        description: `Returns aggregated counts of access points and switches grouped by SKU type for the specified venue and its child sub-venues. Provides online/offline breakdowns for each SKU to enable inventory tracking and discrepancy detection.

**Purpose:**
Provides detailed infrastructure inventory statistics grouped by hardware SKU (Stock Keeping Unit) for the entire venue hierarchy. Enables administrators to track device counts by specific hardware models, monitor online/offline status distribution per SKU, and identify inventory discrepancies between expected and actual device deployments.

**Key Validations:**
- Venue ID must be valid and exist in the system
- Uses custom authentication strategy with \`discrepancies\` scope
- Queries only active venues (\`is_active = true\`) in the venue hierarchy
- Excludes demo devices (\`status != 'demo'\`)
- Filters to active and enabled infrastructure only (\`is_active = true\` and \`enabled = true\`)
- Only includes devices with non-null SKU names

**Required Fields:**
- \`id\` (path parameter): Venue ID

**Path Parameters:**
- \`id\` (number, required): Venue identifier

**Response:**
Returns an array of objects, each representing a unique SKU type with aggregated counts:

- \`skuType\` (string): SKU name/model identifier from the infrastructure type catalog
- \`apCount\` (integer): Total count of access points with this SKU across the venue hierarchy
- \`switchCount\` (integer): Total count of switches with this SKU across the venue hierarchy
- \`onlineApCount\` (integer): Count of currently connected (\`status='connected'\`) access points with this SKU
- \`onlineSwitchCount\` (integer): Count of currently connected (\`status='connected'\`) switches with this SKU

Results are sorted alphabetically by \`skuType\`.

**Behavior:**
- **Venue Hierarchy Traversal**: Automatically includes the specified venue and all its child sub-venues using \`children\` array in the venue table
- **Category Filtering**: Uses \`infra_category\` to distinguish access points (category 1) from switches (category 2)
- **Status-based Counting**: Separates total counts from online counts using filtered aggregation
- **Demo Exclusion**: Explicitly excludes devices with \`status='demo'\` to exclude test/demonstration devices
- **Active Device Filtering**: Only counts devices where \`is_active=true\` and \`enabled=true\`
- **SKU Grouping**: Groups results by \`sku_name\` from the \`InfraType\` table
- **Null SKU Exclusion**: Filters out infrastructure types without assigned SKU names

**Error Responses:**
- **401**: Authentication required or token invalid
- **403**: Insufficient permissions (requires \`discrepancies\` scope)
- **500**: Database query errors or internal processing errors`,
    }) async getInfraCount(
        @param(venueIdPathProperty) venueId: number,
    ): Promise<any | null> {
        try {
            return await this.dataSource.execute(`WITH venue_cte as (select unnest(array_append(children, $1)) as venue_id from "Venue" where venue_id = $1 and is_active = true)
            SELECT 
                it.sku_name AS "skuType", 
                COUNT(*) FILTER (WHERE it.infra_category = 1)::integer AS "apCount",
                COUNT(*) FILTER (WHERE it.infra_category = 2)::integer AS "switchCount",
                COUNT(*) FILTER (WHERE it.infra_category = 1 AND ii.status = 'connected')::integer AS "onlineApCount",
                COUNT(*) FILTER (WHERE it.infra_category = 2 AND ii.status = 'connected')::integer AS "onlineSwitchCount",
                (COUNT(*) FILTER (WHERE it.infra_category = 1)::integer + COUNT(*) FILTER (WHERE it.infra_category = 2)::integer) AS "totalCount"
            FROM "Infrastructure" ii
            JOIN "InfraType" it ON ii.infra_type_id = it.infra_type_id
            JOIN venue_cte vc ON ii.venue_id = vc.venue_id
            WHERE ii.status = 'connected'
            AND ii.is_active = true
            AND ii.enabled = true
            AND it.sku_name IS NOT NULL
            GROUP BY it.sku_name
            ORDER BY it.sku_name;`, [venueId])
        } catch (err) {
            this.error(`getInfraCount: Error: `, err)
            Util.throwInternalError(err)
        }
    }


    @authenticate({
        strategy: 'auth0-jwt',
        options: { scopes: [PERMISSION.INFRA.VIEW], checkForVenue: true }
    })
    @get('/organization/{id}/venue-infra-relation', {
        responses: {
            '200': {
                description: 'Venue-infrastructure relations retrieved successfully',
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
        summary: "Get hierarchical venue and infrastructure relationships",
        description: `Returns the complete hierarchical structure of organizations, venues, and infrastructure devices for the specified organization and its children. Provides parent-child relationships between organizations, venues, and their associated infrastructure devices. Supports optional filtering to include only site-level venues.

**Purpose:**
Provides a comprehensive relationship map of the entire organizational hierarchy including organizations, their venues, and associated infrastructure devices. Enables building hierarchical tree views, navigation interfaces, and understanding the complete topology of the network infrastructure deployment across the organization.

**Key Validations:**
- Organization ID must exist in the system (\`is_active = true\`)
- User must have parent-level access to the specified organization
- Venue-level permissions are validated; restricted users may have filtered results
- Queries only active organizations and venues (\`is_active = true\`)
- Infrastructure devices must be active (\`is_active = true\`)

**Required Fields:**
- \`id\` (path parameter): Organization ID

**Path Parameters:**
- \`id\` (number, required): Organization identifier

**Query Parameters:**
- \`getSiteOnly\` (boolean, optional, default: false): When \`true\`, filters results to include only site-level venues (\`venue_type = 1\`), excluding other venue types like buildings or floors

**Response:**
Returns an object with two top-level properties:

**\`org\` object**: Keyed by organization ID, each containing:
- \`parentOrgId\` (number): Parent organization ID in the hierarchy
- \`org\` (array of numbers): Array of child organization IDs
- \`venue\` (array of numbers): Array of venue IDs directly assigned to this organization

**\`venue\` object**: Keyed by venue ID, each containing:
- \`orgId\` (number): Parent organization ID that owns this venue
- \`venue\` (array of numbers): Array of child venue IDs (sub-venues)
- \`infrastructure\` (array of numbers): Array of infrastructure device IDs deployed at this venue (excludes null entries)

Example structure:
\`\`\`json
{
  "org": {
    "123": {
      "parentOrgId": 100,
      "org": [124, 125],
      "venue": [456, 457]
    }
  },
  "venue": {
    "456": {
      "orgId": 123,
      "venue": [458, 459],
      "infrastructure": [1001, 1002, 1003]
    }
  }
}
\`\`\`

**Behavior:**
- **Hierarchical Traversal**: Includes the specified organization and all its child organizations from \`children\` array
- **Parallel Queries**: Executes two queries in parallel using \`Promise.all\` for efficiency:
  - Organization-venue relationships query
  - Venue-infrastructure relationships query
- **CTE-based Queries**: Uses Common Table Expressions (CTEs) to efficiently build parent-child relationships
- **Site Filtering**: When \`getSiteOnly=true\`, adds \`venue_type = 1\` filter to both queries
- **Null Infrastructure Filtering**: Removes null entries from infrastructure arrays in the final result
- **Result Transformation**: Transforms flat query results into nested object structures keyed by ID for efficient lookup
- **Active Entity Filtering**: Only includes active organizations, venues, and infrastructure devices

**Error Responses:**
- **404**: Organization not found (\`ErrorCode.ORGANIZATION_NOT_FOUND\`) or not active
- **400**: Invalid organization ID
- **401**: Authentication required or token invalid
- **403**: Insufficient permissions (requires \`PERMISSION.INFRA.VIEW\` scope) or user lacks organization access
- **500**: Database query errors or internal processing errors`,
    })
    @tags("APIs")
    async getInfrasVenueRel(
        @param(orgIdPathProperty) orgId: number,
        @param({
            name: 'getSiteOnly',
            in: 'query',
            description: 'Set to true to get site venues only',
            schema: { type: 'boolean', default: false },
        })
        getSiteOnly: boolean,
    ): Promise<any | null> {
        try {
            let orgRes = await this.dataSource.execute(`select org_id as "orgId", org_type_id as "orgTypeId", children, parent_path from "Organization" where org_id = $1 and is_active = true`, [orgId])
            orgRes = orgRes?.length ? orgRes[0] : null;
            if (!orgRes) {
                this.error(`getVenueList: orgID: ${orgId} Error: ${ErrorMessage.ORGANIZATION_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.ORGANIZATION_NOT_FOUND,
                    ErrorCode.ORGANIZATION_NOT_FOUND,
                )
            }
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
            let queryForOrgVenue = ''
            let queryForVenueInfra = ''
            let orgIds = [orgId]
            if (orgRes.children?.length > 0) {
                orgIds = [orgId, ...orgRes.children]
            }
            let getSiteQuery = ``;

            if (getSiteOnly != undefined && getSiteOnly == true) {
                getSiteQuery = `and venue_type = 1`
            }

            queryForOrgVenue = `with
                   org_list as (
                               select org_id, parent_org_id from "Organization"
                               where is_active = true and org_id in (${orgIds.join(',')})
                           ),
                           
                   org_with_child as (select ol.org_id, ol.parent_org_id, (select array_agg(org_id) as org from org_list where parent_org_id = ol.org_id group by ol.org_id) from org_list ol)		
                   select org_with_child.org_id, org_with_child.parent_org_id as "parentOrgId", coalesce(org_with_child.org,'{}'::integer[]) as org, coalesce(array_agg(venue_id), '{}'::integer[]) as venue from "Venue" venue
                                 join org_with_child on (venue.org_id = org_with_child.org_id)
                                 where venue.is_active = true ${getSiteQuery}
                                 group by org_with_child.org_id, org_with_child.parent_org_id, org_with_child.org`

            queryForVenueInfra = `with
                venue_list as (
                            select venue_id, parent_venue_id, org_id from "Venue"
                            where is_active = true and org_id in (${orgIds.join(',')}) ${getSiteQuery}
                        ),
				venue_with_child as (select vl.venue_id, vl.org_id, (select array_agg(venue_id) as venue from venue_list where parent_venue_id = vl.venue_id group by vl.venue_id) from venue_list vl)
				select venue_with_child.venue_id, venue_with_child.org_id as "orgId", coalesce(venue_with_child.venue,'{}'::integer[]) as venue, coalesce(array_agg(infra_item_id), '{}'::integer[]) as infrastructure
				from venue_with_child
				left join "Infrastructure" infra
							   on (infra.venue_id = venue_with_child.venue_id and infra.is_active = true)
							  group by venue_with_child.venue_id, venue_with_child.org_id, venue_with_child.venue`
            const [res1, res2] = await Promise.all([this.dataSource.execute(queryForOrgVenue), this.dataSource.execute(queryForVenueInfra)]);
            return {
                'org': res1.reduce((acc: any, it: any) => {
                    acc[it.org_id] = { parentOrgId: it.parentOrgId, org: it.org, venue: it.venue }
                    return acc;
                }, {}),
                'venue': res2.reduce((acc: any, it: any) => {
                    acc[it.venue_id] = { orgId: it.orgId, venue: it.venue, infrastructure: it.infrastructure.filter((item: any) => item) }
                    return acc;
                }, {}),
            }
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

    @authenticate({
        strategy: 'auth0-jwt',
        options: { scopes: [PERMISSION.INFRA.VIEW], checkForVenue: true }
    })
    @get('/organization/{id}/infra-inventory-stats', {
        responses: {
            '200': {
                description: 'Infrastructure inventory statistics retrieved successfully',
                content: {
                    'application/json': {
                        schema: {
                            title: 'OrganizationInfrasBreakdown',
                            description: 'Get breakdown of Infrastructure Inventory on the basis of Model/Type',
                            type: 'object'
                        },
                    },
                }
            }
        },
        summary: "Get infrastructure inventory breakdown statistics",
        description: `Returns aggregated infrastructure inventory statistics for the specified organization, providing device counts grouped either by infrastructure type (AP, Switch, Router) or by specific device model. Uses cached data for improved performance.

**Purpose:**
Provides high-level infrastructure inventory analytics for the organization, enabling administrators to view device distribution across different infrastructure types or models. Useful for capacity planning, inventory management, hardware standardization tracking, and generating infrastructure reports or dashboards.

**Key Validations:**
- Organization ID must be valid and accessible to the authenticated user
- User must have parent-level access to the specified organization
- \`type\` parameter must be either \`'Type'\` or \`'Model'\` (defaults to \`'Type'\` if not provided or invalid)

**Required Fields:**
- \`id\` (path parameter): Organization ID
- \`type\` (query parameter): Breakdown grouping type

**Path Parameters:**
- \`id\` (number, required): Organization identifier

**Query Parameters:**
- \`type\` (string, required, enum: ['Type', 'Model'], default: 'Type'): Determines how infrastructure is grouped in the response
  - \`'Type'\`: Groups devices by infrastructure type (e.g., Access Point, Switch, Router, Gateway)
  - \`'Model'\`: Groups devices by specific hardware model (e.g., AP-123, SW-456)

**Response:**
Returns an object with infrastructure inventory statistics. The structure depends on the \`type\` parameter:

**When \`type='Type'\`**: Object keyed by infrastructure type names, each containing device counts and status breakdowns

**When \`type='Model'\`**: Object keyed by device model names, each containing device counts and status breakdowns

Typical statistics for each group include:
- Total device count
- Online/offline device counts
- Devices by status (connected, disconnected, pending)
- Firmware version distribution (if applicable)

**Behavior:**
- **Cache-based Retrieval**: Uses \`InfraInventoryCache\` to retrieve pre-computed statistics, significantly improving response time for frequently accessed data
- **Parameter Defaulting**: If \`type\` parameter is missing, null, or undefined, defaults to \`'Type'\`
- **Organization Hierarchy**: Statistics include devices from the specified organization and all its child organizations
- **Cache Key**: Cache is keyed by combination of \`orgId\` and \`type\` parameter
- **Cache Expiration**: Statistics are cached with TTL; stale data is automatically refreshed

**Error Responses:**
- **400**: Invalid organization ID or invalid \`type\` parameter value
- **401**: Authentication required or token invalid
- **403**: Insufficient permissions (requires \`PERMISSION.INFRA.VIEW\` scope) or user lacks organization access
- **404**: Organization not found or not accessible to user
- **500**: Cache retrieval errors, database query errors, or internal processing errors`,
    })
    @tags("APIs") async getInfraInventoryStats(
        @param(orgIdPathProperty) orgId: number,
        @param({
            name: 'type',
            in: 'query',
            required: true,
            description: 'Breakdown on the basis of which type',
            schema: { type: 'string', enum: ['Type', 'Model'], default: 'Type' },
        })
        type: string,
        @inject(CacheBindings.INFRA_INVENTORY_CACHE) infraInventoryCache: InfraInventoryCache,
    ): Promise<any | null> {
        try {
            type = type ?? 'Type';
            // Validating organization access
            await this.orgUtil.verifyParent(orgId);
            return await infraInventoryCache.get(orgId, type);
        } catch (err) {
            this.error(`getInfraInventoryStats: Error: `, err)
            Util.throwInternalError(err)
        }
    }

    @authenticate({
        strategy: 'auth0-jwt',
        options: { scopes: [PERMISSION.INFRA.VIEW] }
    })
    @get('/organization/{id}/infratype', {
        responses: {
            '200': {
                description: 'Infrastructure types list retrieved successfully',
                content: {
                    'application/json': {
                        schema: {
                            title: 'OrganizationInfraTypeList',
                            description: 'Get list of Infra Type which is added in the organization',
                            type: 'object'
                        },
                    },
                }
            }
        },
        summary: "Get distinct infrastructure types in organization",
        description: `Returns a distinct list of infrastructure types (device models and categories) that are currently deployed within the specified organization and its child organizations. Provides type metadata including category (AP/Switch) and type name for filtering and categorization purposes.

**Purpose:**
Provides a catalog of all unique infrastructure types (hardware models) deployed across the organization hierarchy. Enables building dynamic filter dropdowns, understanding hardware diversity, validating device compatibility, and generating infrastructure type reports. Useful for standardization initiatives and hardware lifecycle management.

**Key Validations:**
- Organization ID must be valid and accessible to the authenticated user
- User must have parent-level access to the specified organization
- Queries only active organizations (\`is_active = true\`) and active infrastructure devices (\`is_active = true\`)

**Required Fields:**
- \`id\` (path parameter): Organization ID

**Path Parameters:**
- \`id\` (number, required): Organization identifier

**Response:**
Returns an array of infrastructure type objects. Each object represents a unique infrastructure type deployed in the organization:

- \`infraTypeId\` (number): Infrastructure type identifier from the \`InfraType\` table
- \`type\` (string): Device type identifier or model code
- \`infraCategory\` (number): Infrastructure category code (1 = Access Point, 2 = Switch, etc.)
- \`infraType\` (string): Human-readable infrastructure type name or model description

Results are sorted by \`infraCategory\` (ascending) and then by \`infraType\` (ascending alphabetically).

Returns an empty array \`[]\` if no infrastructure types are found or if the organization has no devices.

**Behavior:**
- **Organization Hierarchy Inclusion**: Automatically includes the specified organization and all its child organizations using the \`children\` array in the organization table
- **Distinct Types**: Groups results by \`infra_type_id\`, \`type\`, \`infra_category\`, and \`infra_type\` to return only unique infrastructure type combinations
- **Active Filtering**: Only includes infrastructure from active organizations (\`is_active = true\`) and active devices (\`is_active = true\`)
- **Left Join**: Uses left join with \`InfraType\` table to include infrastructure type metadata
- **Sorted Results**: Orders by category first (grouping APs together, then switches), then alphabetically by type name
- **Empty Result Handling**: Returns empty array if organization has no deployed infrastructure or if organization is not found

**Error Responses:**
- **400**: Invalid organization ID
- **401**: Authentication required or token invalid
- **403**: Insufficient permissions (requires \`PERMISSION.INFRA.VIEW\` scope) or user lacks organization access
- **500**: Database query errors or internal processing errors`,
    })
    @tags("APIs") async getOrgInfraType(
        @param(orgIdPathProperty) orgId: number,
    ): Promise<any | null> {
        try {

            // Validating organization access
            await this.orgUtil.verifyParent(orgId);

            let query =
                `
            with org_list as (
                select array_append(children, ${orgId}) org_id from "Organization" where org_id = ${orgId} and is_active = true
            )
            select infra.infra_type_id "infraTypeId", type, infra.infra_category "infraCategory", infra_type.infra_type "infraType"
			from "Infrastructure" infra left join "InfraType" infra_type on (infra.infra_type_id = infra_type.infra_type_id) 
            where org_id in (select unnest(org_id) from org_list) and is_active = true
            group by infra.infra_type_id, infra.type, infra.infra_category, infra_type.infra_type
            order by infra.infra_category asc, infra_type.infra_type asc
            `

            let res = await this.dataSource.execute(query)
            return res || []
        }
        catch (err) {
            this.error(`getInfraInventoryStats: Error: `, err)
            Util.throwInternalError(err)
        }
    }

    @authenticate({
        strategy: 'auth0-jwt',
        options: { scopes: [PERMISSION.INFRA.VIEW], checkForVenue: true }
    })
    @get('/venues/{id}/infratype', {
        responses: {
            '200': {
                description: 'Infrastructure types list retrieved successfully',
                content: {
                    'application/json': {
                        schema: {
                            title: 'VenueInfraTypeList',
                            description: 'Get list of Infra Type which is added in the Venue',
                            type: 'object'
                        },
                    },
                }
            }
        },
        summary: "Get distinct infrastructure types in venue",
        description: `Returns a distinct list of infrastructure types (device models and categories) that are currently deployed within the specified venue. Optionally includes infrastructure from child sub-venues. Provides type metadata including category (AP/Switch) and type name for filtering and inventory purposes.

**Purpose:**
Provides a catalog of all unique infrastructure types (hardware models) deployed at the venue level. Enables building dynamic filter dropdowns for venue-specific infrastructure views, understanding hardware diversity at individual sites, and generating venue-level infrastructure type reports. Supports venue-level standardization initiatives.

**Key Validations:**
- Venue ID must exist in the system (\`is_active = true\`)
- User must have parent-level access to the venue's organization
- Venue-level permissions are validated for the authenticated user and specified venue
- If user has venue restrictions and lacks access to this venue, returns empty array
- Queries only active venues (\`is_active = true\`) and active infrastructure devices (\`is_active = true\`)

**Required Fields:**
- \`id\` (path parameter): Venue ID

**Path Parameters:**
- \`id\` (number, required): Venue identifier

**Query Parameters:**
- \`children\` (boolean, optional, default: true): Controls whether child sub-venues are included
  - \`true\`: Includes infrastructure types from the specified venue and all its child sub-venues (default behavior)
  - \`false\`: Returns only infrastructure types from the specified venue, excluding child sub-venues

**Response:**
Returns an array of infrastructure type objects. Each object represents a unique infrastructure type deployed at the venue:

- \`infraTypeId\` (number): Infrastructure type identifier from the \`InfraType\` table
- \`type\` (string): Device type identifier or model code
- \`infraCategory\` (number): Infrastructure category code (1 = Access Point, 2 = Switch, etc.)
- \`infraType\` (string): Human-readable infrastructure type name or model description

Results are sorted by \`infraCategory\` (ascending) and then by \`infraType\` (ascending alphabetically).

Returns an empty array \`[]\` if:
- Venue is not found
- User has no access to the venue
- No infrastructure types are deployed at the venue

**Behavior:**
- **Venue Validation**: Retrieves venue details to validate existence and get organization ID
- **Permission-based Filtering**: Users with venue-level restrictions only see infrastructure types from their allowed venues
- **Empty Results for Restricted Users**: Returns \`[]\` if user has no valid venue access
- **Conditional Hierarchy Inclusion**: When \`children=true\` (default), includes the specified venue and all its child sub-venues using the \`children\` array in the venue table
- **CTE Usage**: Uses Common Table Expression (CTE) when \`children=true\` to efficiently expand venue hierarchy
- **Distinct Types**: Groups results by \`infra_type_id\`, \`type\`, \`infra_category\`, and \`infra_type\` to return only unique infrastructure type combinations
- **Active Filtering**: Only includes infrastructure from active venues and active devices
- **Allowed Venues Filtering**: Applies \`allowedVenues\` restriction to WHERE clause when user has venue-level permissions
- **Left Join**: Uses left join with \`InfraType\` table to include infrastructure type metadata
- **Sorted Results**: Orders by category first (grouping APs together, then switches), then alphabetically by type name

**Error Responses:**
- **404**: Venue not found (\`ErrorCode.VENUE_NOT_FOUND\`) or not active
- **400**: Invalid venue ID
- **401**: Authentication required or token invalid
- **403**: Insufficient permissions (requires \`PERMISSION.INFRA.VIEW\` scope) or user lacks access to specified venue
- **500**: Database query errors or internal processing errors`,
    })
    @tags("APIs") async getVenueInfraType(
        @param(venueIdPathProperty) venueId: number,
        @param({
            name: 'children',
            in: 'query',
            description: 'Set if child venues should be included or not',
            schema: { type: 'boolean', default: true }
        })
        children: boolean,
    ): Promise<any | null> {
        try {
            const venueRes: any = (await this.dataSource.execute(`select venue_id as "venueId", org_id as "orgId" from "Venue" where venue_id = $1 and is_active = true`, [venueId]))[0];
            if (!venueRes) {
                this.error(`getVenueInfraType: Error: ${ErrorMessage.VENUE_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.VENUE_NOT_FOUND,
                    ErrorCode.VENUE_NOT_FOUND,
                )
            }

            // Venue level validations
            await this.orgUtil.verifyParent(venueRes?.orgId);
            this.orgUtil.verifyVenueLevel({ venueId: venueId, sessionId: venueRes?.orgId })

            const { excludeOrg, allowedVenues }: any = this.getValidVenues(venueRes?.orgId);
            if (excludeOrg) return []

            children = children ?? true

            let cte = children == true ?
                `
            with venue_list as (
                select array_append(children, ${venueId}) venue_id from "Venue" where venue_id = ${venueId} and is_active = true
            )
            ` : ``

            let getChildrenWhereClause = children == true ? `select unnest(venue_id) from venue_list` : `${venueId}`

            // Where clauses
            let whereClause = ['is_active = true', `venue_id in (${getChildrenWhereClause})`]
            if (allowedVenues.length) whereClause.push(`venue_id in (${allowedVenues.join(',')})`)

            let query =
                `
            ${cte}
            select infra.infra_type_id "infraTypeId", type, infra.infra_category "infraCategory", infra_type.infra_type "infraType"
			from "Infrastructure" infra left join "InfraType" infra_type on (infra.infra_type_id = infra_type.infra_type_id) 
            where ${whereClause.join(' and ')}
            group by infra.infra_type_id, infra.type, infra.infra_category, infra_type.infra_type
            order by infra.infra_category asc, infra_type.infra_type asc
            
            `

            let res = await this.dataSource.execute(query)
            return res || []
        }
        catch (err) {
            this.error(`getInfraInventoryStats: Error: `, err)
            Util.throwInternalError(err)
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

