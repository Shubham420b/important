import {authenticate, AuthenticationBindings} from "@loopback/authentication";
import {inject} from "@loopback/core";
import {repository} from "@loopback/repository";
import {
  get,
  param,
  response,
  tags,
} from "@loopback/rest";
import {BaseLogger} from "../logging";
import { childrenQueryProperty, limitProperty, offsetProperty, orderProperty, organizationAssociationProperty, orgIdPathProperty, orgIdsFilterProperty} from "../models";

import {
  OrganizationRepository,
} from "../repositories";
import { OrgUtility} from "../services";
import {NetworkFlatGrid} from '../services/datagrid/network/network-flat';
import {InfraProcessUtil, UtilBindings} from '../components/util';
import {lanPortsQueryProperty, networkColumnProperty, networkIdQueryProperty, networkProperty, networkQuickFilterProperty, orderByProperty, orgPathProperty, searchNetworkProperty} from '../models/network';
import {profileIdQueryProperty, profileTypeIdQueryProperty} from '../models/profile';
import {bandTypeQueryProperty, networkTypeQueryProperty} from '../models/network-type';


export class OrganizationController extends BaseLogger {
  constructor(
    @repository(OrganizationRepository)
    public organizationRepository: OrganizationRepository,
    @inject("services.org-service") private orgUtil: OrgUtility,
    @inject(UtilBindings.INFRA_PROCESS_UTIL) private infraProcessUtil: InfraProcessUtil,
    @inject("services.network-flat-grid") private networkFlatGrid: NetworkFlatGrid,
    @inject(AuthenticationBindings.CURRENT_USER, {optional: true})
    private currentUser: IdentityContext = {} as IdentityContext
  ) {
    super({
      method: currentUser.method,
      identifier: `${currentUser?.tokenType} user:${currentUser?.identityId || "unknown"}`,
      url: currentUser.url,
      os: currentUser.os,
      browser: currentUser.browser,
    });
  }

  @get("/v1/organization/{id}/association", {
    responses: {
      '200': {
        description: "Organization associations retrieved successfully",
        content: {
          "application/json": {
            schema: {
              type: "object",
              properties: Util._objectWithoutProperties(
                organizationAssociationProperty,
                []
              ),
            },
          },
        },
      },
      '403': {
        description: "Invalid organization",
      },
      '500': {
        description: "Internal server error",
      },
    },
    summary: "Get organization associations (infra, networks, profiles)",
    description: `Retrieves association data for an organization including infrastructure items, networks, and profiles. Useful for understanding relationships and dependencies within an organization's network architecture.

**Key Validations:**
- Organization must be valid and accessible (verified via \`verifyParent\`)
- User must have access rights to the organization hierarchy

**Query Parameters:**
- \`networkId\`: Network ID to filter associations (optional)
- \`profileId\`: Profile ID to filter associations (optional)
- \`profileTypeId\`: Profile type ID to filter associations (optional)
- \`LANInfrasOnly\`: Boolean flag to return only LAN infrastructure items (optional, defaults to \`false\`)
  - When \`true\`, filters out non-LAN infrastructure
  - When \`false\`, includes all infrastructure types

**Path Parameters:**
- \`id\`: Organization ID (\`orgId\`)

**Response:**
Returns an object containing association data with:
- Infrastructure items associated with the organization
- Networks linked to the infrastructure/profiles
- Profile assignments and configurations
- Relationship mappings between entities

Specific structure defined by \`organizationAssociationProperty\`.

**Behavior:**
- Queries association data using \`getAssociationData\` utility
- Filters results based on provided parameters (\`networkId\`, \`profileId\`, \`profileTypeId\`)
- When \`LANInfrasOnly\` is \`true\`, limits results to infrastructure with LAN port capabilities
- Useful for dependency checks before deletion or updates

**Error Responses:**
- **403**: Organization validation failed (\`INVALID_ORGANIZATION\`) - user doesn't have access or organization doesn't exist
- **500**: Internal server error during data retrieval`,
  })
  @tags("APIs")
  @authenticate({
    strategy: "auth0-jwt",
    options: {scopes: [PERMISSION.INFRA.VIEW], checkForVenue: true},
  })
  async getInfraVxLAN(
    @param(orgPathProperty) id: number,
    @param(networkIdQueryProperty) networkId: number,
    @param(profileIdQueryProperty) profileId: number,
    @param(profileTypeIdQueryProperty) profileTypeId: number,
    @param(lanPortsQueryProperty) LANInfrasOnly?: boolean,
  ): Promise<any> {
    const identId = this.currentUser?.identityId;

    try {
      LANInfrasOnly = LANInfrasOnly ?? false;
      this.info(`Params => orgId id: ${id} networkId: ${networkId} profileId: ${profileId} profileTypeId: ${profileTypeId} LANInfrasOnly: ${LANInfrasOnly}`);

      const events = await this.orgUtil.verifyParent(id);

      this.debug(`ValidateOrg result: ${events}`);

      if (!events) {
        this.error(`Error: ${ErrorMessage.INVALID_ORGANIZATION}`);
        Util.throwCustomError(
          403,
          ErrorMessage.INVALID_ORGANIZATION,
          ErrorCode.INVALID_ORGANIZATION
        );
      }

      const res = await this.infraProcessUtil.getAssociationData(id, profileId, profileTypeId, networkId, identId, this.toString(), LANInfrasOnly);

      return res;
    } catch (e) {
      this.error(`Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }
  @get("/v1/network/organization/{orgId}", {
    responses: {
      '200': {
        description: "Network list retrieved successfully",
        content: {
          "application/json": {
            schema: {
              type: "array",
              items: {
                type: "object",
                properties: Util._objectWithoutProperties(networkProperty, [
                  "orgId",
                  "venueId",
                  "venueIdDelete",
                ]),
              },
            },
          },
        },
      },
      '404': {
        description: "Organization not found",
      },
      '403': {
        description: "Organization access denied",
      },
      '500': {
        description: "Internal server error",
      },
    },
    summary: "Get paginated network list for organization (legacy)",
    description: `Retrieves a paginated, searchable, and filterable list of networks for a specific organization. Legacy version supporting band type filtering and default column set for backward compatibility.

**Key Validations:**
- Organization must exist and have \`isActive\` set to \`true\`
- User must have access rights to the organization (verified via \`verifyParent\`)

**Auto-populated Fields:**
- \`columns\`: Defaults to \`'Type, Bands, Organization, Venue, Infrastructure'\` if not provided
- \`offset\`: Defaults to \`0\` if not provided
- \`limit\`: Defaults to \`25\` if not provided
- \`order\`: Defaults to \`'ASC'\` if invalid value provided
- \`orderBy\`: Defaults to \`'networkName'\` if invalid value provided
- \`children\`: Defaults to \`false\` if not provided
- \`networkServiceType\`: Hardcoded to \`'LEGACY'\`
- \`filter\`: Hardcoded to \`'all'\`

**Query Parameters:**
- \`offset\`: Pagination offset (starting record index)
- \`limit\`: Maximum number of records to return
- \`search\`: Search term for filtering networks (case-insensitive, searches across multiple fields)
  - Single quotes automatically escaped for SQL safety
- \`orgIds\`: Comma-separated list of organization IDs to filter by (optional)
- \`columns\`: Comma-separated list of column names to include in response
  - Valid values: \`Type\`, \`Bands\`, \`Organization\`, \`Venue\`, \`Infrastructure\`
- \`order\`: Sort order (\`ASC\` or \`DESC\`)
- \`orderBy\`: Field name to sort by
- \`children\`: Include child organization networks (\`true\`/\`false\`)
- \`networkType\`: Filter by network type (e.g., \`WIRELESS\`, \`WIRED\`)
- \`bandType\`: Filter by wireless band type (e.g., \`2G\`, \`5G\`, \`6G\`)

**Path Parameters:**
- \`orgId\`: Organization ID to retrieve networks for

**Response:**
Returns an array of network objects, each containing:
- Network configuration details
- Type and band information
- Associated organization and venue details
- Infrastructure assignments
- Excludes: \`orgId\`, \`venueId\`, \`venueIdDelete\` fields

Returns empty array \`[]\` if organization list calculation determines no networks to fetch.

**Behavior:**
- Queries organization hierarchy to determine effective \`orglist\` based on:
  - Organization type (\`orgTypeId\`)
  - Children availability
  - \`children\` parameter
  - \`orgIds\` filter
- Uses \`NetworkFlatGrid\` service for optimized data grid queries
- Supports full-text search with SQL injection protection
- Returns paginated results with sorting and filtering applied

**Error Responses:**
- **404**: Organization not found (\`ORGANIZATION_NOT_FOUND\`) - organization doesn't exist or \`isActive\` is \`false\`
- **403**: Organization access denied - user doesn't have permission to access this organization
- **500**: Internal server error during data retrieval`,
  })
  @tags("APIs")
  @authenticate({strategy: "auth0-jwt", options: {scopes: [PERMISSION.NETWORK.VIEW]}})
  async find(
    @param(orgIdPathProperty) orgId: number,
    @param(offsetProperty) offset: number,
    @param(limitProperty) limit: number,
    @param(searchNetworkProperty) search: string,
    @param(orgIdsFilterProperty) orgIds: string,
    @param(networkColumnProperty) columns: string,
    @param(orderProperty) order: string,
    @param(orderByProperty) orderBy: string,
    @param(childrenQueryProperty) children: boolean,
    @param(networkTypeQueryProperty) networkType: string,
    @param(bandTypeQueryProperty) bandType: string

  ): Promise<any> {
    const identId = this.currentUser?.identityId;
    try {
      // For now use all columns
      columns = columns ?? 'Type, Bands, Organization, Venue, Infrastructure';
      columns = Util.toArray(columns ? columns?.trim() : '', false);

      search = (() => {
        search = search?.trim()?.toLowerCase() ?? '';
        return search?.includes('\'') ? search.replace(/'/g, "''") : search;
      })();
      children = children ?? false;

      offset = offset ? offset : offsetProperty.schema.default;
      limit = limit ? limit : limitProperty.schema.default;

      order = orderProperty.schema.enum.includes(order) ? order : orderProperty.schema.default
      orderBy = orderByProperty.schema.enum.includes(orderBy) ? orderBy : orderByProperty.schema.default
      this.debug(`offset: ${offset} limit: ${limit} , orderBy: ${orderBy}, order: ${order} `);

      let orgRes: any = await this.organizationRepository.execute(`select org_id as "orgId", org_type_id as "orgTypeId", children from "Organization" where org_id = $1 and is_active = true`, [orgId])
      orgRes = orgRes?.length ? orgRes[0] : null;
      if (!orgRes) {
        this.debug(`getNetworkList: orgID: ${orgId} Error: ${ErrorMessage.ORGANIZATION_NOT_FOUND}`)
        Util.throwCustomError(
          404,
          ErrorMessage.ORGANIZATION_NOT_FOUND,
          ErrorCode.ORGANIZATION_NOT_FOUND,
        )
      }
      await this.orgUtil.verifyParent(orgId);
      const {orglist, proceed} = this.infraProcessUtil.getOrgList({orgId, children: orgRes.children, orgTypeId: orgRes.orgTypeId, orgIds, includeChildren: children})

      if (!proceed) {
        return [];
      }
      return this.networkFlatGrid.getNetworks({orgId, orglist, search, offset, limit, order, orderBy, networkType, bandType, columns,networkServiceType: 'LEGACY', filter: 'all'})
    } catch (e) {
      this.error(
        `Error: ${Util.stringifyError(
          e
        )}`
      );
      Util.throwInternalError(e);
    }
  }
  @get("/v2/network/organization/{orgId}", {
    responses: {
      '200': {
        description: "Network list retrieved successfully",
        content: {
          "application/json": {
            schema: {
              type: "array",
              items: {
                type: "object",
                properties: Util._objectWithoutProperties(networkProperty, [
                  "orgId",
                  "venueId",
                  "venueIdDelete",
                ]),
              },
            },
          },
        },
      },
      '404': {
        description: "Organization not found",
      },
      '403': {
        description: "Organization access denied",
      },
      '500': {
        description: "Internal server error",
      },
    },
    summary: "Get paginated network list (v2 with quick filters)",
    description: `Enhanced version of network list retrieval with quick filter support and expanded column options. Supports filtering by wireless/wired network types and provides additional metadata columns.

**Key Validations:**
- Organization must exist and have \`isActive\` set to \`true\`
- User must have access rights to the organization (verified via \`verifyParent\`)

**Auto-populated Fields:**
- \`columns\`: Defaults to \`'Type, Organization, Venue, Infrastructure, AppliedTo, VenueNames, WirelessAuth'\` if not provided
- \`filter\`: Defaults to \`'all'\` if not provided (shows all networks)
- \`offset\`: Defaults to \`0\` if not provided
- \`limit\`: Defaults to \`25\` if not provided
- \`order\`: Defaults to \`'ASC'\` if invalid value provided
- \`orderBy\`: Defaults to \`'networkName'\` if invalid value provided
- \`children\`: Defaults to \`false\` if not provided

**Query Parameters:**
- \`filter\`: Quick filter option for network visibility
  - Common values: \`'all'\`, \`'wireless'\`, \`'wired'\`, etc.
  - Provides preset filtering combinations
- \`offset\`: Pagination offset (starting record index)
- \`limit\`: Maximum number of records to return
- \`search\`: Search term for filtering networks (case-insensitive)
  - Single quotes automatically escaped for SQL safety
- \`orgIds\`: Comma-separated list of organization IDs to filter by (optional)
- \`columns\`: Comma-separated list of column names to include in response
  - Valid values: \`Type\`, \`Organization\`, \`Venue\`, \`Infrastructure\`, \`AppliedTo\`, \`VenueNames\`, \`WirelessAuth\`
- \`order\`: Sort order (\`ASC\` or \`DESC\`)
- \`orderBy\`: Field name to sort by
- \`children\`: Include child organization networks (\`true\`/\`false\`)
- \`networkType\`: Network service type filter (e.g., \`WIRELESS\`, \`WIRED\`, \`LEGACY\`)
  - Also used as \`networkServiceType\` parameter

**Path Parameters:**
- \`orgId\`: Organization ID to retrieve networks for

**Response:**
Returns an array of network objects, each containing:
- Network configuration and settings
- Type information
- Organization and venue associations
- Infrastructure assignments
- Applied profiles/policies (\`AppliedTo\`)
- Venue names where network is deployed
- Wireless authentication settings (\`WirelessAuth\`)
- Excludes: \`orgId\`, \`venueId\`, \`venueIdDelete\` fields

Returns empty array \`[]\` if organization list calculation determines no networks to fetch.

**Behavior:**
- Queries organization hierarchy to build effective \`orglist\`
- Uses \`NetworkFlatGrid\` service with enhanced column support
- \`networkServiceType\` dynamically set from \`networkType\` parameter
- Supports quick filtering via \`filter\` parameter for common use cases
- \`filter\` parameter provides preset filter combinations for UI quick filters
- Full-text search with SQL injection protection

**Error Responses:**
- **404**: Organization not found (\`ORGANIZATION_NOT_FOUND\`) - organization doesn't exist or \`isActive\` is \`false\`
- **403**: Organization access denied - user doesn't have permission
- **500**: Internal server error during data retrieval`,
  })
  @tags("APIs")
  @authenticate({strategy: "auth0-jwt", options: {scopes: [PERMISSION.NETWORK.VIEW]}})
  async findall(
    @param(networkQuickFilterProperty) filter: string,
    @param(orgIdPathProperty) orgId: number,
    @param(offsetProperty) offset: number,
    @param(limitProperty) limit: number,
    @param(searchNetworkProperty) search: string,
    @param(orgIdsFilterProperty) orgIds: string,
    @param(networkColumnProperty) columns: string,
    @param(orderProperty) order: string,
    @param(orderByProperty) orderBy: string,
    @param(childrenQueryProperty) children: boolean,
    @param(networkTypeQueryProperty) networkType: string,

  ): Promise<any> {
    const identId = this.currentUser?.identityId;
    try {
      // For now use all columns
      columns = columns ?? 'Type, Organization,Venue, Infrastructure,AppliedTo,VenueNames,WirelessAuth';
      columns = Util.toArray(columns ? columns?.trim() : '', false);
      filter = filter ?? networkQuickFilterProperty.schema.default;
      search = (() => {
        search = search?.trim()?.toLowerCase() ?? '';
        return search?.includes('\'') ? search.replace(/'/g, "''") : search;
      })();
      children = children ?? false;

      offset = offset ? offset : offsetProperty.schema.default;
      limit = limit ? limit : limitProperty.schema.default;

      order = orderProperty.schema.enum.includes(order) ? order : orderProperty.schema.default
      orderBy = orderByProperty.schema.enum.includes(orderBy) ? orderBy : orderByProperty.schema.default
      this.debug(`offset: ${offset} limit: ${limit} , orderBy: ${orderBy}, order: ${order} `);

      let orgRes: any = await this.organizationRepository.execute(`select org_id as "orgId", org_type_id as "orgTypeId", children from "Organization" where org_id = $1 and is_active = true`, [orgId])
      orgRes = orgRes?.length ? orgRes[0] : null;
      if (!orgRes) {
        this.debug(`getNetworkList: orgID: ${orgId} Error: ${ErrorMessage.ORGANIZATION_NOT_FOUND}`)
        Util.throwCustomError(
          404,
          ErrorMessage.ORGANIZATION_NOT_FOUND,
          ErrorCode.ORGANIZATION_NOT_FOUND,
        )
      }
      await this.orgUtil.verifyParent(orgId);
      const {orglist, proceed} = this.infraProcessUtil.getOrgList({orgId, children: orgRes.children, orgTypeId: orgRes.orgTypeId, orgIds, includeChildren: children})

      if (!proceed) {
        return [];
      }
      return this.networkFlatGrid.getNetworks({orgId, orglist, search, offset, limit, order, orderBy, networkType, columns, filter,networkServiceType:networkType})
    } catch (e) {
      this.error(
        `Error: ${Util.stringifyError(
          e
        )}`
      );
      Util.throwInternalError(e);
    }
  }
   @get("/v2/network/organization/{orgId}/count", {
    responses: {
      '200': {
        description: "Network counts retrieved successfully",
        content: {
          "application/json": {
            schema: {
              type: "object",
              properties: {
                all: {type: "integer", description: "Total number of all networks"},
                wireless: {type: "integer", description: "Total number of wireless networks"},
                wired: {type: "integer", description: "Total number of wired networks"},
              },
            },
          },
        },
      },
      '404': {
        description: "Organization not found",
      },
      '403': {
        description: "Organization access denied",
      },
      '500': {
        description: "Internal server error",
      },
    },
    summary: "Get network counts by type for organization",
    description: `Retrieves aggregate counts of networks grouped by type (all, wireless, wired) for a specific organization. Useful for dashboard statistics and network overview displays without fetching full network details.

**Key Validations:**
- Organization must exist and have \`isActive\` set to \`true\`
- User must have access rights to the organization (verified via \`verifyParent\`)

**Auto-populated Fields:**
- \`columns\`: Defaults to \`'Type, Bands, Organization, Venue, Infrastructure, AppliedTo, VenueNames, WirelessAuth'\` if not provided
- \`order\`: Defaults to \`'ASC'\` if invalid value provided
- \`orderBy\`: Defaults to \`'networkName'\` if invalid value provided
- \`children\`: Defaults to \`false\` if not provided

**Query Parameters:**
- \`search\`: Search term for filtering counted networks (case-insensitive)
  - Single quotes automatically escaped for SQL safety
  - Counts only include networks matching search criteria
- \`orgIds\`: Comma-separated list of organization IDs to filter by (optional)
- \`columns\`: Comma-separated column names (used for filtering logic, not returned)
- \`order\`: Sort order (\`ASC\` or \`DESC\`) - affects internal query optimization
- \`orderBy\`: Field name to sort by - affects internal query optimization
- \`children\`: Include child organization networks in counts (\`true\`/\`false\`)
- \`networkType\`: Network service type filter (e.g., \`WIRELESS\`, \`WIRED\`, \`LEGACY\`)
  - Also used as \`networkServiceType\` parameter
  - Filters which networks are included in counts

**Path Parameters:**
- \`orgId\`: Organization ID to retrieve network counts for

**Response:**
Returns an object with three count fields:
- \`all\`: Total count of all networks (wireless + wired + other types)
- \`wireless\`: Count of wireless/SSID networks only
- \`wired\`: Count of wired/VLAN networks only

Returns \`{all: 0, wireless: 0, wired: 0}\` if organization list calculation determines no networks to count.

**Behavior:**
- Queries organization hierarchy to determine effective \`orglist\` based on:
  - Organization structure and children
  - \`children\` parameter (include child orgs)
  - \`orgIds\` filter
- Uses \`NetworkFlatGrid.getNetworksCount\` for optimized count queries
- Counts are filtered by search term if provided
- \`networkServiceType\` dynamically set from \`networkType\` parameter
- More efficient than fetching full network list when only counts are needed
- Useful for pagination metadata and dashboard widgets

**Error Responses:**
- **404**: Organization not found (\`ORGANIZATION_NOT_FOUND\`) - organization doesn't exist or \`isActive\` is \`false\`
- **403**: Organization access denied - user doesn't have permission
- **500**: Internal server error during count calculation`,
  })
  @tags("APIs")
  @authenticate({strategy: "auth0-jwt", options: {scopes: [PERMISSION.NETWORK.VIEW]}})
  async findallCount(
    @param(orgIdPathProperty) orgId: number,
    @param(searchNetworkProperty) search: string,
    @param(orgIdsFilterProperty) orgIds: string,
    @param(networkColumnProperty) columns: string,
    @param(orderProperty) order: string,
    @param(orderByProperty) orderBy: string,
    @param(childrenQueryProperty) children: boolean,
    @param(networkTypeQueryProperty) networkType: string,

  ): Promise<any> {
    const identId = this.currentUser?.identityId;
    try {
      // For now use all columns
      columns = columns ?? 'Type, Bands, Organization,Venue, Infrastructure,AppliedTo,VenueNames,WirelessAuth';
      columns = Util.toArray(columns ? columns?.trim() : '', false);

      search = (() => {
        search = search?.trim()?.toLowerCase() ?? '';
        return search?.includes('\'') ? search.replace(/'/g, "''") : search;
      })();
      children = children ?? false;


      order = orderProperty.schema.enum.includes(order) ? order : orderProperty.schema.default
      orderBy = orderByProperty.schema.enum.includes(orderBy) ? orderBy : orderByProperty.schema.default
      this.debug(`orderBy: ${orderBy}, order: ${order} `);

      let orgRes: any = await this.organizationRepository.execute(`select org_id as "orgId", org_type_id as "orgTypeId", children from "Organization" where org_id = $1 and is_active = true`, [orgId])
      orgRes = orgRes?.length ? orgRes[0] : null;
      if (!orgRes) {
        this.debug(`getNetworkList: orgID: ${orgId} Error: ${ErrorMessage.ORGANIZATION_NOT_FOUND}`)
        Util.throwCustomError(
          404,
          ErrorMessage.ORGANIZATION_NOT_FOUND,
          ErrorCode.ORGANIZATION_NOT_FOUND,
        )
      }
      await this.orgUtil.verifyParent(orgId);
      const {orglist, proceed} = this.infraProcessUtil.getOrgList({orgId, children: orgRes.children, orgTypeId: orgRes.orgTypeId, orgIds, includeChildren: children})

      if (!proceed) {
        return {'all':0,'wireless': 0, 'wired': 0};
      }
      return this.networkFlatGrid.getNetworksCount({orgId, orglist, search, order, orderBy, networkType, columns,networkServiceType:networkType})
    } catch (e) {
      this.error(
        `Error: ${Util.stringifyError(
          e
        )}`
      );
      Util.throwInternalError(e);
    }
  }
}
