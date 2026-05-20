import {authenticate, AuthenticationBindings} from "@loopback/authentication";
import {inject} from "@loopback/core";
import {repository} from "@loopback/repository";
import {
  get,
  patch,
  param,
  requestBody,
  response,
  tags
} from "@loopback/rest";

import {BaseLogger} from "../logging";
import {
  childrenQueryProperty,
  limitProperty,
  offsetProperty,
  orderProperty,
  orgIdQueryProperty,
  venueIdFilter,
  venueIdIdProperty,
  vstackConfigProperty,
} from "../models";
import {
  VenueRepository,
  ReaderVenueRepository,
  VStackRepository,
  InfrastructureRepository,
} from "../repositories";
import {
  OrgUtility,
} from "../services";
import {orderByProfileForVenueProperty, profileProperty, profileTypeQueryProperty, searchProfileProperty} from '../models/profile';
import {vStackBindings, vStackService} from '../components';
import _ from 'lodash';

export class VenueController extends BaseLogger {
  constructor(
    @repository(VenueRepository)
    public venueRepository: VenueRepository,
    @repository(ReaderVenueRepository)
    public readerVenueRepository: ReaderVenueRepository,
    @repository(VStackRepository)
    public vStackRepository: VStackRepository,
    @repository(InfrastructureRepository)
    public infrastructureRepository: InfrastructureRepository,
    @inject(vStackBindings.VSTACK_SERVICE) private vStackService: vStackService,
    @inject("services.org-service") private orgUtil: OrgUtility,
    @inject(AuthenticationBindings.CURRENT_USER, { optional: true })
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



  @get("/v1/venues/{id}/profiles", {
    responses: {
      '200': {
        description: "Array of Profile model instances",
        content: {
          "application/json": {
            schema: {
              type: "array",
              items: {
                type: "object",
                properties: {
                  ...Util._objectWithoutProperties(profileProperty, [
                    "venues",
                    "infrastructures",
                    "notValidVenues",
                    "notValidInfras",
                    "isActive",
                    "infrastructureIdDelete",
                    "venueIdDelete",
                    "defaultProfile",
                  ]),
                  infraCount: { type: "integer" },
                  venueCount: { type: "integer" },
                },
              },
            },
          },
        },
      },
    },
    summary: "List profiles for a venue",
    description: `Retrieves all profiles (RF profiles, AP profiles, Switch profiles) attached to a specific venue with optional filtering by profile type, search, and pagination. Supports recursive lookup through child venues.

**Key Validations:**
- Organization validity and permissions
- Venue-level access permissions

**Path Parameters:**
- \`id\`: Venue ID to query profiles for

**Query Parameters:**
- \`orgId\`: Organization ID (**required**)
- \`venueIds\`: Comma-separated venue IDs to filter (overrides path parameter if provided)
- \`offset\`: Pagination offset (default: 0)
- \`limit\`: Pagination limit (default: 25)
- \`search\`: Search term for profile name (case-insensitive, trimmed)
- \`children\`: Include child venues recursively (default: false)
- \`orderBy\`: Field to sort by (default: 'profileName')
- \`order\`: Sort order ('asc' or 'desc', default: 'desc')
- \`prfType\`: Comma-separated profile type IDs to filter (e.g., '1,2,3')

**Auto-populated Fields:**
- \`partiallyAssigned\`: Populated only when \`children=false\`, indicates if profile is partially assigned to venue
- \`orgName\`: Organization display name

**Behavior:**
- Trims and lowercases search term for case-insensitive matching
- Uses custom SQL query via \`Util.getProfilesOfVenue\` for optimized performance
- Returns profiles with aggregated counts for infrastructure and venues
- Maps database column names to camelCase properties

**Response:**
- Returns array of profile objects with:
  - \`profileId\`, \`profileName\`, \`description\`, \`profileConfiguration\`
  - \`orgId\`, \`orgName\`
  - \`infraCount\`: Number of infrastructure items using this profile
  - \`venueCount\`: Number of venues using this profile
  - \`venueNames\`: Comma-separated venue names
  - \`profileTypeId\`: Profile type identifier
  - \`defaultProfile\`: Boolean indicating if this is a default profile
  - \`partiallyAssigned\`: Empty string or assignment status (only when \`children=false\`)
- HTTP Status 200 on success

**Error Responses:**
- \`403\`: Invalid organization or insufficient permissions
- \`500\`: Internal server error`,
  })
  @tags("APIs")
  @authenticate({
    strategy: "auth0-jwt",
    options: { scopes: [PERMISSION.PROFILE.VIEW], checkForVenue: true },
  })
  async find(
    @param(orgIdQueryProperty) orgId: number,
    @param(venueIdIdProperty) id: number,
    @param(venueIdFilter) venueIds: string,
    @param(offsetProperty) offset: number,
    @param(limitProperty) limit: number,
    @param(searchProfileProperty) search: string,
    @param(childrenQueryProperty) children: boolean,
    @param(orderByProfileForVenueProperty) orderBy: string,
    @param(orderProperty) order: string,
    @param(profileTypeQueryProperty) prfType: string
  ): Promise<any> {
    const identId = this.currentUser?.identityId;

    try {
      this.info(
        `Params => orgId: ${orgId} venueId: ${id} offset: ${offset} limit: ${limit} search: ${search}`
      );
      const validateOrg = await this.orgUtil.verifyParent(orgId);
      this.orgUtil.verifyVenueLevel({venueId: id, sessionId: orgId})
      search = search ? search.trim().toLowerCase() : search;
      children = children ? children : false;

      this.debug(`ValidateOrg result: ${validateOrg}`);

      if (!validateOrg) {
        this.error(`Error: ${ErrorMessage.INVALID_ORGANIZATION}`);
        Util.throwCustomError(
          403,
          ErrorMessage.INVALID_ORGANIZATION,
          ErrorCode.INVALID_ORGANIZATION
        );
      }
      order = orderProperty.schema.enum.includes(order)
        ? order
        : orderProperty.schema.default;

      let orderKey = orderByProfileForVenueProperty.schema.enum.includes(orderBy)
        ? orderBy
        : orderByProfileForVenueProperty.schema.default;

      offset = offset ? offset : offsetProperty.schema.default;
      limit = limit ? limit : limitProperty.schema.default;
      this.debug(`offset: ${offset} limit: ${limit}`);

      var requiredprofileType: any = Util.toArray(prfType);

      var requiredVenueIds: any = Util.toArray(venueIds)

      let queryString = Util.getProfilesOfVenue(
        orgId,
        id,
        requiredVenueIds,
        children,
        requiredprofileType,
        order,
        Util.orderDictProfile[orderKey],
        limit,
        offset,
        search
      );

      const response = await this.venueRepository.execute(queryString);
      this.debug(`Response from profile db: ${JSON.stringify(response)}`);
      if(response.length != 0) {
        var org = await this.venueRepository.execute(`select display_name from "Organization" where org_id = $1`, [orgId]);
      }
      return response.map((ap: any) => {
        const profile = {
          profileId: ap.profile_id,
          profileName: ap.profile_name,
          description: ap.description,
          profileConfiguration: ap.profile_configuration,
          orgId: ap.org_id,
          orgName: org?.length ? org[0].display_name : '',
          infraCount: ap.infracount,
          venueCount: ap.venuecount,
          venueNames: ap.venuenames,
          profileTypeId: ap.profile_type_id,
          defaultProfile: ap.default_profile,
          partiallyAssigned: ''
        };

        if (!children) {
          profile.partiallyAssigned =
            ap.partially_assigned !== undefined ? ap.partially_assigned : '';
        }

        return profile
      });
    } catch (e) {
      this.error(`Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }

  @patch("/v1/venues/{id}/vstack/order", {
    responses: {
      '200': {
        description: "VStack order updated",
        content: {
          "application/json": {
            schema: {
              title: "VStackOrderResponse",
              type: "object",
              additionalProperties: false,
              properties: {
                vStackId: { type: "integer" },
                venueId: { type: "integer" },
                stackOrder: {
                  type: "array",
                  items: { type: "integer" },
                },
              },
            },
          },
        },
      },
    },
    summary: "Update vStack infrastructure stacking order",
    description: `Updates the stacking order of switch infrastructure items in a vStack configuration. The stack order determines the priority and hierarchy of switches in the virtual stack.

**Key Validations:**
- Organization validity and venue-level permissions
- Venue existence and active status
- Venue must be a site venue (\`venueId == siteId\`)
- vStack must exist and be enabled for the venue
- \`stackOrder\` must be an array
- \`stackOrder\` must include ALL switch infrastructure items (category 2) from the site venue and its children
- No missing or extra infrastructure IDs allowed

**Path Parameters:**
- \`id\`: Venue ID (must be a site venue)

**Query Parameters:**
- \`orgId\`: Organization ID (**required**)

**Required Fields:**
- \`stackOrder\`: Array of infrastructure item IDs in desired stacking order (**required**)

**Behavior:**
- Validates that venue is a site venue (not a child venue)
- Fetches all switch infrastructure (\`infraCategory: 2\`) from site venue and its children
- Validates \`stackOrder\` contains exactly those infrastructure IDs (no more, no less)
- Updates \`stack_order\` column in vStack table using PostgreSQL array format
- Updates \`updated_at\` timestamp

**Response:**
- Returns updated vStack order with:
  - \`vStackId\`: vStack identifier
  - \`venueId\`: Venue identifier
  - \`stackOrder\`: Updated array of infrastructure IDs in new order
- HTTP Status 200 on success

**Error Responses:**
- \`400\`: Invalid \`stackOrder\` (missing/extra infrastructure IDs), venue is not a site venue, or request body invalid
- \`403\`: Invalid organization or insufficient permissions
- \`404\`: Venue not found or vStack not found
- \`500\`: Internal server error`,
  })
  @tags("APIs")
  @authenticate({
    strategy: "auth0-jwt",
    options: { scopes: [PERMISSION.VENUE.MANAGE], checkForVenue: true },
  })
  async updateVStackOrder(
    @param(orgIdQueryProperty) orgId: number,
    @param(venueIdIdProperty) id: number,
    @requestBody({
      description: "Update vStack order",
      required: true,
      content: {
        "application/json": {
          schema: {
            title: "VStackOrderRequest",
            type: "object",
            required: ["stackOrder"],
            additionalProperties: false,
            properties: {
              stackOrder: {
                type: "array",
                items: { type: "integer" },
              },
            },
          },
        },
      },
    })
    body: { stackOrder: number[] }
  ): Promise<any> {
    const identId = this.currentUser?.identityId;

    try {
      this.info(
        `updateVStackOrder: orgId: ${orgId} venueId: ${id} stackOrder: ${JSON.stringify(body?.stackOrder)}`
      );

      const validateOrg = await this.orgUtil.verifyParent(orgId);
      this.orgUtil.verifyVenueLevel({ venueId: id, sessionId: orgId });
      if (!validateOrg) {
        this.error(`Error: ${ErrorMessage.INVALID_ORGANIZATION}`);
        Util.throwCustomError(
          403,
          ErrorMessage.INVALID_ORGANIZATION,
          ErrorCode.INVALID_ORGANIZATION
        );
      }

      if (!body || !Array.isArray(body.stackOrder)) {
        this.error("Error: Body not sent or invalid stackOrder");
        Util.throwCustomError(
          400,
          ErrorMessage.BODY_NOT_SENT,
          ErrorCode.BODY_NOT_SENT
        );
      }

      const venueData = await this.venueRepository.findOne({
        where: { venueId: id, isActive: true, orgId: orgId }
      });

      if (!venueData) {
        this.error(`Error: Venue not found for venueId: ${id}`);
        Util.throwCustomError(
          404,
          ErrorMessage.VENUE_NOT_FOUND,
          ErrorCode.VENUE_NOT_FOUND
        );
      }

      // vStack is only supported for site venues
      if(id != venueData?.siteId){
        this.error(`Error: Vstack is only supported for site venues`);
        Util.throwCustomError(
          400,
          ErrorMessage.VSTACK_NOT_SITE_VENUE,
          ErrorCode.VSTACK_NOT_SITE_VENUE
        );
      }

      const vstack = await this.vStackRepository.findOne({
        where: { venueId: id, isActive: true },
        fields: ["vStackId", "venueId", "stackOrder"],
      });

      if (!vstack || !venueData?.vstack) {
        this.error(`Error: VStack not found for venueId: ${id}`);
        Util.throwCustomError(
          404,
          ErrorMessage.VSTACK_NOT_FOUND,
          ErrorCode.VSTACK_NOT_FOUND
        );
      }

      const stackOrder = body.stackOrder

      // Validate that stackOrder matches infrastructures for site venue and its children from Venue.children
      const venueIdsForOrder = [id, ...((venueData?.children as number[] || []))];
      const infraItems = await this.infrastructureRepository.find({
        where: {isActive: true, venueId: {inq: venueIdsForOrder}, infraCategory: 2},
        fields: ['infraItemId']
      });
      const existingInfraIds = (infraItems || []).map((i: any) => i.infraItemId);

      const missingInOrder = existingInfraIds.filter((iid: number) => !stackOrder.includes(iid));
      const extrasInOrder = stackOrder.filter((iid: number) => !existingInfraIds.includes(iid));

      if (missingInOrder.length > 0 || extrasInOrder.length > 0) {
        this.error(`Invalid stackOrder for venueId: ${id} missing: ${JSON.stringify(missingInOrder)} extras: ${JSON.stringify(extrasInOrder)}`);
        Util.throwCustomError(
          400,
          `Invalid infrastructure order. Missing Infrastructures: ${missingInOrder.join(',')} Extras Infrastructures: ${extrasInOrder.join(',')}`,
          ErrorCode.INFRASTRUCTURE_NOT_FOUND
        );
      }

      const vStackId = (vstack as any).vStackId as number;

      const updateStackOrderQuery = `UPDATE "vstack" SET stack_order = $1, updated_at = $2 WHERE venue_id = $3`

      await this.vStackRepository.execute(updateStackOrderQuery, [stackOrder, new Date(), id]);

      const response = {
        vStackId,
        venueId: id,
        stackOrder,
      };

      this.info(`Returning response: ${JSON.stringify(response)}`);
      return response;
    } catch (e) {
      this.error(`Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }

  @get("/v1/venues/{id}/vstack/order", {
    responses: {
      '200': {
        description: "VStack order details",
        content: {
          "application/json": {
            schema: {
              title: "VStackOrderResponse",
              type: "object",
              additionalProperties: false,
              properties: {
                vStackId: { type: "integer" },
                venueId: { type: "integer" },
                stackOrder: {
                  type: "array",
                  items: { type: "integer" },
                },
              },
            },
          },
        },
      },
    },
    summary: "Get vStack infrastructure stacking order",
    description: `Retrieves the current stacking order of switch infrastructure items in a vStack configuration.

**Key Validations:**
- Organization validity and venue-level permissions
- Venue existence and active status
- Venue must be a site venue (\`venueId == siteId\`)
- vStack must exist and be enabled for the venue

**Path Parameters:**
- \`id\`: Venue ID (must be a site venue)

**Query Parameters:**
- \`orgId\`: Organization ID (**required**)

**Response:**
- Returns vStack order details with:
  - \`vStackId\`: vStack identifier
  - \`venueId\`: Venue identifier
  - \`stackOrder\`: Array of infrastructure item IDs in current stacking order (empty array if not configured)
- HTTP Status 200 on success

**Error Responses:**
- \`400\`: Venue is not a site venue
- \`403\`: Invalid organization or insufficient permissions
- \`404\`: Venue not found or vStack not found
- \`500\`: Internal server error`,
  })
  @tags("APIs")
  @authenticate({
    strategy: "auth0-jwt",
    options: { scopes: [PERMISSION.VENUE.VIEW], checkForVenue: true },
  })
  async getVStackOrder(
    @param(orgIdQueryProperty) orgId: number,
    @param(venueIdIdProperty) id: number
  ): Promise<any> {
    const identId = this.currentUser?.identityId;

    try {
      this.info(`getVStackOrder: orgId: ${orgId} venueId: ${id}`);

      const validateOrg = await this.orgUtil.verifyParent(orgId);
      this.orgUtil.verifyVenueLevel({ venueId: id, sessionId: orgId });

      if (!validateOrg) {
        this.error(`Error: ${ErrorMessage.INVALID_ORGANIZATION}`);
        Util.throwCustomError(
          403,
          ErrorMessage.INVALID_ORGANIZATION,
          ErrorCode.INVALID_ORGANIZATION
        );
      }

      const venueData = await this.venueRepository.findOne({
        where: { venueId: id, orgId: orgId, isActive: true },
      });

      if (!venueData) {
        this.error(`Error: Venue not found for venueId: ${id}`);
        Util.throwCustomError(
          404,
          ErrorMessage.VENUE_NOT_FOUND,
          ErrorCode.VENUE_NOT_FOUND
        );
      }

      // vStack is only supported for site venues
      if (id != venueData?.siteId) {
        this.error(`Error: Vstack is only supported for site venues`);
        Util.throwCustomError(
          400,
          ErrorMessage.VSTACK_NOT_SITE_VENUE,
          ErrorCode.VSTACK_NOT_SITE_VENUE
        );
      }

      const vstack = await this.vStackRepository.findOne({
        where: { venueId: id, isActive: true },
        fields: ["vStackId", "venueId", "stackOrder"],
      });

      if (!vstack || !venueData?.vstack) {
        this.error(`Error: VStack not found for venueId: ${id}`);
        Util.throwCustomError(
          404,
          ErrorMessage.VSTACK_NOT_FOUND,
          ErrorCode.VSTACK_NOT_FOUND
        );
      }

      const response = {
        vStackId: (vstack as any).vStackId,
        venueId: id,
        stackOrder: (vstack as any).stackOrder || [],
      };

      this.info(`Returning response: ${JSON.stringify(response)}`);
      return response;
    } catch (e) {
      this.error(`Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }

  @patch("/v1/venues/{id}/vstack", {
    responses: {
      '200': {
        description: "VStack configuration details",
        content: {
          "application/json": {
            schema: {
              title: "VStackConfigResponse",
              ...vstackConfigProperty
            },
          },
        },
      },
    },
    summary: "Update vStack configuration",
    description: `Partially updates the vStack configuration for a site venue. Merges the provided configuration with existing settings, validates the configuration, and triggers configuration push to all affected devices.

**Key Validations:**
- Organization validity and venue-level permissions
- Venue existence and active status
- Venue must be a site venue (\`venueId == siteId\`)
- vStack must exist and be enabled for the venue
- Request body must not be empty
- Configuration validation via \`vStackService.validateVstackConfig\`

**Path Parameters:**
- \`id\`: Venue ID (must be a site venue)

**Query Parameters:**
- \`orgId\`: Organization ID (**required**)

**Required Fields:**
- \`vStack\`: Configuration object (at least one field required)

**Behavior:**
- Merges incoming configuration with existing \`vStackConfig\` via \`vStackService.updateVstackConfig\`
- Validates merged configuration and collects validation failures
- Updates \`vStackConfig\` field and \`updatedAt\` timestamp in database
- Asynchronously triggers:
  - \`buildAndPushVStackConfigs\`: Pushes switch configurations to vStack devices
  - \`buildAndPushApConfigs\`: Pushes updated configurations to AP devices (if affected)
- Returns merged configuration with \`errors\` array if validation failures exist

**Response:**
- Returns merged vStack configuration object
- Includes \`errors\` array if validation failures occurred (still saves but reports issues)
- HTTP Status 200 on success

**Error Responses:**
- \`400\`: Empty request body, or venue is not a site venue
- \`403\`: Invalid organization or insufficient permissions
- \`404\`: Venue not found or vStack not found
- \`500\`: Internal server error`,
  })
  @tags("APIs")
  @authenticate({
    strategy: "auth0-jwt",
    options: { scopes: [PERMISSION.VENUE.MANAGE], checkForVenue: true },
  })
  async patchVStackConfig(
    @param(orgIdQueryProperty) orgId: number,
    @param(venueIdIdProperty) id: number,
    @requestBody({
      description: "Update vStack configuration",
      required: true,
      content: {
        "application/json": {
          schema: {
            title: "VStackConfigRequest",
            ...vstackConfigProperty
          },
        },
      }
    })
    vStack: any
  ): Promise<any> {
    const identId = this.currentUser?.identityId;
    try {
      this.info(`patchVStackConfig: orgId: ${orgId} venueId: ${id} vStack: ${JSON.stringify(vStack)}`);

      if (!vStack || Object.keys(vStack).length === 0) {
        this.error("Error: Body not sent or invalid stackOrder");
        Util.throwCustomError(
          400,
          ErrorMessage.BODY_NOT_SENT,
          ErrorCode.BODY_NOT_SENT
        );
      }

      const validateOrg = await this.orgUtil.verifyParent(orgId);
      this.orgUtil.verifyVenueLevel({ venueId: id, sessionId: orgId });
      if (!validateOrg) {
        this.error(`Error: ${ErrorMessage.INVALID_ORGANIZATION}`);
        Util.throwCustomError(
          403,
          ErrorMessage.INVALID_ORGANIZATION,
          ErrorCode.INVALID_ORGANIZATION
        );
      }
      const venueData = await this.venueRepository.findOne({
        where: { venueId: id, orgId: orgId, isActive: true },
      });
      if (!venueData) {
        this.error(`Error: Venue not found for venueId: ${id}`);
        Util.throwCustomError(
          404,
          ErrorMessage.VENUE_NOT_FOUND,
          ErrorCode.VENUE_NOT_FOUND
        );
      }
      if (id != venueData?.siteId) {
        this.error(`Error: Vstack is only supported for site venues`);
        Util.throwCustomError(
          400,
          ErrorMessage.VSTACK_NOT_SITE_VENUE,
          ErrorCode.VSTACK_NOT_SITE_VENUE
        );
      }
      const vstackData = await this.vStackRepository.findOne({
        where: { venueId: id, isActive: true },
      });
      if (!vstackData || !venueData?.vstack) {
        this.error(`Error: VStack not found for venueId: ${id}`);
        Util.throwCustomError(
          404,
          ErrorMessage.VSTACK_NOT_FOUND,
          ErrorCode.VSTACK_NOT_FOUND
        );
      }

      let mergedConfig = await this.vStackService.updateVstackConfig(
          venueData,
          vstackData?.vStackConfig,
          vStack,
          identId,
          this.currentUser,
          orgId
        );

      let failures = await this.vStackService.validateVstackConfig(venueData, mergedConfig, identId);

      await this.vStackRepository.updateById(vstackData?.vStackId, {
        vStackConfig: mergedConfig,
        updatedAt: new Date(),
      });
      let response = mergedConfig || {};

      if(failures.length > 0) {
        response.errors = failures;
      }
      this.info(`Returning response: ${JSON.stringify(response)}`);
      this.vStackService.buildAndPushVStackConfigs(venueData, vstackData?.stackOrder, identId);
      this.vStackService.buildAndPushApConfigs(venueData, identId);
      return response;
    } catch (e) {
      this.error(`Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }


  @get("/v1/venues/{id}/vstack", {
    responses: {
      '200': {
        description: "VStack configuration details",
        content: {
          "application/json": {
            schema: {
              title: "VStackConfigResponse",
              ...vstackConfigProperty
            },
          },
        },
      },
    },
    summary: "Get vStack configuration",
    description: `Retrieves the complete vStack configuration for a site venue.

**Key Validations:**
- Organization validity and venue-level permissions
- Venue existence and active status
- Venue must be a site venue (\`venueId == siteId\`)
- vStack must exist and be enabled for the venue

**Path Parameters:**
- \`id\`: Venue ID (must be a site venue)

**Query Parameters:**
- \`orgId\`: Organization ID (**required**)

**Response:**
- Returns vStack configuration object (or empty object \`{}\` if no configuration exists)
- HTTP Status 200 on success

**Error Responses:**
- \`400\`: Venue is not a site venue
- \`403\`: Invalid organization or insufficient permissions
- \`404\`: Venue not found or vStack not found
- \`500\`: Internal server error`,
  })
  @tags("APIs")
  @authenticate({
    strategy: "auth0-jwt",
    options: { scopes: [PERMISSION.VENUE.VIEW], checkForVenue: true },
  })
  async getVStackConfig(
    @param(orgIdQueryProperty) orgId: number,
    @param(venueIdIdProperty) id: number
  ): Promise<any> {
    const identId = this.currentUser?.identityId;
    try {
      this.info(`getVStackConfig: orgId: ${orgId} venueId: ${id}`);
      const validateOrg = await this.orgUtil.verifyParent(orgId);
      this.orgUtil.verifyVenueLevel({ venueId: id, sessionId: orgId });
      if (!validateOrg) {
        this.error(`Error: ${ErrorMessage.INVALID_ORGANIZATION}`);
        Util.throwCustomError(
          403,
          ErrorMessage.INVALID_ORGANIZATION,
          ErrorCode.INVALID_ORGANIZATION
        );
      }
      const venueData = await this.venueRepository.findOne({
        where: { venueId: id, orgId: orgId, isActive: true },
      });
      if (!venueData) {
        this.error(`Error: Venue not found for venueId: ${id}`);
        Util.throwCustomError(
          404,
          ErrorMessage.VENUE_NOT_FOUND,
          ErrorCode.VENUE_NOT_FOUND
        );
      }
      if (id != venueData?.siteId) {
        this.error(`Error: Vstack is only supported for site venues`);
        Util.throwCustomError(
          400,
          ErrorMessage.VSTACK_NOT_SITE_VENUE,
          ErrorCode.VSTACK_NOT_SITE_VENUE
        );
      }
      const vstack = await this.vStackRepository.findOne({
        where: { venueId: id, isActive: true },
        fields: ["vStackId", "venueId", "vStackConfig"],
      });
      if (!vstack || !venueData?.vstack) {
        this.error(`Error: VStack not found for venueId: ${id}`);
        Util.throwCustomError(
          404,
          ErrorMessage.VSTACK_NOT_FOUND,
          ErrorCode.VSTACK_NOT_FOUND
        );
      }
      const response = (vstack as any).vStackConfig || {};
      this.info(`Returning response: ${JSON.stringify(response)}`);
      return response;
    } catch (e) {
      this.error(`Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }

  @get("/v1/venues/{id}/vstack/network", {
    responses: {
      '200': {
        description: "VStack network configuration for all infrastructure and ports",
        content: {
          "application/json": {
            schema: {
              title: "VStackNetworkResponse",
              type: "object",
              additionalProperties: false,
              properties: {
                infraList: {
                  type: "array",
                  items: {
                    type: "object",
                    properties: {
                      infraItemId: { type: "integer" },
                      ports: {
                        type: "array",
                        items: {
                          type: "object",
                          properties: {
                            portId: { type: "integer" },
                            portName: { type: "string" },
                            networks: {
                              type: "array",
                              items: {
                                type: "object",
                                properties: {
                                  networkId: { type: "integer" },
                                  networkName: { type: "string" },
                                  color: { type: "string" },
                                },
                              },
                            },
                          },
                        },
                      },
                    },
                  },
                }
              },
            },
          },
        },
      },
    },
    summary: "Get vStack network mappings for all ports",
    description: `Retrieves all wired network assignments for switch infrastructure ports in a vStack configuration. Returns a structured view of all switch ports that have active network mappings.

**Key Validations:**
- Organization validity and venue-level permissions
- Venue existence and active status
- Venue must be a site venue (\`venueId == siteId\`)
- vStack must exist and be enabled for the venue

**Path Parameters:**
- \`id\`: Venue ID (must be a site venue)

**Query Parameters:**
- \`orgId\`: Organization ID (**required**)

**Behavior:**
- Includes all switch infrastructure (\`infraCategory: 2\`) from site venue and its children
- Uses INNER JOIN to fetch only ports that have active network mappings
- Queries \`WiredPorts\`, \`WiredPortNetworkMapping\`, and \`Network\` tables
- Groups results by infrastructure and port, aggregating networks per port
- Only returns ports that have at least one active network assigned
- If no switch infrastructure exists, returns empty \`infraList\` array

**Response:**
- Returns object with \`infraList\` array containing:
  - \`infraItemId\`: Switch infrastructure identifier
  - \`ports\`: Array of port objects with:
    - \`portId\`: Port identifier
    - \`portName\`: Port name or \`"Port {portId}"\` fallback
    - \`networks\`: Array of network objects with:
      - \`networkId\`: Network identifier
      - \`networkName\`: Network name
      - \`color\`: Network color code (empty string if not set)
- Returns \`{infraList: []}\` if no switch infrastructure or no mapped ports found
- HTTP Status 200 on success

**Error Responses:**
- \`400\`: Venue is not a site venue
- \`403\`: Invalid organization or insufficient permissions
- \`404\`: Venue not found or vStack not found
- \`500\`: Internal server error`,
  })
  @tags("APIs")
  @authenticate({
    strategy: "auth0-jwt",
    options: { scopes: [PERMISSION.VENUE.VIEW], checkForVenue: true },
  })
  async getVStackNetworks(
    @param(orgIdQueryProperty) orgId: number,
    @param(venueIdIdProperty) id: number
  ): Promise<any> {
    const identId = this.currentUser?.identityId;
    try {
      this.info(`getVStackNetworks: orgId: ${orgId} venueId: ${id}`);

      const validateOrg = await this.orgUtil.verifyParent(orgId);
      this.orgUtil.verifyVenueLevel({ venueId: id, sessionId: orgId });

      if (!validateOrg) {
        this.error(`Error: ${ErrorMessage.INVALID_ORGANIZATION}`);
        Util.throwCustomError(
          403,
          ErrorMessage.INVALID_ORGANIZATION,
          ErrorCode.INVALID_ORGANIZATION
        );
      }

      const venueData = await this.venueRepository.findOne({
        where: { venueId: id, orgId: orgId, isActive: true },
      });

      if (!venueData) {
        this.error(`Error: Venue not found for venueId: ${id}`);
        Util.throwCustomError(
          404,
          ErrorMessage.VENUE_NOT_FOUND,
          ErrorCode.VENUE_NOT_FOUND
        );
      }

      // vStack is only supported for site venues
      if (id != venueData?.siteId) {
        this.error(`Error: Vstack is only supported for site venues`);
        Util.throwCustomError(
          400,
          ErrorMessage.VSTACK_NOT_SITE_VENUE,
          ErrorCode.VSTACK_NOT_SITE_VENUE
        );
      }

      const vstack = await this.vStackRepository.findOne({
        where: { venueId: id, isActive: true },
        fields: ["vStackId", "venueId"],
      });

      if (!vstack || !venueData?.vstack) {
        this.error(`Error: VStack not found for venueId: ${id}`);
        Util.throwCustomError(
          404,
          ErrorMessage.VSTACK_NOT_FOUND,
          ErrorCode.VSTACK_NOT_FOUND
        );
      }

      // Get all venue IDs (site + children)
      const venueIdsForNetwork = [id, ...((venueData?.children as number[] || []))];

      // Get all switch infrastructures for the site venue and its children
      const infraItems = await this.infrastructureRepository.find({
        where: {isActive: true, venueId: {inq: venueIdsForNetwork}, infraCategory: 2},
        fields: ['infraItemId']
      });

      if (!infraItems || infraItems.length === 0) {
        this.info(`No switch infrastructure found for venueId: ${id}`);
        return { infraList: [] };
      }

      const infraItemIds = infraItems.map((i: any) => i.infraItemId);

      // Query ports with networks using INNER JOIN - only returns ports that have networks
      const portsWithNetworksQuery = `
        SELECT
          wp.infra_item_id,
          wp.port_id,
          wp.port_name,
          n.network_id,
          n.network_name,
          COALESCE(n.color, '') as color
        FROM public."WiredPorts" wp
        INNER JOIN public."WiredPortNetworkMapping" wpnm
          ON wp.infra_item_id = wpnm.infra_item_id
          AND wp.port_id = wpnm.port_id
        INNER JOIN public."Network" n
          ON wpnm.network_id = n.network_id
        WHERE wp.infra_item_id = ANY($1::int[])
          AND n.is_active = true
        ORDER BY wp.infra_item_id, wp.port_id
      `;

      const portsWithNetworks = await this.venueRepository.execute(portsWithNetworksQuery, [infraItemIds]);

      // Build the response structure by grouping results
      const infraMap = new Map<number, Map<number, any>>();

      portsWithNetworks.forEach((row: any) => {
        const infraItemId = row.infra_item_id;
        const portId = row.port_id;
        const portName = row.port_name;

        // Get or create infrastructure map
        if (!infraMap.has(infraItemId)) {
          infraMap.set(infraItemId, new Map());
        }

        const portMap = infraMap.get(infraItemId)!;

        // Get or create port entry
        if (!portMap.has(portId)) {
          portMap.set(portId, {
            portId,
            portName: portName || `Port ${portId}`,
            networks: [],
          });
        }

        // Add network to port
        portMap.get(portId)!.networks.push({
          networkId: row.network_id,
          networkName: row.network_name,
          color: row.color,
        });
      });

      // Convert maps to array structure
      const infraList = Array.from(infraMap.entries()).map(([infraItemId, portMap]) => ({
        infraItemId,
        ports: Array.from(portMap.values()),
      }));

      this.info(`Returning response with ${infraList.length} infrastructure items`);
      return {infraList};
    } catch (e) {
      this.error(`Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }

  @get("/v1/venues/{id}/passpoint-networks", {
    responses: {
      '200': {
        description: "Check if venue has passpoint networks attached",
        content: {
          "application/json": {
            schema: {
              type: "object",
              properties: {
                hasPasspointNetworks: { type: "boolean" },
              },
            },
          },
        },
      },
    },
    summary: "Check if venue has Passpoint networks",
    description: `Checks whether the specified venue has any active Passpoint (Hotspot 2.0) networks attached. This is useful for determining if Passpoint-specific features should be enabled in the UI.

**Key Validations:**
- Organization validity and venue-level permissions
- Venue existence and active status

**Path Parameters:**
- \`id\`: Venue ID

**Query Parameters:**
- \`orgId\`: Organization ID (**required**)

**Behavior:**
- Queries \`AttachedNetwork\` and \`Network\` tables with INNER JOIN
- Checks for networks where:
  - \`configuration.wireless.passpoint = 'true'\` (string), OR
  - \`configuration.wireless.passpoint\` object exists (JSON)
- Uses PostgreSQL \`EXISTS\` clause for efficient boolean result
- Only considers active networks (\`is_active = true\`)

**Response:**
- Returns object with:
  - \`hasPasspointNetworks\`: Boolean indicating if any Passpoint networks are attached to the venue
- HTTP Status 200 on success

**Error Responses:**
- \`403\`: Invalid organization or insufficient permissions
- \`404\`: Venue not found
- \`500\`: Internal server error`,
  })
  @tags("APIs")
  @authenticate({
    strategy: "auth0-jwt",
    options: { scopes: [PERMISSION.VENUE.VIEW], checkForVenue: true },
  })
  async getPasspointNetworks(
    @param(orgIdQueryProperty) orgId: number,
    @param(venueIdIdProperty) id: number
  ): Promise<any> {
    const identId = this.currentUser?.identityId;

    try {
      this.info(`getPasspointNetworks: orgId: ${orgId} venueId: ${id}`);

      const validateOrg = await this.orgUtil.verifyParent(orgId);
      this.orgUtil.verifyVenueLevel({ venueId: id, sessionId: orgId });

      if (!validateOrg) {
        this.error(`Error: ${ErrorMessage.INVALID_ORGANIZATION}`);
        Util.throwCustomError(
          403,
          ErrorMessage.INVALID_ORGANIZATION,
          ErrorCode.INVALID_ORGANIZATION
        );
      }

      const venueData = await this.readerVenueRepository.findOne({
        where: { venueId: id, orgId: orgId, isActive: true },
      });

      if (!venueData) {
        this.error(`Error: Venue not found for venueId: ${id}`);
        Util.throwCustomError(
          404,
          ErrorMessage.VENUE_NOT_FOUND,
          ErrorCode.VENUE_NOT_FOUND
        );
      }

      // Query to check if passpoint networks exist for this venue
      const query = `
        SELECT EXISTS(
          SELECT 1
          FROM "AttachedNetwork" an
          INNER JOIN "Network" n ON an.networkid = n.network_id
          WHERE an.venueid = $1
            AND n.is_active = true
            AND (
              (n.configuration->'wireless'->>'passpoint' = 'true')
              OR (n.configuration->'wireless'->'passpoint' IS NOT NULL)
            )
        ) as has_passpoint
      `;

      const result = await this.readerVenueRepository.execute(query, [id]);
      const hasPasspointNetworks = result[0]?.has_passpoint || false;

      this.info(`Venue ${id} hasPasspointNetworks: ${hasPasspointNetworks}`);
      return {
        hasPasspointNetworks: hasPasspointNetworks,
      };
    } catch (e) {
      this.error(`Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }
}
