import {authenticate, AuthenticationBindings} from "@loopback/authentication";
import {inject} from "@loopback/core";
import {repository} from "@loopback/repository";
import {
  get,
  param,
  response,
  Response,
  RestBindings,
  tags
} from "@loopback/rest";

import {BaseLogger} from "../logging";
import {
  childrenQueryProperty,
  limitProperty,
  offsetProperty,
  orderByProfileForVenueProperty,
  orderProperty,
  orgIdQueryProperty,
  profileProperty,
  profileTypeQueryProperty,
  searchProfileProperty,
  venueIdFilter,
  venueIdIdProperty,
  venueIdPathProperty,
} from "../models";
import {
  InfrastructureRepository,
  InfraTypeRepository,
  ProfileRepository,
  VenueRepository,
} from "../repositories";
import {
  CloudEventService,
  InfraProcessingService,
  OrgUtility,
  ProfileService,
} from "../services";
import {buildActionPayload} from "../services/api-definition.service";

export class VenueController extends BaseLogger {
  constructor(
    @repository(InfrastructureRepository)
    public infrastructureRepository: InfrastructureRepository,
    @repository(VenueRepository)
    public venueRepository: VenueRepository,
    @repository(ProfileRepository)
    public profileRepository: ProfileRepository,
    @repository(InfraTypeRepository)
    public infraTypeRepository: InfraTypeRepository,
    @inject("services.infraprocessing-service") private infraProcessing: InfraProcessingService,
    @inject("services.org-service") private orgUtil: OrgUtility,
    @inject(RestBindings.Http.RESPONSE) protected response: Response,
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



  @get("/venues/{id}/profiles")
  @tags("APIs")
  @authenticate({
    strategy: "auth0-jwt",
    options: { scopes: [PERMISSION.PROFILE.VIEW], checkForVenue: true },
  })
  @response(200, {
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
        this.response.status(403);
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

      const response = await this.profileRepository.execute(queryString);
      this.debug(`Response from profile db: ${JSON.stringify(response)}`);
      if(response.length != 0) {
        var org = await this.venueRepository.execute(`select display_name from "Organization" where org_id = ${orgId}`);
      }
      return response.map((ap: any) => {
        return {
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
          defaultProfile: ap.default_profile
        };
      });
    } catch (e) {
      this.error(`Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }
}
