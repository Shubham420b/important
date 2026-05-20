import {authenticate, AuthenticationBindings} from "@loopback/authentication";
import {inject} from "@loopback/core";
import {repository} from "@loopback/repository";
import {
  del,
  get,
  param,
  patch,
  post,
  put,
  requestBody,
  response,
  Response,
  RestBindings,
  SchemaObject,
  tags,
} from "@loopback/rest";
import {
  apProfileCommonServices,
  CATEGORY_AP,
  CATEGORY_SWITCH,
  defaulRFProfile,
  defaultAPConfig,
  defaultSwitchProfile,
  OPERATION_APPROFILE,
  OPERATION_RFPROFILE,
  OPERATION_SWITCHPROFILE,
  orgVenueStructure,
} from "../constants";

import {PromisePool} from "@supercharge/promise-pool/dist/promise-pool";
import _, {isEqual} from "lodash";
import {BaseLogger} from "../logging";
import {
  childrenQueryProperty,
  limitProperty,
  offsetProperty,
  orderByForProperty,
  orderProperty,
  orgIdQueryProperty,
  orgIdsFilterProperty,
  Profile,
  profileColumnProperty,
  profileConfigPatchProperty,
  profileIdPathProperty,
  profileProperty,
  profileTypeQueryProperty,
  searchProfileProperty,
  venueIdFilter,
  venueIdQueryProperty,
} from "../models";
import {
  infraTypeDataProperty,
} from "../models/approfile.constants";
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
import {ProfileFlatGrid} from '../services/datagrid/profile/profile-flat';

export class ProfileController extends BaseLogger {
  constructor(
    @repository(InfrastructureRepository)
    public infrastructureRepository: InfrastructureRepository,
    @repository(VenueRepository)
    public venueRepository: VenueRepository,
    @repository(ProfileRepository)
    public profileRepository: ProfileRepository,
    @repository(InfraTypeRepository)
    public infraTypeRepository: InfraTypeRepository,
    @inject("services.profile-service")
    private profileService: ProfileService,
    @inject("services.infraprocessing-service") private infraProcessing: InfraProcessingService,
    @inject("services.profile-flat-grid") private profileFlatGrid: ProfileFlatGrid,
    @inject("services.org-service") private orgUtil: OrgUtility,
    @inject(RestBindings.Http.RESPONSE) protected response: Response,
    @inject("services.cloudevent-service")
    private cloudEvent: CloudEventService,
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

  async updateProfileProcess(id: any, profile: any, ap: any, identId: any) {
    try {
      if (!this.currentUser.isShastaAdmin) {
        if (ap.profileTypeId == 1) {
          let _requestData = _.cloneDeep(
            profile.profileConfiguration.apProfile
          );

          let _DbData = _.cloneDeep(ap.profileConfiguration.apProfile);

          let isError = false;

          for (let requestIndex in _requestData.InfraModels) {
            if (
              !isEqual(
                _requestData.InfraModels[requestIndex]["random-password"],
                _DbData.InfraModels[requestIndex]["random-password"]
              )
            ) {
              isError = true;
              break;
            }
          }

          for (let serviceIndex in _requestData.services) {
            if (
              (!apProfileCommonServices.includes(serviceIndex)) && !isEqual(
                _requestData.services[serviceIndex],
                _DbData.services[serviceIndex]
              )
            ) {
              isError = true;
              break;
            }
          }

          if (isError) {
            this.response.status(403);
            Util.throwCustomError(
              403,
              ErrorMessage.INSUFFICIENT_SCOPE,
              ErrorCode.INSUFFICIENT_SCOPE
            );
          }
        } else if (ap.profileTypeId == 2) {
          let _requestData = _.cloneDeep(
            profile.profileConfiguration.rfProfile
          );

          let _DbData = _.cloneDeep(ap.profileConfiguration.rfProfile);

          let requestMap: any = {
            "2G": {},
            "5G": {},
            "6G": {}
          }

          let dbMap: any = {
            "2G": {},
            "5G": {},
            "6G": {}
          }

          for (let requestIndex in _requestData.radios) {
            let requestRRM = _requestData.radios[requestIndex]["rrm"];

            delete requestRRM["disallowed-channels"];
            let dbRRM = _DbData.radios[requestIndex]["rrm"];
            delete dbRRM["disallowed-channels"];


            requestMap[_requestData.radios[requestIndex]["band"]] = requestRRM;

            dbMap[_DbData.radios[requestIndex]["band"]] = dbRRM;
          }


          if (!isEqual(_requestData.services, _DbData.services) || (!isEqual(requestMap, dbMap))) {
            this.response.status(403);
            Util.throwCustomError(
              403,
              ErrorMessage.INSUFFICIENT_SCOPE,
              ErrorCode.INSUFFICIENT_SCOPE
            );
          }
        } else if (ap.profileTypeId == 3) {
          let _requestData = _.cloneDeep(
            profile.profileConfiguration.switchProfile
          );

          let _DbData = _.cloneDeep(ap.profileConfiguration.switchProfile);

          // Remove the random-password.password field from both request and database data
          if(_DbData.services && _DbData.services["random-password"] && _DbData.services["random-password"].password){
            delete _DbData.services["random-password"].password;
          }
          if(_requestData.services && _requestData.services["random-password"] && _requestData.services["random-password"].password){
            delete _requestData.services["random-password"].password;
          }

          if (!isEqual(_requestData.services, _DbData.services)) {
            this.response.status(403);
            Util.throwCustomError(
              403,
              ErrorMessage.INSUFFICIENT_SCOPE,
              ErrorCode.INSUFFICIENT_SCOPE
            );
          }
        }
      }

      await this.profileService.validateRequestBody(profile.profileConfiguration, ap.profileTypeId, identId);

      if (ap.profileTypeId == 2) {
        const conf: any = profile.profileConfiguration.rfProfile;
        const validateRadio = await this.profileService.checkRadios(
          conf.radios
        );

        if (!validateRadio) {
          this.error(`Error: Duplicate Bands found in the request`);
          this.response.status(400);
          Util.throwCustomError(
            400,
            ErrorMessage.DUPLICATE_BANDS,
            ErrorCode.DUPLICATE_BANDS
          );
        }
      }

      // don't update random password for switch profile on profile update
      // if (ap.profileTypeId == 3) {
      //   if (profile.profileConfiguration.switchProfile.services["random-password"].enable) {

      //     profile.profileConfiguration.switchProfile.services["random-password"].password = Util.getRandomString(10);

      //   } else {
      //     profile.profileConfiguration.switchProfile.services["random-password"].password = "openwifi";
      //   }
      // }

      let data = {
        profileName: profile.profileName,
        description: profile.description,
        defaultProfile: profile.defaultProfile,
        profileConfiguration: profile.profileConfiguration,
        applyToOrg: profile.applyToOrg,
        updatedAt: new Date(),
      };
      let category = ap.profileTypeId == 3 ? CATEGORY_SWITCH : CATEGORY_AP
      const AP = await global.infraTypeCache.getInfraTypes(category);
      var affectedAPs = AP;
      var profileTypeObj = {} as any;
      var operation: any = OPERATION_APPROFILE;

      var _config_type = "";

      if (profile.applyToOrg) {
        var venueCheck: any = await this.venueRepository.find({
          where: {orgId: ap.orgId, isActive: true},
        });
        venueCheck = venueCheck.map((venue: any) => venue.venueId);

        var allowVen = await this.getVerifiedVenues(
          ap.orgId,
          this.currentUser.permissionId,
          this.currentUser.allVenues
        );

        var remVenAttach = await venueCheck.filter(
          (ven: any) => !allowVen.includes(ven)
        );

        var remVenDetach = await profile.venueIdDelete.filter(
          (ven: any) => !allowVen.includes(ven)
        );

        if (remVenAttach.length > 0 || remVenDetach.length > 0) {
          this.response.status(403);
          if (ap.profileTypeId == 1) {
            Util.throwCustomError(
              403,
              ErrorMessage.AP_PERMISSION,
              ErrorCode.AP_PERMISSION
            );
          } else if (ap.profileTypeId == 2) {
            Util.throwCustomError(
              403,
              ErrorMessage.RF_PERMISSION,
              ErrorCode.RF_PERMISSION
            );
          } else if (ap.profileTypeId == 3) {
            Util.throwCustomError(
              403,
              ErrorMessage.SWITCH_PERMISSION,
              ErrorCode.SWITCH_PERMISSION
            );
          }
        }
      } else {
        var allowVen = await this.getVerifiedVenues(
          ap.orgId,
          this.currentUser.permissionId,
          this.currentUser.allVenues
        );

        var remVenAttach = await profile.venues.filter(
          (ven: any) => !allowVen.includes(ven)
        );

        var remVenDetach = await profile.venueIdDelete.filter(
          (ven: any) => !allowVen.includes(ven)
        );

        if (remVenAttach.length > 0 || remVenDetach.length > 0) {
          this.response.status(403);
          if (ap.profileTypeId == 1) {
            Util.throwCustomError(
              403,
              ErrorMessage.AP_PERMISSION,
              ErrorCode.AP_PERMISSION
            );
          } else if (ap.profileTypeId == 2) {
            Util.throwCustomError(
              403,
              ErrorMessage.RF_PERMISSION,
              ErrorCode.RF_PERMISSION
            );
          } else if (ap.profileTypeId == 3) {
            Util.throwCustomError(
              403,
              ErrorMessage.SWITCH_PERMISSION,
              ErrorCode.SWITCH_PERMISSION
            );
          }
        }
      }

      await profile.infrastructures.filter(async (inf: any) => {
        try {
          let data = await this.infrastructureRepository.findOne({
            where: {infraItemId: inf, isActive: true},
          });
          this.orgUtil.verifyVenueLevel({
            venueId: data?.venueId,
            sessionId: profile.orgId,
          });
        } catch (error) {
          this.response.status(403);
          if (ap.profileTypeId == 1) {
            Util.throwCustomError(
              403,
              ErrorMessage.AP_PERMISSION,
              ErrorCode.AP_PERMISSION
            );
          } else if (ap.profileTypeId == 2) {
            Util.throwCustomError(
              403,
              ErrorMessage.RF_PERMISSION,
              ErrorCode.RF_PERMISSION
            );
          } else if (ap.profileTypeId == 3) {
            Util.throwCustomError(
              403,
              ErrorMessage.SWITCH_PERMISSION,
              ErrorCode.SWITCH_PERMISSION
            );
          }
        }
      });

      if (ap.profileTypeId == 1) {
        profileTypeObj["apProfileId"] = id;
        _config_type = "ap_profile_id";
        operation = OPERATION_APPROFILE;
      } else if (ap.profileTypeId == 2) {
        profileTypeObj["rfProfileId"] = id;
        _config_type = "rf_profile_id";
        operation = OPERATION_RFPROFILE;
      } else if (ap.profileTypeId == 3) {
        profileTypeObj["switchProfileId"] = id;
        _config_type = "switch_profile_id";
        operation = OPERATION_SWITCHPROFILE;
      }

      await this.profileRepository.updateById(id, data);

      var profileChangeInfra: any = _.cloneDeep(profile.infrastructures);
      if (profile.applyToOrg) {
        let infraTypes = await global.infraTypeCache.getInfraTypes(ap.profileTypeId == 3 ? CATEGORY_SWITCH : CATEGORY_AP);
        if (infraTypes?.length) {
          profileChangeInfra = await this.infrastructureRepository.find({where: {orgId: profile.orgId, isActive: true, infraTypeId: {inq: infraTypes}}})
        } else {
          profileChangeInfra = await this.infrastructureRepository.find({where: {orgId: profile.orgId, isActive: true}})
        }
        profileChangeInfra = profileChangeInfra.map((infra: any) => infra.infraItemId);
      }

      let profileChange = {} as any;
      if (ap.profileTypeId == 1) {
        profileChange = {
          apProfileId: ap.profileId,
          apProfile: profile.profileName,
          infraItemIds: profileChangeInfra
        }
      } else if (ap.profileTypeId == 2) {

        let blocked = await this.profileService.getBlockedRadios(profile.profileConfiguration.rfProfile.radios, identId);

        profileChange = {
          rfProfileId: ap.profileId,
          rfProfile: profile.profileName,
          infraItemIds: profileChangeInfra,
          ban: blocked
        }
      } else if (ap.profileTypeId == 3) {
        profileChange = {
          switchProfileId: ap.profileId,
          switchProfile: profile.profileName,
          infraItemIds: profileChangeInfra
        }
      }

      if (profileChangeInfra.length) {
        this.cloudEvent.profileChange(profileChange, identId);
      }

      if (ap.profileTypeId == 1) {
        if (
          !isEqual(
            profile.profileConfiguration.apProfile.services,
            ap?.profileConfiguration.apProfile.services
          )
        ) {
          affectedAPs = AP;
        } else {
          let models = await this.profileService.affectedInfraModels(
            profile.profileConfiguration.apProfile.InfraModels,
            ap?.profileConfiguration.apProfile.InfraModels,
            id
          );
          affectedAPs = models;
        }
      } else if (ap.profileTypeId == 2) {
        if (
          isEqual(
            profile.profileConfiguration.rfProfile,
            ap.profileConfiguration.rfProfile
          )
        ) {
          affectedAPs = [];
        }
      } else if (ap.profileTypeId == 3) {
        if (
          !isEqual(
            profile.profileConfiguration.switchProfile.services,
            ap.profileConfiguration.switchProfile.services
          )
        ) {
          affectedAPs = AP;
        } else {
          let models = await this.profileService.affectedInfraModels(
            profile.profileConfiguration.switchProfile.switchModels,
            ap?.profileConfiguration.switchProfile.switchModels,
            id
          );
          affectedAPs = models;
        }
      }

      if (!affectedAPs.length) {
        if (profile.applyToOrg) {
          let queryForInfra = `select array_agg(infra_item_id) from "Infrastructure" where org_id = ${profile.orgId} and ${_config_type} != ${id} and is_active = true`;

          let result: any = await this.venueRepository.execute(queryForInfra);

          profile.infrastructures = result[0]?.array_agg || [];
        } else {
          let queryForVenue = "";
          let queryForInfra = "";
          if (profile.venues.length > 0) {
            queryForVenue = `select array_agg(venue_id) from "Venue" where venue_id in (${profile.venues.join(
              ","
            )}) and ${_config_type} != ${id} and org_id = ${profile.orgId
              } and is_active = true`;
          }
          if (profile.infrastructures.length > 0) {
            queryForInfra = `select array_agg(infra_item_id) from "Infrastructure" where infra_item_id in (${profile.infrastructures.join(
              ","
            )}) and ${_config_type} != ${id} and org_id = ${profile.orgId
              } and is_active = true`;
          }
          let promiseParalles = [];
          if (queryForVenue) {
            promiseParalles.push(this.venueRepository.execute(queryForVenue));
          }
          if (queryForInfra) {
            promiseParalles.push(this.venueRepository.execute(queryForInfra));
          }
          let result: any = [];
          if (promiseParalles.length > 0) {
            result = await Promise.all(promiseParalles);
          }
          if (result.length == 2) {
            profile.venues = result[0][0]?.array_agg || [];
            profile.infrastructures = result[1][0]?.array_agg || [];
          } else if (result.length == 1) {
            if (queryForVenue) {
              profile.venues = result[0][0]?.array_agg || [];
            } else {
              profile.infrastructures = result[0][0]?.array_agg || [];
            }
          }
        }

        affectedAPs = AP;
      }

      var infraToBeDeleted = profile.infrastructureIdDelete;

      const infraDeleteSet = new Set(infraToBeDeleted);
      const infraAttachSet = new Set(profile.infrastructures);
      const infraFinalSet = new Set(
        [...infraAttachSet].filter((x) => !infraDeleteSet.has(x))
      );

      infraToBeDeleted = Array.from(infraDeleteSet);
      profile.infrastructures = Array.from(infraFinalSet);

      const venueDeleteSet = new Set(profile.venueIdDelete);
      venueDeleteSet.delete(0);
      const venueAttachSet = new Set(profile.venues);
      venueAttachSet.delete(0);
      const venueFinalSet = new Set(
        [...venueAttachSet].filter((x) => !venueDeleteSet.has(x))
      );

      profile.venueIdDelete = Array.from(venueDeleteSet);
      profile.venues = Array.from(venueFinalSet);

      var venueEvent = [...profile.venues, ...profile.venueIdDelete]

      if (venueEvent.length > 0) {
        const orgVenueEvent: orgVenueStructure[] = [
          {
            orgId: profile.orgId,
            venues: venueEvent,
          },
        ];
        this.cloudEvent.createVenueEvent(orgVenueEvent, operation, identId);
      }

      if ((profile.venueIdDelete.length || infraToBeDeleted.length) && !profile.applyToOrg) {

        const def = await this.profileRepository.findOne({
          where: {
            orgId: ap.orgId,
            isActive: true,
            defaultProfile: true,
            profileTypeId: ap.profileTypeId,
          },
        });

        this.infraProcessing.assignProfile(
          infraToBeDeleted,
          profile.venueIdDelete,
          profile.orgId,
          profile.applyToOrg,
          def?.profileId,
          def?.profileTypeId,
          affectedAPs,
          identId
        );

        let profileChange = {} as any;
        if (def?.profileTypeId == 1) {
          profileChange = {
            apProfileId: def?.profileId,
            apProfile: def?.profileName,
            infraItemIds: infraToBeDeleted
          }
        } else if (def?.profileTypeId == 2) {
          profileChange = {
            rfProfileId: def.profileId,
            rfProfile: def.profileName,
            infraItemIds: infraToBeDeleted,
            ban: []
          }
        } else if (def?.profileTypeId == 3) {
          profileChange = {
            switchProfileId: def?.profileId,
            switchProfile: def?.profileName,
            infraItemIds: infraToBeDeleted
          }
        }

        if (infraToBeDeleted.length) {
          this.cloudEvent.profileChange(profileChange, identId);
        }
      }

      this.infraProcessing.assignProfile(
        profile.infrastructures,
        profile.venues,
        profile.orgId,
        profile.applyToOrg,
        id,
        ap.profileTypeId,
        affectedAPs,
        identId
      );
      let res: any = await this.profileRepository.findOne({
        where: {orgId: profile.orgId, profileId: id, isActive: true},
      });

      return res;
    } catch (err) {
      this.error(
        `updateProfileProcess: Error while validating profile request :  ${Util.stringifyError(err)}`
      );
      throw err;
    }
  }

  @post("/profiles")
  @tags("APIs")
  @authenticate({
    strategy: "auth0-jwt",
    options: {scopes: [PERMISSION.PROFILE.MANAGE], checkForVenue: true},
  })
  @response(201, {
    description: "Profilemodelinstance",
    content: {
      "application/json": {
        schema: {
          description: "ProfileResponse",
          type: "object",
          additionalProperties: false,
          properties: Util._objectWithoutProperties(profileProperty, [
            "venues",
            "infrastructures",
            "isActive",
            "venueIdDelete",
            "infrastructureIdDelete",
          ]),
        },
      },
    },
  })
  async create(
    @requestBody({
      description: "CreatingaProfile",
      content: {
        "application/json": {
          schema: {
            title: "CreateProfile",
            description: "CreateProfile",
            type: "object",
            additionalProperties: false,
            required: [
              "profileName",
              "description",
              "orgId",
              "profileTypeId",
              "defaultProfile",
            ],
            properties: Util._objectWithProperties(profileProperty, [
              "profileName",
              "description",
              "orgId",
              "profileTypeId",
              "defaultProfile",
              "profileConfiguration"
            ]) as SchemaObject,
          },
        },
      },
    })
    profile: any
  ): Promise<Profile | undefined> {
    try {
      const identId = this.currentUser?.identityId;
      this.info(`Request Body profile: ${JSON.stringify(profile)}`);

      if (!profile) {
        this.error(`Error: No body sent by user ${identId}`);
        this.response.status(400);
        Util.throwCustomError(
          400,
          ErrorMessage.EMPTY_BODY,
          ErrorCode.EMPTY_BODY
        );
      }

      const validateOrg = await this.orgUtil.verifyParent(profile.orgId, true);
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

      if (profile.prfoileTypeId == 2) {
        const conf: any = profile.profileConfiguration.rfProfile;
        const validateRadio = await this.profileService.checkRadios(
          conf.radios
        );

        if (!validateRadio) {
          this.error(`Error: Duplicate Bands found in the request`);
          this.response.status(400);
          Util.throwCustomError(
            400,
            ErrorMessage.DUPLICATE_BANDS,
            ErrorCode.DUPLICATE_BANDS
          );
        }
      }

      const profileValidation = await this.profileRepository.findOne({where: {profileName: profile.profileName, isActive:true, profileTypeId: profile.profileTypeId, orgId: profile.orgId}});

      if(profileValidation){
        this.error(`Error: Duplicate Profile Name found in the request`);
          this.response.status(400);
          Util.throwCustomError(
            400,
            ErrorMessage.DUPLICATE_PROFILE_NAME,
            ErrorCode.DUPLICATE_PROFILE_NAME
          );
      }

      if(!profile.hasOwnProperty("profileConfiguration")){
        var prfConfig = {} as any;

        if (profile.profileTypeId == 1) {
          prfConfig = defaultAPConfig.profileConfiguration;
          prfConfig.apProfile["InfraModels"] = (
            await this.profileService.defaultPortConfig()
          ).AP;
        } else if (profile.profileTypeId == 2) {
          prfConfig = defaulRFProfile.profileConfiguration;
        } else if (profile.profileTypeId == 3) {
          prfConfig = defaultSwitchProfile.profileConfiguration;
          prfConfig.switchProfile["switchModels"] = (
            await this.profileService.defaultPortConfig()
          ).Switch;

          prfConfig.switchProfile.services["random-password"].password = Util.getRandomString(10);
        }

        profile.profileConfiguration = prfConfig;
      }else{
        await this.profileService.validateRequestBody(profile.profileConfiguration, profile.profileTypeId, identId);
      }

      let data = {
        profileName: profile.profileName,
        description: profile.description,
        profileConfiguration: profile.profileConfiguration,
        orgId: profile.orgId,
        applyToOrg: profile.applyToOrg,
        profileTypeId: profile.profileTypeId,
        defaultProfile: profile.defaultProfile,
      };

      const response = await this.profileRepository.create(data);

      this.response.status(201);

      return Util._objectWithoutProperties(response, ["isActive"]);
    } catch (e) {
      this.error(`Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }

  @get("/profiles/infratype")
  @tags("APIs")
  @authenticate({
    strategy: "auth0-jwt",
    options: {scopes: [PERMISSION.PROFILE.VIEW]},
  })
  @response(200, {
    description: "Default AP Profile",
    content: {
      "application/json": {
        schema: {
          description: "Default AP Profile",
          type: "object",
          additionalProperties: false,
          properties: Util._objectWithoutProperties(infraTypeDataProperty, []),
        },
      },
    },
  })
  async getDefaultApProfile(): Promise<any> {
    try {
      const identId = this.currentUser?.identityId;

      const response = await this.profileService.defaultPortConfig();

      this.debug(`Getting Default AP Profile : ${JSON.stringify(response)}`);

      return response;
    } catch (e) {
      this.error(`Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }

  @get("/profiles")
  @tags("APIs")
  @authenticate({
    strategy: "auth0-jwt",
    options: {scopes: [PERMISSION.PROFILE.VIEW]},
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
              infraCount: {type: "integer"},
              venueCount: {type: "integer"},
            },
          },
        },
      },
    },
  })
  async find(
    @param(orgIdQueryProperty) orgId: number,
    @param(offsetProperty) offset: number,
    @param(limitProperty) limit: number,
    @param(orgIdsFilterProperty) orgIds: string,
    @param(searchProfileProperty) search: string,
    @param(childrenQueryProperty) children: boolean,
    @param(orderByForProperty) orderBy: string,
    @param(orderProperty) order: string,
    @param(profileTypeQueryProperty) profileType: string,
    @param(profileColumnProperty) columns: string

  ): Promise<any> {
    const identId = this.currentUser?.identityId;

    try {
      columns = columns ?? 'Type, Description, Organization, Venue, Infrastructure';
      columns = Util.toArray(columns ? columns?.trim() : '', false);
      if (orderBy){
        if(orderBy == 'description' && !columns.includes('Description')){
          orderBy = orderByForProperty.schema.default;
        }
        if(orderBy == 'infraCount' && !columns.includes('Infrastructure')){
          orderBy = orderByForProperty.schema.default;
        }
        if(orderBy == 'venueCount' && !columns.includes('Venue')){
          orderBy = orderByForProperty.schema.default;
        }
        if(orderBy == 'profileTypeId' && !columns.includes('Type')){
          orderBy = orderByForProperty.schema.default;
        }
      }
      search = (() => {
        search = search?.trim()?.toLowerCase() ?? '';
        return search?.includes('\'') ? search.replace(/'/g, "''") : search;
      })();
      this.info(
        `Params => orgId: ${orgId} offset: ${offset} limit: ${limit} search: ${search}`
      );
      children = children ?? false;


      order = orderProperty.schema.enum.includes(order)
        ? order
        : orderProperty.schema.default;



      offset = offset ? offset : offsetProperty.schema.default;
      limit = limit ? limit : limitProperty.schema.default;
      this.debug(`offset: ${offset} limit: ${limit}`);




      let orgRes: any = await this.infrastructureRepository.execute(`select org_id as "orgId", org_type_id as "orgTypeId", children from "Organization" where org_id = ${orgId} and is_active = true`)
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

      const {orglist, proceed} = this.infraProcessing.getOrgList({orgId, children: orgRes.children, orgTypeId: orgRes.orgTypeId, orgIds, includeChildren: children})

      if (!proceed) {
        return [];
      }
      return this.profileFlatGrid.getProfiles({orgId, orglist, search, offset, limit, order, orderBy, profileType, columns})

      // return response.map((ap: any) => {
      //   return {
      //     profileId: ap.profile_id,
      //     profileName: ap.profile_name,
      //     description: ap.description,
      //     profileConfiguration: ap.profile_configuration,
      //     orgId: ap.org_id,
      //     orgName: ap.display_name,
      //     infraCount: ap.infracount,
      //     venueCount: ap.venuecount,
      //     venueNames: ap.venuenames,
      //     profileTypeId: ap.profile_type_id,
      //     defaultProfile: ap.default_profile
      //   };
      // });
    } catch (e) {
      this.error(`Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }

  @get("/profiles/count")
  @tags("APIs")
  @authenticate({
    strategy: "auth0-jwt",
    options: {scopes: [PERMISSION.PROFILE.VIEW]},
  })
  @response(200, {
    description: "Count of Profiles",
    content: {
      "application/json": {
        schema: {
          type: "object",
          properties: {
            rfProfileCount: {type: "integer"},
            apProfileCount: {type: "integer"},
            switchProfileCount: {type: "integer"},
          },
        },
      },
    },
  })
  async profileCount(
    @param(orgIdQueryProperty) orgId: number,
    @param(orgIdsFilterProperty) orgIds: string,
    @param(venueIdFilter) venueIds: string,
    @param(venueIdQueryProperty) venueId: number,
    @param(childrenQueryProperty) children: boolean,
    @param(searchProfileProperty) search: string,
  ): Promise<any> {
    const identId = this.currentUser?.identityId;

    try {
      this.info(`Params => orgId: ${orgId} search: ${search}`);
      const validateOrg = await this.orgUtil.verifyParent(orgId);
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

      var requiredOrgs: any = Util.toArray(orgIds)
      var requiredVenueIds: any = Util.toArray(venueIds)

      const response = await this.profileRepository.execute(Util.getProfilesCount(orgId, requiredOrgs, requiredVenueIds, venueId, children, search));

      return response[0];
    } catch (e) {
      Util.throwInternalError(e);
    }
  }

  @get("/profiles/{id}")
  @tags("APIs")
  @authenticate({
    strategy: "auth0-jwt",
    options: {scopes: [PERMISSION.PROFILE.VIEW], checkForVenue: true},
  })
  @response(200, {
    description: "Profile instance",
    content: {
      "application/json": {
        schema: {
          type: "object",
          properties: Util._objectWithProperties(profileProperty, [
            "profileId",
            "profileName",
            "description",
            "profileConfiguration",
            "orgId",
            "infrastructures",
            "venues",
            "applyToOrg",
          ]),
        },
      },
    },
  })
  async findById(@param(profileIdPathProperty) id: number): Promise<any> {
    const identId = this.currentUser?.identityId;
    try {
      this.info(`Params=> id: ${id}`);
      const ap = await this.profileRepository.findOne({
        where: {profileId: id, isActive: true},
      });

      if (!ap) {
        this.error(`profileId: ${id} Error: No Profile ${id} found`);
        this.response.status(404);
        Util.throwCustomError(
          404,
          ErrorMessage.PROFILE_NOT_FOUND,
          ErrorCode.PROFILE_NOT_FOUND
        );
      } else {
        const validateOrg = await this.orgUtil.verifyParent(ap.orgId);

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

        var venues: number[] = [];
        var infrastructures: number[] = [];
        var applyToOrg: boolean = false;
        const AP = await global.infraTypeCache.getInfraTypes(
          ap.profileTypeId == 3 ? CATEGORY_SWITCH : CATEGORY_AP
        );
        var _profileType = "";
        var profileIdObj = {} as any;

        if (ap.profileTypeId == 1) {
          _profileType = "ap_profile_id";
          profileIdObj["apProfileId"] = id;
        } else if (ap.profileTypeId == 2) {
          _profileType = "rf_profile_id";
          profileIdObj["rfProfileId"] = id;
        } else if (ap.profileTypeId == 3) {
          _profileType = "switch_profile_id";
          profileIdObj["switchProfileId"] = id;
        }

        var allowVen = await this.getVerifiedVenues(
          ap.orgId,
          this.currentUser.permissionId,
          this.currentUser.allVenues
        );

        var venueList: any = [];

        if (allowVen?.length > 0) {
          venueList = await this.venueRepository.execute(
            `select array_agg(distinct venue_id) from public."Venue" where org_id = ${ap.orgId
            } and ${_profileType} = ${id} and venue_id in (${allowVen.join()}) and is_active = true`
          );
        }

        if (ap.applyToOrg) {
          applyToOrg = true;
        }

        venues = venueList[0]?.array_agg ? venueList[0].array_agg : [];

        venues = venues.filter((val: any) => allowVen.includes(val));

        const events = await this.infrastructureRepository.find({
          where: {
            ...profileIdObj,
            isActive: true,
            orgId: ap.orgId,
            infraTypeId: {inq: AP},
            status: {nin: ["demo"]},
          },
          fields: ["infraItemId"],
        });
        infrastructures = events.reduce((acc: any, inf: any) => {
          acc.push(inf.infraItemId);
          return acc;
        }, []);

        this.debug(`Attached Venues : ${JSON.stringify(venues)}`);
        this.debug(`Attached Infras : ${JSON.stringify(infrastructures)}`);


        let res = {} as any;
        res = Util._objectWithoutProperties(ap, ["isActive"]);
        res.venues = venues;
        res.infrastructures = infrastructures;
        res.applyToOrg = applyToOrg;

        return res;
      }
    } catch (e) {
      this.error(`Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }

  @put("/profiles/{id}")
  @tags("APIs")
  @authenticate({
    strategy: "auth0-jwt",
    options: {scopes: [PERMISSION.PROFILE.MANAGE], checkForVenue: true},
  })
  @response(200, {
    description: "Profile model instance",
    content: {
      "application/json": {
        schema: {
          description: "Profile Update Response",
          type: "object",
          additionalProperties: false,
          properties: {
            ...Util._objectWithProperties(profileProperty, [
              "profileName",
              "description",
              "profileConfiguration",
              "orgId",
              "profileId",
              "notValidVenues",
              "notValidInfras",
              "defaultProfile"
            ]),
            applyToOrg: {type: "boolean"},
            defaultApConfig: {type: "boolean"},
          },
        },
      },
    },
  })
  async replaceById(
    @param(profileIdPathProperty) id: number,
    @requestBody({
      description: "Updating a Profile",
      content: {
        "application/json": {
          schema: {
            title: "UpdateProfile",
            description: "Profile Update Body",
            type: "object",
            additionalProperties: false,
            required: [
              "profileName",
              "description",
              "profileConfiguration",
              "orgId",
              "applyToOrg",
              "venues",
              "infrastructures",
              "venueIdDelete",
              "infrastructureIdDelete",
              "defaultProfile"
            ],
            properties: Util._objectWithProperties(profileProperty, [
              "profileName",
              "description",
              "profileConfiguration",
              "orgId",
              "applyToOrg",
              "venues",
              "infrastructures",
              "venueIdDelete",
              "infrastructureIdDelete",
              "defaultProfile"
            ]) as SchemaObject,
          },
        },
      },
    })
    profile: any
  ): Promise<any | undefined | null> {
    const identId = this.currentUser?.identityId;

    try {
      this.info(`Request Body profile: ${JSON.stringify(profile)}`);
      if (!profile) {
        this.response.status(404);
        Util.throwCustomError(
          404,
          ErrorMessage.EMPTY_BODY,
          ErrorCode.EMPTY_BODY
        );
      }
      const ap: any = await this.profileRepository.findOne({
        where: {profileId: id, isActive: true},
      });

      if (!ap) {
        this.error(`profileId: ${id} Error: No Profile ${id} found`);
        this.response.status(404);
        Util.throwCustomError(
          404,
          ErrorMessage.PROFILE_NOT_FOUND,
          ErrorCode.PROFILE_NOT_FOUND
        );
      } else {

        const profileValidation = await this.profileRepository.findOne({where: {profileName: profile.profileName, isActive:true, profileTypeId: ap.profileTypeId, orgId: ap.orgId}});

        if(profileValidation && profileValidation?.profileId != id){
          this.error(`Error: Duplicate Profile Name found in the request`);
            this.response.status(400);
            Util.throwCustomError(
              400,
              ErrorMessage.DUPLICATE_PROFILE_NAME,
              ErrorCode.DUPLICATE_PROFILE_NAME
            );
        }

        if (ap.orgId != profile.orgId) {
          this.error(`Error: Organizaiton cannot be updated`);
          this.response.status(403);
          Util.throwCustomError(
            403,
            ErrorMessage.INVALID_ORGANIZATION,
            ErrorCode.INVALID_ORGANIZATION
          );
        }


        // Validate profileConfiguration schema before proceeding
        if (!profile.profileConfiguration) {
          this.error(`Error: profileConfiguration is required`);
          this.response.status(400);
          Util.throwCustomError(
            400,
            ErrorMessage.PROFILE_CONFIGURATION_EMPTY,
            ErrorCode.PROFILE_CONFIGURATION_EMPTY
          );
        }

        const validateOrg = await this.orgUtil.verifyParent(ap.orgId, true);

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

        if (profile.defaultProfile == false && ap.defaultProfile == true) {
          this.error(`Error: ${ErrorMessage.CHANGE_DEFAULT_PROFILE}`);
          this.response.status(403);
          Util.throwCustomError(
            403,
            ErrorMessage.CHANGE_DEFAULT_PROFILE,
            ErrorCode.CHANGE_DEFAULT_PROFILE
          );
        } else if (profile.defaultProfile == true && ap.defaultProfile == false) {
          await this.profileRepository.updateAll({defaultProfile: false}, {orgId: ap.orgId, profileTypeId: ap.profileTypeId, isActive: true})
        }

        // Validate profileConfiguration structure based on profileTypeId
        await this.profileService.validateProfileConfigurationStructure(profile.profileConfiguration, ap.profileTypeId, identId);

        if (ap.profileTypeId === 1) {
          await this.profileService.validateAPModel(profile.profileConfiguration.apProfile.InfraModels, ap.profileConfiguration.apProfile.InfraModels, identId);
        }

        var response = await this.updateProfileProcess(id, profile, ap, identId);

         response;
      }
    } catch (e) {
      this.error(`Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }

  @patch("/profiles/{id}")
  @tags("APIs")
  @authenticate({
    strategy: "auth0-jwt",
    options: {scopes: [PERMISSION.PROFILE.MANAGE], checkForVenue: true},
  })
  @response(200, {
    description: "Profile model instance",
    content: {
      "application/json": {
        schema: {
          description: "Profile Update Response",
          type: "object",
          additionalProperties: false,
          properties: {
            ...Util._objectWithProperties(profileProperty, [
              "profileName",
              "description",
              "profileConfiguration",
              "orgId",
              "profileId",
              "notValidVenues",
              "notValidInfras",
              "defaultProfile"
            ]),
            applyToOrg: {type: "boolean"},
            defaultApConfig: {type: "boolean"},
          },
        },
      },
    },
  })
  async updateById(
    @param(profileIdPathProperty) id: number,
    @requestBody({
      description: "Updating a Profile",
      content: {
        "application/json": {
          schema: {
            title: "UpdateProfile",
            description: "Profile Update Body",
            type: "object",
            additionalProperties: false,
            properties: {
              ...Util._objectWithProperties(profileProperty, [
                "profileName",
                "description",
                "applyToOrg",
                "venues",
                "infrastructures",
                "venueIdDelete",
                "infrastructureIdDelete",
                "defaultProfile"
              ]),
              "profileConfiguration": profileConfigPatchProperty
            } as SchemaObject,
          },
        },
      },
    })
    profile: any
  ): Promise<any | undefined | null> {
    const identId = this.currentUser?.identityId;

    try {
      this.info(`Request Body profile: ${JSON.stringify(profile)}`);
      if (!profile) {
        this.response.status(404);
        Util.throwCustomError(
          404,
          ErrorMessage.EMPTY_BODY,
          ErrorCode.EMPTY_BODY
        );
      }
      const ap: any = await this.profileRepository.findOne({
        where: {profileId: id, isActive: true},
      });

      if (!ap) {
        this.error(`profileId: ${id} Error: No Profile ${id} found`);
        this.response.status(404);
        Util.throwCustomError(
          404,
          ErrorMessage.PROFILE_NOT_FOUND,
          ErrorCode.PROFILE_NOT_FOUND
        );
      } else {

        if(profile.profileName){
          const profileValidation = await this.profileRepository.findOne({where: {profileName: profile.profileName, isActive:true, profileTypeId: ap.profileTypeId, orgId: ap.orgId}});

          if(profileValidation && profileValidation?.profileId != id){
            this.error(`Error: Duplicate Profile Name found in the request`);
              this.response.status(400);
              Util.throwCustomError(
                400,
                ErrorMessage.DUPLICATE_PROFILE_NAME,
                ErrorCode.DUPLICATE_PROFILE_NAME
              );
          }
        }

        const validateOrg = await this.orgUtil.verifyParent(ap.orgId, true);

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

        var profileIdObj = {} as any;

        if (ap.profileTypeId == 1) {
          profileIdObj["apProfileId"] = id;
        } else if (ap.profileTypeId == 2) {
          profileIdObj["rfProfileId"] = id;
        } else if (ap.profileTypeId == 3) {
          profileIdObj["switchProfileId"] = id;
        }

        if (profile.defaultProfile == false && ap.defaultProfile == true) {
          this.error(`Error: ${ErrorMessage.CHANGE_DEFAULT_PROFILE}`);
          this.response.status(403);
          Util.throwCustomError(
            403,
            ErrorMessage.CHANGE_DEFAULT_PROFILE,
            ErrorCode.CHANGE_DEFAULT_PROFILE
          );
        } else if (profile.defaultProfile == true) {
          await this.profileRepository.updateAll({defaultProfile: false}, {orgId: ap.orgId, profileTypeId: ap.profileTypeId})
        }

        if (!profile.hasOwnProperty("profileName")) {
          profile.profileName = ap.profileName;
        }

        if (!profile.hasOwnProperty("description")) {
          profile.description = ap.description;
        }

        if (!profile.hasOwnProperty("applyToOrg")) {
          profile.applyToOrg = ap.applyToOrg;
        }

        if (!profile.hasOwnProperty("defaultProfile")) {
          profile.defaultProfile = ap.defaultProfile;
        }

        if (!profile.hasOwnProperty("profileConfiguration")) {
          profile.profileConfiguration = ap.profileConfiguration;
        } else {
          await this.profileService.validateProfileConfiguration(profile.profileConfiguration, ap.profileTypeId, identId);
        }

        if (!profile.hasOwnProperty("venues") || (profile?.venues && profile?.venues.length == 0)) {
          let attachVenues = await this.venueRepository.find({where: {...profileIdObj, isActive: true, orgId: ap.orgId}});
          attachVenues = attachVenues.map((venue: any) => venue.venueId);

          profile.venues = attachVenues;
        }

        if (!profile.hasOwnProperty("infrastructures") || (profile?.infrastructures && profile?.infrastructures.length == 0)) {
          let attachInfras = await this.infrastructureRepository.find({where: {...profileIdObj, isActive: true, orgId: ap.orgId}});
          attachInfras = attachInfras.map((infra: any) => infra.infraItemId);

          profile.infrastructures = attachInfras;
        }

        profile.venueIdDelete = profile?.venueIdDelete ? profile.venueIdDelete : [];
        profile.infrastructureIdDelete = profile?.infrastructureIdDelete ? profile.infrastructureIdDelete : [];
        profile.orgId = ap.orgId;

        var cloneConfiguration = _.cloneDeep(ap.profileConfiguration);

        var newProfileConfiguration = await this.infraProcessing.mergeDeep(cloneConfiguration, profile.profileConfiguration, identId);

        profile.profileConfiguration = newProfileConfiguration;

        if (ap.profileTypeId === 1) {
          await this.profileService.validateAPModel(profile.profileConfiguration.apProfile.InfraModels, ap.profileConfiguration.apProfile.InfraModels, identId);
        }

        var response = await this.updateProfileProcess(id, profile, ap, identId);

         response;
      }
    } catch (e) {
      this.error(`Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }

  @del("/profiles/{id}")
  @tags("APIs")
  @authenticate({
    strategy: "auth0-jwt",
    options: {scopes: [PERMISSION.PROFILE.MANAGE]},
  })
  @response(204, {
    description: "Profile DELETE success",
  })
  async deleteById(@param(profileIdPathProperty) id: number): Promise<void> {
    const identId = this.currentUser?.identityId;

    try {
      this.info(`Params => profile id: ${id}`);
      const ap = await this.profileRepository.findOne({
        where: {profileId: id, isActive: true},
      });

      if (!ap) {
        this.error(`ProfileId: ${id} Error: No Profile ${id} found`);
        this.response.status(404);
        Util.throwCustomError(
          404,
          ErrorMessage.PROFILE_NOT_FOUND,
          ErrorCode.PROFILE_NOT_FOUND
        );
      } else {
        if (ap.defaultProfile) {
          this.error(`Error: ${ErrorMessage.DEFAULT_PROFILE_CANNOT_DELETE}`);
          this.response.status(405);
          Util.throwCustomError(
            405,
            ErrorMessage.DEFAULT_PROFILE_CANNOT_DELETE,
            ErrorCode.DEFAULT_PROFILE_CANNOT_DELETE
          );
        }
        const validateOrg = await this.orgUtil.verifyParent(ap.orgId, true);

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

        var profileTypeObj = {} as any;
        var unAssignProfile = {} as any;
        var operation: any = OPERATION_APPROFILE;
        let category = ap.profileTypeId == 3 ? CATEGORY_SWITCH : CATEGORY_AP

        if (ap.profileTypeId == 1) {
          profileTypeObj["apProfileId"] = id;
          unAssignProfile["apProfileId"] = 0;
          operation = OPERATION_APPROFILE;
        } else if (ap.profileTypeId == 2) {
          profileTypeObj["rfProfileId"] = id;
          unAssignProfile["rfProfileId"] = 0;
          operation = OPERATION_RFPROFILE;
        } else if (ap.profileTypeId == 3) {
          profileTypeObj["switchProfileId"] = id;
          unAssignProfile["switchProfileId"] = 0;
          operation = OPERATION_SWITCHPROFILE;
        }

        var venuesAttached: any = await this.venueRepository.find({
          where: {...profileTypeObj, isActive: true, orgId: ap.orgId},
        });
        venuesAttached = venuesAttached.map((venue: any) => venue.venueId);
        var allowVen = await this.getVerifiedVenues(
          ap.orgId,
          this.currentUser.permissionId,
          this.currentUser.allVenues
        );

        var remVen = venuesAttached.filter(
          (ven: any) => !allowVen.includes(ven)
        );

        if (remVen.length > 0) {
          this.response.status(403);
          if (ap.profileTypeId == 1) {
            Util.throwCustomError(
              403,
              ErrorMessage.AP_PERMISSION,
              ErrorCode.AP_PERMISSION
            );
          } else if (ap.profileTypeId == 2) {
            Util.throwCustomError(
              403,
              ErrorMessage.RF_PERMISSION,
              ErrorCode.RF_PERMISSION
            );
          } else if (ap.profileTypeId == 3) {
            Util.throwCustomError(
              403,
              ErrorMessage.SWITCH_PERMISSION,
              ErrorCode.SWITCH_PERMISSION
            );
          }
        }

        this.debug(`Attached Venue: ${JSON.stringify(venuesAttached)}`);

        if (venuesAttached.length > 0) {
          const orgVenueEvent: orgVenueStructure[] = [
            {
              orgId: ap.orgId,
              venues: venuesAttached,
            },
          ];
          this.cloudEvent.createVenueEvent(orgVenueEvent, operation, identId);
        }

        const res = await this.profileRepository.updateById(id, {
          isActive: false,
        });

        const AP = await global.infraTypeCache.getInfraTypes(category);

        var infras: any = await this.infrastructureRepository.find({
          where: {
            ...profileTypeObj,
            isActive: true,
            orgId: ap.orgId,
            infraTypeId: {inq: AP}
          },
        });
        infras = infras.map((infra: any) => infra.infraItemId);

        this.debug(`Infras : ${JSON.stringify(infras)}`);

        this.debug(`Applying Default AP Profile`);
        const def: any = await this.profileRepository.findOne({
          where: {
            orgId: ap.orgId,
            isActive: true,
            defaulProfile: true,
            profileTypeId: ap.profileTypeId,
          },
        });

        let profileChange = {} as any;
        if (ap.profileTypeId == 1) {
          profileChange = {
            apProfileId: def.profileId,
            apProfile: def.profileName,
            infraItemIds: infras
          }
        } else if (ap.profileTypeId == 2) {

          profileChange = {
            rfProfileId: def.profileId,
            rfProfile: def.profileName,
            infraItemIds: infras,
            ban: []
          }
        } else if (ap.profileTypeId == 3) {
          profileChange = {
            switchProfileId: def.profileId,
            switchProfile: def.profileName,
            infraItemIds: infras
          }
        }

        if (infras.length) {
          this.cloudEvent.profileChange(profileChange, identId);
        }

        this.infraProcessing.assignProfile(
          infras,
          venuesAttached,
          ap.orgId,
          false,
          def.profileId,
          ap.profileTypeId,
          AP,
          identId
        );
        return res;
      }
    } catch (e) {
      this.error(`Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }

  async getVerifiedVenues(orgId: number, permissionId: number, allVenues: any) {
    try {
      var finalList = [] as any;
      var venueList = [] as any;
      var venueQuery = `select array_agg(distinct venue_id) as venues from "Venue" where is_active = true and org_id = ${orgId}`;

      if (permissionId == orgId) {
        if (allVenues) {
          let venuesQuery: any = await this.venueRepository.execute(venueQuery);
          venueList = venuesQuery[0]?.venues;
        } else {
          venueList = this.orgUtil.allowedVenues(orgId);
        }
      } else {
        let venuesQuery: any = await this.venueRepository.execute(venueQuery);
        venueList = venuesQuery[0]?.venues;
        return venueList;
      }

      if (venueList?.length > 0) {
        const {results, errors} = await PromisePool.withConcurrency(
          Math.min(10,venueList?.length)
        )
          .for(venueList)
          .process(async (venueid: any) => {
            try {
              this.orgUtil.verifyVenueLevel({
                venueId: venueid,
                sessionId: orgId,
              });
              finalList.push(venueid);
            } catch {
              this.error(
                `getVerifiedVenues: orgId: ${orgId} Venue ${venueid} doesnot have infra permission`
              );
              var index = venueList.indexOf(venueid);
              if (index !== -1) {
                venueList.splice(index, 1);
              }
            }
          });
      }

      return finalList;
    } catch (error) {
      this.error(
        `getVerifiedVenues: orgId: ${orgId} Error: ${Util.stringifyError(
          error
        )}`
      );
    }
  }
}
