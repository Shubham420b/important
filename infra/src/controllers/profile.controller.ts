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
  orderProperty,
  orgIdQueryProperty,
  orgIdsFilterProperty,
  venueIdFilter,
  venueIdQueryProperty,
} from "../models";
import {
  infraTypeDataProperty,
} from "../models/approfile";
import {
  InfrastructureRepository,
  InfraTypeRepository,
  VenueRepository,
} from "../repositories";
import {
  OrgUtility,
} from "../services";
import {ProfileFlatGrid} from '../services/datagrid/profile/profile-flat';
import {ProfileRepository} from '../repositories/profile.repository';
import {defaultProfileQueryProperty, orderByForProperty, Profile, profileColumnProperty, profileConfigPatchProperty, profileIdPathProperty, profileProperty, profileTypeQueryProperty, searchProfileProperty} from '../models/profile';
import {CacheBindings, InfraModelCache} from '../components/cache';
import {UtilBindings, ProfileUtil, InfraProcessUtil, CloudEventUtil} from '../components/util';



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
    @inject(UtilBindings.PROFILE_UTIL)
    private profileUtil: ProfileUtil,
    @inject(UtilBindings.INFRA_PROCESS_UTIL) private infraProcessUtil: InfraProcessUtil,
    @inject("services.profile-flat-grid") private profileFlatGrid: ProfileFlatGrid,
    @inject("services.org-service") private orgUtil: OrgUtility,
    @inject(RestBindings.Http.RESPONSE) protected response: Response,
    @inject(UtilBindings.CLOUD_EVENT_UTIL) private cloudEventUtil: CloudEventUtil,
    @inject(CacheBindings.INFRA_MODEL_CACHE) private infraModelCache: InfraModelCache,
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
            )
            {
              if (serviceIndex === 'ssh') {
                if(this.currentUser.isMSPAdmin){
              const allowed = await this.profileUtil.canModifySSH(ap.profileTypeId, ap.orgId);
              if (allowed) {
                  continue;
                }
              }
            }
              isError = true;
              break;
            }
          }

          if (isError) {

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


          if (!isEqual(_requestData.services, _DbData.services) || !isEqual(requestMap, dbMap)) {
            const allowRRM =
              this.currentUser.isMSPAdmin &&
              (await this.profileUtil.canModifyRRM(ap.orgId));

            if (!allowRRM) {
              Util.throwCustomError(
                403,
                ErrorMessage.INSUFFICIENT_SCOPE,
                ErrorCode.INSUFFICIENT_SCOPE
              );
            }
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

          let isServiceError = false;
           for (let serviceIndex in _requestData.services){
             if (!isEqual(
              _requestData.services[serviceIndex],
              _DbData.services[serviceIndex]
            )) {
              if (serviceIndex === 'ssh') {
                if(this.currentUser.isMSPAdmin){
                  const allowed = await this.profileUtil.canModifySSH(ap.profileTypeId, ap.orgId);
                  if (allowed) {
                    continue;
                  }
                }
              }
                isServiceError = true;
                break;
            }
           }
          if (isServiceError) {

            Util.throwCustomError(
              403,
              ErrorMessage.INSUFFICIENT_SCOPE,
              ErrorCode.INSUFFICIENT_SCOPE
            );
          }
        }
      }

      await this.profileUtil.validateRequestBody(profile.profileConfiguration, ap.profileTypeId, identId, this.toString());

      if (ap.profileTypeId == 2) {
        const conf: any = profile.profileConfiguration.rfProfile;
        const validateRadio = await this.profileUtil.checkRadios(
          conf.radios,
          this.toString()
        );

        if (!validateRadio) {
          this.error(`Error: Duplicate Bands found in the request`);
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
      const AP = await this.infraModelCache.getInfraTypes(category);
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

      for (const inf of profile.infrastructures) {
        try {
          let data = await this.infrastructureRepository.findOne({
            where: {infraItemId: inf, isActive: true},
          });
          this.orgUtil.verifyVenueLevel({
            venueId: data?.venueId,
            sessionId: profile.orgId,
          });
        } catch (error) {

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


      let attachInfraData = await this.infrastructureRepository.find({where: {isActive: true, orgId: ap.orgId, ...profileTypeObj}});
      attachInfraData = attachInfraData.map((inf: any) => inf.infraItemId);
      let attachVenueData = await this.venueRepository.find({where: { isActive: true, orgId: ap.orgId, ...profileTypeObj}});
      attachVenueData = attachVenueData.map((ven: any) => ven.venueId);

      profile.infrastructureIdDelete = profile.infrastructureIdDelete.filter((infraId:any) => attachInfraData.includes(infraId));
      profile.venueIdDelete = profile.venueIdDelete.filter((venId: any) => attachVenueData.includes(venId));

      var profileChangeInfra: any = _.cloneDeep(profile.infrastructures);
      if (profile.applyToOrg) {
        let infraTypes = await this.infraModelCache.getInfraTypes(ap.profileTypeId == 3 ? CATEGORY_SWITCH : CATEGORY_AP);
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

        let blocked = await this.profileUtil.getBlockedRadios(profile.profileConfiguration.rfProfile.radios, identId, this.toString());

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
        this.cloudEventUtil.profileChange(profileChange, identId);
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
          let models = await this.profileUtil.affectedInfraModels(
            profile.profileConfiguration.apProfile.InfraModels,
            ap?.profileConfiguration.apProfile.InfraModels,
            id,
            this.toString()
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
          let models = await this.profileUtil.affectedInfraModels(
            profile.profileConfiguration.switchProfile.switchModels,
            ap?.profileConfiguration.switchProfile.switchModels,
            id,
            this.toString()
          );
          affectedAPs = models;
        }
      }

      const allowedConfigTypes = ['ap_profile_id', 'rf_profile_id', 'switch_profile_id'];
      if (!allowedConfigTypes.includes(_config_type)) throw new Error('Invalid config type');

      if (!affectedAPs.length) {
        if (profile.applyToOrg) {
          let queryForInfra = `select array_agg(infra_item_id) from "Infrastructure" where org_id = $1 and ${_config_type} != $2 and is_active = true`;

          let result: any = await this.venueRepository.execute(queryForInfra, [profile.orgId, id]);

          profile.infrastructures = result[0]?.array_agg || [];
        } else {
          let queryForVenue = "";
          let queryForInfra = "";
          let venueParams: any[] = [];
          let infraParams: any[] = [];
          if (profile.venues.length > 0) {
            const venuePlaceholders = profile.venues.map((_: any, i: number) => `$${i + 1}`).join(',');
            const idIdx = profile.venues.length + 1;
            const orgIdx = profile.venues.length + 2;
            queryForVenue = `select array_agg(venue_id) from "Venue" where venue_id in (${venuePlaceholders}) and ${_config_type} != $${idIdx} and org_id = $${orgIdx} and is_active = true`;
            venueParams = [...profile.venues, id, profile.orgId];
          }
          if (profile.infrastructures.length > 0) {
            const infraPlaceholders = profile.infrastructures.map((_: any, i: number) => `$${i + 1}`).join(',');
            const idIdx = profile.infrastructures.length + 1;
            const orgIdx = profile.infrastructures.length + 2;
            queryForInfra = `select array_agg(infra_item_id) from "Infrastructure" where infra_item_id in (${infraPlaceholders}) and ${_config_type} != $${idIdx} and org_id = $${orgIdx} and is_active = true`;
            infraParams = [...profile.infrastructures, id, profile.orgId];
          }
          let promiseParalles = [];
          if (queryForVenue) {
            promiseParalles.push(this.venueRepository.execute(queryForVenue, venueParams));
          }
          if (queryForInfra) {
            promiseParalles.push(this.venueRepository.execute(queryForInfra, infraParams));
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
        this.cloudEventUtil.createVenueEvent(orgVenueEvent, operation, identId);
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

        this.infraProcessUtil.assignProfile(
          infraToBeDeleted,
          profile.venueIdDelete,
          profile.orgId,
          profile.applyToOrg,
          def?.profileId,
          def?.profileTypeId,
          affectedAPs,
          identId,
          this.toString()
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
          this.cloudEventUtil.profileChange(profileChange, identId);
        }
      }

      this.infraProcessUtil.assignProfile(
        profile.infrastructures,
        profile.venues,
        profile.orgId,
        profile.applyToOrg,
        id,
        ap.profileTypeId,
        affectedAPs,
        identId,
        this.toString()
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

  @post("/v1/profiles", {
    responses: {
      '201': {
        description: "Profile created successfully",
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
      },
      '400': {
        description: "Empty body, duplicate bands, or duplicate profile name",
      },
      '403': {
        description: "Invalid organization",
      },
      '500': {
        description: "Internal server error",
      },
    },
    summary: "Create a new configuration profile",
    description: `Creates a new profile for access points (AP), RF, or switches. Profiles define configuration templates that can be applied to infrastructure devices or venues within an organization.

**Key Validations:**
- Request body must not be empty
- Organization must be valid and accessible (verified via \`verifyParent\`)
- For RF profiles (\`profileTypeId\` = \`2\`): Radio bands must not have duplicates
- Profile name must be unique within the organization and profile type
- Profile configuration validated against profile type schema (if provided)

**Auto-populated Fields:**
- \`profileConfiguration\`: Auto-generated default configuration if not provided
  - For AP profiles (\`profileTypeId\` = \`1\`): Uses \`defaultAPConfig\` with default port configurations
  - For RF profiles (\`profileTypeId\` = \`2\`): Uses \`defaulRFProfile\`
  - For switch profiles (\`profileTypeId\` = \`3\`): Uses \`defaultSwitchProfile\` with default port configs and random password
- \`isActive\`: Set to \`true\` (not returned in response)

**Required Fields:**
- \`profileName\`: Unique name for the profile
- \`description\`: Profile description
- \`orgId\`: Organization ID owning the profile
- \`profileTypeId\`: Profile type identifier
  - \`1\` = AP (Access Point) profile
  - \`2\` = RF (Radio Frequency) profile
  - \`3\` = Switch profile
- \`defaultProfile\`: Boolean indicating if this is the default profile for the organization

**Optional Fields:**
- \`profileConfiguration\`: Profile configuration object (auto-generated with defaults if omitted)
  - Structure varies by \`profileTypeId\`
- \`applyToOrg\`: Boolean to apply profile to entire organization

**Response:**
Returns the created profile object containing:
- \`profileId\`: Generated unique profile identifier
- \`profileName\`, \`description\`, \`profileConfiguration\`
- \`orgId\`, \`profileTypeId\`, \`defaultProfile\`, \`applyToOrg\`
- \`createdAt\`, \`updatedAt\`: Timestamps
- Excludes: \`isActive\`, \`venues\`, \`infrastructures\`, \`venueIdDelete\`, \`infrastructureIdDelete\`

**Behavior:**
- Validates profile configuration structure if provided
- Generates default port configurations based on infrastructure types in the system
- For switch profiles: Generates random 10-character password if using defaults
- Profile can be marked as default for the organization (\`defaultProfile\` = \`true\`)
- Sets response status to \`201 Created\`

**Error Responses:**
- **400**: Empty request body (\`EMPTY_BODY\`), duplicate radio bands (\`DUPLICATE_BANDS\`), or duplicate profile name (\`DUPLICATE_PROFILE_NAME\`)
- **403**: Organization validation failed (\`INVALID_ORGANIZATION\`) - user doesn't have access
- **500**: Internal server error during profile creation or validation`,
  })
  @tags("APIs")
  @authenticate({
    strategy: "auth0-jwt",
    options: {scopes: [PERMISSION.PROFILE.MANAGE]},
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

        Util.throwCustomError(
          403,
          ErrorMessage.INVALID_ORGANIZATION,
          ErrorCode.INVALID_ORGANIZATION
        );
      }

      if (profile.prfoileTypeId == 2) {
        const conf: any = profile.profileConfiguration.rfProfile;
        const validateRadio = await this.profileUtil.checkRadios(
          conf.radios,
          this.toString()
        );

        if (!validateRadio) {
          this.error(`Error: Duplicate Bands found in the request`);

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
            await this.profileUtil.defaultPortConfig(this.toString())
          ).AP;
        } else if (profile.profileTypeId == 2) {
          prfConfig = defaulRFProfile.profileConfiguration;
        } else if (profile.profileTypeId == 3) {
          prfConfig = defaultSwitchProfile.profileConfiguration;
          prfConfig.switchProfile["switchModels"] = (
            await this.profileUtil.defaultPortConfig(this.toString())
          ).Switch;

          prfConfig.switchProfile.services["random-password"].password = Util.getRandomString(10);
        }

        profile.profileConfiguration = prfConfig;
      }else{
        await this.profileUtil.validateRequestBody(profile.profileConfiguration, profile.profileTypeId, identId, this.toString());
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

  @get("/v1/profiles/infratype", {
    responses: {
      '200': {
        description: "Default infrastructure type configurations retrieved",
        content: {
          "application/json": {
            schema: {
              description: "Default AP and Switch Profile Configurations",
              type: "object",
              additionalProperties: false,
              properties: Util._objectWithoutProperties(infraTypeDataProperty, []),
            },
          },
        },
      },
      '500': {
        description: "Internal server error",
      },
    },
    summary: "Get default port configurations by infrastructure type",
    description: `Retrieves default port configuration templates for different infrastructure device types (access points and switches). Used when creating new profiles or resetting configurations to defaults.

**Key Validations:**
- None - this is a read-only lookup endpoint

**Response:**
Returns an object containing default port configurations grouped by infrastructure category:
- \`AP\`: Access point default configurations
  - Object mapping \`infraTypeId\` to default \`InfraModels\` configuration
  - Includes default port settings for each AP model type
- \`Switch\`: Switch default configurations
  - Object mapping \`infraTypeId\` to default \`switchModels\` configuration
  - Includes default ethernet and uplink port settings for each switch model

Each infrastructure type configuration includes:
- Port naming conventions
- Default VLAN settings
- Speed and duplex settings
- Enabled/disabled states
- Model-specific port counts and capabilities

**Behavior:**
- Queries \`InfraType\` table to build default configurations
- Generates port configs based on device capabilities (\`downlinkPort\`, \`uplinkPort\`, etc.)
- Configurations structured for direct use in profile creation
- Useful for UI forms showing default values or reset functionality

**Error Responses:**
- **500**: Internal server error during configuration generation`,
  })
  @tags("APIs")
  @authenticate({
    strategy: "auth0-jwt",
    options: {scopes: [PERMISSION.PROFILE.VIEW]},
  })
  async getDefaultApProfile(): Promise<any> {
    try {
      const identId = this.currentUser?.identityId;

      const response = await this.profileUtil.defaultPortConfig(this.toString());

      this.debug(`Getting Default AP Profile : ${JSON.stringify(response)}`);

      return response;
    } catch (e) {
      this.error(`Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }

  @get("/v1/profiles", {
    responses: {
      '200': {
        description: "Profile list retrieved successfully",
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
    summary: "Get paginated profile list with counts",
    description: `Retrieves a paginated, searchable, and filterable list of configuration profiles for an organization. Includes aggregate counts of associated infrastructure and venues for each profile.

**Key Validations:**
- Organization must exist and have \`isActive\` set to \`true\`
- User must have access rights to the organization (verified via \`verifyParent\`)

**Auto-populated Fields:**
- \`columns\`: Defaults to \`'Type, Description, Organization, Venue, Infrastructure'\` if not provided
- \`offset\`: Defaults to \`0\` if not provided
- \`limit\`: Defaults to \`25\` if not provided
- \`order\`: Defaults to \`'ASC'\` if invalid value provided
- \`orderBy\`: Defaults to \`'profileName'\` if invalid or incompatible with selected columns
  - Auto-corrects to default if column not included in \`columns\` parameter
- \`children\`: Defaults to \`false\` if not provided

**Query Parameters:**
- \`orgId\`: Organization ID to retrieve profiles for (required)
- \`offset\`: Pagination offset (starting record index)
- \`limit\`: Maximum number of records to return
- \`search\`: Search term for filtering profiles (case-insensitive)
  - Single quotes automatically escaped for SQL safety
  - Searches across profile name and description
- \`orgIds\`: Comma-separated list of organization IDs to filter by (optional)
- \`columns\`: Comma-separated list of column names to include
  - Valid values: \`Type\`, \`Description\`, \`Organization\`, \`Venue\`, \`Infrastructure\`
- \`order\`: Sort order (\`ASC\` or \`DESC\`)
- \`orderBy\`: Field name to sort by
  - Valid values: \`profileName\`, \`description\`, \`infraCount\`, \`venueCount\`, \`profileTypeId\`
  - Automatically validates against selected columns
- \`children\`: Include child organization profiles (\`true\`/\`false\`)
- \`profileType\`: Filter by profile type (e.g., \`AP\`, \`RF\`, \`SWITCH\`)
- \`defaultProfile\`: Filter to show only default profiles (\`true\`/\`false\`)

**Response:**
Returns an array of profile objects, each containing:
- \`profileId\`, \`profileName\`, \`description\`
- \`profileConfiguration\`: Full profile configuration object
- \`orgId\`, \`orgName\`: Organization details
- \`profileTypeId\`: Profile type (\`1\` = AP, \`2\` = RF, \`3\` = Switch)
- \`applyToOrg\`: Boolean indicating organization-wide application
- \`infraCount\`: Count of infrastructure items using this profile
- \`venueCount\`: Count of venues using this profile
- \`venueNames\`: Array of venue names where profile is applied
- \`createdAt\`, \`updatedAt\`: Timestamps
- Excludes: \`isActive\`, \`venues\`, \`infrastructures\`, \`defaultProfile\`, delete-related fields

Returns empty array \`[]\` if organization list calculation determines no profiles to fetch.

**Behavior:**
- Queries organization hierarchy to determine effective \`orglist\`
- Uses \`ProfileFlatGrid\` service for optimized data grid queries
- \`orderBy\` validation ensures requested sort field exists in selected columns
- Supports full-text search with SQL injection protection
- Returns paginated results with sorting and filtering applied

**Error Responses:**
- **404**: Organization not found (\`ORGANIZATION_NOT_FOUND\`) - organization doesn't exist or \`isActive\` is \`false\`
- **403**: Organization access denied - user doesn't have permission
- **500**: Internal server error during data retrieval`,
  })
  @tags("APIs")
  @authenticate({
    strategy: "auth0-jwt",
    options: {scopes: [PERMISSION.PROFILE.VIEW]},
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
    @param(profileColumnProperty) columns: string,
    @param(defaultProfileQueryProperty) defaultProfile: boolean,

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




      let orgRes: any = await this.infrastructureRepository.execute(`select org_id as "orgId", org_type_id as "orgTypeId", children from "Organization" where org_id = $1 and is_active = true`, [orgId])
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
      return this.profileFlatGrid.getProfiles({orgId, orglist, search, offset, limit, order, orderBy, profileType, columns,defaultProfile})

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
      this.error(`Error: `,e);
      Util.throwInternalError(e);
    }
  }

  @get("/v1/profiles/count", {
    responses: {
      '200': {
        description: "Profile counts retrieved successfully",
        content: {
          "application/json": {
            schema: {
              type: "object",
              properties: {
                rfProfileCount: {type: "integer", description: "Count of RF profiles"},
                apProfileCount: {type: "integer", description: "Count of AP profiles"},
                switchProfileCount: {type: "integer", description: "Count of switch profiles"},
              },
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
    summary: "Get profile counts by type for organization",
    description: `Retrieves aggregate counts of profiles grouped by type (AP, RF, Switch) for a specific organization and optionally filtered by venues. Useful for dashboard statistics without fetching full profile details.

**Key Validations:**
- Organization must be valid and accessible (verified via \`verifyParent\`)
- User must have access rights to the organization

**Auto-populated Fields:**
- \`children\`: Defaults to \`false\` if not provided

**Query Parameters:**
- \`orgId\`: Organization ID to retrieve profile counts for (required)
- \`search\`: Search term for filtering counted profiles (optional, case-insensitive)
  - Counts only include profiles matching search criteria
- \`orgIds\`: Comma-separated list of organization IDs to filter by (optional)
- \`venueIds\`: Comma-separated list of venue IDs to filter by (optional)
- \`venueId\`: Single venue ID to filter by (optional)
- \`children\`: Include child organization profiles in counts (\`true\`/\`false\`)

**Response:**
Returns an object with three count fields:
- \`rfProfileCount\`: Count of RF (Radio Frequency) profiles (\`profileTypeId\` = \`2\`)
- \`apProfileCount\`: Count of AP (Access Point) profiles (\`profileTypeId\` = \`1\`)
- \`switchProfileCount\`: Count of switch profiles (\`profileTypeId\` = \`3\`)

Counts include only active profiles (\`isActive\` = \`true\`) matching all filter criteria.

**Behavior:**
- Executes SQL query via \`getProfilesCount\` utility function
- Filters by organization hierarchy if \`orgIds\` or \`children\` specified
- Filters by venue associations if \`venueIds\` or \`venueId\` provided
- Applies search term filtering if provided
- More efficient than fetching full profile list when only counts are needed
- Useful for pagination metadata and dashboard widgets

**Error Responses:**
- **403**: Organization validation failed (\`INVALID_ORGANIZATION\`) - user doesn't have access
- **500**: Internal server error during count calculation`,
  })
  @tags("APIs")
  @authenticate({
    strategy: "auth0-jwt",
    options: {scopes: [PERMISSION.PROFILE.VIEW]},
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
      this.error(`Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }

  @get("/v1/profiles/{id}", {
    responses: {
      '200': {
        description: "Profile retrieved successfully with associations",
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
      },
      '404': {
        description: "Profile not found",
      },
      '403': {
        description: "Invalid organization or access denied",
      },
      '500': {
        description: "Internal server error",
      },
    },
    summary: "Get profile by ID with associated venues and infrastructure",
    description: `Retrieves a specific profile by ID including complete configuration, associated venues, and infrastructure items. Returns user-accessible venues only based on permission scope.

**Key Validations:**
- Profile must exist and have \`isActive\` set to \`true\`
- Organization must be valid and accessible (verified via \`verifyParent\`)
- User must have access rights to the profile's organization

**Path Parameters:**
- \`id\`: Profile ID (\`profileId\`) to retrieve

**Response:**
Returns a profile object containing:
- \`profileId\`, \`profileName\`, \`description\`
- \`profileConfiguration\`: Complete profile configuration object
  - Structure varies by \`profileTypeId\`
- \`orgId\`: Organization ID
- \`profileTypeId\`: Profile type (\`1\` = AP, \`2\` = RF, \`3\` = Switch)
- \`applyToOrg\`: Boolean indicating if profile applies to entire organization
  - \`true\` if profile attached to at least one venue
  - \`false\` if only attached to specific infrastructure items
- \`venues\`: Array of venue IDs where profile is applied
  - Filtered to only include venues user has permission to access
  - Excludes venues outside user's permission scope
- \`infrastructures\`: Array of infrastructure item IDs using this profile
  - Includes only active infrastructure (\`isActive\` = \`true\`, \`status\` not \`demo\`)
  - Filtered by profile type category (AP/Switch)
- \`createdAt\`, \`updatedAt\`: Timestamps
- Excludes: \`isActive\` field

**Behavior:**
- Determines profile type and builds appropriate field references
  - AP profile: Uses \`apProfileId\` field
  - RF profile: Uses \`rfProfileId\` field
  - Switch profile: Uses \`switchProfileId\` field
- Queries venues using profile-specific field based on \`profileTypeId\`
- Filters venues to user's allowed venue list (\`getVerifiedVenues\`)
- Queries infrastructure items matching profile type category
- \`applyToOrg\` flag set if any venues are attached to the profile

**Error Responses:**
- **404**: Profile not found (\`PROFILE_NOT_FOUND\`) - profile doesn't exist or \`isActive\` is \`false\`
- **403**: Organization validation failed (\`INVALID_ORGANIZATION\`) - user doesn't have access
- **500**: Internal server error during data retrieval`,
  })
  @tags("APIs")
  @authenticate({
    strategy: "auth0-jwt",
    options: {scopes: [PERMISSION.PROFILE.VIEW], checkForVenue: true},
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

          Util.throwCustomError(
            403,
            ErrorMessage.INVALID_ORGANIZATION,
            ErrorCode.INVALID_ORGANIZATION
          );
        }

        var venues: number[] = [];
        var infrastructures: number[] = [];
        var applyToOrg: boolean = false;
        const AP = await this.infraModelCache.getInfraTypes(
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
          const allowVenPlaceholders = allowVen.map((_: any, i: number) => `$${i + 3}`).join(',');
          venueList = await this.venueRepository.execute(
            `select array_agg(distinct venue_id) from public."Venue" where org_id = $1 and ${_profileType} = $2 and venue_id in (${allowVenPlaceholders}) and is_active = true`,
            [ap.orgId, id, ...allowVen]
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

  @put("/v1/profiles/{id}", {
    responses: {
      '200': {
        description: "Profile updated successfully",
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
      },
      '400': {
        description: "Empty body or validation failed",
      },
      '404': {
        description: "Profile not found",
      },
      '403': {
        description: "Invalid organization or access denied",
      },
      '500': {
        description: "Internal server error",
      },
    },
    summary: "Replace profile configuration and associations",
    description: `Completely replaces a profile's configuration and updates venue/infrastructure associations. Triggers profile re-application to affected devices and venues.

**Key Validations:**
- Request body must not be empty
- Profile must exist and have \`isActive\` set to \`true\`
- Organization must be valid and accessible (verified via \`verifyParent\`)
- User must have write access to the organization
- Profile configuration validated against profile type schema
- For RF profiles: No duplicate radio bands allowed
- Venues and infrastructure items validated for accessibility and compatibility
- Non-Shasta admins: Profile name and org ID cannot be changed

**Required Fields:**
- \`profileName\`: Profile name
- \`description\`: Profile description
- \`profileConfiguration\`: Complete profile configuration object
- \`orgId\`: Organization ID (must match existing for non-admins)
- \`applyToOrg\`: Apply to entire organization flag
- \`venues\`: Array of venue IDs to attach (can be empty)
- \`infrastructures\`: Array of infrastructure IDs to attach (can be empty)
- \`venueIdDelete\`: Array of venue IDs to detach (can be empty)
- \`infrastructureIdDelete\`: Array of infrastructure IDs to detach (can be empty)
- \`defaultProfile\`: Default profile flag

**Path Parameters:**
- \`id\`: Profile ID (\`profileId\`) to update

**Response:**
Returns the updated profile object with all fields.

**Behavior:**
- Validates and updates core profile fields (name, description, configuration)
- Merges venue/infrastructure attach and detach lists
- Detached items automatically assigned to organization's default profile
- Triggers CloudEvents for profile changes and venue updates
- Pushes updated configuration to affected infrastructure via \`assignProfile\`
- For AP profiles: Validates service configuration changes
- For RF profiles: Compares radio configuration for changes, calculates blocked radios
- For Switch profiles: Validates service configuration changes
- Updates both attached and detached infrastructure/venues
- Sends Kafka events for venue-level configuration updates

**Error Responses:**
- **400**: Empty request body (\`EMPTY_BODY\`) or validation failure
- **404**: Profile not found (\`PROFILE_NOT_FOUND\`)
- **403**: Organization invalid (\`INVALID_ORGANIZATION\`) or non-admin attempting to change restricted fields
- **500**: Internal server error during update process`,
  })
  @tags("APIs")
  @authenticate({
    strategy: "auth0-jwt",
    options: {scopes: [PERMISSION.PROFILE.MANAGE], checkForVenue: true},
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

        Util.throwCustomError(
          404,
          ErrorMessage.PROFILE_NOT_FOUND,
          ErrorCode.PROFILE_NOT_FOUND
        );
      } else {

        const profileValidation = await this.profileRepository.findOne({where: {profileName: profile.profileName, isActive:true, profileTypeId: ap.profileTypeId, orgId: ap.orgId}});

        if(profileValidation && profileValidation?.profileId != id){
          this.error(`Error: Duplicate Profile Name found in the request`);

            Util.throwCustomError(
              400,
              ErrorMessage.DUPLICATE_PROFILE_NAME,
              ErrorCode.DUPLICATE_PROFILE_NAME
            );
        }

        if (ap.orgId != profile.orgId) {
          this.error(`Error: Organizaiton cannot be updated`);

          Util.throwCustomError(
            403,
            ErrorMessage.INVALID_ORGANIZATION,
            ErrorCode.INVALID_ORGANIZATION
          );
        }


        // Validate profileConfiguration schema before proceeding
        if (!profile.profileConfiguration) {
          this.error(`Error: profileConfiguration is required`);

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

          Util.throwCustomError(
            403,
            ErrorMessage.INVALID_ORGANIZATION,
            ErrorCode.INVALID_ORGANIZATION
          );
        }

        if (profile.defaultProfile == false && ap.defaultProfile == true) {
          this.error(`Error: ${ErrorMessage.CHANGE_DEFAULT_PROFILE}`);

          Util.throwCustomError(
            403,
            ErrorMessage.CHANGE_DEFAULT_PROFILE,
            ErrorCode.CHANGE_DEFAULT_PROFILE
          );
        } else if (profile.defaultProfile == true && ap.defaultProfile == false) {
          await this.profileRepository.updateAll({defaultProfile: false}, {orgId: ap.orgId, profileTypeId: ap.profileTypeId, isActive: true})
        }

        // Validate profileConfiguration structure based on profileTypeId
        await this.profileUtil.validateProfileConfigurationStructure(profile.profileConfiguration, ap.profileTypeId, identId, this.toString());

        if (ap.profileTypeId === 1) {
          await this.profileUtil.validateAPModel(profile.profileConfiguration.apProfile.InfraModels, ap.profileConfiguration.apProfile.InfraModels, identId, this.toString());
        }

        var response = await this.updateProfileProcess(id, profile, ap, identId);

         response;
      }
    } catch (e) {
      this.error(`Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }

  @patch("/v1/profiles/{id}", {
    responses: {
      '200': {
        description: "Profile partially updated successfully",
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
      },
      '400': {
        description: "Empty body or validation failed",
      },
      '404': {
        description: "Profile not found",
      },
      '403': {
        description: "Invalid organization or access denied",
      },
      '500': {
        description: "Internal server error",
      },
    },
    summary: "Partially update profile configuration and associations",
    description: `Partially updates a profile by applying changes to specified fields only. Same functionality as PUT but typically used for incremental updates. Triggers profile re-application to affected devices.

**Key Validations:**
- Request body must not be empty
- Profile must exist and have \`isActive\` set to \`true\`
- Organization must be valid and accessible (verified via \`verifyParent\`)
- Profile configuration validated if provided
- For RF profiles: No duplicate radio bands allowed if \`profileConfiguration\` provided
- Venues and infrastructure validated if attachment/detachment lists provided
- Non-Shasta admins: Profile name and org ID cannot be changed

**Required Fields:**
All fields from PUT endpoint required, but implementation delegates to same \`updateProfileProcess\` method:
- \`profileName\`, \`description\`, \`profileConfiguration\`
- \`orgId\`, \`applyToOrg\`, \`defaultProfile\`
- \`venues\`, \`infrastructures\`, \`venueIdDelete\`, \`infrastructureIdDelete\`

**Path Parameters:**
- \`id\`: Profile ID (\`profileId\`) to update

**Response:**
Returns the updated profile object with all fields.

**Behavior:**
- Delegates to same \`updateProfileProcess\` method as PUT endpoint
- Validates only provided fields
- Updates profile database record with specified changes
- Re-assigns profile to attached venues and infrastructure
- Detached items assigned to organization's default profile
- Triggers CloudEvents for profile and venue changes
- Pushes configuration updates via Kafka to affected devices
- Handles service configuration changes for AP and Switch profiles
- Calculates blocked radios for RF profile changes

**Error Responses:**
- **400**: Empty request body (\`EMPTY_BODY\`) or validation failure
- **404**: Profile not found (\`PROFILE_NOT_FOUND\`)
- **403**: Organization invalid (\`INVALID_ORGANIZATION\`) or insufficient permissions
- **500**: Internal server error during update process`,
  })
  @tags("APIs")
  @authenticate({
    strategy: "auth0-jwt",
    options: {scopes: [PERMISSION.PROFILE.MANAGE], checkForVenue: true},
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
          await this.profileUtil.validateProfileConfiguration(profile.profileConfiguration, ap.profileTypeId, identId, this.toString());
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

        var newProfileConfiguration = await this.infraProcessUtil.mergeDeep(cloneConfiguration, profile.profileConfiguration, identId, this.toString());

        profile.profileConfiguration = newProfileConfiguration;

        if (ap.profileTypeId === 1) {
          await this.profileUtil.validateAPModel(profile.profileConfiguration.apProfile.InfraModels, ap.profileConfiguration.apProfile.InfraModels, identId, this.toString());
        }

        var response = await this.updateProfileProcess(id, profile, ap, identId);

         response;
      }
    } catch (e) {
      this.error(`Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }

  @del("/v1/profiles/{id}", {
    responses: {
      '204': {
        description: "Profile deleted successfully",
      },
      '404': {
        description: "Profile not found",
      },
      '403': {
        description: "Invalid organization, default profile deletion attempt, or access denied",
      },
      '500': {
        description: "Internal server error",
      },
    },
    summary: "Soft delete profile and reassign associations",
    description: `Soft deletes a profile by setting \`isActive\` to \`false\`. Automatically reassigns all associated infrastructure and venues to the organization's default profile of the same type.

**Key Validations:**
- Profile must exist and have \`isActive\` set to \`true\`
- Organization must be valid and accessible (verified via \`verifyParent\`)
- Profile must NOT be the default profile (\`defaultProfile\` = \`false\`)
  - Default profiles cannot be deleted
- Organization must have another default profile of same type to reassign infrastructure/venues

**Path Parameters:**
- \`id\`: Profile ID (\`profileId\`) to delete

**Behavior:**
- Validates profile exists and is not default
- Finds organization's default profile of the same \`profileTypeId\`
- Queries all infrastructure and venues currently using the profile
- Soft deletes profile (sets \`isActive\` = \`false\`, sets \`updatedAt\`)
- Reassigns all infrastructure items to default profile via \`assignProfile\`
- Pushes configuration updates to reassigned infrastructure
- Reassigns all venues to default profile
- Triggers CloudEvents for profile change and venue updates
- Sends Kafka messages for infrastructure configuration updates
- Returns \`204 No Content\` on success

**Error Responses:**
- **404**: Profile not found (\`PROFILE_NOT_FOUND\`) - profile doesn't exist or already \`isActive\` = \`false\`
- **403**: Organization invalid (\`INVALID_ORGANIZATION\`), attempting to delete default profile (\`DEFAULT_PROFILE_ERROR\`), or no default profile exists to reassign to (\`DEFAULT_PROFILE_ERROR\`)
- **500**: Internal server error during deletion or reassignment process`,
  })
  @tags("APIs")
  @authenticate({
    strategy: "auth0-jwt",
    options: {scopes: [PERMISSION.PROFILE.MANAGE]},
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
          this.cloudEventUtil.createVenueEvent(orgVenueEvent, operation, identId);
        }

        const res = await this.profileRepository.updateById(id, {
          isActive: false,
        });

        const AP = await this.infraModelCache.getInfraTypes(category);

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
          this.cloudEventUtil.profileChange(profileChange, identId);
        }

        this.infraProcessUtil.assignProfile(
          infras,
          venuesAttached,
          ap.orgId,
          false,
          def.profileId,
          ap.profileTypeId,
          AP,
          identId,
          this.toString()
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
      var venueQuery = `select array_agg(distinct venue_id) as venues from "Venue" where is_active = true and org_id = $1`;

      if (permissionId == orgId) {
        if (allVenues) {
          let venuesQuery: any = await this.venueRepository.execute(venueQuery, [orgId]);
          venueList = venuesQuery[0]?.venues;
        } else {
          venueList = this.orgUtil.allowedVenues(orgId);
        }
      } else {
        let venuesQuery: any = await this.venueRepository.execute(venueQuery, [orgId]);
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
