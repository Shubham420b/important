import {AuthenticationBindings, authenticate} from "@loopback/authentication";
import {inject} from "@loopback/core";
import {repository} from "@loopback/repository";
import {
  Response,
  RestBindings,
  SchemaObject,
  get,
  param,
  patch,
  put,
  requestBody,
  response,
  tags,
} from "@loopback/rest";
import _ from 'lodash';
import {CATEGORY_AP, CATEGORY_SWITCH, OPERATION_SWITCHPROFILE} from "../constants";
import {BaseLogger} from "../logging";
import {
  infraItemIdPathProperty,
  orgIdQueryProperty,
} from "../models";
import {inheritConfiguration} from '../models/approfile.constants';
import {inheritEthernetProperty, switchInheritProperty, switchInheritUplinkProperty} from '../models/switch-config.constants';
import {
  InfrastructureRepository,
  InheritRepository,
  ProfileRepository
} from "../repositories";
import {InfraFunctionService, InfraProcessingService, OrgUtility, ProfileService, SwitchConfigService} from "../services";
import {TipBindings, TipRestAPI} from '../components';

export class InheritController extends BaseLogger {
  constructor(
    @repository(InheritRepository)
    public inheritRepository: InheritRepository,
    @repository(InfrastructureRepository)
    public infrastructureRepository: InfrastructureRepository,
    @repository(ProfileRepository)
    public profileRepository: ProfileRepository,
    @inject("services.switchconfig-service")
    private switchConfigService: SwitchConfigService,
    @inject("services.infraprocessing-service") private infraProcessing: InfraProcessingService,
    @inject("services.function-service") private infraFunction: InfraFunctionService,
    @inject("services.org-service") private orgUtil: OrgUtility,
    @inject(RestBindings.Http.RESPONSE) protected response: Response,
    @inject(TipBindings.REST_API) public tipService: TipRestAPI,
    @inject("services.profile-service") private profileService: ProfileService,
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

  @put("/inherit/switch/{id}")
  @tags("APIs")
  @authenticate({
    strategy: "auth0-jwt",
    options: { scopes: [PERMISSION.INFRA.MANAGE], checkForVenue: true },
  })
  @response(204, {
    description: "Update Inherit Switch Configuration",
  })
  async create(
    @param(infraItemIdPathProperty) id: number,
    @requestBody({
      description: "Inherit Switch Configuration",
      content: {
        "application/json": {
          schema: {
            title: "InheritSwitchConfiguration",
            description: "Inherit Switch Configuration",
            type: "object",
            additionalProperties: false,
            required: ["configuration", "orgId"],
            properties: Util._objectWithProperties(switchInheritProperty, [
              "configuration",
              "orgId"
            ]) as SchemaObject,
          },
        },
      },
    })
    config: any
  ): Promise<any> {
    const identId = this.currentUser?.identityId;
    try {
      this.info(
        `Request Body switch config: ${JSON.stringify(
          config
        )} and infraItemId : ${id}`
      );

      const data = await Promise.all([
        this.infrastructureRepository.findOne({
          where: { infraItemId: id, isActive: true, orgId: config.orgId, enabled: true },
        }),
        this.inheritRepository.findOne({
          where: { infraItemId: id },
        })
      ])

      if (!data[0]) {
        this.error(
          `infraItemId: ${id} Error: ${ErrorMessage.INFRASTRUCTURE_NOT_FOUND}`
        );
        this.response.status(404);
        Util.throwCustomError(
          404,
          ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
          ErrorCode.INFRASTRUCTURE_NOT_FOUND
        );
      }

      if (!data[1]) {
        this.error(
          `infraItemId: ${id} Error: ${ErrorMessage.INHERIT_MISSING}`
        );
        this.response.status(404);
        Util.throwCustomError(
          404,
          ErrorMessage.INHERIT_MISSING,
          ErrorCode.INHERIT_MISSING
        );
      }

      const validateOrg = await this.orgUtil.verifyParent(
        config.orgId, true
      );
      this.orgUtil.verifyVenueLevel({
        venueId: data[0]?.venueId,
        sessionId: config.orgId,
      });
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


      const switchTypes = await global.infraTypeCache.getInfraTypes(
        CATEGORY_SWITCH
      );

      if (!switchTypes.includes(data[0]?.infraTypeId)) {
        this.error(
          `infraItemId: ${id} Error: ${ErrorMessage.SWITCH_OPERATION}`
        );
        this.response.status(403);
        Util.throwCustomError(
          403,
          ErrorMessage.SWITCH_OPERATION,
          ErrorCode.SWITCH_OPERATION
        );
      }

      const typeData = await global.infraTypeCache.get(
        data[0]?.infraTypeId
      );

      if (
        Object.keys(config.configuration.portsConfiguration).length !=
        typeData.lanPort + typeData.uplinkPort
      ) {
        this.error(
          `infraItemId: ${id} Error: ${ErrorMessage.SWITCH_PORT_MISMATCH}`
        );
        this.response.status(403);
        Util.throwCustomError(
          403,
          ErrorMessage.SWITCH_PORT_MISMATCH,
          ErrorCode.SWITCH_PORT_MISMATCH
        );
      }

      await this.switchConfigService.validateUplinkPorts(data[0]?.macAddress, data[0]?.orgId, config.configuration.portsConfiguration, identId);

      await this.profileService.normalizePortConfig(config.configuration.portsConfiguration, true);

      const verify = await this.switchConfigService.verifyConfiguration(
        config.configuration.portsConfiguration,
        typeData?.lanPort,
        typeData?.ports["Uplink"],
        identId,
        data[0]?.macAddress,
        inheritEthernetProperty,
        switchInheritUplinkProperty
      );

      if (!verify) {
        this.error(
          `infraItemId: ${id} Error: ${ErrorMessage.SWITCH_VALIDATION}`
        );
        this.response.status(403);
        Util.throwCustomError(
          403,
          ErrorMessage.SWITCH_VALIDATION,
          ErrorCode.SWITCH_VALIDATION
        );
      }


      await this.inheritRepository.updateById(
        data[1]?.inheritId,
        { inheritConfiguration: config.configuration }
      );

      const profileData: any = await this.profileRepository.findOne({
        where: {
          profileId: data[0]?.switchProfileId,
          isActive: true,
        },
      });

      if (!profileData) {
        this.error(`profileId: ${data[0]?.switchProfileId} Error: No Profile ${data[0]?.switchProfileId} found`);
        this.response.status(404);
        Util.throwCustomError(
          404,
          ErrorMessage.PROFILE_NOT_FOUND,
          ErrorCode.PROFILE_NOT_FOUND
        );
      }

      const prfConfig =
        profileData?.profileConfiguration.switchProfile.switchModels[
          typeData.infraTypeId
        ];

      prfConfig["services"] =
        profileData?.profileConfiguration.switchProfile.services;

      const res = await this.switchConfigService.inheritBuilder(
        data[0],
        prfConfig,
        typeData,
        identId
      );

      var infra = JSON.parse(JSON.stringify(data[0]));
      infra.operation = OPERATION_SWITCHPROFILE;
      infra.configuration = res;

      if(infra?.customConfig==false) {
        this.infraFunction.batchPushInfraConfiguration(
          [infra],
          identId
        );
      }
    } catch (e) {
      this.error(`Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }

  @patch("/inherit/switch/{id}")
  @tags("APIs")
  @authenticate({
    strategy: "auth0-jwt",
    options: { scopes: [PERMISSION.INFRA.MANAGE], checkForVenue: true },
  })
  @response(204, {
    description: "Update Inherit Switch Configuration",
  })
  async updateById(
    @param(infraItemIdPathProperty) id: number,
    @requestBody({
      description: "Inherit Switch Configuration",
      content: {
        "application/json": {
          schema: {
            title: "InheritSwitchConfiguration",
            description: "Inherit Switch Configuration",
            type: "object",
            additionalProperties: false,
            required: ["configuration", "orgId"],
            properties: Util._objectWithProperties(switchInheritProperty, [
              "configuration",
              "orgId"
            ]) as SchemaObject,
          },
        },
      },
    })
    config: any
  ): Promise<any> {
    const identId = this.currentUser?.identityId;
    try {
      this.info(
        `Request Body switch config: ${JSON.stringify(
          config
        )} and infraItemId : ${id}`
      );

      const data = await Promise.all([
        this.infrastructureRepository.findOne({
          where: { infraItemId: id, isActive: true, orgId: config.orgId, enabled: true },
        }),
        this.inheritRepository.findOne({
          where: { infraItemId: id },
        })
      ])

      if (!data[0]) {
        this.error(
          `infraItemId: ${id} Error: ${ErrorMessage.INFRASTRUCTURE_NOT_FOUND}`
        );
        this.response.status(404);
        Util.throwCustomError(
          404,
          ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
          ErrorCode.INFRASTRUCTURE_NOT_FOUND
        );
      }

      if (!data[1]) {
        this.error(
          `infraItemId: ${id} Error: ${ErrorMessage.INHERIT_MISSING}`
        );
        this.response.status(404);
        Util.throwCustomError(
          404,
          ErrorMessage.INHERIT_MISSING,
          ErrorCode.INHERIT_MISSING
        );
      }

      const validateOrg = await this.orgUtil.verifyParent(
        config.orgId, true
      );
      this.orgUtil.verifyVenueLevel({
        venueId: data[0]?.venueId,
        sessionId: config.orgId,
      });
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


      const switchTypes = await global.infraTypeCache.getInfraTypes(
        CATEGORY_SWITCH
      );

      if (!switchTypes.includes(data[0]?.infraTypeId)) {
        this.error(
          `infraItemId: ${id} Error: ${ErrorMessage.SWITCH_OPERATION}`
        );
        this.response.status(403);
        Util.throwCustomError(
          403,
          ErrorMessage.SWITCH_OPERATION,
          ErrorCode.SWITCH_OPERATION
        );
      }


      const typeData = await global.infraTypeCache.get(
        data[0]?.infraTypeId
      );

      let deepInheritConfig = _.cloneDeep(data[1]?.inheritConfiguration);

      let mergedConfig = this.infraProcessing.mergeDeep(deepInheritConfig, config.configuration, identId);

      if (
        Object.keys(mergedConfig.portsConfiguration).length !=
        typeData.lanPort + typeData.uplinkPort
      ) {
        this.error(
          `infraItemId: ${id} Error: ${ErrorMessage.SWITCH_PORT_MISMATCH}`
        );
        this.response.status(403);
        Util.throwCustomError(
          403,
          ErrorMessage.SWITCH_PORT_MISMATCH,
          ErrorCode.SWITCH_PORT_MISMATCH
        );
      }

      await this.switchConfigService.validateUplinkPorts(data[0]?.macAddress, data[0]?.orgId, mergedConfig.portsConfiguration, identId);

      await this.profileService.normalizePortConfig(mergedConfig.portsConfiguration, true);

      const verify = await this.switchConfigService.verifyConfiguration(
        mergedConfig.portsConfiguration,
        typeData?.lanPort,
        typeData?.ports["Uplink"],
        identId,
        data[0]?.macAddress,
        inheritEthernetProperty,
        switchInheritUplinkProperty
      );

      if (!verify) {
        this.error(
          `infraItemId: ${id} Error: ${ErrorMessage.SWITCH_VALIDATION}`
        );
        this.response.status(403);
        Util.throwCustomError(
          403,
          ErrorMessage.SWITCH_VALIDATION,
          ErrorCode.SWITCH_VALIDATION
        );
      }

      await this.inheritRepository.updateById(
        data[1]?.inheritId,
        { inheritConfiguration: mergedConfig }
      );

      const profileData: any = await this.profileRepository.findOne({
        where: {
          profileId: data[0]?.switchProfileId,
          isActive: true,
        },
      });

      if (!profileData) {
        this.error(`profileId: ${data[0]?.switchProfileId} Error: No Profile ${data[0]?.switchProfileId} found`);
        this.response.status(404);
        Util.throwCustomError(
          404,
          ErrorMessage.PROFILE_NOT_FOUND,
          ErrorCode.PROFILE_NOT_FOUND
        );
      }

      const prfConfig =
        profileData?.profileConfiguration.switchProfile.switchModels[
          typeData.infraTypeId
        ];

      prfConfig["services"] =
        profileData?.profileConfiguration.switchProfile.services;

      const res = await this.switchConfigService.inheritBuilder(
        data[0],
        prfConfig,
        typeData,
        identId
      );

      var infra = JSON.parse(JSON.stringify(data[0]));
      infra.operation = OPERATION_SWITCHPROFILE;
      infra.configuration = res;

      if(infra?.customConfig==false) {
        this.infraFunction.batchPushInfraConfiguration(
          [infra],
          identId
        );
      }
    } catch (e) {
      this.error(`Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }

  @get("/inherit/switch/{id}")
  @tags("APIs")
  @authenticate({
    strategy: "auth0-jwt",
    options: { scopes: [PERMISSION.INFRA.VIEW], checkForVenue: true },
  })
  @response(204, {
    description: "Get Switch Configuration",
    content: {
      "application/json": {
        schema: {
          title: "InheritSwitchConfiguration",
          description: "Inherit Switch Configuration",
          type: "object",
          additionalProperties: false,
          required: ["configuration"],
          properties: {
            ...Util._objectWithProperties(switchInheritProperty, [
              "configuration",
            ]),
            switchProfileId: { type: "number" },
            profileName: { type: "string" },
          } as SchemaObject,
        },
      },
    },
  })
  async getSwitchConfig(
    @param(infraItemIdPathProperty) id: number,
    @param(orgIdQueryProperty) orgId: number
  ): Promise<any> {
    const identId = this.currentUser?.identityId;
    try {
      this.info(`Params => infraItemId : ${id} orgId: ${orgId}`);

      const data = await Promise.all([
        this.infrastructureRepository.findOne({
          where: { infraItemId: id, isActive: true, orgId: orgId },
        }),
        this.inheritRepository.findOne({
          where: { infraItemId: id },
        })
      ])

      if (!data[1]) {
        this.error(`infraItemId: ${id} Error: ${ErrorMessage.INHERIT_MISSING}`);
        this.response.status(404);
        Util.throwCustomError(
          404,
          ErrorMessage.INHERIT_MISSING,
          ErrorCode.INHERIT_MISSING
        );
      }

      if (!data[0]) {
        this.error(
          `infraItemId: ${id} Error: ${ErrorMessage.INFRASTRUCTURE_NOT_FOUND}`
        );
        this.response.status(404);
        Util.throwCustomError(
          404,
          ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
          ErrorCode.INFRASTRUCTURE_NOT_FOUND
        );
      }
      const validateOrg = await this.orgUtil.verifyParent(
        orgId
      );
      this.orgUtil.verifyVenueLevel({
        venueId: data[0]?.venueId,
        sessionId: orgId,
      });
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
      const switchTypes = await global.infraTypeCache.getInfraTypes(
        CATEGORY_SWITCH
      );

      if (!switchTypes.includes(data[0]?.infraTypeId)) {
        this.error(
          `infraItemId: ${id} Error: ${ErrorMessage.SWITCH_OPERATION}`
        );
        this.response.status(404);
        Util.throwCustomError(
          403,
          ErrorMessage.SWITCH_OPERATION,
          ErrorCode.SWITCH_OPERATION
        );
      }

      const profileData: any = await this.profileRepository.findOne({
        where: {
          profileId: data[0]?.switchProfileId,
          isActive: true,
        },
      });

      if (!profileData) {
        this.error(`profileId: ${data[0]?.switchProfileId} Error: No Profile ${data[0]?.switchProfileId} found`);
        this.response.status(404);
        Util.throwCustomError(
          404,
          ErrorMessage.PROFILE_NOT_FOUND,
          ErrorCode.PROFILE_NOT_FOUND
        );
      }

      let typeId: any = data[0]?.infraTypeId;

      const prfConfig =
        profileData?.profileConfiguration.switchProfile.switchModels[typeId];

      const randomPassword =
        profileData?.profileConfiguration.switchProfile.services[
          "random-password"
        ]?.password;

      var buildConf = await this.switchConfigService.mergeConfiguration(
        data[1]?.inheritConfiguration,
        prfConfig,
        identId
      );

      var response:any = {
        configuration: buildConf,
        switchProfileId: profileData?.profileId,
        profileName: profileData?.profileName,
      };

      if(this.currentUser.isMSPAdmin || this.currentUser.isShastaAdmin){
        response.ssh = profileData?.profileConfiguration?.switchProfile?.services?.ssh;
        response.randomPassword = profileData?.profileConfiguration?.switchProfile?.services?.["random-password"]?.enable;
      }

      return response;
    } catch (e) {
      this.error(`Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }

  @get("/inherit/ap/{id}")
  @tags("APIs")
  @authenticate({
    strategy: "auth0-jwt",
    options: { scopes: [PERMISSION.INFRA.VIEW], checkForVenue: true },
  })
  @response(200, {
    title: "APInheritConfiguration",
    description: "Inherit Configuration for an Access Point",
    content: {
      "application/json": {
        schema: {
          type: "object",
          properties: {
            inheritConfiguration,
            rfProfileId: { type: "integer" },
            apProfileId: { type: "integer" },
            rfProfileName: { type: "string" },
            apProfileName: { type: "string" },
            lanPort: { type: "integer" },
          },
        },
      },
    },
  })
  async findAPofInfra(
    @param(infraItemIdPathProperty) id: number,
    @param(orgIdQueryProperty) orgId: number
  ): Promise<any> {
    const identId = this.currentUser?.identityId;

    try {
      this.info(`Params => infrastructure id: ${id} orgId: ${orgId}`);

      const AP = await global.infraTypeCache.getInfraTypes(CATEGORY_AP);

      const data = await Promise.all([
        this.infrastructureRepository.findOne({
          where: {
            infraItemId: id,
            isActive: true,
            orgId: orgId
          },
        }),
        this.inheritRepository.findOne({
          where: { infraItemId: id },
        })
      ]);

      if (!data[0]) {
        this.error(`Error: No Infra ${id} found`);
        this.response.status(404);
        Util.throwCustomError(
          404,
          ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
          ErrorCode.INFRASTRUCTURE_NOT_FOUND
        );
      }

      if (!data[1]) {
        this.error(
          `infraItemId: ${id} Error: ${ErrorMessage.INHERIT_MISSING}`
        );
        this.response.status(404);
        Util.throwCustomError(
          404,
          ErrorMessage.INHERIT_MISSING,
          ErrorCode.INHERIT_MISSING
        );
      }

      if (!AP.includes(data[0]?.infraTypeId)) {
        this.error(
          `infraItemId: ${id} Error: ${ErrorMessage.AP_OPERATION}`
        );
        this.response.status(404);
        Util.throwCustomError(
          403,
          ErrorMessage.AP_OPERATION,
          ErrorCode.AP_OPERATION
        );
      }

      const events = await Promise.all([
        global.infraTypeCache.get(data[0]?.infraTypeId),
        this.orgUtil.verifyParent(orgId),
        this.profileRepository.findOne({where: {profileId: data[0]?.apProfileId, isActive:true, orgId: orgId}}),
        this.profileRepository.findOne({where: {profileId: data[0]?.rfProfileId, isActive:true, orgId: orgId}})
      ]);

      this.debug(`ValidateOrg result: ${events[1]}`);

      if (!events[1]) {
        this.error(`Error: ${ErrorMessage.INVALID_ORGANIZATION}`);
        this.response.status(403);
        Util.throwCustomError(
          403,
          ErrorMessage.INVALID_ORGANIZATION,
          ErrorCode.INVALID_ORGANIZATION
        );
      }

      if (!events[0]) {
        this.error(`Error: ${ErrorMessage.INFRATYPE_NOT_FOUND}`);
        this.response.status(404);
        Util.throwCustomError(
          404,
          ErrorMessage.INFRATYPE_NOT_FOUND,
          ErrorCode.INFRATYPE_NOT_FOUND
        );
      }

      if (!events[2]) {
        this.error(`profileId: ${data[0]?.apProfileId} Error: No Profile ${data[0]?.apProfileId} found`);
        this.response.status(404);
        Util.throwCustomError(
          404,
          ErrorMessage.PROFILE_NOT_FOUND,
          ErrorCode.PROFILE_NOT_FOUND
        );
      }

      if (!events[3]) {
        this.error(`profileId: ${data[0]?.rfProfileId} Error: No Profile ${data[0]?.rfProfileId} found`);
        this.response.status(404);
        Util.throwCustomError(
          404,
          ErrorMessage.PROFILE_NOT_FOUND,
          ErrorCode.PROFILE_NOT_FOUND
        );
      }

      this.orgUtil.verifyVenueLevel({
        venueId: data[0]?.venueId,
        sessionId: orgId,
      });

      var apProfileData: any = events[2]
      var infraProfileType: any = data[0]?.infraTypeId

      const mergedConfig = await this.profileService.mergeAPProfile(data[1]?.inheritConfiguration, apProfileData.profileConfiguration.apProfile.InfraModels[infraProfileType])

      let response = JSON.parse(JSON.stringify(data[1]));
      response.inheritConfiguration = mergedConfig;
      response.rfProfileId = data[0]?.rfProfileId;
      response.apProfileId = data[0]?.apProfileId;
      response.apProfileName = events[2]?.profileName;
      response.rfProfileName = events[3]?.profileName;
      response.lanPort = events[0]?.lanPort;

      if(this.currentUser.isMSPAdmin || this.currentUser.isShastaAdmin){
        response.ssh = Object.keys(apProfileData?.profileConfiguration?.apProfile?.services?.ssh || {}).length > 0;
        response.randomPassword = apProfileData?.profileConfiguration?.apProfile?.services?.["random-password"];
      }

      return response;
    } catch (e) {
      this.error(`Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }

  @put("/inherit/ap/{id}")
  @tags("APIs")
  @authenticate({
    strategy: "auth0-jwt",
    options: { scopes: [PERMISSION.PROFILE.MANAGE], checkForVenue: true },
  })
  @response(204, {
    description: "Inherit Updated for an Infrastructure"
  })
  async updateAPofInfra(
    @param(infraItemIdPathProperty) id: number,
    @requestBody({
      description: "Inherit for an Access Point",
      content: {
        "application/json": {
          schema: {
            title: "APInheritConfiguration",
            description: "Inherit for an Access Point",
            type: "object",
            additionalProperties: false,
            required: ["configuration", "orgId"],
            properties: {
              orgId: {type: "integer", minimum: 1},
              configuration: inheritConfiguration,
            },
          },
        },
      },
    })
    apProfile: any
  ): Promise<any> {
    const identId = this.currentUser?.identityId;

    try {
      this.info(`Params => infrastructure id: ${id} Request Body : ${JSON.stringify(apProfile)}`);

      const AP = await global.infraTypeCache.getInfraTypes(CATEGORY_AP);

      const data = await Promise.all([
        this.infrastructureRepository.findOne({
          where: {
            infraItemId: id,
            isActive: true,
            status: { nin: ["demo"] },
            orgId: apProfile.orgId,
            enabled: true
          },
        }),
        this.inheritRepository.findOne({
          where: { infraItemId: id },
        })
      ]);

      if (!data[0]) {
        this.error(`Error: No Infra ${id} found`);
        this.response.status(404);
        Util.throwCustomError(
          404,
          ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
          ErrorCode.INFRASTRUCTURE_NOT_FOUND
        );
      }

      if (!data[1]) {
        this.error(
          `infraItemId: ${id} Error: ${ErrorMessage.INHERIT_MISSING}`
        );
        this.response.status(404);
        Util.throwCustomError(
          404,
          ErrorMessage.INHERIT_MISSING,
          ErrorCode.INHERIT_MISSING
        );
      }

      if (!AP.includes(data[0]?.infraTypeId)) {
        this.error(
          `infraItemId: ${id} Error: ${ErrorMessage.AP_OPERATION}`
        );
        this.response.status(404);
        Util.throwCustomError(
          403,
          ErrorMessage.AP_OPERATION,
          ErrorCode.AP_OPERATION
        );
      }


      const validateOrg = await this.orgUtil.verifyParent(apProfile.orgId, true)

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

      this.orgUtil.verifyVenueLevel({
        venueId: data[0]?.venueId,
        sessionId: data[0]?.orgId,
      });

      // Validate port configuration
      const typeData = await global.infraTypeCache.get(data[0]?.infraTypeId);
      let verification = await this.profileService.verifyPortConfig(apProfile.configuration?.Ports, typeData);

      if (!verification) {
        this.error(`Error: ${ErrorMessage.INVALID_PORT_CONFIG}`);
        this.response.status(403);
        Util.throwCustomError(
          403,
          ErrorMessage.INVALID_PORT_CONFIG,
          ErrorCode.INVALID_PORT_CONFIG
        );
      }

      this.profileService.validateModelVlanConfig(apProfile.configuration, data[0]?.infraTypeId);

      await this.inheritRepository.updateById(data[1]?.inheritId, {inheritConfiguration: apProfile.configuration});


      var infraList: any = [data[0]?.infraItemId];


      if(data[0]?.customConfig==false) {
        this.infraProcessing.assignProfile(
          infraList,
          [],
          data[0]?.orgId,
          false,
          data[0]?.apProfileId,
          1,
          AP,
          identId
        );
      }

      return;

    } catch (e) {
      this.error(`Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }

  @patch("/inherit/ap/{id}")
  @tags("APIs")
  @authenticate({
    strategy: "auth0-jwt",
    options: { scopes: [PERMISSION.PROFILE.MANAGE], checkForVenue: true },
  })
  @response(204, {
    description: "Inherit Updated for an Infrastructure"
  })
  async updatePartialAP(
    @param(infraItemIdPathProperty) id: number,
    @requestBody({
      description: "Inherit for an Access Point",
      content: {
        "application/json": {
          schema: {
            title: "APInheritConfiguration",
            description: "Inherit for an Access Point",
            type: "object",
            additionalProperties: false,
            required: ["configuration", "orgId"],
            properties: {
              orgId: {type: "integer", minimum: 1},
              configuration: inheritConfiguration
            },
          },
        },
      },
    })
    apProfile: any
  ): Promise<any> {
    const identId = this.currentUser?.identityId;

    try {
      this.info(`Params => infrastructure id: ${id} Request Body : ${JSON.stringify(apProfile)}`);

      const AP = await global.infraTypeCache.getInfraTypes(CATEGORY_AP);

      const data = await Promise.all([
        this.infrastructureRepository.findOne({
          where: {
            infraItemId: id,
            isActive: true,
            status: { nin: ["demo"] },
            orgId: apProfile.orgId,
            enabled: true
          },
        }),
        this.inheritRepository.findOne({
          where: { infraItemId: id },
        })
      ]);

      if (!data[0]) {
        this.error(`Error: No Infra ${id} found`);
        this.response.status(404);
        Util.throwCustomError(
          404,
          ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
          ErrorCode.INFRASTRUCTURE_NOT_FOUND
        );
      }

      if (!data[1]) {
        this.error(
          `infraItemId: ${id} Error: ${ErrorMessage.INHERIT_MISSING}`
        );
        this.response.status(404);
        Util.throwCustomError(
          404,
          ErrorMessage.INHERIT_MISSING,
          ErrorCode.INHERIT_MISSING
        );
      }

      if (!AP.includes(data[0]?.infraTypeId)) {
        this.error(
          `infraItemId: ${id} Error: ${ErrorMessage.AP_OPERATION}`
        );
        this.response.status(404);
        Util.throwCustomError(
          403,
          ErrorMessage.AP_OPERATION,
          ErrorCode.AP_OPERATION
        );
      }


      const validateOrg = await this.orgUtil.verifyParent(apProfile.orgId, true)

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

      this.orgUtil.verifyVenueLevel({
        venueId: data[0]?.venueId,
        sessionId: data[0]?.orgId,
      });

      const typeData = await global.infraTypeCache.get(
        data[0]?.infraTypeId
      );

      if(apProfile.configuration?.Ports?.length > 0){
        if (typeData.lanPort < apProfile.configuration?.Ports.length) {
          this.error(`Error: ${ErrorMessage.REQUIRED_PARAMETERS}`);
          this.response.status(403);
          Util.throwCustomError(
            403,
            ErrorMessage.REQUIRED_PARAMETERS,
            ErrorCode.REQUIRED_PARAMETERS
          );
        }

        let verification = await this.profileService.verifyPortConfig(apProfile.configuration?.Ports, typeData);

        if (!verification) {
          this.error(`Error: ${ErrorMessage.INVALID_PORT_CONFIG}`);
          this.response.status(403);
          Util.throwCustomError(
            403,
            ErrorMessage.INVALID_PORT_CONFIG,
            ErrorCode.INVALID_PORT_CONFIG
          );
        }

      }

      let deepInheritConfig = _.cloneDeep(data[1]?.inheritConfiguration);

      let mergedConfig = this.infraProcessing.mergeDeep(deepInheritConfig, apProfile.configuration, identId);

      this.profileService.validateModelVlanConfig(mergedConfig, data[0]?.infraTypeId);

      await this.inheritRepository.updateById(data[1]?.inheritId, {inheritConfiguration: mergedConfig});


      var infraList: any = [data[0]?.infraItemId];


      if(data[0]?.customConfig==false) {
        this.infraProcessing.assignProfile(
          infraList,
          [],
          data[0]?.orgId,
          false,
          data[0]?.apProfileId,
          1,
          AP,
          identId
        );
      }

      return mergedConfig;

    } catch (e) {
      this.error(`Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }
}
