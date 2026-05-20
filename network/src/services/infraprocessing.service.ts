import { BindingScope, inject, injectable } from "@loopback/core";
import { repository } from "@loopback/repository";
import PromisePool from "@supercharge/promise-pool/dist";
import { CATEGORY_ALL, CATEGORY_AP, CATEGORY_SWITCH, OPERATION_APPROFILE, OPERATION_NETWORK, OPERATION_RFPROFILE, OPERATION_SWITCHPROFILE, STATUS_DEMO } from "../constants";
import { BaseLogger } from "../logging";
import {
  AttachedNetworkRepository,
  InfraNetworkRepository,
  InfrastructureRepository,
  InheritRepository,
  ProfileRepository,
  VenueRepository,
} from "../repositories";
import { NetworkService } from "./network.service";
import { ProfileService } from "./profile.service";
import {SwitchConfigService} from './switchconfig.service';
import {APConfigService} from './apconfig.service';
import _ from "lodash";
import {EntityBindings } from '../components/entity/keys';

import { EntityHandler} from '../components/entity';

import {InfraFunctionService} from '.';

const UNIQUEKEYS:any = {
  "radios": "band",
  "Ports": "name"
}

const EMPTY_OBJECTS = ["ssh", "log", "http", "ieee8021x"]
@injectable({ scope: BindingScope.TRANSIENT })
export class InfraProcessingService extends BaseLogger {
  constructor(
    @repository(InfrastructureRepository)
    public infrastructureRepository: InfrastructureRepository,
    @repository(InheritRepository)
    public inheritRepository: InheritRepository,
    @repository(AttachedNetworkRepository)
    public attachedNetworkRepository: AttachedNetworkRepository,
    @repository(InfraNetworkRepository)
    public infraNetworkRepository: InfraNetworkRepository,
    @repository(VenueRepository)
    public venueRepository: VenueRepository,
    @repository(ProfileRepository)
    public profileRepository: ProfileRepository,
    @inject(EntityBindings.ENTITY_HANDLER) private entityHandler: EntityHandler,
    @inject("services.switchconfig-service") private switchConfigService: SwitchConfigService,
    @inject("services.apconfig-service") public apConfig: APConfigService,
    @inject("services.network-service") private networkService: NetworkService,
    @inject("services.profile-service") private profileService: ProfileService,
    @inject("services.function-service") private infraFunction: InfraFunctionService
  ) {
    super({
      method: "infraprocessing",
      identifier: "infraProcessing",
      url: "URL//"
    });
  }

  getOrgList(params: {orgId: number, children: number[], orgTypeId: number, orgIds: string, includeChildren: boolean}): {orglist: number[], proceed: boolean} {
    const {orgId, children, orgTypeId, orgIds, includeChildren} = params;
    let _children = children;
    if (orgTypeId != CONSTANT.LEVEL_TYPE.BUSINESS.ID && (!includeChildren || !children.length)) {
      return {proceed: false, orglist: []};
    }
    if ([CONSTANT.LEVEL_TYPE.BUSINESS.ID, CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID].includes(orgTypeId))
      _children = includeChildren ? [orgId, ..._children] : [orgId];

    let orglist = Util.toArray(orgIds);
    if (!orglist?.length)
      return {orglist: _children, proceed: _children?.length > 0};
    const org_set: Set<number> = new Set(_children);
    orglist = Array.from(new Set(orglist.filter((it: number) => org_set.has(it))));
    return {orglist, proceed: orglist?.length > 0}
  }

  mapEntriesToString = (entries: any) => {
    return Array.from(entries, ([k, v]) => `${k}: ${v}, `).join("") + "\n";
  };

  mergeDeep(target:any, source:any, identityId: any) {
    try {

      this.info(`mergeDeep: user:${identityId} target: ${JSON.stringify(target)} source: ${JSON.stringify(source)}`)

      for (const key in source) {
        if (source[key] === null) {
          // Remove the key if explicitly set to null in the source
          if (key in target) {
              delete target[key];
          }
        } else if (Array.isArray(source[key])) {

          if (source[key].length === 0) {
            // Replace the target's array with the empty array from the source
            target[key] = [];
            continue;
          }

            if (!target[key]) {
                target[key] = [...source[key]]; // Copy array if it doesn’t exist in target
            } else {

              source[key].forEach((sourceItem:any) => {
                  if (sourceItem[UNIQUEKEYS[key]]) {
                      const targetItemIndex = target[key].findIndex(
                          (targetItem:any) => targetItem[UNIQUEKEYS[key]] === sourceItem[UNIQUEKEYS[key]]
                      );
                      if (targetItemIndex !== -1) {

                          // If matching item found, merge deeply
                          this.mergeDeep(target[key][targetItemIndex], sourceItem, identityId);

                      } else {

                          // If no match, add the new item
                          // target[key].push(sourceItem);
                      }
                  } else {
                      // Handle arrays without unique identifiers by replacing directly
                      target[key] = [...source[key]];
                  }
              });
            }
        }else if (
            source[key] && typeof source[key] === "object" &&
            !Array.isArray(source[key]) && typeof target[key] === "object"
        ) {

          if (Object.keys(source[key]).length === 0 && EMPTY_OBJECTS.includes(key)) {
            target[key] = source[key];
            continue;
          }

          if (!target[key]) target[key] = {}; // Create nested object if it doesn’t exist
          this.mergeDeep(target[key], source[key], identityId); // Recursively merge objects

        } else {
          target[key] = source[key]; // Assign new value for non-object or changed-type fields
        }
      }

      this.info(`mergeDeep: user:${identityId} merged configuration: ${JSON.stringify(target)}`)
      return target;

    } catch (err) {
      this.error(
        `mergeDeep: user:${identityId} Error while merging configuration :  ${Util.stringifyError(err)}`
      );
      throw err;
    }
  }

  async updateInfrastructureProfile(
    infraObjs: any,
    infraMap: any,
    configMap: any,
    profileTypeId: number,
    category: string,
    identityId: string
  ) {
    try {

      this.info(`updateInfrastructureProfile: user:${identityId} infrastructures: ${JSON.stringify(infraObjs)}
        profileTypeId: ${profileTypeId} category: ${category}`)

      var batchProcessInfras = [] as any;

      if (
        !infraObjs ||
        (infraObjs && Array.isArray(infraObjs) && !infraObjs.length)
      ) {
        return;
      }

      this.info(
        `/updateInfrastructureProfile -- user:${identityId} InfraMap: ${this.mapEntriesToString(
          infraMap
        )}`
      );
      infraObjs.sort((a: any, b: any) => b.infraItemId - a.infraItemId);
      await PromisePool.withConcurrency(10)
        .for(infraObjs)
        .process(async (infraItem: any) => {
          try {

            const configType: string = infraMap.get(infraItem.infraItemId);
            if (!configType) {
              return;
            }
            const newConfiguration: any = configMap.get(configType);
            if (!newConfiguration) {
              return;
            }

            var newConf: any = JSON.parse(JSON.stringify(newConfiguration));
            let infras = JSON.parse(JSON.stringify(infraItem));
            var config = {} as any;

            if (profileTypeId == 1) {

              let otherProfile:any = await this.profileRepository.findOne({where: {profileId: infraItem.rfProfileId, isActive: true}})

              let rfProfileData = await this.profileService.buildRfConfig(infraItem, otherProfile?.profileConfiguration.rfProfile);

              let apProfileData = await this.profileService.buildApConfig(infraItem, newConf);

              config = await this.apConfig.infraConfigBuilder(infraItem, apProfileData, rfProfileData,identityId);
              infras.operation = OPERATION_APPROFILE;
              this.info(
                `/updateInfrastructureProfile -- user:${identityId} New Configuration: ${JSON.stringify(config)}`
              );
            } else if (profileTypeId == 2) {

              let otherProfile:any = await this.profileRepository.findOne({where: {profileId: infraItem.apProfileId, isActive: true}})

              let rfProfileData = await this.profileService.buildRfConfig(infraItem, newConf);

              let apProfileData = await this.profileService.buildApConfig(infraItem,otherProfile?.profileConfiguration.apProfile);

              config = await this.apConfig.infraConfigBuilder(infraItem, apProfileData, rfProfileData,identityId);
              infras.operation = OPERATION_RFPROFILE;
              this.info(
                `/updateInfrastructureProfile -- user:${identityId} New Configuration: ${JSON.stringify(config)}`
              );
            } else if (profileTypeId == 3) {
              var typeData = await global.infraTypeCache.get(
                infraItem.infraTypeId
              );
              var prfConf = newConf.switchModels[infraItem.infraTypeId];
              prfConf["services"] = newConf.services;
              config = await this.switchConfigService.inheritBuilder(
                infraItem,
                prfConf,
                typeData,
                identityId
              );
              infras.operation = OPERATION_SWITCHPROFILE;
            }

            await this.infrastructureRepository.updateById(
              infraItem.infraItemId,
              {
                configuration: config,
              }
            );

            infras.configuration = config;
            batchProcessInfras.push(infras);
          } catch (e) {
            this.error(
              `updateInfrastructureProfile: [macAddress:${
                infraItem.macAddress
              }] Error while creating the configuration :  ${Util.stringifyError(
                e
              )}`
            );
            return "";
          }
        });

      await this.infraFunction.batchPushInfraConfiguration(
        batchProcessInfras,
        identityId
      );
    } catch (err) {
      this.error(
        `updateInfrastructureProfile: user:${identityId} Error while updating profile information :  ${Util.stringifyError(err)}`
      );
    }
  }

  async updateInfrastructureConfiguration(
    infrastructures: any,
    operation: any,
    category: string,
    identityId: string
  ) {

    try {

      this.info(`updateInfrastructureConfiguration: user:${identityId} infrastructures: ${JSON.stringify(infrastructures)}
      operation: ${operation} category: ${category}`)

      var batchProcessInfras = [] as any;

      if (
        !infrastructures ||
        (infrastructures && Array.isArray(infrastructures) && !infrastructures.length)
      ) {
        return;
      }

      const uniqueSet = new Set(infrastructures.map((infra:any) => JSON.stringify(infra)));
      infrastructures = Array.from(uniqueSet).map((infra:any) => JSON.parse(infra));

      infrastructures.sort((a: any, b: any) => b.infraItemId - a.infraItemId);
      await PromisePool.withConcurrency(10)
        .for(infrastructures)
        .process(async (infraItem: any) => {
          try {

            let infras = _.cloneDeep(infraItem);
            let config = {} as any;

            if(category == CATEGORY_AP){

              let profiles:any = await Promise.all([
                this.profileRepository.findOne({where: {profileId: infraItem.apProfileId, isActive:true}}),
                this.profileRepository.findOne({where: {profileId: infraItem.rfProfileId, isActive:true}})
              ])

              let apProfileData = await this.profileService.buildApConfig(infraItem,profiles[0]?.profileConfiguration.apProfile);

              let rfProfileData = await this.profileService.buildRfConfig(infraItem, profiles[1]?.profileConfiguration.rfProfile);

              config = await this.apConfig.infraConfigBuilder(infraItem, apProfileData, rfProfileData,identityId);
            }else{

              let profile:any = await this.profileRepository.findOne({where: {profileId: infraItem.switchProfileId, isActive:true}})

              var typeData = await global.infraTypeCache.get(
                infraItem.infraTypeId
              );
              var prfConf = profile.profileConfiguration.switchProfile.switchModels[infraItem.infraTypeId];
              prfConf["services"] = profile.profileConfiguration.switchProfile.services;
              config = await this.switchConfigService.inheritBuilder(
                infraItem,
                prfConf,
                typeData,
                identityId
              );
            }


            await this.infrastructureRepository.updateById(
              infraItem.infraItemId,
              {
                configuration: config,
              }
            );

            infras.configuration = config;
            infras.operation = operation;
            batchProcessInfras.push(infras);
          } catch (e) {
            this.error(
              `updateInfrastructureConfiguration: [macAddress:${
                infraItem.macAddress
              }] Error while creating the configuration :  ${Util.stringifyError(
                e
              )}`
            );
            return "";
          }
        });

      await this.infraFunction.batchPushInfraConfiguration(
        batchProcessInfras,
        identityId
      );
    } catch (err) {
      this.error(
        `updateInfrastructureConfiguration: user:${identityId} Error while updating network information :  ${Util.stringifyError(err)}`
      );
    }
  }

  async assignProfile(
    infrastructures: number[],
    venues: number[],
    orgId: any,
    applyToOrg: boolean,
    profileId:any,
    profileTypeId: any,
    affectedAPs: any,
    identityId: string
  ) {

    try {

      this.info(`assignProfile: user:${identityId} infrastructures: ${JSON.stringify(infrastructures)} venues: ${JSON.stringify(venues)}
      profileId: ${profileId} profileTypeId: ${profileTypeId} orgId: ${orgId} applyToOrg: ${applyToOrg}
      affectedAPs: ${JSON.stringify(affectedAPs)}`)

      let operation = OPERATION_APPROFILE;
      let category = profileTypeId == 3 ? CATEGORY_SWITCH : CATEGORY_AP;
      var profileObj = {} as any;

      if(profileTypeId == 1){
        operation = OPERATION_APPROFILE;
        profileObj = {
          apProfileId: profileId
        }
      }else if(profileTypeId == 2){
        operation = OPERATION_RFPROFILE;
        profileObj = {
          rfProfileId: profileId
        }
      }else if(profileTypeId == 3){
        operation = OPERATION_SWITCHPROFILE;
        profileObj = {
          switchProfileId: profileId
        }
      }

      let infras = [] as any;

      if(applyToOrg){

        let updateAssociation = await Promise.all([
          this.venueRepository.updateAll({...profileObj},{isActive: true, orgId: orgId}),
          this.infrastructureRepository.updateAll({...profileObj},{isActive: true, orgId: orgId, infraTypeId: {inq: affectedAPs}}),
          this.profileRepository.updateAll(
            { applyToOrg: false },
            {
              orgId: orgId,
              isActive: true,
              profileId: { nin: [profileId] },
              profileTypeId: profileTypeId,
            }
          ),
        ])

        infras = await this.infrastructureRepository.find({
          where: {
            orgId: orgId,
            isActive: true,
            infraTypeId: {inq: affectedAPs},
            status : {nin : [STATUS_DEMO]},
            enabled:true,
            customConfig: false
          }
        })
      }else{

        let updateAssociation = await Promise.all([
          this.venueRepository.updateAll({...profileObj},{venueId: {inq:venues}, isActive: true, orgId: orgId}),
          this.infrastructureRepository.updateAll(
            {...profileObj},
            {
              infraItemId: {inq:infrastructures},
              isActive: true,
              orgId: orgId,
              infraTypeId: {inq: affectedAPs}
            }
          )
        ])

        if(venues.length || infrastructures.length){
          await this.profileRepository.updateAll(
            { applyToOrg: false },
            {
              orgId: orgId,
              isActive: true,
              profileTypeId: profileTypeId,
            }
          )
        }


        infras = await this.infrastructureRepository.find({
          where: {
            infraItemId: {inq:infrastructures},
            isActive: true,
            infraTypeId: {inq: affectedAPs},
            status : {nin : [STATUS_DEMO]},
            enabled:true,
            customConfig: false
          }
        })

      }



      this.info(`assignProfile: user:${identityId} infrastructure response: ${JSON.stringify(infras)}`)

      this.updateInfrastructureConfiguration(infras, operation, category, identityId);

    } catch (err) {
      this.error(
        `assignProfile: user:${identityId} Error while assigning profile :  ${Util.stringifyError(err)}`
      );
    }
  }

  async createValidationNetwork(
    infraData: any,
    networkId:any,
    identityId: string
  ) {

    try {

      this.info(`createValidationNetwork: user:${identityId} infraData: ${JSON.stringify(infraData)} networkId: ${networkId}`)

      let response = await this.networkService.createInfraNetworks([infraData.infraItemId], networkId, identityId);

      this.info(`createValidationNetwork: user:${identityId} infrastructure response: ${JSON.stringify(response)}`)

      let profiles:any = await Promise.all([
        this.profileRepository.findOne({where: {profileId: infraData.apProfileId, isActive:true}}),
        this.profileRepository.findOne({where: {profileId: infraData.rfProfileId, isActive:true}})
      ])

      let profileData = await Promise.all([
        this.profileService.buildApConfig(infraData, profiles[0]?.profileConfiguration.apProfile),
        this.profileService.buildRfConfig(infraData, profiles[1]?.profileConfiguration.rfProfile)
      ])

      let finalConfiguration = await this.apConfig.infraConfigBuilder(infraData, profileData[0], profileData[1] ,identityId);

      const venueData = await this.venueRepository.findOne({where: {venueId: infraData.venueId, isActive: true, orgId: infraData.orgId}});

      infraData.siteId = venueData?.siteId;
      infraData.configuration = finalConfiguration;

      this.info(`createValidationNetwork: [macAddress:${infraData.macAddress}] Validation Network: Final Configuration: ${JSON.stringify(finalConfiguration)}`)

      const options = {
        callback: (response: any, options: any) => {
          this.infraFunction.smartRetryCallback(response,{
            infrastructure: infraData,
            lastUpdated: new Date(),
            identityId: identityId
          })
        }
      }

      infraData.identityId = identityId;

      const res = await this.entityHandler.createConfiguration(infraData, options);

      if (res.error) {

        this.info(`createValidationNetwork: [macAddress:${infraData.macAddress}] Validation Network failed`)
        return false;

      } else {
        this.info(`createValidationNetwork: [macAddress:${infraData.macAddress}] Validation Network Successfully pushed`)
        await this.infrastructureRepository.updateById(
          infraData.infraItemId,
          {
            configuration: finalConfiguration,
          }
        );
        return true;
      }

    } catch (err) {
      this.error(
        `createValidationNetwork: user:${identityId} Error while creating validation network information :  ${Util.stringifyError(err)}`
      );
    }
  }

  async createNetworkProcess(
    infrastructures: number[],
    venues: number[],
    networkId:any,
    identityId: string
  ) {

    try {

      this.info(`createNetworkProcess: user:${identityId} infrastructures: ${JSON.stringify(infrastructures)} venues: ${JSON.stringify(venues)} networkId: ${networkId}`)

      const AP = await global.infraTypeCache.getInfraTypes(CATEGORY_AP);

      let response = await Promise.all([
        this.networkService.createInfraNetworks(infrastructures, networkId, identityId),
        this.networkService.createVenueNetworks(venues, networkId, identityId),
        this.infrastructureRepository.find({where: {venueId: {inq:venues}, isActive: true, enabled:true, customConfig: false, infraTypeId: {inq: AP}, status : {nin : [STATUS_DEMO]}}}),
        this.infrastructureRepository.find({where: {infraItemId: {inq:infrastructures}, enabled:true, isActive: true, customConfig: false, infraTypeId: {inq: AP}, status : {nin : [STATUS_DEMO]}}})
      ])

      this.info(`createNetworkProcess: user:${identityId} infrastructure response: ${JSON.stringify(response[0])} venue response: ${JSON.stringify(response[1])}`)

      let infrasToProcess = [...response[2], ...response[3]];

      this.info(`createNetworkProcess: user:${identityId} infrastructures process: ${JSON.stringify(infrasToProcess)}`)

      this.updateInfrastructureConfiguration(infrasToProcess, OPERATION_NETWORK, CATEGORY_AP, identityId);

    } catch (err) {
      this.error(
        `createNetworkProcess: user:${identityId} Error while creating network information :  ${Util.stringifyError(err)}`
      );
    }
  }

  async updateNetworkProcess(
    infrastructures: any,
    venues:any,
    identityId: string
  ) {

    try {

      this.info(`updateNetworkProcess: user:${identityId} infrastructures: ${JSON.stringify(infrastructures)} venues: ${JSON.stringify(venues)}`)

      const AP = await global.infraTypeCache.getInfraTypes(CATEGORY_AP);

      let response = await Promise.all([
        this.infrastructureRepository.find({where: {venueId: {inq:venues}, enabled:true, customConfig: false, isActive: true, infraTypeId: {inq: AP}, status : {nin : [STATUS_DEMO]}}}),
        this.infrastructureRepository.find({where: {infraItemId: {inq:infrastructures}, enabled:true, customConfig: false, isActive: true, infraTypeId: {inq: AP}, status : {nin : [STATUS_DEMO]}}})
      ])

      let infrasToProcess = [...response[0],...response[1]];

      this.info(`updateNetworkProcess: user:${identityId} infrastructures process: ${JSON.stringify(infrasToProcess)}`)

      this.updateInfrastructureConfiguration(infrasToProcess, OPERATION_NETWORK, CATEGORY_AP, identityId);

    } catch (err) {
      this.error(
        `updateNetworkProcess: user:${identityId} Error while updating network information :  ${Util.stringifyError(err)}`
      );
    }
  }

  async deleteNetworkProcess(
    infrastructures: any,
    venues:any,
    networkId:number,
    identityId: string
  ) {

    try {

      this.info(`deleteNetworkProcess: user:${identityId} infrastructures: ${JSON.stringify(infrastructures)} venues: ${JSON.stringify(venues)} networkId: ${networkId}`)

      const AP = await global.infraTypeCache.getInfraTypes(CATEGORY_AP);

      let response = await Promise.all([
        this.networkService.deleteInfraNetworks(infrastructures, networkId, identityId),
        this.networkService.deleteVenueNetworks(venues, networkId, identityId),
        this.infrastructureRepository.find({where: {venueId: {inq:venues}, enabled:true, customConfig: false, isActive: true, infraTypeId: {inq: AP}, status : {nin : [STATUS_DEMO]}}}),
        this.infrastructureRepository.find({where: {infraItemId: {inq:infrastructures}, enabled:true, customConfig: false, isActive: true, infraTypeId: {inq: AP}, status : {nin : [STATUS_DEMO]}}})
      ])

      this.info(`deleteNetworkProcess: user:${identityId} infrastructure response: ${JSON.stringify(response[0])} venue response: ${JSON.stringify(response[1])}`)

      let infrasToProcess = [...response[2], ...response[3]];

      this.info(`deleteNetworkProcess: user:${identityId} infrastructures process: ${JSON.stringify(infrasToProcess)}`)

      this.updateInfrastructureConfiguration(infrasToProcess, OPERATION_NETWORK, CATEGORY_AP, identityId);

    } catch (err) {
      this.error(
        `deleteNetworkProcess: user:${identityId} Error while deleting network information :  ${Util.stringifyError(err)}`
      );
    }
  }

  async buildState(
    association: any,
    venueId: any,
    isNetwork: boolean,
    identityId: string
  ) {

    try {

      this.info(`buildState: user:${identityId} venueId:${venueId} isNetwork: ${isNetwork} association: ${JSON.stringify(association)}`)

      if(association.venue[venueId].inheritance){
        return;
      }


      let allChild = true;
      let allInfra = true;
      let anyInfra = false;
      let anyChild = false;

      for(let infraIndex = 0; infraIndex < association.venue[venueId].infrastructure.length ; infraIndex++){

        let infraId = association.venue[venueId].infrastructure[infraIndex];

        if(association.venue[venueId].applied && isNetwork){
          association.infrastructure[infraId] = 2;
        }

        if(association.infrastructure[infraId]) anyInfra = true;

        if(!association.infrastructure[infraId]){
          allInfra = false;
        }

      }

      for(let childIndex = 0; childIndex < association.venue[venueId].allChildren.length ; childIndex++){

        let childId = association.venue[venueId].allChildren[childIndex];

        await this.buildState(association, childId, isNetwork, identityId);

        if(association.venue[childId].inheritance) anyChild = true;

        if(!association.venue[childId].applied){
          allChild = false;
        }

      }

      if(association.venue[venueId].allChildren.length == 0 && association.venue[venueId].applied){
        anyChild = true;
        allChild = true;
      }

      if(association.venue[venueId].infrastructure.length == 0 && association.venue[venueId].applied){
        anyInfra = true;
        allInfra = true;
      }

      if(allChild && allInfra && association.venue[venueId].applied){
        association.venue[venueId].inheritance = 2;
      }

      if((anyChild || anyInfra) && (!association.venue[venueId].inheritance)){
        association.venue[venueId].inheritance = 1;
      }

      this.info(`buildState: user:${identityId} venueId:${venueId} final association : ${JSON.stringify(association)}`)

      return association;
    } catch (err) {
      this.error(
        `buildState: user:${identityId} venueId:${venueId} Error while fetching association information :  ${Util.stringifyError(err)}`
      );
    }
  }

  async buildAssociation(
    association: any,
    infraObjs: any,
    venueObjs:any,
    isNetwork: boolean,
    identityId: string
  ) {

    try {

      this.info(`buildAssociation: user:${identityId} infraObjs: ${JSON.stringify(infraObjs)} venueObjs: ${JSON.stringify(venueObjs)}`)

      await PromisePool.withConcurrency(10)
        .for(infraObjs)
        .process(async (infranet: any) => {
          try {

            association.infrastructure[infranet.infraItemId] = 2;


          } catch (e) {
            this.error(
              `getAssociationData: [infraItemId:${
                infranet.infraItemId
              }] Error while fetching network association:  ${Util.stringifyError(
                e
              )}`
            );
            return "";
          }
        });


      await PromisePool.withConcurrency(10)
        .for(venueObjs)
        .process(async (venuenet: any) => {
          try {

            association.venue[venuenet.venueId].applied = true;


          } catch (e) {
            this.error(
              `getAssociationData: [venueId:${
                venuenet.venueId
              }] Error while fetching network association:  ${Util.stringifyError(
                e
              )}`
            );
            return "";
          }
        });


      for(let parentIndex in association.venue){

        await this.buildState(association, parentIndex, isNetwork, identityId);

      }

      this.info(`buildAssociation: user:${identityId} final association : ${JSON.stringify(association)}`)

      return association;

    } catch (err) {
      this.error(
        `buildAssociation: user:${identityId} Error while fetching association information :  ${Util.stringifyError(err)}`
      );
    }
  }

  async profileAssociation(
    association: any,
    infrastructures: any,
    venues:any,
    profileId:number,
    profileTypeId: number,
    identityId: string
  ) {

    try {

      this.info(`profileAssociation: user:${identityId} infrastructures: ${JSON.stringify(infrastructures)} venues: ${JSON.stringify(venues)}
      profileId: ${profileId} profileTypeId: ${profileTypeId} association: ${JSON.stringify(association)}`)

      var profileObj = {} as any;

      if(profileTypeId == 1){

        profileObj = {
          apProfileId : profileId
        }

      } else if(profileTypeId == 2){

        profileObj = {
          rfProfileId : profileId
        }

      }else if(profileTypeId == 3){

        profileObj = {
          switchProfileId : profileId
        }

      }

      const nets = await Promise.all([
        this.infrastructureRepository.find({where: {...profileObj, infraItemId: {inq:infrastructures}, isActive: true}}),
        this.venueRepository.find({where: {...profileObj, venueId: {inq:venues}, isActive: true}})
      ])


      var response = await this.buildAssociation(association, nets[0], nets[1], false, identityId);


      this.info(`profileAssociation: user:${identityId} final association for profileId ${profileId} is : ${JSON.stringify(response)}`);

      return response;

    } catch (err) {
      this.error(
        `profileAssociation: user:${identityId} Error while fetching profile association information :  ${Util.stringifyError(err)}`
      );
    }
  }

  async networkAssociation(
    association: any,
    infrastructures: any,
    venues:any,
    networkId:number,
    identityId: string
  ) {

    try {

      this.info(`networkAssociation: user:${identityId} infrastructures: ${JSON.stringify(infrastructures)} venues: ${JSON.stringify(venues)}
      networkId: ${networkId} association: ${JSON.stringify(association)}`)

      const nets = await Promise.all([
        this.infraNetworkRepository.find({where: {networkId: networkId, infraItemId: {inq:infrastructures}}}),
        this.attachedNetworkRepository.find({where: {networkId: networkId, venueId: {inq:venues}}})
      ])

      var response = await this.buildAssociation(association, nets[0], nets[1], true, identityId);

      this.info(`profileAssociation: user:${identityId} final association for networkId ${networkId} is : ${JSON.stringify(response)}`)

      return response;

    } catch (err) {
      this.error(
        `networkAssociation: user:${identityId} Error while fetching network association information :  ${Util.stringifyError(err)}`
      );
    }
  }

  async getAssociationData(
    orgId: number,
    profileId:number,
    profileTypeId:number,
    networkId:number,
    identityId: string
  ) {

    try {

      this.info(`getAssociationData: user:${identityId} orgId: ${orgId} profileId: ${profileId} profileTypeId: ${profileTypeId} networkId: ${networkId}`)

      var res = {
        infrastructure:{},
        venue:{}
      } as any

      var infraAssoc = {} as any;
      var venueAssoc = {} as any;
      var venueParentMap = {} as any;
      var venueInfraMap = {} as any;
      var infraList = [] as any;
      var venueList = [] as any;
      const AP = await global.infraTypeCache.getInfraTypes( profileTypeId == 3 ? CATEGORY_SWITCH : (profileTypeId == 0 ? CATEGORY_ALL: CATEGORY_AP));

      var orgData = await Promise.all([
        this.infrastructureRepository.find({where: {orgId: orgId, isActive:true, infraTypeId: {inq: AP}}}),
        this.venueRepository.find({where: {orgId: orgId, isActive:true}})
      ])

      if(orgData[0].length){

        await PromisePool.withConcurrency(10)
        .for(orgData[0])
        .process(async (infra: any) => {
          try {

            infraAssoc[infra.infraItemId] = 0;

            if(venueInfraMap[infra.venueId]){
              venueInfraMap[infra.venueId].push(infra.infraItemId);
            }else{
              venueInfraMap[infra.venueId] = [infra.infraItemId]
            }

            infraList.push(infra.infraItemId);

          } catch (e) {
            this.error(
              `getAssociationData: [macAddress:${
                infra.macAddress
              }] Error while fetching association:  ${Util.stringifyError(
                e
              )}`
            );
            return "";
          }
        });

      }

      if(orgData[1].length){

        await PromisePool.withConcurrency(10)
        .for(orgData[1])
        .process(async (venue: any) => {
          try {

            if(venue.parentVenueId){
              if(venueParentMap[venue.parentVenueId]){
                venueParentMap[venue.parentVenueId].push(venue.venueId);
              }else{
                venueParentMap[venue.parentVenueId] = [venue.venueId];
              }
            }

            venueList.push(venue.venueId);

          } catch (e) {
            this.error(
              `getAssociationData: [venueId:${
                venue.venueId
              }] Error while fetching association:  ${Util.stringifyError(
                e
              )}`
            );
            return "";
          }
        });


        await PromisePool.withConcurrency(10)
        .for(orgData[1])
        .process(async (venue: any) => {
          try {

            venueAssoc[venue.venueId] = {
              "applied": false,
              "inheritance": 0,
              "allChildren": venue.children,
              "children": venueParentMap[venue.venueId] ? venueParentMap[venue.venueId] : [],
              "infrastructure": venueInfraMap[venue.venueId] ? venueInfraMap[venue.venueId] : []
            }

          } catch (e) {
            this.error(
              `getAssociationData: [venueId:${
                venue.venueId
              }] Error while fetching association:  ${Util.stringifyError(
                e
              )}`
            );
            return "";
          }
        });

      }

      res.infrastructure = infraAssoc;
      res.venue = venueAssoc;

      if(networkId){
        res = await this.networkAssociation(res, infraList, venueList, networkId, identityId)
      }else if(profileId){
        res = await this.profileAssociation(res, infraList, venueList, profileId, profileTypeId, identityId)
      }

      this.info(`getAssociationData: user:${identityId} orgId: ${orgId} association data: ${JSON.stringify(res)}`);

      return res;


    } catch (err) {
      this.error(
        `getAssociationData: user:${identityId} Error while fetching association information for orgId: ${orgId} :  ${Util.stringifyError(err)}`
      );
    }
  }
}
