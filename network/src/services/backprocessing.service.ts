import { BindingScope, inject, injectable } from "@loopback/core";
import { repository } from "@loopback/repository";
import PromisePool from "@supercharge/promise-pool/dist";
import { CATEGORY_AP, CATEGORY_SWITCH, OPERATION_GOLDEN } from "../constants";
import { BaseLogger } from "../logging";
import {
  AttachedNetworkRepository,
  InfraNetworkRepository,
  InfrastructureRepository,
  InheritRepository,
  ProfileRepository,
  VenueRepository,
} from "../repositories";
import { ProfileService } from "./profile.service";
import {SwitchConfigService} from './switchconfig.service';
import _ from "lodash";
import {APConfigService} from './apconfig.service';
import {NUMBER_OF_SSID} from '../global';
import {CloudEventService} from './cloudevent.service';
import {TipBindings, TipRestAPI} from '../components';
import {InfraFunctionService, InfraProcessingService} from '.';

@injectable({ scope: BindingScope.TRANSIENT })
export class BackProcessingService extends BaseLogger {
  constructor(
    @repository(InfrastructureRepository)
    public infrastructureRepository: InfrastructureRepository,
    @repository(InheritRepository)
    public inheritRepository: InheritRepository,
    @repository(VenueRepository)
    public venueRepository: VenueRepository,
    @repository(ProfileRepository)
    public profileRepository: ProfileRepository,
    @repository(InfraNetworkRepository)
        public infraNetworkRepository: InfraNetworkRepository,
    @inject("services.switchconfig-service")
    private switchConfigService: SwitchConfigService,
    @inject(TipBindings.REST_API) public tipService: TipRestAPI,
    @inject("services.function-service") private infraFunction: InfraFunctionService,
    @inject("services.apconfig-service") public apConfig: APConfigService,
    @inject("services.cloudevent-service") private cloudEvent: CloudEventService,
    @inject("services.profile-service") private profileService: ProfileService
  ) {
    super({
      method: "backprocessing",
      identifier: "backProcessing",
      url: "URL//"
    });
  }

  async assignParentNetworks(venueId: any, parentIdArray: any, identityId: any){
    try {
      this.info(
        `assignParentNetworks: [${identityId}] venueId : ${venueId} parentIdArray: ${JSON.stringify(parentIdArray)}`
      );

      if (!parentIdArray || (Array.isArray(parentIdArray) && !parentIdArray.length)) {
        return;
      }

      const getNetworks = `select * from public."Network" network inner join (select * from public."AttachedNetwork" where venueid in (${parentIdArray.join()})) att on network.network_id = att.networkid and network.is_active=true order by network.created_at ASC limit ${NUMBER_OF_SSID}`;

      var networks:any = await this.infrastructureRepository.execute(getNetworks)

      this.info(
        `assignParentNetworks: [${identityId}] venueId : ${venueId} parent network list: ${JSON.stringify(networks)}`
      );

      if (!networks || (Array.isArray(networks) && !networks.length)) {
        return;
      }

      networks = networks.map((net:any) => net.networkid);
      let networkSet = new Set(networks);
      networks = Array.from(networkSet);

      const insertQuery = `insert into public."AttachedNetwork" (networkid,venueid) values ${networks.map((id: any) => `(${id},${venueId})`).join()};`;

      const res = await this.venueRepository.execute(insertQuery);

      this.info(
        `assignParentNetworks: [${identityId}] venueId : ${venueId} parent network response: ${JSON.stringify(res)}`
      );

      return res;


    } catch (err) {
      this.error(
        `assignParentNetworks: [${identityId}] venueId : ${venueId} error : ${Util.stringifyError(err)}`
      );
    }
  }

  async getProfileForVenue(profileTypeId: any, orgId: any, identityId: any){
    try {
      this.info(
        `getProfileForVenue: [${identityId}] orgId: ${orgId} profileTypeId: ${profileTypeId}`
      );

      var _where = {
        orgId: orgId,
        isActive: true,
        profileTypeId: profileTypeId
      }

      const profs = await Promise.all([
        this.profileRepository.findOne({
          where: {
            ..._where,
            applyToOrg: true,
          }
        }),
        this.profileRepository.findOne({
          where: {
            ..._where,
            defaultProfile: true,
          }
        })
      ])


      if(profs[0]?.profileId){
        return profs[0].profileId;
      }

      return profs[1]?.profileId;


    } catch (err) {
      this.error(
        `getProfileForVenue: [${identityId}] orgId : ${orgId} error : ${Util.stringifyError(err)}`
      );
    }
  }

  async getParentProfiles(parentVenueId: any, orgId: any, identityId: any){
    try {
      this.info(
        `assignParentNetworks: [${identityId}] parentVenueId : ${parentVenueId} orgId: ${orgId}`
      );

      let profiles:any = {
        apProfileId:0,
        rfProfileId:0,
        switchProfileId: 0
      }

      if(parentVenueId){

        let parentVenue = await this.venueRepository.findOne({where: {venueId: parentVenueId, isActive: true, orgId: orgId}})

        this.info(
          `assignParentNetworks: [${identityId}] parentVenueId : ${parentVenueId} venueData: ${JSON.stringify(parentVenue)}`
        );

        if(parentVenue?.apProfileId){
          profiles.apProfileId = parentVenue.apProfileId
        }else{
          profiles.apProfileId = await this.getProfileForVenue(1, orgId, identityId);
        }

        if(parentVenue?.rfProfileId){
          profiles.rfProfileId = parentVenue.rfProfileId
        }else{
          profiles.rfProfileId = await this.getProfileForVenue(2, orgId, identityId);
        }

        if(parentVenue?.switchProfileId){
          profiles.switchProfileId = parentVenue.switchProfileId
        }else{
          profiles.switchProfileId = await this.getProfileForVenue(3, orgId, identityId);
        }


      }else{

        profiles.apProfileId = await this.getProfileForVenue(1, orgId, identityId);
        profiles.rfProfileId = await this.getProfileForVenue(2, orgId, identityId);
        profiles.switchProfileId = await this.getProfileForVenue(3, orgId, identityId);

      }

      return profiles;

    } catch (err) {
      this.error(
        `assignParentNetworks: [${identityId}] parentVenueId : ${parentVenueId} error : ${Util.stringifyError(err)}`
      );
    }
  }

  async inheritDataCreator(infraData:any,infraCategory:any, identityId:any){
    try {
      this.info(
        `inheritDataCreator: [${identityId}] infraData : ${JSON.stringify(infraData)}`
      );

      const typeData = await global.infraTypeCache.get(
        infraData.infraTypeId
      );

      this.info(
        `inheritDataCreator: [${identityId}] Type Data : ${JSON.stringify(typeData)}`
      );

      var inheritCreateData = {
        infraItemId: infraData.infraItemId,
        inheritConfiguration: {}
      }

      if(infraCategory == 1){

        let ports = [] as any;

        for (var i = 0; i < typeData.lanPort; i++) {

          let local = {
            name: typeData.lanPort == 1 ? "LAN": ("LAN" + (i + 1)),
            duplex: "inherit",
            status: "inherit",
            speed: "inherit",
            vlan: "inherit"

          };

          ports.push(local);
        }

        inheritCreateData.inheritConfiguration = {
          leds: "inherit",
          Ports: ports
        };

      }else{

        let localConfig = {} as any;

        typeData.ports["LAN"].map((lanPort: any) => {
          localConfig["Ethernet" + (lanPort.portNumber - 1)] = {
            name: "",
            duplex: "inherit",
            enabled: "inherit",
            speed: "inherit",
            vlan: "inherit",
            lldp: {
              "enabled": "inherit",
              "8023TLV": "inherit",
              "8021TLV": "inherit",
              "MEDTLV": "inherit",
            },
            voiceVlan: {
              "voiceDetection": "inherit",
              "nonVoiceTraffic": "inherit"
            },
            ...(lanPort?.POELimit !== undefined && lanPort?.POELimit > 0 && {
              poe: {
                "admin-mode": "inherit",
                detection: "inherit",
                "power-limit": "inherit",
                priority: "inherit",
              }
            }),
            bpduGuard: "inherit",
            stormControl: "inherit",
            isTrusted: "inherit"
          };
        });

        typeData.ports["Uplink"].map((uplinkPort: any) => {
          localConfig["Ethernet" + (uplinkPort.portNumber - 1)] = {
            name: "",
            duplex: "inherit",
            enabled: "inherit",
            speed: "inherit",
            vlan: "inherit",
            lldp: {
              "enabled": "inherit",
              "8023TLV": "inherit",
              "8021TLV": "inherit",
              "MEDTLV": "inherit",
            },
            voiceVlan: {
              "voiceDetection": "inherit",
              "nonVoiceTraffic": "inherit"
            },
            ...(uplinkPort?.POELimit !== undefined && uplinkPort?.POELimit > 0 && {
              poe: {
                "admin-mode": "inherit",
                detection: "inherit",
                "power-limit": "inherit",
                priority: "inherit",
              }
            }),
            bpduGuard: "inherit",
            stormControl: "inherit",
            isTrusted: "inherit"
          };
        });

        inheritCreateData.inheritConfiguration = {
          portsConfiguration: localConfig,
          vlans: {},
        };

      }

      this.info(
        `inheritDataCreator: [${identityId}] Inherit Configuration : ${JSON.stringify(inheritCreateData)}`
      );

      const inheritRes = await this.inheritRepository.create(
        inheritCreateData
      );

      this.info(
        `inheritDataCreator: [${identityId}] Response Inherit of Configuration : ${JSON.stringify(inheritRes)}`
      );

    } catch (err) {
      this.error(
        `inheritDataCreator: [${identityId}] InfraItemId : ${infraData.infraItemId} error : ${Util.stringifyError(err)}`
      );
    }
  }

  async buildSwitchConfig(
    infraObjs: any,
    venue: any,
    identityId: string,
    pushVenueConfig: boolean = true
  ) {
    try {
      this.info(
        `buildSwitchConfig: [${identityId}] infrastructures on venueId : ${
          venue.venueId
        } are : ${Util.stringifyError(
          infraObjs
        )} and the venue data is : ${JSON.stringify(venue)}`
      );

      var batchProcessInfras = [] as any;

      var swfPrf: any;
      if (venue?.switchProfileId) {
        swfPrf = await this.profileRepository.findOne({
          where: { isActive: true, profileId: venue.switchProfileId, orgId: venue.orgId },
        });
      } else {
        swfPrf = await this.profileRepository.findOne({
          where: { isActive: true, defaultProfile: true, profileTypeId: 3, orgId: venue.orgId },
        });
      }

      infraObjs.sort((a: any, b: any) => b.infraItemId - a.infraItemId);

      const { results, errors } = await PromisePool.withConcurrency(10)
        .for(infraObjs)
        .process(async (infraItem: any) => {
          try {
            // Check if infrastructure has its own switchProfileId
            if (infraItem?.switchProfileId && !pushVenueConfig) {
              swfPrf = await this.profileRepository.findOne({
                where: { isActive: true, profileId: infraItem.switchProfileId, orgId: venue.orgId },
              });
            }

            const typeData = await global.infraTypeCache.get(
              infraItem.infraTypeId
            );
            var prfConf = swfPrf.profileConfiguration.switchProfile.switchModels[
              infraItem.infraTypeId
            ];
            prfConf["services"] = swfPrf.profileConfiguration.switchProfile.services;
            var switchConfig:any =
              await this.switchConfigService.inheritBuilder(
                infraItem,
                prfConf,
                typeData,
                identityId
              );
            let infras = JSON.parse(JSON.stringify(infraItem));
            infras.operation = OPERATION_GOLDEN;
            infras.configuration = switchConfig;
            infras.venueId = venue.venueId;

            batchProcessInfras.push(infras);

            await this.infrastructureRepository.updateById(
              infraItem.infraItemId,
              {
                venueId: venue.venueId,
                configuration: switchConfig,
                switchProfileId: swfPrf.profileId
              }
            );

            var profileObj = {
              switchProfileId: swfPrf.profileId,
              switchProfile: swfPrf.profileName,
              infraItemIds: [infraItem.infraItemId],
            }

            let kafkaKey : string = infraItem?.macAddress ?? infraItem.infraItemId+'';

            this.cloudEvent.profileChange(profileObj, identityId, kafkaKey);
          } catch (e) {
            this.error(
              `buildSwitchConfig: [${identityId}] [macAddress:${
                infraItem.macAddress
              }] Error while pushing the configuration : : ${Util.stringifyError(
                e
              )}`
            );
            return "";
          }
        });

      await this.infraFunction.batchPushInfraConfiguration(
        batchProcessInfras,
        identityId,
        new Date()
      );
    } catch (err) {
      this.error(
        `buildSwitchConfig: [${identityId}] venueId : ${
          venue.venueId
        } error : ${Util.stringifyError(err)}`
      );
    }
  }


  /**
   * Processes shell infrastructure mapping by cloning configuration from mapped infrastructure
   * @param shellInfrastructure - The shell infrastructure data
   * @param mapping - The mapping object containing clone information
   * @param identityId - The identity ID for logging
   * @returns Promise<void>
   */
  async processShellInfrastructureMapping(
    shellInfrastructure: any,
    mapping: any,
    identityId: string = "unknown"
  ): Promise<any> {
    try {
      this.info(
        `processShellInfrastructureMapping: [${identityId}] Processing shell mapping for infraItemId: ${shellInfrastructure.infraItemId}, mapping: ${JSON.stringify(mapping)}`
      );

      if (mapping.action !== "clone") {
        this.warn(`processShellInfrastructureMapping: [${identityId}] Unsupported mapping action: ${mapping.action}`);
        return;
      }

      // Find the source infrastructure to clone from
      const sourceInfrastructure = await this.infrastructureRepository.findOne({
        where: {
          infraItemId: mapping.infraItemId,
          macAddress: mapping.macAddress,
          venueId: mapping.venueId,
          orgId: mapping.orgId,
          infraTypeId: mapping.infraTypeId,
          isActive: true,
        },
      });

      if (!sourceInfrastructure) {
        this.error(
          `processShellInfrastructureMapping: [${identityId}] Source infrastructure not found for mapping: ${JSON.stringify(mapping)}`
        );
        return;
      }

      this.info(
        `processShellInfrastructureMapping: [${identityId}] Found source infrastructure: ${JSON.stringify(sourceInfrastructure)}`
      );

      // Clone inherit data
      const inheritData = await this.inheritRepository.findOne({
        where: {
          infraItemId: mapping.infraItemId
        },
      });

      if (inheritData) {
        const clonedInheritData = {
          infraItemId: shellInfrastructure.infraItemId,
          inheritConfiguration: inheritData.inheritConfiguration,
        };

        let res = await this.inheritRepository.create(clonedInheritData);
        this.info(
          `processShellInfrastructureMapping: [${identityId}] Cloned ${res} inherit records`
        );
      }

      // Clone network data
      const networkData = await this.infraNetworkRepository.find({
        where: {
          infraItemId: mapping.infraItemId
        },
      });

      if (networkData && networkData.length > 0) {
        const clonedNetworkData = networkData.map(network => ({
          networkId: network.networkId,
          infraItemId: shellInfrastructure.infraItemId,
          attachDate: new Date()
        }));

        await this.infraNetworkRepository.createAll(clonedNetworkData);
        this.info(
          `processShellInfrastructureMapping: [${identityId}] Cloned ${clonedNetworkData.length} network records`
        );
      }

      // Clone configuration if available
      if (sourceInfrastructure.configuration) {
        await this.infrastructureRepository.updateById(shellInfrastructure.infraItemId, {
          configuration: sourceInfrastructure.configuration,
          apProfileId: sourceInfrastructure.apProfileId,
          rfProfileId: sourceInfrastructure.rfProfileId,
          switchProfileId: sourceInfrastructure.switchProfileId
        });
        this.info(
          `processShellInfrastructureMapping: [${identityId}] Cloned configuration from source infrastructure`
        );
      }

      let response = await this.infrastructureRepository.findOne({where: {infraItemId: shellInfrastructure.infraItemId}});


      this.info(
        `processShellInfrastructureMapping: [${identityId}] Successfully processed shell mapping for infraItemId: ${shellInfrastructure.infraItemId} and response: ${JSON.stringify(response)}`);

      return response;

    } catch (e) {
      this.error(
        `processShellInfrastructureMapping: [${identityId}] Error processing shell mapping: ${e}`
      );
    }
  }

  async buildInfraConfig(
    infraObjs: any,
    venue: any,
    identityId: string,
    pushVenueConfig:boolean = true
  ) {
    try {
      this.info(
        `buildInfraConfig: [${identityId}] infrastructures on venueId : ${
          venue.venueId
        } and pushVenueConfig:${pushVenueConfig} are : ${Util.stringifyError(
          infraObjs
        )} and the venue data is : ${JSON.stringify(venue)}`
      );

      var batchProcessInfras = [] as any;
      var infraList = infraObjs.map((infra:any) => infra.infraItemId);

      const venueProfiles = await this.getProfiles(venue,identityId);

      this.info(
        `buildInfraConfig: [${identityId}] Profiles on venueId : ${venue.venueId} are : ${Util.stringifyError(venueProfiles)}`
      );

      infraObjs.sort((a: any, b: any) => b.infraItemId - a.infraItemId);

      const { results, errors } = await PromisePool.withConcurrency(10)
        .for(infraObjs)
        .process(async (infraItem: any) => {
          try {

            this.info(
              `buildInfraConfig: [${identityId}] Processing infraItemId : ${infraItem.infraItemId}
              and apProfileId : ${infraItem.apProfileId} and rfProfileId : ${infraItem.rfProfileId}
              and venue apProfileId : ${JSON.stringify(venueProfiles?.apProfileId)} and venue rfProfileId : ${JSON.stringify(venueProfiles?.rfProfileId)}`
            );
            let apProfileData = venueProfiles?.apProfileData;
            let apProfileId = venueProfiles?.apProfileId;
            let rfProfileData = venueProfiles?.rfProfileData;
            let rfProfileId = venueProfiles?.rfProfileId;
            if(!pushVenueConfig){
              if (infraItem?.apProfileId && infraItem.apProfileId !== venueProfiles?.apProfileId) {
                const apProfile = await this.profileRepository.findOne({
                  where: {
                    orgId: venue.orgId,
                    isActive: true,
                    profileId: infraItem.apProfileId,
                  },
                });
                if (apProfile) {
                  apProfileData = apProfile;
                  apProfileId = apProfile.profileId;
                }
              }
              if (infraItem?.rfProfileId && infraItem.rfProfileId !== venueProfiles?.rfProfileId) {
                const rfProfile = await this.profileRepository.findOne({
                  where: {
                    orgId: venue.orgId,
                    isActive: true,
                    profileId: infraItem.rfProfileId,
                  },
                });
                if (rfProfile) {
                  rfProfileData = rfProfile;
                  rfProfileId = rfProfile.profileId;
                }
              }
            }

            const oldData = await this.createRFAPData(
              infraItem,
              rfProfileData,
              apProfileData,
              identityId
            );
            infraItem.apProfileId = apProfileId;
            infraItem.rfProfileId = rfProfileId;

            let config = await this.apConfig.infraConfigBuilder(infraItem, oldData?.apProfileData, oldData?.rfProfileData,identityId);

            let infras = _.cloneDeep(infraItem);
            infras.operation = OPERATION_GOLDEN;
            infras.configuration = config;
            infras.venueId = venue.venueId;

            batchProcessInfras.push(infras);

            await this.infrastructureRepository.updateById(
              infraItem.infraItemId,
              {
                venueId: venue.venueId,
                configuration: config,
                apProfileId: apProfileId,
                rfProfileId: rfProfileId,
              }
            );

            var profileObj = {
              apProfileId: apProfileId,
              apProfile: apProfileData.profileName,
              rfProfileId: rfProfileId,
              rfProfile: rfProfileData.profileName,
              infraItemIds: [infraItem.infraItemId],
              ban: []
            }

            let kafkaKey : string = infraItem?.macAddress ?? infraItem.infraItemId+'';

            this.cloudEvent.profileChange(profileObj, identityId, kafkaKey);
          } catch (e) {
            this.error(
              `buildInfraConfig: [${identityId}] [macAddress:${
                infraItem.macAddress
              }] Error while pushing the configuration : : ${Util.stringifyError(
                e
              )}`
            );
            return "";
          }
        });

      await this.infraFunction.batchPushInfraConfiguration(
        batchProcessInfras,
        identityId,
        new Date()
      );
    } catch (err) {
      this.error(
        `buildInfraConfig: [${identityId}] venueId : ${
          venue.venueId
        } error : ${Util.stringifyError(err)}`
      );
    }
  }

  async createRFAPData(infraData: any, rfProfile:any, apProfile:any ,identityId: string) {
    try {
      var rfProfileData;
      var apProfileData;

      var rfProfileCopy = _.cloneDeep(rfProfile.profileConfiguration.rfProfile);
      var apProfileCopy = _.cloneDeep(apProfile.profileConfiguration.apProfile);

      rfProfileData = await this.profileService.buildRfConfig(
        infraData,
        rfProfileCopy
      );

      this.info(
        `createRFAPData: [${identityId}] infraItemId:${infraData.infraItemId} Attached RF Profile Data [ ${JSON.stringify(rfProfileData)} ]`
      );

      apProfileData = await this.profileService.buildApConfig(
        infraData,
        apProfileCopy
      );

      this.info(
        `createRFAPData: [${identityId}] infraItemId:${infraData.infraItemId} Attached AP Profile Data [ ${JSON.stringify(apProfileData)} ]`
      );


      return {
        apProfileData:apProfileData,
        rfProfileData:rfProfileData
      };
    } catch (err) {
      this.error(
        `createRFAPData: [${identityId}] infraItemId:${infraData.infraItemId} error : ${Util.stringifyError(err)}`
      );
    }
  }

  async getProfiles(venueData: any, identityId: string) {
    try {
      var rfProfileData;
      var rfId;
      var apProfileData;
      var apId;

      if (venueData?.rfProfileId) {
        const rf: any = await this.profileRepository.findOne({
          where: {
            orgId: venueData?.orgId,
            isActive: true,
            profileId: venueData.rfProfileId,
          },
        });

        if (rf) {
          rfProfileData = rf;
          rfId = rf.profileId;

          this.info(
            `getProfiles: [${identityId}] venueId:${venueData.venueId} Attached RF Profile [ ${rfId} ]`
          );
        } else {
          const def: any = await this.profileRepository.findOne({
            where: {
              orgId: venueData.orgId,
              defaultProfile: true,
              isActive: true,
              profileTypeId: 2,
            },
          });

          rfProfileData = def;
          rfId = def?.profileId;

          this.info(
            `getProfiles: [${identityId}] venueId:${venueData.venueId} Default RF Profile Applied [ ${rfId} ]`
          );
        }
      } else {
        const def: any = await this.profileRepository.findOne({
          where: {
            orgId: venueData.orgId,
            defaultProfile: true,
            isActive: true,
            profileTypeId: 2,
          },
        });

        rfProfileData = def;
        rfId = def?.profileId;

        this.info(
          `getProfiles: [${identityId}] venueId:${venueData.venueId} Default RF Profile Applied [ ${rfId} ]`
        );
      }

      if (venueData?.apProfileId) {
        const ap: any = await this.profileRepository.findOne({
          where: {
            orgId: venueData.orgId,
            isActive: true,
            profileId: venueData.apProfileId,
          },
        });

        if (ap) {
          apProfileData = ap;
          apId = ap.profileId;

          this.info(
            `getProfiles: [${identityId}] venueId:${venueData.venueId} Attached AP Profile [ ${apId} ]`
          );
        } else {
          const def: any = await this.profileRepository.findOne({
            where: {
              orgId: venueData.orgId,
              defaultProfile: true,
              isActive: true,
              profileTypeId: 1,
            },
          });

          apProfileData = def;
          apId = def?.profileId;

          this.info(
            `getProfiles: [${identityId}] venueId:${venueData.venueId} Default AP Profile Applied [ ${apId} ]`
          );
        }
      } else {
        const def: any = await this.profileRepository.findOne({
          where: {
            orgId: venueData.orgId,
            defaultProfile: true,
            isActive: true,
            profileTypeId: 1,
          },
        });

        apProfileData = def;
        apId = def?.profileId;

        this.info(
          `getProfiles: [${identityId}] venueId:${venueData.venueId} Default AP Profile Applied [ ${apId} ]`
        );
      }


      return {
        apProfileData:apProfileData,
        rfProfileData:rfProfileData,
        rfProfileId: rfId,
        apProfileId: apId,
      };
    } catch (err) {
      this.error(
        `getProfiles: [${identityId}] error for venueId:${venueData.venueId} : ${Util.stringifyError(err)}`
      );
    }
  }
}
