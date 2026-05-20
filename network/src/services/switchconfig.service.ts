/***
 *
 * Service class for Switch Configuration
 * @file switchconfig.service.ts
 * @description Service class for Switch Configuration.
 * @author Parth Patel
 * @since 13th March 2023
 */
import { BindingScope, inject, injectable } from "@loopback/core";
import { repository } from "@loopback/repository";
import { Request, RestBindings } from "@loopback/rest";
import Ajv from "ajv";
import _ from "lodash";
import {
  BASICLLDP,
  CATEGORY_SWITCH,
  MEDTLV,
  PVID_TYPES,
  TLV8021,
  TLV8023,
  ethernetSwitchObj,
  loopDetectionInstanceObj,
  loopDetectionObj,
  rtEventsObjs,
  sortPortMapping,
  switchServicesObj,
  switchUnitObj,
  wanSwitchObj,
} from "../constants";
import { BaseLogger } from "../logging";
import {
  InfraPasswordRepository,
  InfrastructureRepository,
  InheritRepository,
  ProfileRepository,
  VenueRepository,
} from "../repositories";
import {InfraFunctionService} from '.';
import {APIClient, APIClientBindings} from '../components';
const ajv = new Ajv();
const ipaddr = require("ipaddr.js");

@injectable({ scope: BindingScope.TRANSIENT })
export class SwitchConfigService extends BaseLogger {
  constructor(
    @repository(VenueRepository)
    public venueRepository: VenueRepository,
    @repository(InfrastructureRepository)
    public infrastructureRepository: InfrastructureRepository,
    @repository(InheritRepository)
    public inheritRepository: InheritRepository,
    @repository(ProfileRepository)
    public profileRepository: ProfileRepository,
    @inject("services.function-service") private infraFunction: InfraFunctionService,
    @repository(InfraPasswordRepository)
    public infraPasswordRepository: InfraPasswordRepository,
    @inject(APIClientBindings.CLIENT) private apiClient: APIClient,
    @inject(RestBindings.Http.REQUEST, { optional: true })
    protected req: Request
  ) {
    super({
      method: req?.method || "SwitchConfigService",
      identifier: `user:${(req?.headers?.user as any)?.sub || "SwitchConfigService"}`,
      url: req?.url || "URL//",
      os: Util.currentOS(req?.headers),
      browser: Util.currentBrowser(req?.headers)
    });
  }

  validatePortModes(taggedVlans: any[], untaggedVlan: any) {
    try {
      this.info(
        `validatePortModes taggedVlan: ${JSON.stringify(
          taggedVlans
        )} untaggedVlan: ${JSON.stringify(untaggedVlan)}`
      );
      if (taggedVlans.includes(untaggedVlan)) {
        Util.throwCustomError(
          403,
          ErrorMessage.INVALID_PORT_CONFIG,
          ErrorCode.INVALID_PORT_CONFIG
        );
      }

      return true;
    } catch (error) {
      this.error(`/validatePortModes -- Error: ${JSON.stringify(error)}}`);
    }
  }

  markProperties(config: any, mark: boolean) {
    try {
      this.info(
        `markProperties config: ${JSON.stringify(
          config
        )} mark: ${JSON.stringify(mark)}`
      );

      for(let index in config){
        config[index] = mark;
      }

      this.info(
        `markProperties final config: ${JSON.stringify(
          config
        )}`
      );

      return config;
    } catch (error) {
      this.error(`/markProperties -- Error: ${JSON.stringify(error)}}`);
    }
  }

  async validateUplinkPorts(macAddress:any, orgId:any, portsConfiguration:any, identityId:any){
    try {

      this.info(`/validateUplinkPorts --user:${identityId} macAddress:${macAddress} orgId:${orgId} Validating uplink ports for Inherit: ${JSON.stringify(portsConfiguration)}`);

      const portStats = await this.apiClient.interMicroServiceCall({method: 'GET', url: `${process.env.TELEMETRY_URL}/infrastructure/${macAddress}/port-statistics?orgId=${orgId}`})
      this.info(`Port statistics response for switch: ${JSON.stringify(portStats)}`);
      var tipResponse = portStats.data;
      var uplinkPoe = {} as any;

      if (!portStats.error) {
        if (tipResponse["linkState"]) {
          if (tipResponse["linkState"].upstream) {
            for (let key in tipResponse["linkState"].upstream) {

              uplinkPoe[key] = {} as any;

              const portData = portStats?.data?.portsData?.find((item: any) => item.port === key.toLowerCase())
              uplinkPoe[key] = portData?.isUplinkPort || false;

            }
          }
        }
      }

      this.info(`UplinkPortData: ${JSON.stringify(uplinkPoe)}`);

      for (const port of Object.keys(uplinkPoe)) {
        if (
          uplinkPoe[port] &&
          ((portsConfiguration[port].vlan !== "inherit" && portsConfiguration[port].vlan?.untaggedVlan !== 1) ||
          portsConfiguration[port].enabled === false)) {
            Util.throwCustomError(
              403,
              ErrorMessage.INVALID_UPLINK_SETTINGS,
              ErrorCode.INVALID_UPLINK_SETTINGS
            );
        }
      }



    } catch (error) {
      this.error(`/validateUplinkPorts -- Error: ${JSON.stringify(error)}}`);
      Util.throwInternalError(error);
    }
  }

  async verifyConfiguration(
    switchConfig: any,
    lanPort: any,
    uplink: any,
    identId: any,
    macAddress: any,
    downlinkValidation: any,
    uplinkValidation: any
  ) {
    try {
      this.info(
        `/verifyConfiguration -- user:${identId} Given Data: macAddress ${macAddress} Config ${JSON.stringify(
          switchConfig
        )} LanPort ${lanPort} Uplink ${JSON.stringify(uplink)}`
      );

      var finalResponse = true;
      let ethernetDownLinkKeys = {} as any;
      let ethernetUpLinkKeys = {} as any;

      for (let i = 0; i < lanPort; i++) {
        ethernetDownLinkKeys["Ethernet" + i] = false;
      }

      uplink.map((config: any) => {
        ethernetUpLinkKeys["Ethernet" + (config.portNumber - 1)] = false;
      });

      for (let key in switchConfig) {
        if (ethernetDownLinkKeys[key] == false) {
          ethernetDownLinkKeys[key] = true;
        }

        if (ethernetUpLinkKeys[key] == false) {
          ethernetUpLinkKeys[key] = true;
        }

        if (switchConfig[key]?.vlan && switchConfig[key].vlan.mode == "Trunk") {
          this.validatePortModes(
            switchConfig[key].vlan.taggedVlans,
            switchConfig[key].vlan.taggedVlans
          );
        }
      }

      for (let key in ethernetDownLinkKeys) {
        if (!ethernetDownLinkKeys[key]) {
          Util.throwCustomError(
            403,
            ErrorMessage.SWITCH_DOWNLINKPORT_INFORMATION,
            ErrorCode.SWITCH_DOWNLINKPORT_INFORMATION
          );
          finalResponse = false;
          break;
        }

        const validateDownLink = ajv.compile(downlinkValidation);
        const valid = validateDownLink(switchConfig[key]);

        this.debug(
          `/verifyConfiguration -- user:${identId} macAddress ${macAddress} key ${key} Downlink swaggerValidation ${JSON.stringify(
            valid
          )}`
        );

        if (!valid) {
          finalResponse = false;
          break;
        }
      }

      for (let key in ethernetUpLinkKeys) {
        if (!ethernetUpLinkKeys[key]) {
          Util.throwCustomError(
            403,
            ErrorMessage.SWITCH_UPLINKPORT_INFORMATION,
            ErrorCode.SWITCH_UPLINKPORT_INFORMATION
          );
          finalResponse = false;
          break;
        }

        const validateUpLink = ajv.compile(uplinkValidation);
        const valid = validateUpLink(switchConfig[key]);

        this.debug(
          `/verifyConfiguration -- user:${identId} macAddress ${macAddress} key ${key} Uplink swaggerValidation ${JSON.stringify(
            valid
          )}`
        );

        if (!valid) {
          finalResponse = false;
          break;
        }
      }

      return finalResponse;
    } catch (error) {
      this.error(
        `/verifyConfiguration -- user:${identId} Error: ${JSON.stringify(
          error
        )}`
      );
    }
  }

  async removeInheritVlan(switchConfig: any, infraItemId: any, macAddress: any) {
    try {
      this.info(
        `removeInheritVlan macAddress: ${macAddress} switchConfig: ${JSON.stringify(
          switchConfig
        )} infraItemId: ${infraItemId}`
      );

      const inheritData = await this.inheritRepository.findOne({
        where: { infraItemId: infraItemId },
      });
      var conf: any = inheritData?.inheritConfiguration;

      for (let id in conf?.vlans) {
        if (!switchConfig.vlans.hasOwnProperty(id)) {
          delete conf.vlans[id];
        }
      }

      await this.inheritRepository.updateById(
        inheritData?.inheritId,
        { inheritConfiguration: conf }
      );
    } catch (error) {
      this.error(`/removeInheritVlan -- macAddress: ${macAddress} Error: ${JSON.stringify(error)}}`);
    }
  }

  async updateSwitchConfiguration(
    infraData: any,
    switchConfig: any,
    infraConfig: any,
    deviceType: any,
    identityId: any
  ) {
    try {
      this.info(
        `/updateSwitchConfiguration -- user:${identityId} Given Data: ${JSON.stringify(
          switchConfig
        )} infraItemId : ${JSON.stringify(
          infraData.infraItemId
        )} infrastructureConfig : ${JSON.stringify(infraConfig)} infraData : ${JSON.stringify(infraData)}`
      );

      if (switchConfig["lag"]?.length > 0) {
        switchConfig.portsConfiguration = this.overwriteVlanLAG(switchConfig.lag, switchConfig.portsConfiguration, identityId);
      }

      var buildConfig = await Promise.all([
        this.enablePort(_.cloneDeep(switchConfig), infraData),
        this.enableVlan(_.cloneDeep(switchConfig), deviceType, infraData?.macAddress),
        this.switchServiceBuilder(_.cloneDeep(switchConfig), infraData),
        this.removeInheritVlan(_.cloneDeep(switchConfig), infraData.infraItemId, infraData?.macAddress),
        this.infraFunction.cloudHeaderBuilder(infraData.infraItemId, infraData.venueId, infraData.orgId, CATEGORY_SWITCH),
        this.venueRepository.findOne({where: {venueId:infraData.venueId, isActive:true}})
      ]);

      var infrastructureConfig = _.cloneDeep(infraConfig);
      var vlanList = [] as any;
      buildConfig[1]?.vlanMap.forEach((value:any) => {
        vlanList.push(value);
      });

      var lldp = await this.infraFunction.createLLDPDescription(infraData, buildConfig[5], vlanList);

      infrastructureConfig.ethernet = buildConfig[0];
      infrastructureConfig.interfaces = buildConfig[1]?.configuration;
      infrastructureConfig.services = buildConfig[2]?.services;
      infrastructureConfig.services.lldp = lldp;
      infrastructureConfig.unit = buildConfig[2]?.unit;
      infrastructureConfig["cloud-header"] = buildConfig[4];

      if (buildConfig[1]?.igmpConfig["present"]) {
        infrastructureConfig.unit["multicast"]["igmp-snooping-enable"] = buildConfig[1]?.igmpConfig["igmp-snooping-enable"];
        infrastructureConfig.unit["multicast"]["querier-enable"] = buildConfig[1]?.igmpConfig["querier-enable"];
        infrastructureConfig.unit["multicast"]["unknown-multicast-flood-control"] = buildConfig[1]?.igmpConfig["unknown-multicast-flood-control"];
      }

      if (
        switchConfig?.staticRouting?.blackhole &&
        switchConfig?.staticRouting?.blackhole.length > 0
      ) {
        infrastructureConfig["globals"] = {
          "ipv4-blackhole": switchConfig?.staticRouting?.blackhole,
        };
      } else {
        if (infrastructureConfig["globals"]) {
          delete infrastructureConfig["globals"]["ipv4-blackhole"];
        }
      }

      if (
        switchConfig?.staticRouting?.unreachable &&
        switchConfig?.staticRouting?.unreachable.length > 0
      ) {
        infrastructureConfig["globals"]["ipv4-unreachable"] =
          switchConfig?.staticRouting?.unreachable;
      } else {
        if (infrastructureConfig["globals"]) {
          delete infrastructureConfig["globals"]["ipv4-unreachable"];
        }
      }

      if (
        infrastructureConfig["globals"] &&
        Object.keys(infrastructureConfig["globals"]).length == 0
      ) {
        delete infrastructureConfig["globals"];
      }

      if (switchConfig?.stpProtocol == "none") {
        delete infrastructureConfig.switch["loop-detection"];
      } else {
        infrastructureConfig.switch["loop-detection"] = _.cloneDeep(loopDetectionObj);
        infrastructureConfig.switch["loop-detection"]["protocol"] =
          switchConfig?.stpProtocol;

        let inst = [] as any;

        if (switchConfig?.stpProtocol === "mstp") {
          buildConfig[1]?.vlanMap.forEach((value) => {
            let obj: any = _.cloneDeep(loopDetectionInstanceObj);
            obj.id = value;
            inst.push(obj);
          });
        }else{
          let obj: any = _.cloneDeep(loopDetectionInstanceObj);
          inst.push(obj);
        }

        infrastructureConfig.switch["loop-detection"]["instances"] = inst;

        infrastructureConfig.switch["rt-events"] = _.cloneDeep(rtEventsObjs);
      }

      if(switchConfig?.portMirror && switchConfig.portMirror.enable){

        let portMirrorUpdated = [] as any;

        if(switchConfig.portMirror.mirror.length > 0){
          switchConfig.portMirror.mirror.map((mr:any) => {
            let mirObj = {} as any;
            let monitorArray = [] as any;

            if(mr["monitor-ports"].length > 0){
              mr["monitor-ports"].map((port:any) => {
                monitorArray.push("Ethernet"+port);
              })
            }

            mirObj = {
              "analysis-port": ("Ethernet"+mr["analysis-port"]),
              "monitor-ports": monitorArray
            }

            portMirrorUpdated.push(mirObj);
          })
        }

        infrastructureConfig.switch["port-mirror"] = portMirrorUpdated;
      }else{
        delete infrastructureConfig.switch["port-mirror"];
      }


      if (switchConfig.ieee8021x.enable) {
        delete switchConfig.ieee8021x.enable;
        infrastructureConfig.switch["ieee8021x"] = switchConfig.ieee8021x;
      } else {
        delete infrastructureConfig.switch["ieee8021x"];
      }

      if(switchConfig?.jumboFrames){
        infrastructureConfig.switch["jumbo-frames"] = switchConfig.jumboFrames;
      }else{
        infrastructureConfig.switch["jumbo-frames"] = false;
      }

      if(switchConfig["lag"]?.length > 0) {
        infrastructureConfig.switch["trunk-balance-method"] = "src-dst-mac";
      }

      if (switchConfig["portIsolation"].enable) {
        delete switchConfig["portIsolation"].enable;

        infrastructureConfig.switch["port-isolation"] =
          switchConfig["portIsolation"];
      } else {
        delete infrastructureConfig.switch["port-isolation"];
      }

      if (switchConfig?.voiceVlanId) {
        let voiceVlan = {
          "voice-vlan-id": switchConfig?.voiceVlanId,
          "voice-vlan-ageing-time": 1440
        } as any;
        infrastructureConfig.switch["voice-vlan-config"] = voiceVlan;
      } else {
        if (infrastructureConfig.switch["voice-vlan-config"])
        delete infrastructureConfig.switch["voice-vlan-config"];
      }

      let vlanDhcpSnoopEnabled = false;
      let vlanArpInspectEnabled = false;

      if (switchConfig?.vlans) {
        Object.values(switchConfig.vlans).forEach((vlan: any) => {
          if (vlan?.ipv4?.dhcpSnooping?.enable) {
            vlanDhcpSnoopEnabled = true;
          }
          if (vlan?.ipv4?.arpInspect?.enable) {
            vlanArpInspectEnabled = true;
          }
        });

        if (vlanDhcpSnoopEnabled) {
          infrastructureConfig.switch["dhcp-snooping"] = {
            "dhcp-snoop-enable": true,
            "dhcp-snoop-mac-verify": true
          }
        } else {
          delete infrastructureConfig.switch["dhcp-snooping"];
        }

        if (vlanArpInspectEnabled) {
          infrastructureConfig.switch["arp-inspect-config"] = {
            "ip-arp-inspect": true
          }
        } else {
          delete infrastructureConfig.switch["arp-inspect-config"];
        }
      }

      infrastructureConfig = await this.checkFeatureCapabilities(infrastructureConfig, infraData.infraTypeId, identityId);

      this.info(
        `/updateSwitchConfiguration -- user:${identityId} macAddress: ${infraData?.macAddress} Final Infrastructure Configuration: Config ${JSON.stringify(
          infrastructureConfig
        )} `
      );

      return infrastructureConfig;
    } catch (error) {
      this.error(
        `/updateSwitchConfiguration -- user:${identityId} infraItemId : ${infraData.infraItemId} Error: ${Util.stringifyError(
          error
        )}`
      );
    }
  }

  async checkFeatureCapabilities(infraConfig: any, infraTypeId: any, identityId: any) {

    try {
      this.info(
        `/checkFeatureCapabilities -- user:${identityId} infraTypeId : ${JSON.stringify(infraTypeId)}
          infraConfig: ${JSON.stringify(infraConfig)}`
      );

      const typeData = await global.infraTypeCache.get(infraTypeId);

      delete infraConfig.public_ip_lookup;


      if(typeData && typeData?.ports?.capabilities){

        if(!typeData?.ports?.capabilities["jumboFrameSupport"]){
          delete infraConfig.switch["jumbo-frames"];
        }

        if (!typeData?.ports?.capabilities["lagSupport"]) {
          delete infraConfig.switch["trunk-balance-method"];
        }

        if (!typeData?.ports?.capabilities["voiceVlanSupport"]) {
          delete infraConfig.switch["voice-vlan-config"];
        }
      }

      this.info(
        `/checkFeatureCapabilities -- user:${identityId} after removing features infraConfig: ${JSON.stringify(infraConfig)}`
      );


      return infraConfig;

    } catch (error) {
      this.error(
        `/checkFeatureCapabilities -- user:${identityId} Error: ${Util.stringifyError(
          error
        )}`
      );
    }
  }

  overwriteVlanLAG(lagConfig: any, portsConfig: any, identityId: any) {

    try {
      this.info(
        `/overwriteVlanLAG -- user:${identityId} lagConfig: ${JSON.stringify(
          lagConfig
        )} portsConfig : ${JSON.stringify(
          portsConfig
        )}`
      );

      let portsConfigClone = _.cloneDeep(portsConfig);

      lagConfig.forEach((lag: any) => {
        let ports = lag.ports;
        for (let i = 0; i < ports?.length; i++) {
          let portName = ports[i];
          portsConfigClone[portName]['lacp-config'] = {
            "lacp-enable": true,
            "lacp-port-admin-key": lag.lagId
          } as any;

          portsConfigClone[portName]['vlan'] = lag.vlan
        }
      });


      this.info(
        `/overwriteVlanLAG -- user:${identityId} final configuration: ${JSON.stringify(portsConfigClone)}`
      );

      return portsConfigClone;
    } catch (error) {
      this.error(
        `/overwriteVlanLAG -- user:${identityId} Error: ${Util.stringifyError(
          error
        )}`
      );
    }
  }

  async mergeConfiguration(
    switchConfiguration: any,
    profileConfiguration: any,
    identityId: any
  ) {
    try {
      this.info(
        `/mergeConfiguration -- user:${identityId} Given Data switchConfiguration: ${JSON.stringify(
          switchConfiguration
        )} profileConfiguration: ${JSON.stringify(profileConfiguration)}`
      );

      var mergedConfig:any = _.cloneDeep(switchConfiguration);

      for (let eth in profileConfiguration.portsConfiguration) {
        for(let ethItem in profileConfiguration.portsConfiguration[eth]){


          if(ethItem === "vlan"){
            if(mergedConfig.portsConfiguration[eth]?.vlan && mergedConfig.portsConfiguration[eth]?.vlan !== "inherit"){
              mergedConfig.portsConfiguration[eth].vlan = {"inherit":false, ...mergedConfig.portsConfiguration[eth].vlan}
            }else{
              mergedConfig.portsConfiguration[eth].vlan = {"inherit":true, ...profileConfiguration.portsConfiguration[eth].vlan}
            }
          }
          mergedConfig.portsConfiguration[eth][`${ethItem}ProfileValue`] = profileConfiguration.portsConfiguration[eth][ethItem]

        }
      }

      let profileVlans:any = _.cloneDeep(profileConfiguration.vlans);

      for (let id in profileConfiguration.vlans) {
        if (profileVlans[id]?.ipv4?.dhcpSnooping) {
          delete profileVlans[id]["ipv4"].dhcpSnooping;
          profileVlans[id]["ipv4"]["dhcpSnoopingProfileValue"] = profileConfiguration.vlans[id]["ipv4"].dhcpSnooping;
        }

        if (profileVlans[id]?.ipv4?.arpInspect) {
          delete profileVlans[id]["ipv4"].arpInspect;
          profileVlans[id]["ipv4"]["arpInspectProfileValue"] = profileConfiguration.vlans[id]["ipv4"].arpInspect;
        }
      }

      for (let id in switchConfiguration.vlans) {
        if (
          switchConfiguration.vlans[id].subnet &&
          switchConfiguration.vlans[id].subnet.length > 0
        ) {
          if (profileVlans[id] == undefined) {
            profileVlans[id] = {};
          }
          if (profileVlans[id]["ipv4"]) {
            profileVlans[id]["ipv4"]["subnet"] =
              switchConfiguration.vlans[id].subnet;
          } else {
            profileVlans[id]["ipv4"] = {
              subnet: switchConfiguration.vlans[id].subnet,
            };
          }
        }

        if (switchConfiguration.vlans[id].dhcpSnooping != undefined) {
          if (profileVlans[id]["ipv4"]) {
            profileVlans[id]["ipv4"]["dhcpSnooping"] = switchConfiguration.vlans[id].dhcpSnooping;
          } else {
            profileVlans[id]["ipv4"] = {
              dhcpSnooping: switchConfiguration.vlans[id].dhcpSnooping,
            };
          }
        }

        if (switchConfiguration.vlans[id].arpInspect != undefined) {
          if (profileVlans[id]["ipv4"]) {
            profileVlans[id]["ipv4"]["arpInspect"] = switchConfiguration.vlans[id].arpInspect;
          } else {
            profileVlans[id]["ipv4"] = {
              arpInspect: switchConfiguration.vlans[id].arpInspect,
            };
          }
        }
      }

      mergedConfig.vlans = profileVlans;

      this.info(
        `/mergeConfiguration -- user:${identityId} merged configuration: ${JSON.stringify(mergedConfig)}`
      );

      return mergedConfig;
    } catch (err) {
      this.error(
        `/mergeConfiguration -- user:${identityId} Error: ${Util.stringifyError(
          err
        )}`
      );
    }
  }

  async vlanInherit(switchVlan: any, profileVlan: any, identityId: any) {
    try {
      this.info(
        `/vlanInherit -- user:${identityId} Given Data switchVlan: ${JSON.stringify(switchVlan)} profileVlan: ${JSON.stringify(
          profileVlan
        )}`
      );

      let mergeVlan = _.cloneDeep(profileVlan);

      for (let id in switchVlan) {
        if (mergeVlan.hasOwnProperty(id)) {
          if (!mergeVlan[id]?.ipv4) {
            mergeVlan[id].ipv4 = {};
          }
          if (switchVlan[id].subnet) {
            mergeVlan[id].ipv4["subnet"] = switchVlan[id].subnet;
          }

          if (switchVlan[id].dhcpSnooping) {
            mergeVlan[id].ipv4["dhcpSnooping"] = switchVlan[id].dhcpSnooping;
          }

          if (switchVlan[id].arpInspect) {
            mergeVlan[id].ipv4["arpInspect"] = switchVlan[id].arpInspect;
          }
        }
      }

      return mergeVlan;
    } catch (err) {
      this.error(
        `/vlanInherit -- user:${identityId} Error: ${Util.stringifyError(err)}`
      );
    }
  }

  async portInherit(switchPort: any, profilePort: any, identityId: any) {
    try {
      this.info(
        `/portInherit -- user:${identityId} Given Data switchPort: ${JSON.stringify(switchPort)} profilePort: ${JSON.stringify(
          profilePort
        )}`
      );

      let mergePort:any = _.cloneDeep(profilePort);

      for (let eth in switchPort) {
        for (let prt in switchPort[eth]) {
          if (switchPort[eth][prt] != "inherit" && prt != "poe" && prt != "lldp" && prt != "voiceVlan") {
            mergePort[eth][prt] = switchPort[eth][prt];
          }

          if (prt == "poe" || prt == "lldp" || prt == "voiceVlan") {
            for (let key in switchPort[eth][prt]) {
              if (switchPort[eth][prt][key] != "inherit") {
                mergePort[eth][prt][key] = switchPort[eth][prt][key];
              }
            }
          }
        }
      }

      return mergePort;
    } catch (err) {
      this.error(
        `/portInherit -- user:${identityId} Error: ${Util.stringifyError(err)}`
      );
    }
  }

  async createInheritConfiguration(
    switchConfiguration: any,
    profileConfiguration: any,
    identityId: any
  ) {
    try {
      this.info(
        `/createInheritConfiguration -- user:${identityId} Given Data switchConfiguration: ${JSON.stringify(
          switchConfiguration
        )} profileConfiguration: ${JSON.stringify(profileConfiguration)}`
      );

      var inherit = await Promise.all([
        this.portInherit(
          switchConfiguration.portsConfiguration,
          profileConfiguration.portsConfiguration,
          identityId
        ),
        this.vlanInherit(
          switchConfiguration.vlans,
          profileConfiguration.vlans,
          identityId
        ),
      ]);

      var mergedConfig = _.cloneDeep(switchConfiguration);

      mergedConfig.portsConfiguration = inherit[0];
      mergedConfig.vlans = inherit[1];

      return mergedConfig;
    } catch (err) {
      this.error(
        `/createInheritConfiguration -- user:${identityId} Error: ${Util.stringifyError(
          err
        )}`
      );
    }
  }

  async inheritBuilder(
    infraData: any,
    profileConfig: any,
    deviceType: any,
    identityId: any
  ) {
    try {
      this.info(
        `/inheritBuilder -- user:${identityId} Given Data infraData: ${JSON.stringify(
          infraData
        )} switchProfileConfiguration: ${profileConfig} deviceType: ${JSON.stringify(
          deviceType
        )}`
      );

      const switchConfig: any = await this.inheritRepository.findOne({
        where: { infraItemId: infraData.infraItemId },
      });

      var buildConf = _.cloneDeep(profileConfig);

      var inheritObj = await this.createInheritConfiguration(
        switchConfig.inheritConfiguration,
        profileConfig,
        identityId
      );

      buildConf.portsConfiguration = inheritObj.portsConfiguration;
      buildConf.vlans = inheritObj.vlans;

      var configuration = await this.updateSwitchConfiguration(
        infraData,
        buildConf,
        infraData.configuration,
        deviceType,
        identityId
      );

      await this.infrastructureRepository.updateById(infraData.infraItemId, {
        configuration: configuration,
      });

      return configuration;
    } catch (err) {
      this.error(
        `/inheritBuilder -- user:${identityId} Error: ${Util.stringifyError(
          err
        )}`
      );
    }
  }

  async switchServiceBuilder(switchConfig: any, infraData: any) {
    try {
      this.info(
        `/switchServiceBuilder -- user:unknown macAddress: ${infraData?.macAddress} Given Data: Config ${JSON.stringify(
          switchConfig
        )}} `
      );

      var servObj: any = _.cloneDeep(switchServicesObj);
      let unitObj: any = _.cloneDeep(switchUnitObj);

      let randomPassword = await this.infraPasswordRepository.findOne({where: {infraItemId: infraData?.infraItemId, isActive:true, passwordTypeId: 1}});

      for (let key in switchConfig.services) {
        if (key != "random-password") {
          servObj[key].enable = switchConfig.services[key];
        }

        if (key == "random-password" && switchConfig.services[key].enable) {
          unitObj["system-password"] = switchConfig.services[key].password;
          if(randomPassword){
            unitObj["system-password"] = this.infraFunction.decryptRandomPassword(randomPassword?.password);
          }
        }else if(key == "random-password" &&  switchConfig.services[key].enable == false){
          unitObj["system-password"] = "openwifi";
        }
      }

      this.info(
        `/switchServiceBuilder -- user:unknown macAddress: ${infraData?.macAddress} Config Build: ${JSON.stringify(
          servObj
        )}} `
      );

      if(switchConfig?.ntp && switchConfig?.ntp.enable){
        delete switchConfig.ntp.enable;
        servObj["ntp"] = switchConfig.ntp;
      }

      let response = {
        services: servObj,
        unit: unitObj,
      };

      return response;
    } catch (error) {
      this.error(`/switchServiceBuilder -- user:unknown macAddress: ${infraData?.macAddress} Error: ${JSON.stringify(error)}`);
    }
  }

  async enablePort(switchProfile: any, infraData: any) {
    try {
      this.info(
        `/enablePort -- user:unknown macAddress: ${infraData?.macAddress} Given Data: Config ${JSON.stringify(
          switchProfile
        )}} `
      );

      let typeData = await global.infraTypeCache.get(infraData?.infraTypeId);

      let portsConfig = switchProfile.portsConfiguration;
      let vlansConfig = switchProfile.vlans || {};
      var ethernetConfiguration = [] as any;

      let dhcpSnoopingEnabled = false;
      let arpInspectEnabled = false;

      for (const vlanId in vlansConfig) {
        const vlan = vlansConfig[vlanId];
        if (vlan?.ipv4?.dhcpSnooping?.enable && vlan?.ipv4?.arpInspect?.enable) {
          dhcpSnoopingEnabled = true;
          arpInspectEnabled = true;
          break
        }

        if (vlan?.ipv4?.dhcpSnooping?.enable) {
          dhcpSnoopingEnabled = true;
        }
        if (vlan?.ipv4?.arpInspect?.enable) {
          arpInspectEnabled = true;
        }
      }

      for (let key in portsConfig) {
        let ethObj: any = JSON.parse(JSON.stringify(ethernetSwitchObj));
        if (Object.keys(portsConfig[key]).length > 0) {
          if (portsConfig[key].duplex) {
            ethObj.duplex = portsConfig[key].duplex;
          }

          if (!portsConfig[key].enabled) {
            ethObj.enabled = portsConfig[key].enabled;
          }

          if (portsConfig[key].speed) {
            ethObj.speed = portsConfig[key].speed;
          }

          ethObj["select-ports"] = [key];

          if (portsConfig[key].poe) {
            ethObj.poe = portsConfig[key].poe;
          } else {
            delete ethObj.poe;
          }

          if (
            portsConfig[key].ieee8021x &&
            Object.keys(portsConfig[key].ieee8021x).length > 0
          ) {
            ethObj["ieee8021x"] = portsConfig[key].ieee8021x;
          }

          if(portsConfig[key]?.lldp && portsConfig[key]?.lldp?.enabled){

            let lldpObj = _.cloneDeep(BASICLLDP);
            let tlv8021Clone = _.cloneDeep(TLV8021);
            let tlv8023Clone = _.cloneDeep(TLV8023);
            let medtlvClone = _.cloneDeep(MEDTLV);

            if(portsConfig[key]?.lldp["8021TLV"]){
              lldpObj = {...lldpObj, ...tlv8021Clone};
            }else if(portsConfig[key]?.lldp["8021TLV"] == false){

              let markTLV8021 = this.markProperties(tlv8021Clone,false);
              lldpObj = {...lldpObj, ...markTLV8021}

            }

            if(portsConfig[key]?.lldp["8023TLV"]){
              lldpObj = {...lldpObj, ...tlv8023Clone};
            }else if(portsConfig[key]?.lldp["8023TLV"] == false){

              let markTLV8023 = this.markProperties(tlv8023Clone,false);
              lldpObj = {...lldpObj, ...markTLV8023}

            }

            if(portsConfig[key]?.lldp["MEDTLV"]){
              lldpObj = {...lldpObj, ...medtlvClone};
            }else if(portsConfig[key]?.lldp["MEDTLV"] == false){

              let markMedTLV = this.markProperties(medtlvClone,false);
              lldpObj = {...lldpObj, ...markMedTLV}

            }

            ethObj["lldp-interface-config"] = lldpObj;

          }else if(portsConfig[key]?.lldp && portsConfig[key]?.lldp?.enabled == false){


            let basiclldpClone = _.cloneDeep(BASICLLDP);
            let tlv8021Clone = _.cloneDeep(TLV8021);
            let tlv8023Clone = _.cloneDeep(TLV8023);
            let medtlvClone = _.cloneDeep(MEDTLV);
            let lldpObj = {...basiclldpClone, ...tlv8021Clone, ...tlv8023Clone, ...medtlvClone};

            lldpObj = this.markProperties(lldpObj,false);
            lldpObj["lldp-admin-status"] = "rx";

            ethObj["lldp-interface-config"] = lldpObj;

          }

          if (portsConfig[key]["lacp-config"] && typeData?.ports?.capabilities["lagSupport"]) {
            ethObj["lacp-config"] = portsConfig[key]["lacp-config"];
          }

          if (switchProfile["voiceVlanId"] && portsConfig[key]["voiceVlan"] && portsConfig[key]["voiceVlan"]["voiceDetection"] == "LLDP" && typeData?.ports?.capabilities["voiceVlanSupport"]) {
            let voiceVlanObj = {
                "voice-vlan-intf-mode": "auto",
                "voice-vlan-intf-detect-voice": "lldp",
                "voice-vlan-intf-priority": 5,
                "voice-vlan-intf-security": portsConfig[key]["voiceVlan"]["nonVoiceTraffic"] == "Allowed" ? false : true
            } as any;
            ethObj["voice-vlan-intf-config"] = voiceVlanObj;
          }

          if (portsConfig[key].bpduGuard?.enabled) {
            ethObj["bpdu-guard"] = {
              enabled: portsConfig[key].bpduGuard.enabled,
              "auto-recovery-intvl-secs": portsConfig[key].bpduGuard.autoRecoveryIntvlSecs,
            }
            ethObj["edge-port"] = true
          }

          if (portsConfig[key].stormControl) {
            const stormControl = portsConfig[key].stormControl;
            const filteredStormControl = {} as any;

            if (stormControl.broadcastPPS && stormControl.broadcastPPS > 0) {
              filteredStormControl["broadcast-pps"] = stormControl.broadcastPPS;
            }

            if (stormControl.multicastPPS && stormControl.multicastPPS > 0) {
              filteredStormControl["multicast-pps"] = stormControl.multicastPPS;
            }

            if (stormControl.unknownUnicastPPS && stormControl.unknownUnicastPPS > 0) {
              filteredStormControl["unknown-unicast-pps"] = stormControl.unknownUnicastPPS;
            }

            if (Object.keys(filteredStormControl).length > 0) {
              ethObj["storm-control"] = filteredStormControl;
            }
          }

          if (portsConfig[key]?.isTrusted) {
            if (dhcpSnoopingEnabled) {
              ethObj["dhcp-snoop-port"] = { "dhcp-snoop-port-trust": true };

              if (arpInspectEnabled) {
                ethObj["ip-arp-inspect-port"] = { "trusted": true };
              }

              if (switchProfile?.ipSrcGuard?.enable) {
                ethObj["ip-source-guard-port"] = {
                  rule: "sip-mac",
                  mode: "mac"
                };
              }
            }
          }

          ethernetConfiguration.push(ethObj);
        }
      }

      this.info(
        `/enablePort -- user:unknown macAddress: ${infraData?.macAddress} Config Build: ${JSON.stringify(
          ethernetConfiguration
        )}} `
      );

      return ethernetConfiguration;
    } catch (error) {
      this.error(`/enablePort -- user:unknown macAddress: ${infraData?.macAddress} Error: ${JSON.stringify(error)}`);
    }
  }

  async enableVlanOld(switchConfig: any, deviceType: any, macAddress: any) {
    try {
      this.info(
        `/enableVlan -- user:unknown macAddress: ${macAddress} Given Data: Config ${JSON.stringify(
          switchConfig
        )}} `
      );

      var interfaceConfiguration = [] as any;
      var taggedMapping = {} as any;
      var untaggedMapping = {} as any;
      var l3sviMap = {} as any;
      var vlanLocalMap = new Set();
      var blockSwitchConfig = switchConfig.portsConfiguration;
      var vlan1Present = false;
      var igmpConfig:any = {
        "present": false,
        "igmp-snooping-enable": false,
			  "querier-enable": false,
			  "unknown-multicast-flood-control": false
      };

      for (let key in blockSwitchConfig) {
        if (Object.keys(blockSwitchConfig[key]).length > 0) {
          if (blockSwitchConfig[key].vlan) {
            if (blockSwitchConfig[key].vlan.mode == "Access") {
              if (untaggedMapping[blockSwitchConfig[key].vlan.untaggedVlan]) {
                let temp =
                  untaggedMapping[blockSwitchConfig[key].vlan.untaggedVlan];
                temp.push(key);
                untaggedMapping[blockSwitchConfig[key].vlan.untaggedVlan] = [
                  ...new Set(temp),
                ];
              } else if (blockSwitchConfig[key].vlan.untaggedVlan > 0) {
                let temp = [] as any;
                temp.push(key);
                untaggedMapping[blockSwitchConfig[key].vlan.untaggedVlan] =
                  temp;
                vlanLocalMap.add(blockSwitchConfig[key].vlan.untaggedVlan);
              }

              if (blockSwitchConfig[key].vlan.untaggedVlan > 0) {
                if (
                  switchConfig.vlans[blockSwitchConfig[key].vlan.untaggedVlan]
                    ?.ipv4
                ) {
                  l3sviMap[blockSwitchConfig[key].vlan.untaggedVlan] =
                    switchConfig.vlans[
                      blockSwitchConfig[key].vlan.untaggedVlan
                    ].ipv4;
                }
              }
            } else if (blockSwitchConfig[key].vlan.mode == "Trunk") {
              for (
                let i = 0;
                i < blockSwitchConfig[key]?.vlan?.taggedVlans?.length;
                i++
              ) {
                if (taggedMapping[blockSwitchConfig[key].vlan.taggedVlans[i]]) {
                  let temp =
                    taggedMapping[blockSwitchConfig[key].vlan.taggedVlans[i]];
                  temp.push(key);
                  taggedMapping[blockSwitchConfig[key].vlan.taggedVlans[i]] = [
                    ...new Set(temp),
                  ];
                } else {
                  let temp = [] as any;
                  temp.push(key);
                  taggedMapping[blockSwitchConfig[key].vlan.taggedVlans[i]] =
                    temp;
                }

                if (
                  switchConfig.vlans[blockSwitchConfig[key].vlan.taggedVlans[i]]
                    ?.ipv4
                ) {
                  l3sviMap[blockSwitchConfig[key].vlan.taggedVlans[i]] =
                    switchConfig.vlans[
                      blockSwitchConfig[key].vlan.taggedVlans[i]
                    ]?.ipv4;
                }

                vlanLocalMap.add(blockSwitchConfig[key].vlan.taggedVlans[i]);
              }

              if (blockSwitchConfig[key].vlan.untaggedVlan > 0) {
                if (
                  taggedMapping[blockSwitchConfig[key].vlan.untaggedVlan] &&
                  taggedMapping[
                    blockSwitchConfig[key].vlan.untaggedVlan
                  ].includes(key)
                ) {
                  let arr =
                    taggedMapping[blockSwitchConfig[key].vlan.untaggedVlan];
                  arr = arr.filter((item: any) => item !== key);
                  taggedMapping[blockSwitchConfig[key].vlan.untaggedVlan] = arr;
                  if (
                    taggedMapping[blockSwitchConfig[key].vlan.untaggedVlan]
                      .length == 0
                  ) {
                    delete taggedMapping[
                      blockSwitchConfig[key].vlan.untaggedVlan
                    ];
                  }
                }
                if (untaggedMapping[blockSwitchConfig[key].vlan.untaggedVlan]) {
                  let temp1 =
                    untaggedMapping[blockSwitchConfig[key].vlan.untaggedVlan];
                  temp1.push(key);
                  untaggedMapping[blockSwitchConfig[key].vlan.untaggedVlan] =
                    temp1;
                } else {
                  let temp1 = [] as any;
                  temp1.push(key);
                  untaggedMapping[blockSwitchConfig[key].vlan.untaggedVlan] =
                    temp1;
                }

                if (
                  switchConfig.vlans[blockSwitchConfig[key].vlan.untaggedVlan]
                    ?.ipv4
                ) {
                  l3sviMap[blockSwitchConfig[key].vlan.untaggedVlan] =
                    switchConfig.vlans[
                      blockSwitchConfig[key].vlan.untaggedVlan
                    ]?.ipv4;
                }

                vlanLocalMap.add(blockSwitchConfig[key].vlan.untaggedVlan);
              }
            }
          }
        }
      }

      this.info(
        `/enableVlan -- user:unknown macAddress: ${macAddress} Tagged Mapping Data: ${JSON.stringify(
          taggedMapping
        )}} Untagged Mapping Data: ${JSON.stringify(
          untaggedMapping
        )} L3SVI Map : ${JSON.stringify(l3sviMap)} VlanMap: ${JSON.stringify(
          vlanLocalMap
        )}`
      );

      //setting or overwriting svip/dhcp values for LAG Vlans
      let lagData = _.cloneDeep(switchConfig.lag);
      for (let i = 0; i < lagData?.length; i++) {
        let vlan = lagData[i].vlan;
        if (lagData[i]?.svip || lagData[i]?.dhcp) {
          if (vlan?.untaggedVlan) {
            if (!l3sviMap[vlan.untaggedVlan]) {
              l3sviMap[vlan.untaggedVlan] = {} as any;
            }
            if (lagData[i]?.svip) {
              l3sviMap[vlan.untaggedVlan]["subnet"] = [{
                "prefix": lagData[i]?.svip
              }] as any;
            }
            if (lagData[i]?.dhcp && lagData[i]?.dhcp?.enabled == true) {
              l3sviMap[vlan.untaggedVlan]["dhcp"] = {
                "relay-server": lagData[i]?.dhcp['relay-server'],
                "circuit-id-format": "string"
              } as any;
            }
          }
          if (vlan?.taggedVlans?.length) {
            for (let j = 0; j < vlan?.taggedVlans?.length; j++) {
              if (!l3sviMap[vlan.taggedVlans[j]]) {
                l3sviMap[vlan.taggedVlans[j]] = {} as any;
              }
              if (lagData[i]?.svip) {
                l3sviMap[vlan.taggedVlans[j]]["subnet"] = [{
                  "prefix": lagData[i]?.svip
                }] as any;
              }
              if (lagData[i]?.dhcp && lagData[i]?.dhcp?.enabled == true) {
                l3sviMap[vlan.taggedVlans[j]]["dhcp"] = {
                  "relay-server": lagData[i]?.dhcp['relay-server'],
                  "circuit-id-format": "string"
                } as any;
              }
            }
          }
        }
      }

      vlanLocalMap.forEach((value) => {
        let key: string = JSON.stringify(value);
        if (key == "1") {
          vlan1Present = true;
        }

        let interfaceObj: any = JSON.parse(JSON.stringify(wanSwitchObj));

        interfaceObj.vlan.id = value;

        if (untaggedMapping[key]) {
          let localObj: any = {
            "select-ports": untaggedMapping[key],
            "vlan-tag": "un-tagged",
          };

          if (
            key != "1" &&
            (deviceType?.ports &&
              deviceType?.ports?.capabilities &&
              deviceType?.ports?.capabilities["pvidSupport"]
            )
          ) {
            localObj["pvid"] = true;
          }

          interfaceObj.ethernet.push(localObj);
        }

        if (taggedMapping[key]) {
          let localObj = {
            "select-ports": taggedMapping[key],
            "vlan-tag": "tagged",
          };
          interfaceObj.ethernet.push(localObj);
        }

        if (switchConfig.stpProtocol == "mstp") {
          interfaceObj.vlan["stp-instance"] = 1;
        }

        this.info(`enableVlan: macAddress: ${macAddress} l3svipMap for vlan: ${key}: ${JSON.stringify(l3sviMap[key])}`)

        if (l3sviMap[key]) {
          interfaceObj["ipv4"] = l3sviMap[key];
          interfaceObj["ipv4"]["addressing"] = "static";

          if (interfaceObj["ipv4"].multicast) {
            if (!interfaceObj["ipv4"].multicast["enable"]) {
              delete interfaceObj["ipv4"].multicast;
            } else {
              delete interfaceObj["ipv4"].multicast["enable"];
              igmpConfig["igmp-snooping-enable"] = true;
              igmpConfig["present"] = true;

              if(interfaceObj["ipv4"].multicast.igmp["querier-enable"]){
                igmpConfig["querier-enable"] = true;
              }

              if(interfaceObj["ipv4"].multicast["unknown-multicast-flood-control"]){
                igmpConfig["unknown-multicast-flood-control"] = true;
              }

            }
          }

          if (interfaceObj["ipv4"]?.dhcpSnooping?.enable) {
            delete interfaceObj["ipv4"]?.dhcpSnooping;
            interfaceObj["ipv4"]["dhcp-snoop-vlan-enable"] = true;
          } else {
            delete interfaceObj["ipv4"]?.dhcpSnooping;
          }

          if (interfaceObj["ipv4"]?.arpInspect?.enable) {
            delete interfaceObj["ipv4"]?.arpInspect;
            interfaceObj["ipv4"]["ip-arp-inspect-vlan"] = {
              "vlan-enable": true
            };
          } else {
            delete interfaceObj["ipv4"]?.arpInspect;
          }

          if (
            interfaceObj["ipv4"] &&
            Object.keys(interfaceObj["ipv4"]).length == 0
          ) {
            delete interfaceObj["ipv4"];
          }
        }

        if (
          switchConfig?.staticRouting?.gateway &&
          interfaceObj?.ipv4 &&
          interfaceObj?.ipv4?.subnet &&
          switchConfig?.staticRouting?.gateway.length > 0 &&
          interfaceObj?.ipv4?.subnet.length > 0
        ) {
          let add = [] as any;
          for (
            let gatewayIndex = 0;
            gatewayIndex < switchConfig.staticRouting.gateway.length;
            gatewayIndex++
          ) {
            for (
              let subnetIndex = 0;
              subnetIndex < interfaceObj.ipv4.subnet.length;
              subnetIndex++
            ) {
              const addr = ipaddr.parse(
                switchConfig.staticRouting.gateway[gatewayIndex].nexthop
              );

              if (
                addr.match(
                  ipaddr.parseCIDR(
                    interfaceObj["ipv4"].subnet[subnetIndex].prefix
                  )
                )
              ) {
                add.push(switchConfig.staticRouting.gateway[gatewayIndex]);
              }
            }
          }
          if (add.length > 0) {
            interfaceObj.ipv4["gateway"] = add;
          }
        }

        interfaceConfiguration.push(interfaceObj);
      });

      if (!vlan1Present) {
        let interfaceObj: any = JSON.parse(JSON.stringify(wanSwitchObj));
        let localObj: any = {
          "select-ports": [],
          "vlan-tag": "un-tagged",
        };

        interfaceObj.ethernet.push(localObj);

        if (switchConfig.stpProtocol == "mstp") {
          interfaceObj.vlan["stp-instance"] = 1;
        }
        interfaceConfiguration.push(interfaceObj);
      }

      this.info(
        `/enableVlan -- user:unknown macAddress: ${macAddress} Config Build: ${JSON.stringify(
          interfaceConfiguration
        )}} `
      );

      return {
        configuration: interfaceConfiguration,
        vlanMap: vlanLocalMap,
        igmpConfig: igmpConfig,
      };
    } catch (error) {
      this.error(`/enableVlan -- user:unknown macAddress: ${macAddress} Error: ${JSON.stringify(error)}`);
    }
  }

  private addToMapping(mapping: Map<number, string[]>, vlanId: number, port: string) {
    if (!vlanId || vlanId <= 0) return;
    const list = mapping.get(vlanId) ?? [];
    if (!list.includes(port)) list.push(port);
    mapping.set(vlanId, list);
  }

  private sanitizeIPv4ForInterface(ipv4: any, igmpConfig: any) {
    if (!ipv4 || Object.keys(ipv4).length === 0) return undefined;

    const v4 = _.cloneDeep(ipv4);

    // multicast -> IGMP snooping aggregation
    if (v4?.multicast) {
      if (!v4?.multicast?.enable) {
        delete v4?.multicast;
      } else {
        delete v4?.multicast?.enable;
        igmpConfig["igmp-snooping-enable"] = true;
        igmpConfig["present"] = true;

        if (v4?.multicast?.igmp?.["querier-enable"]) {
          igmpConfig["querier-enable"] = true;
        }
        if (v4?.multicast?.["unknown-multicast-flood-control"]) {
          igmpConfig["unknown-multicast-flood-control"] = true;
        }
      }
    }

    // dhcp snooping normalize
    if (v4?.dhcpSnooping?.enable) {
      delete v4?.dhcpSnooping;
      v4["dhcp-snoop-vlan-enable"] = true;
    } else {
      delete v4?.dhcpSnooping;
    }

    // arp inspect normalize
    if (v4?.arpInspect?.enable) {
      delete v4?.arpInspect;
      v4["ip-arp-inspect-vlan"] = { "vlan-enable": true };
    } else {
      delete v4?.arpInspect;
    }

    v4["addressing"] = "static";
    return v4;
  }

  private applyLagL3Overrides(lag: any[], l3sviMap: Map<number, any>) {
    if (!Array.isArray(lag) || lag.length === 0) return;
    for (const entry of lag) {
      const vlan = entry?.vlan;
      if (!vlan || (!entry?.svip && !entry?.dhcp)) continue;

      const upd = (vid: number) => {
        if (!vid || vid <= 0) return;
        const cur = l3sviMap.get(vid) ?? {};
        if (entry?.svip) {
          cur["subnet"] = [{ prefix: entry.svip }];
        }
        if (entry?.dhcp?.enabled === true) {
          cur["dhcp"] = {
            "relay-server": entry?.dhcp["relay-server"],
            "circuit-id-format": "string",
          };
        }
        l3sviMap.set(vid, cur);
      };

      if (vlan?.untaggedVlan) upd(Number(vlan.untaggedVlan));
      if (Array.isArray(vlan?.taggedVlans)) {
        for (const tv of vlan.taggedVlans) upd(Number(tv));
      }
    }
  }

  // Collapse a selected port list to ["Ethernet*"] when it includes all ports
  private compressSelectPorts(selected: string[] | undefined, allPorts: string[]): string[] | undefined {
    if (!selected || selected.length === 0) return undefined;
    const set = new Set(selected);
    if (allPorts.length > 0 && allPorts.every((p) => set.has(p))) {
      return ["Ethernet*"];
    }
    return selected;
  }

  // Given sorted numeric VLAN ids, produce consecutive ranges
  private toConsecutiveRanges(ids: number[]): { start: number; end: number }[] {
    if (!ids || ids.length === 0) return [];
    const out: { start: number; end: number }[] = [];
    let start = ids[0];
    let prev = ids[0];
    for (let i = 1; i < ids.length; i++) {
      const cur = ids[i];
      if (cur === prev + 1) {
        prev = cur;
        continue;
      }
      out.push({ start, end: prev });
      start = prev = cur;
    }
    out.push({ start, end: prev });
    return out;
  }

  private hasValidIPv4(ipv4: any): boolean {
    /*
      A VLAN's ipv4 section is considered "configured" (thus we must emit an L3 SVI)
      ONLY if at least one of the following is true:
        - subnet: an array containing at least one object with a non-empty 'prefix'
        - dhcp: object containing a non-empty 'relay-server'
        - multicast: object with enable === true
        - dhcpSnooping: object with enable === true
        - arpInspect: object with enable === true
      The presence of default / passive fields (e.g. addressing) alone is not sufficient.
    */
    if (!ipv4 || typeof ipv4 !== 'object') return false;

    const {subnet, dhcp, multicast, dhcpSnooping, arpInspect} = ipv4;

    // subnet array with at least one valid prefix
    if (Array.isArray(subnet) && subnet.some(s =>
        s && typeof s === 'object' &&
        typeof s.prefix === 'string' &&
        s.prefix.trim().length > 0
    )) {
      return true;
    }

    // dhcp relay configured
    if (dhcp &&
        typeof dhcp === 'object' &&
        typeof dhcp['relay-server'] === 'string' &&
        dhcp['relay-server'].trim().length > 0) {
      return true;
    }

    // multicast explicitly enabled
    if (multicast &&
        typeof multicast === 'object' &&
        multicast.enable === true) {
      return true;
    }

    // dhcp snooping enabled
    if (dhcpSnooping &&
        typeof dhcpSnooping === 'object' &&
        dhcpSnooping.enable === true) {
      return true;
    }

    // arp inspection enabled
    if (arpInspect &&
        typeof arpInspect === 'object' &&
        arpInspect.enable === true) {
      return true;
    }

    return false;
  }

  async enableVlan(switchConfig: any, deviceType: any, macAddress: any) {
    try {
      this.info(`/enableVlan -- user:unknown macAddress: ${macAddress} start`);

      const interfaceConfiguration: any[] = [];
      const taggedMapping = new Map<number, string[]>();
      const untaggedMapping = new Map<number, string[]>();
      const l3sviMap = new Map<number, any>();
      const vlanLocalMap = new Set<number>();
      const blockSwitchConfig = switchConfig.portsConfiguration || {};
      const pvidSupport = !!deviceType?.ports?.capabilities?.["pvidSupport"];

      const allPorts = Object.keys(blockSwitchConfig).sort();

      let igmpConfig: any = {
        present: false,
        "igmp-snooping-enable": false,
        "querier-enable": false,
        "unknown-multicast-flood-control": false,
      };

      // Build port→VLAN mappings and seed L3 SVI
      for (const port of Object.keys(blockSwitchConfig)) {
        const pc = blockSwitchConfig[port];
        if (!pc || Object.keys(pc).length === 0 || !pc.vlan) continue;

        const mode = pc.vlan.mode;
        if (mode === "Access") {
          const untag = Number(pc.vlan.untaggedVlan || 0);
          if (untag > 0) {
            this.addToMapping(untaggedMapping, untag, port);
            vlanLocalMap.add(untag);
            const ipv4 = switchConfig?.vlans?.[untag]?.ipv4;
            if (this.hasValidIPv4(ipv4)) l3sviMap.set(untag, _.cloneDeep(ipv4));
          }
        } else if (mode === "Trunk") {
          const taggedVlans: number[] = (pc?.vlan?.taggedVlans || []).map((v: any) => Number(v));
          for (const tv of taggedVlans) {
            this.addToMapping(taggedMapping, tv, port);
            vlanLocalMap.add(tv);
            const ipv4 = switchConfig?.vlans?.[tv]?.ipv4;
            if (this.hasValidIPv4(ipv4)) l3sviMap.set(tv, _.cloneDeep(ipv4));
          }

          const untag = Number(pc.vlan.untaggedVlan || 0);
          if (untag > 0) {
            const cur = taggedMapping.get(untag);
            if (cur) {
              taggedMapping.set(untag, cur.filter((p) => p !== port));
              if ((taggedMapping.get(untag) || []).length === 0) taggedMapping.delete(untag);
            }
            this.addToMapping(untaggedMapping, untag, port);
            vlanLocalMap.add(untag);
            const ipv4 = switchConfig?.vlans?.[untag]?.ipv4;
            if (this.hasValidIPv4(ipv4)) l3sviMap.set(untag, _.cloneDeep(ipv4));
          }
        }
      }

      this.applyLagL3Overrides(_.cloneDeep(switchConfig.lag), l3sviMap);

      const vlan1Present = vlanLocalMap.has(1);

      // Partition VLANs: L3 vs L2-only (only L2 groups are eligible for range compression)
      const l3Vlans: number[] = [];
      const l2Vlans: number[] = [];
      for (const vid of vlanLocalMap) {
        if (l3sviMap.has(vid)) l3Vlans.push(vid);
        else l2Vlans.push(vid);
      }

      // 1) Emit L3 VLANs individually (retain per-VLAN semantics), but compress port lists to ["Ethernet*"] where applicable
      for (const vlanId of l3Vlans.sort((a, b) => a - b)) {
        const interfaceObj: any = _.cloneDeep(wanSwitchObj);
        interfaceObj.vlan.id = vlanId;

        const untagPortsRaw = untaggedMapping.get(vlanId) || [];
        const tagPortsRaw = taggedMapping.get(vlanId) || [];
        const untagPorts = this.compressSelectPorts([...untagPortsRaw].sort(), allPorts);
        const tagPorts = this.compressSelectPorts([...tagPortsRaw].sort(), allPorts);

        if (untagPorts && untagPorts.length) {
          const localObj: any = { "select-ports": untagPorts, "vlan-tag": "un-tagged" };
          if (vlanId !== 1 && pvidSupport) localObj["pvid"] = true;
          interfaceObj.ethernet.push(localObj);
        }
        if (tagPorts && tagPorts.length) {
          interfaceObj.ethernet.push({ "select-ports": tagPorts, "vlan-tag": "tagged" });
        }

        if (switchConfig.stpProtocol === "mstp") {
          interfaceObj.vlan["stp-instance"] = 1;
        }

        const ipv4Raw = l3sviMap.get(vlanId);
        if (ipv4Raw) {
          const ipv4 = this.sanitizeIPv4ForInterface(ipv4Raw, igmpConfig);
          if (ipv4) interfaceObj["ipv4"] = ipv4;

          const gateways = switchConfig?.staticRouting?.gateway;
          if (Array.isArray(gateways) && gateways.length > 0 && interfaceObj?.ipv4?.subnet?.length > 0) {
            const add: any[] = [];
            for (const gw of gateways) {
              const addr = ipaddr.parse(gw.nexthop);
              for (const sn of interfaceObj.ipv4.subnet) {
                if (addr.match(ipaddr.parseCIDR(sn.prefix))) {
                  add.push(gw);
                }
              }
            }
            if (add.length > 0) interfaceObj.ipv4["gateway"] = add;
          }
        }

        interfaceConfiguration.push(interfaceObj);
      }

      // 2) Group L2 VLANs by identical port selection (post-compression) and emit ranges when supported
      type L2Group = {
        key: string;
        vlanIds: number[];
        untagPorts?: string[];
        tagPorts?: string[];
        containsVlan1: boolean;
      };
      const l2Groups = new Map<string, L2Group>();

      for (const vlanId of l2Vlans.sort((a, b) => a - b)) {
        const untagPorts = this.compressSelectPorts([...(untaggedMapping.get(vlanId) || [])].sort(), allPorts);
        const tagPorts = this.compressSelectPorts([...(taggedMapping.get(vlanId) || [])].sort(), allPorts);

        // Signature ignores pvid (we handle pvid for group after we know if VLAN 1 is inside)
        const sig = JSON.stringify({ untag: untagPorts || [], tag: tagPorts || [] });
        const g = l2Groups.get(sig) ?? { key: sig, vlanIds: [], untagPorts, tagPorts, containsVlan1: false };
        g.vlanIds.push(vlanId);
        if (vlanId === 1) g.containsVlan1 = true;
        l2Groups.set(sig, g);
      }

      for (const g of l2Groups.values()) {
        // const ranges = this.toConsecutiveRanges(g.vlanIds);

        for (let vlanId of g.vlanIds) {
          const interfaceObj: any = _.cloneDeep(wanSwitchObj);

          interfaceObj.vlan.id = vlanId;

          if (g.untagPorts && g.untagPorts.length) {
            const localObj: any = { "select-ports": g.untagPorts, "vlan-tag": "un-tagged" };
            if (!g.containsVlan1 && pvidSupport) localObj["pvid"] = true;
            interfaceObj.ethernet.push(localObj);
          }
          if (g.tagPorts && g.tagPorts.length) {
            interfaceObj.ethernet.push({ "select-ports": g.tagPorts, "vlan-tag": "tagged" });
          }

          if (switchConfig.stpProtocol === "mstp") {
            interfaceObj.vlan["stp-instance"] = 1;
          }

          interfaceConfiguration.push(interfaceObj);
        }


        // for (const r of ranges) {
        //   const interfaceObj: any = _.cloneDeep(wanSwitchObj);
        //   // Schema: use "id-range" when available; adjust to your device schema if different.
        //   if(r.end > r.start){
        //     interfaceObj.vlan = {
        //       "range-start": r.start,
        //       "range-end": r.end
        //     };
        //   }else{
        //     interfaceObj.vlan.id = r.start;
        //   }

        //   if (g.untagPorts && g.untagPorts.length) {
        //     const localObj: any = { "select-ports": g.untagPorts, "vlan-tag": "un-tagged" };
        //     if (!g.containsVlan1 && pvidSupport) localObj["pvid"] = true;
        //     interfaceObj.ethernet.push(localObj);
        //   }
        //   if (g.tagPorts && g.tagPorts.length) {
        //     interfaceObj.ethernet.push({ "select-ports": g.tagPorts, "vlan-tag": "tagged" });
        //   }

        //   if (switchConfig.stpProtocol === "mstp") {
        //     interfaceObj.vlan["stp-instance"] = 1;
        //   }

        //   interfaceConfiguration.push(interfaceObj);
        // }
      }

      // Ensure VLAN 1 existence as empty interface if still not present anywhere
      if (!vlan1Present) {
        const interfaceObj: any = _.cloneDeep(wanSwitchObj);
        interfaceObj.ethernet.push({ "select-ports": [], "vlan-tag": "un-tagged" });
        if (switchConfig.stpProtocol === "mstp") {
          interfaceObj.vlan["stp-instance"] = 1;
        }
        interfaceConfiguration.push(interfaceObj);
      }

      this.info(`/enableVlan -- user:unknown mac:${macAddress} built ${interfaceConfiguration.length} vlan interfaces`);

      return {
        configuration: interfaceConfiguration,
        vlanMap: vlanLocalMap,
        igmpConfig: igmpConfig,
      };
    } catch (error) {
      this.error(`/enableVlan -- user:unknown macAddress: ${macAddress} Error: ${JSON.stringify(error)}`);
    }
  }

  sortEthernetStatus(field: string, order: string, data: any) {
    const fieldName = sortPortMapping[field];
    data = Object.fromEntries(
      Object.entries(data)
        .sort(([key1, value1], [key2, value2]) => {
          let dataValue1 = (value1 as any)[fieldName];
          let dataValue2 = (value2 as any)[fieldName];

          if (field === 'Trunk VLAN') {
            dataValue1 = Array.isArray(dataValue1) && dataValue1.length > 0 ? dataValue1[0] : null;
            dataValue2 = Array.isArray(dataValue2) && dataValue2.length > 0 ? dataValue2[0] : null;
          }

          let aValue = (dataValue1 == undefined || dataValue1 == null) ? (order === 'ASC' ? Infinity : -Infinity) : dataValue1;
          let bValue = (dataValue2 == undefined || dataValue2 == null) ? (order === 'ASC' ? Infinity : -Infinity) : dataValue2;

          if (order === 'ASC') {
            return aValue > bValue ? 1 : aValue < bValue ? -1 : 0;
          } else {
            return aValue < bValue ? 1 : aValue > bValue ? -1 : 0;
          }
        })
    );
    return data;
  }

}
