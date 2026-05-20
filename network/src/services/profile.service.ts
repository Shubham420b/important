import { BindingScope, inject, injectable } from "@loopback/core";
import { repository } from "@loopback/repository";
import { Request, RestBindings } from "@loopback/rest";
import PromisePool from "@supercharge/promise-pool/dist";
import { isEqual } from "lodash";
import {
  CATEGORY_AP,
  TX_MAPPING,
  defaulRFProfile,
} from "../constants";
import { NUMBER_OF_LAG, portConfiguration } from "../global";
import { BaseLogger } from "../logging";
import {
  InfrastructureRepository,
  InheritRepository,
  ProfileRepository,
  VenueRepository,
} from "../repositories";
import _ from 'lodash';
import Ajv from "ajv";
import {apServicesProperty, inheritPortsProperty, modelProperty} from '../models/approfile.constants';
import {radioProperty, servicesProperty} from '../models/rfprofile.constant';
import {modelsSwitchProfileProperty, switchEthernetProperty, switchServicesProperty} from '../models/switch-config.constants';
const ajv = new Ajv();

@injectable({ scope: BindingScope.TRANSIENT })
export class ProfileService extends BaseLogger {
  constructor(
    @repository(InfrastructureRepository)
    public infrastructureRepository: InfrastructureRepository,
    @repository(InheritRepository)
    public inheritRepository: InheritRepository,
    @repository(VenueRepository)
    public venueRepository: VenueRepository,
    @repository(ProfileRepository)
    public profileRepository: ProfileRepository,
    @inject(RestBindings.Http.REQUEST, { optional: true })
    protected req: Request
  ) {
    super({
      method: req?.method || "profileService",
      identifier: `user:${(req?.headers?.user as any)?.sub || "ProfileService"}`,
      url: req?.url || "URL//",
      os: Util.currentOS(req?.headers),
      browser: Util.currentBrowser(req?.headers)
    });
  }

  async G6Present(radios: any) {

    try {

      this.debug(
        `/G6Present -- radios: ${JSON.stringify(radios)}`
      );

      var present6G = false;
      radios.map((radio: any) => {
        if (radio == "6G") {
          present6G = true;
        }
      });

      return present6G;
    } catch (err) {
      this.error(
        `G6Present:  Error while checking 6GHz band :  ${Util.stringifyError(
          err
        )}`
      );
      throw err;
    }
  }

  async validBands(radios: any) {

    try {

      this.debug(
        `/validBands -- radios: ${JSON.stringify(radios)}`
      );

      var present6G = false;
      var otherBands = false;
      radios.map((radio: any) => {
        if (radio == "2G" || radio == "5G") {
          otherBands = true;
        }

        if (radio == "6G") {
          present6G = true;
        }
      });

      if (present6G && otherBands) {
        return false;
      }
      return true;
    } catch (err) {
      this.error(
        `validBands:  Error while checking valid bands :  ${Util.stringifyError(
          err
        )}`
      );
      throw err;
    }
  }

  async checkRadios(radios: any) {

    try {

      this.debug(
        `/checkRadios -- radios: ${JSON.stringify(radios)}`
      );

      if (
        radios.filter((radio: any) => radio.band == "2G").length > 1 ||
        radios.filter((radio: any) => radio.band == "5G").length > 1 ||
        radios.filter((radio: any) => radio.band == "6G").length > 1
      )
        return false;
      return true;

    } catch (err) {
      this.error(
        `checkRadios:  Error while checking radios :  ${Util.stringifyError(
          err
        )}`
      );
      throw err;
    }
  }

  async validate6GHz(infraTypeId: any, newConfiguration: any) {

    try {

      this.debug(
        `/validate6GHz -- newConfiguration: ${JSON.stringify(newConfiguration)} infraTypeId: ${infraTypeId}`
      );

      var oldRadios = newConfiguration["radios"];

      const deviceTypes = await global.infraTypeCache.get(infraTypeId);

      if (!deviceTypes.bands.includes("6G")) {
        if (oldRadios != null && Array.isArray(oldRadios) && oldRadios.length) {
          oldRadios = oldRadios.filter((radio) => radio.band !== "6G");
        }
      }

      newConfiguration["radios"] = oldRadios;
      return newConfiguration;

    } catch (err) {
      this.error(
        `validate6GHz:  Error while validating 6GHz band :  ${Util.stringifyError(
          err
        )}`
      );
      throw err;
    }
  }

  validateModelVlanConfig(model: any, modelIndex: any) {
    try {
      if (!model.Ports || !Array.isArray(model.Ports)) {
        return;
      }

      for (const port of model.Ports) {
        if (port.vlan && port?.taggedVlans && port?.taggedVlans?.length > 0) {
          // Check if the port's VLAN exists in its taggedVlans
          if (port?.taggedVlans?.includes(port?.vlan)) {
            Util.throwCustomError(
              403,
              `Model ${modelIndex}: Port ${port.name} has invalid VLAN configuration - VLAN ${port.vlan} cannot be both the port VLAN and in taggedVlans`,
              ErrorCode.INVALID_MODELCONFIG
            );
          }
        }
      }
    } catch (err) {
      this.error(
        `validateModelVlanConfig: Error while validating VLAN configuration for model ${modelIndex}: ${Util.stringifyError(err)}`
      );
      throw err;
    }
  }

  async validateAPModel(requestModel:any, dbModel: any, identityId: any) {

    try {

      this.debug(
        `/validateAPModel -- user: ${identityId} requestModel: ${JSON.stringify(requestModel)} dbModel: ${JSON.stringify(dbModel)}`
      );

      for(let modelIndex in requestModel){

        if(
          requestModel[modelIndex].lanPort !== dbModel[modelIndex].lanPort ||
          requestModel[modelIndex].uplinkPort !== dbModel[modelIndex].uplinkPort ||
          requestModel[modelIndex].usbPort !== dbModel[modelIndex].usbPort
        ){
          Util.throwCustomError(
            400,
            ErrorMessage.INVALID_APPROFILE_CHANGE,
            ErrorCode.INVALID_APPROFILE_CHANGE
          );
        }

        this.validateModelVlanConfig(requestModel[modelIndex], modelIndex);

        let portsList = [] as any;

        if(dbModel[modelIndex].lanPort === 1){
          portsList.push("LAN");
        }else{
          for (var i = 0; i < dbModel[modelIndex].lanPort; i++) {
            let name = "LAN" + (i + 1);
            portsList.push(name);
          }
        }

        requestModel[modelIndex].Ports.map((prt:any) => {
          if(!portsList.includes(prt.name)){
            Util.throwCustomError(
              400,
              ErrorMessage.INVALID_APPROFILE_CHANGE,
              ErrorCode.INVALID_APPROFILE_CHANGE
            );
          }
        })

      }



    } catch (err) {
      this.error(
        `validateAPModel: user: ${identityId}  Error while validating AP Model :  ${Util.stringifyError(
          err
        )}`
      );
      throw err;
    }
  }

  async validatePortMirror(modelProfile:any, identId: any){
    try {

      this.debug(
        `/validatePortMirror -- user:${identId} modelProfile: ${JSON.stringify(modelProfile)}`
      );

      if(modelProfile?.portMirror && modelProfile?.portMirror?.enable){

        let portMirror = _.cloneDeep(modelProfile.portMirror)

        let analysisPortMap = {} as any;

        for(let mirrorIndex = 0; mirrorIndex < portMirror.mirror.length; mirrorIndex++) {

          let eth = portMirror.mirror[mirrorIndex]["analysis-port"];

          if(analysisPortMap[eth]){
            this.error(`Error: Duplicate Analysis Port found in the request`);
              Util.throwCustomError(
                400,
                ErrorMessage.DUPLICATE_ANALYSIS_PORT,
                ErrorCode.DUPLICATE_ANALYSIS_PORT
              );
          }


          if(modelProfile.portsConfiguration[eth]?.vlan && modelProfile.portsConfiguration[eth].vlan?.mode == "Trunk"){
            this.error(`Error: Trunk Port can't be analysis port`);
            Util.throwCustomError(
              400,
              ErrorMessage.TRUNK_ANAYLYSIS_PORT,
              ErrorCode.TRUNK_ANAYLYSIS_PORT
            );
          }

          if(portMirror.mirror[mirrorIndex]["monitor-ports"].includes(eth)){
            this.error(`Error: Analysis port and monitor port cannot be same`);
            Util.throwCustomError(
              400,
              ErrorMessage.ANALYSIS_MONITOR_PORT_SAME,
              ErrorCode.ANALYSIS_MONITOR_PORT_SAME
            );
          }

          analysisPortMap[eth] = true;
        }
      }



      return;
    } catch (err) {
      this.error(
        `validatePortMirror:  Error while validating Port Mirror :  ${Util.stringifyError(
          err
        )}`
      );
      throw err;
    }

  }

  async validatePortIsolation(modelProfile:any, identId: any){
    try {

      this.debug(
        `/validatePortIsolation -- user:${identId} modelProfile: ${JSON.stringify(modelProfile)}`
      );

      if(modelProfile?.portIsolation && modelProfile?.portIsolation?.enable){

        let portIsolation = _.cloneDeep(modelProfile.portIsolation)

        for(let mirrorIndex = 0; mirrorIndex < portIsolation.sessions.length; mirrorIndex++) {

          let downlink = portIsolation.sessions[mirrorIndex].downlink["interface-list"];
          let uplink = portIsolation.sessions[mirrorIndex].uplink["interface-list"];

          const filteredArray = downlink.filter((value:any) => uplink.includes(value));

          if(filteredArray.length){
            this.error(`Error: Duplicate Uplink Port and downlink found in the request`);
            Util.throwCustomError(
              400,
              ErrorMessage.SAME_UPLINK_DOWNLINK_PORT,
              ErrorCode.SAME_UPLINK_DOWNLINK_PORT
            );
          }

        }
      }



      return;
    } catch (err) {
      this.error(
        `validatePortIsolation: user:${identId} Error while validating Port Isolation :  ${Util.stringifyError(
          err
        )}`
      );
      throw err;
    }

  }

  async validateVoiceVlan(modelProfile: any, identId: any) {
    try {
      this.debug(
        `/validateVoiceVlan -- user:${identId} modelProfile: ${JSON.stringify(modelProfile)}`
      );

      if (modelProfile?.voiceVlanId) {
        let vlans = [] as any;
        for (let key in modelProfile.vlans) {
          vlans.push(parseInt(key));
        }

        if (!vlans?.includes(modelProfile?.voiceVlanId)) {
          this.error(`Error: ${ErrorMessage.INVALID_VOICE_VLAN}`);
          Util.throwCustomError(
            400,
            ErrorMessage.INVALID_VOICE_VLAN,
            ErrorCode.INVALID_VOICE_VLAN
          );
        }
      }

    } catch (err) {
      this.error(
        `validateVoiceVlan: user:${identId} Error while validating voiceVlan :  ${Util.stringifyError(
          err
        )}`
      );
      throw err;
    }
  }

  async validateLAG(modelProfile: any, identId: any) {
    try {
      this.debug(
        `/validateLAG -- user:${identId} modelProfile: ${JSON.stringify(modelProfile)}`
      );

      if (modelProfile?.lag && modelProfile?.lag?.length > 0) {

        // validation for max 28 lags
        if (modelProfile?.lag?.length == NUMBER_OF_LAG) {
          this.error(`Error: ${ErrorMessage.MAX_LAGS_REACHED}`);
          Util.throwCustomError(
            400,
            ErrorMessage.MAX_LAGS_REACHED,
            ErrorCode.MAX_LAGS_REACHED
          );
        }

        var lagId = 0;
        var lagName = '';
        let allPorts = [] as any;
        let accessVlanIP = {} as any;
        let trunkVlanIP = {} as any;

        for (let i = 0; i < modelProfile?.lag?.length; i++) {
          let lagData = modelProfile?.lag[i];
          let portsConfig = modelProfile.portsConfiguration;
          let vlans = modelProfile.vlans;
          allPorts = allPorts.concat(lagData.ports);

          // validation for same lag id or name
          if (lagData?.lagId == lagId || lagData?.lagName == lagName) {
            this.error(`Error: ${ErrorMessage.DUPLICATE_LAG}`);
            Util.throwCustomError(
              400,
              ErrorMessage.DUPLICATE_LAG,
              ErrorCode.DUPLICATE_LAG
            );
          }
          lagId = lagData?.lagId;
          lagName = lagData?.lagName;

          if (lagData?.ports?.length > 8) {
            this.error(`Error: ${ErrorMessage.MAX_LAG_PORTS}`);
            Util.throwCustomError(
              400,
              ErrorMessage.MAX_LAG_PORTS,
              ErrorCode.MAX_LAG_PORTS
            );
          }

          if (Object.keys(lagData?.vlan)?.length == 0) {
            this.error(`Error: ${ErrorMessage.REQUIRED_VLAN_FOR_LAG}`);
            Util.throwCustomError(
              400,
              ErrorMessage.REQUIRED_VLAN_FOR_LAG,
              ErrorCode.REQUIRED_VLAN_FOR_LAG
            );
          }

          if ((lagData?.svip && lagData?.vlan) || (lagData?.dhcp?.enabled && lagData?.vlan && lagData?.dhcp?.['relay-server'])) {

            //validate different ip for same access vlan
            let accessVlanId = lagData?.vlan?.untaggedVlan;
            let nativeVlanFromVlans = vlans[accessVlanId];

            if ((accessVlanIP[accessVlanId]?.svip != undefined && accessVlanIP[accessVlanId]?.svip != lagData?.svip) ||
              (lagData?.dhcp?.enabled && accessVlanIP[accessVlanId]?.dhcp != undefined && accessVlanIP[accessVlanId]?.dhcp != lagData?.dhcp?.['relay-server'])
              || (nativeVlanFromVlans?.ipv4?.dhcp != undefined && nativeVlanFromVlans?.ipv4?.dhcp["relay-server"] != lagData?.dhcp?.['relay-server'])) {
              this.error(`Error: ${ErrorMessage.DIFFERENT_IP_FOR_LAG_VLAN}`);
              Util.throwCustomError(
                400,
                ErrorMessage.DIFFERENT_IP_FOR_LAG_VLAN,
                ErrorCode.DIFFERENT_IP_FOR_LAG_VLAN
              );
            }

            accessVlanIP[accessVlanId] = {} as any;
            if (lagData?.svip) accessVlanIP[accessVlanId]['svip'] = lagData?.svip;
            if (lagData?.dhcp?.enabled && lagData?.dhcp?.['relay-server']) accessVlanIP[accessVlanId]['dhcp'] = lagData?.dhcp?.['relay-server'];

            //validate different ip for same trunk vlan
            if (lagData?.vlan?.mode == 'Trunk') {
              for (let trunk = 0; trunk < lagData?.vlan?.taggedVlans?.length; trunk++) {
                let trunkVlanId = lagData?.vlan?.taggedVlans[trunk];
                let trunkVlanFromVlans = vlans[trunkVlanId];
                if ((trunkVlanIP[trunkVlanId]?.svip != undefined && trunkVlanIP[trunkVlanId]?.svip != lagData?.svip) ||
                  (lagData?.dhcp?.enabled && trunkVlanIP[trunkVlanId]?.dhcp != undefined && trunkVlanIP[trunkVlanId]?.dhcp != lagData?.dhcp?.['relay-server'])
                  || (trunkVlanFromVlans?.ipv4?.dhcp != undefined && trunkVlanFromVlans?.ipv4?.dhcp["relay-server"] != lagData?.dhcp?.['relay-server'])) {
                  this.error(`Error: ${ErrorMessage.DIFFERENT_IP_FOR_LAG_VLAN}`);
                  Util.throwCustomError(
                    400,
                    ErrorMessage.DIFFERENT_IP_FOR_LAG_VLAN,
                    ErrorCode.DIFFERENT_IP_FOR_LAG_VLAN
                  );
                }

                trunkVlanIP[trunkVlanId] = {} as any;
                if (lagData?.svip) trunkVlanIP[trunkVlanId]['svip'] = lagData?.svip;
                if (lagData?.dhcp?.enabled && lagData?.dhcp?.['relay-server']) trunkVlanIP[trunkVlanId]['dhcp'] = lagData?.dhcp?.['relay-server'];
              }
            }
          }

          for (let j = 1; j < lagData?.ports.length; j++) {
            let port = lagData?.ports[j];
            let portData = portsConfig[port];
            if (portData.duplex != 'full') {
              this.error(`Error: ${ErrorMessage.FULL_DUPLEX_FOR_LAG}`);
              Util.throwCustomError(
                400,
                ErrorMessage.FULL_DUPLEX_FOR_LAG,
                ErrorCode.FULL_DUPLEX_FOR_LAG
              );
            }

            if (portData.speed != portsConfig[lagData?.ports[j-1]].speed) {
              this.error(`Error: ${ErrorMessage.SAME_SPEED_FOR_LAG}`);
              Util.throwCustomError(
                400,
                ErrorMessage.SAME_SPEED_FOR_LAG,
                ErrorCode.SAME_SPEED_FOR_LAG
              );
            }
          }
        }

        if((new Set(allPorts).size !== allPorts.length) == true) {
          this.error(`Error: ${ErrorMessage.ONE_LAG_FOR_PORT}`);
          Util.throwCustomError(
            400,
            ErrorMessage.ONE_LAG_FOR_PORT,
            ErrorCode.ONE_LAG_FOR_PORT
          );
        }
      }
    } catch (err) {
      this.error(
        `validateLAG: user:${identId} Error while validating LAG :  ${Util.stringifyError(
          err
        )}`
      );
      throw err;
    }
  }

  async validateSwitchProfile(switchProfile:any, identId: any){
    try {

      this.debug(
        `/validateSwitchProfile -- user:${identId} switchProfile: ${JSON.stringify(switchProfile)}`
      );

      for(let modelIndex in switchProfile.switchModels){

        const validateModels = ajv.compile(modelsSwitchProfileProperty);
        const validModel = validateModels(switchProfile.switchModels[modelIndex]);

        this.debug(
          `/validateSwitchProfile -- user:${identId} modelIndex: ${modelIndex} validModel: ${validModel}`
        );

        if(!validModel){
          Util.throwCustomError(
            403,
            `Model ${modelIndex} ${ErrorMessage.INVALID_MODELCONFIG}`,
            ErrorCode.INVALID_MODELCONFIG
          );
        }

        for(let ethIndex in switchProfile.switchModels[modelIndex].portsConfiguration){

          const validateEthernet = ajv.compile(switchEthernetProperty);
          const validEthernet = validateEthernet(switchProfile.switchModels[modelIndex].portsConfiguration[ethIndex]);

          this.debug(
            `/validateSwitchProfile -- user:${identId} modelIndex: ${modelIndex} ethIndex:${ethIndex} validEthernet: ${validEthernet}`
          );

          if(!validEthernet){
            Util.throwCustomError(
              403,
              `Ethernet ${ethIndex} ${ErrorMessage.INVALID_ETHERNET}`,
              ErrorCode.INVALID_ETHERNET
            );
          }

        }

        await this.validatePortMirror(switchProfile.switchModels[modelIndex], identId);

        await this.validatePortIsolation(switchProfile.switchModels[modelIndex], identId);

        await this.validateLAG(switchProfile.switchModels[modelIndex], identId);

        await this.validateVoiceVlan(switchProfile.switchModels[modelIndex], identId);

        if (switchProfile.switchModels[modelIndex].vlans) {
          for (const vlanId in switchProfile.switchModels[modelIndex].vlans) {
            const vlan = switchProfile.switchModels[modelIndex].vlans[vlanId];

            if (vlan?.ipv4) {

              if (vlan?.ipv4?.arpInspect?.enable && !vlan?.ipv4?.dhcpSnooping?.enable) {
                this.error(
                  `VLAN ${vlanId}, switch-model ${modelIndex} has arp-inspect enabled without dhcp-snooping`
                );
                Util.throwCustomError(
                  403,
                  `Model ${modelIndex} ${ErrorMessage.INVALID_MODELCONFIG}`,
                  ErrorCode.INVALID_MODELCONFIG
                );
              }
            }
          }
        }
      }


      const validateSwitchService = ajv.compile(switchServicesProperty);
      const validService = validateSwitchService(switchProfile.services);

      this.debug(
        `/validateSwitchProfile -- user:${identId} validService: ${validService}`
      );

      if(!validService){
        Util.throwCustomError(
          403,
          ErrorMessage.INVALID_SERVICECONFIG,
          ErrorCode.INVALID_SERVICECONFIG
        );
      }

      return;
    } catch (err) {
      this.error(
        `validateSwitchProfile:  Error while validating the switch configuration :  ${Util.stringifyError(
          err
        )}`
      );
      throw err;
    }

  }

  async getStormControlThresholds(speed: number) {
    if (speed >= 10000) {
      return { default: 1000, max: 14881000 };
    } else if (speed == 1000) {
      return { default: 500, max: 1485000 };
    } else {
      return { default: 500, max: 148500 };
    }
  }


  async normalizePortConfig(portConfiguration: Record<string, any>, isInherit: boolean = false) {
    for (const portId in portConfiguration) {
      const port = portConfiguration[portId];

      if (!port.bpduGuard) {
        if (isInherit) {
          port.bpduGuard = "inherit";
        } else {
          port.bpduGuard = {
            enabled: false,
            autoRecoveryIntvlSecs: 300,
          };
        }

      } else {
        if (port.bpduGuard.enabled) {
          if(port.bpduGuard?.autoRecoveryIntvlSecs){
            const interval = port.bpduGuard.autoRecoveryIntvlSecs;
            if (typeof interval != "number" || interval < 30 || interval > 86400) {
              this.error(`Invalid auto-recovery-intvl-secs for port ${portId}`);
              Util.throwCustomError(
                403,
                `${portId} has invalid auto-recovery-intvl-secs: must be between 30 and 86400`,
                ErrorCode.INVALID_ETHERNET
              );
            }
          }else{
            port.bpduGuard = {
              enabled: port.bpduGuard.enabled,
              autoRecoveryIntvlSecs: 300,
            };
          }
        }
      }

      const speed = port.speed ?? 1000;
      const { default: defaultThreshold, max: maxThreshold } = await this.getStormControlThresholds(speed);

      if (!port.stormControl) {
        if (isInherit) {
          port.stormControl = "inherit"
        } else {
          port.stormControl = {
            broadcastPPS: 0,
            multicastPPS: 0,
            unknownUnicastPPS: 0,
          };
        }
      } else if (typeof port.stormControl == "object") {
        port.stormControl.broadcastPPS ??= 0;
        port.stormControl.multicastPPS ??= 0;
        port.stormControl.unknownUnicastPPS ??= 0;

        for (const type of ["broadcastPPS", "multicastPPS", "unknownUnicastPPS"]) {
          const value = port.stormControl[type];
          if (typeof value != "number" || value < 0 || value > maxThreshold) {
            this.error(`Invalid ${type} for port ${portId} with speed ${speed}`);
            Util.throwCustomError(
              403,
              `${portId} has invalid ${type}: must be a non-negative number`,
              ErrorCode.INVALID_ETHERNET
            );
          }
        }
      }

      if (typeof port.isTrusted == "undefined") {
        if (isInherit) {
          port.isTrusted = "inherit";
        } else {
          port.isTrusted = true;
        }
      } else {
        port.isTrusted = port.isTrusted;
      }
    }
  }


  async normalizeSwitchProfile(switchProfile: any) {

    try {
      this.debug(
        `/normalizeSwitchProfile -- switchProfile: ${JSON.stringify(switchProfile)}`
      );

      for (let modelId in switchProfile.switchModels) {

        const model = switchProfile.switchModels[modelId];
        if (model.ipSrcGuard == undefined) {
          model.ipSrcGuard = {
            enable: false
          };
        }

        await this.normalizePortConfig(model.portsConfiguration);
      }
    }
    catch (err) {
      this.error(
        `normalizeSwitchProfile:  Error while normalizing the switch configuration :  ${Util.stringifyError(
          err
        )}`
      );
      throw err;
    }
  }


  async validateAPProfile(apProfile:any, identId: any){
    try {

      this.debug(
        `/validateAPProfile -- user:${identId} apProfile: ${JSON.stringify(apProfile)}`
      );

      for(let modelIndex in apProfile.InfraModels){
        const validateModels = ajv.compile(modelProperty);
        const validModel = validateModels(apProfile.InfraModels[modelIndex]);

        this.debug(
          `/validateAPProfile -- user:${identId} modelIndex: ${modelIndex} validModel: ${validModel}`
        );

        if(!validModel || (modelIndex!= apProfile.InfraModels[modelIndex].infraTypeId)){
          Util.throwCustomError(
            403,
            `Model ${modelIndex} ${ErrorMessage.INVALID_MODELCONFIG}`,
            ErrorCode.INVALID_MODELCONFIG
          );
        }

      }

      const validateAPService = ajv.compile(apServicesProperty);
      const validService = validateAPService(apProfile.services);

      this.debug(
        `/validateAPProfile -- user:${identId} validService: ${validService}`
      );

      if(!validService){
        Util.throwCustomError(
          403,
          ErrorMessage.INVALID_SERVICECONFIG,
          ErrorCode.INVALID_SERVICECONFIG
        );
      }


      return;
    } catch (err) {
      this.error(
        `validateAPProfile:  Error while validating the ap configuration :  ${Util.stringifyError(
          err
        )}`
      );
      throw err;
    }

  }

  async validateProfileConfigurationStructure(profileConfiguration: any, profileTypeId: number, identId: string): Promise<void> {
    try {

      this.info(
        `/validateProfileConfigurationStructure -- user:${identId} profileTypeId: ${profileTypeId} profileConfiguration: ${JSON.stringify(profileConfiguration)}`
      );

      // Check if profileConfiguration is an object
      if (typeof profileConfiguration !== 'object' || profileConfiguration === null || profileConfiguration === undefined) {
        this.error(`Error: profileConfiguration must be an object`);
        Util.throwCustomError(
          400,
          ErrorMessage.INVALID_PROFILE_CONFIG,
          ErrorCode.INVALID_PROFILE_CONFIG
        );
      }

      // Validate based on profile type
      if (profileTypeId === 1) {
        // AP Profile validation
        if (!profileConfiguration?.apProfile) {
          this.error(`Error: apProfile is required for AP profile type`);
          Util.throwCustomError(
            400,
            ErrorMessage.INVALID_PROFILE_CONFIG,
            ErrorCode.INVALID_PROFILE_CONFIG
          );
        }

        if ((!profileConfiguration?.apProfile?.services) || (typeof profileConfiguration?.apProfile?.services !== 'object')) {
          this.error(`Error: apProfile.services is required`);
          Util.throwCustomError(
            400,
            ErrorMessage.INVALID_PROFILE_CONFIG,
            ErrorCode.INVALID_PROFILE_CONFIG
          );
        }

        if (!profileConfiguration?.apProfile?.InfraModels) {
          this.error(`Error: apProfile.InfraModels is required`);
          Util.throwCustomError(
            400,
            ErrorMessage.INVALID_PROFILE_CONFIG,
            ErrorCode.INVALID_PROFILE_CONFIG
          );
        }
      } else if (profileTypeId === 2) {
        // RF Profile validation
        if (!profileConfiguration?.rfProfile) {
          this.error(`Error: rfProfile is required for RF profile type`);
          Util.throwCustomError(
            400,
            ErrorMessage.INVALID_PROFILE_CONFIG,
            ErrorCode.INVALID_PROFILE_CONFIG
          );
        }

        if (!profileConfiguration?.rfProfile?.services) {
          this.error(`Error: rfProfile.services is required`);
          Util.throwCustomError(
            400,
            ErrorMessage.INVALID_PROFILE_CONFIG,
            ErrorCode.INVALID_PROFILE_CONFIG
          );
        }

      } else if (profileTypeId === 3) {
        // Switch Profile validation
        if (!profileConfiguration?.switchProfile) {
          this.error(`Error: switchProfile is required for Switch profile type`);
          Util.throwCustomError(
            400,
            ErrorMessage.INVALID_PROFILE_CONFIG,
            ErrorCode.INVALID_PROFILE_CONFIG
          );
        }

        if (!profileConfiguration?.switchProfile?.services) {
          this.error(`Error: switchProfile.services is required`);
          Util.throwCustomError(
            400,
            ErrorMessage.INVALID_PROFILE_CONFIG,
            ErrorCode.INVALID_PROFILE_CONFIG
          );
        }

        if (!profileConfiguration?.switchProfile?.switchModels) {
          this.error(`Error: switchProfile.switchModels is required`);
          Util.throwCustomError(
            400,
            ErrorMessage.INVALID_PROFILE_CONFIG,
            ErrorCode.INVALID_PROFILE_CONFIG
          );
        }
      } else {
        this.error(`Error: Invalid profileTypeId: ${profileTypeId}`);
        Util.throwCustomError(
          400,
          ErrorMessage.INVALID_PROFILE_TYPE,
          ErrorCode.INVALID_PROFILE_TYPE
        );
      }

    } catch (error) {
      this.error(`validateProfileConfigurationStructure: Error validating profile configuration: ${Util.stringifyError(error)}`);
      throw error;
    }
  }

  async validateProfileConfiguration(profileConfiguration:any, profileTypeId: any, identId: any){
    try {

      this.debug(
        `/validateProfileConfiguration -- user:${identId} profileTypeId: ${profileTypeId} profileConfiguration: ${JSON.stringify(profileConfiguration)}`
      );

      if (Object.keys(profileConfiguration).length == 0) {
        Util.throwCustomError(
          404,
          ErrorMessage.EMPTY_BODY,
          ErrorCode.EMPTY_BODY
        );
      }


      const disallowedProfiles:any = {
        1: ["rfProfile", "switchProfile"],
        2: ["apProfile", "switchProfile"],
        3: ["rfProfile", "apProfile"]
      };

      const allowedProfiles:any = {
        1: "apProfile",
        2: "rfProfile",
        3: "switchProfile"
      };

      if (!profileConfiguration.hasOwnProperty(allowedProfiles[profileTypeId])) {
        Util.throwCustomError(
          403,
          ErrorMessage.INVALID_PROFILE_CONFIG,
          ErrorCode.INVALID_PROFILE_CONFIG
        );
      }

      // Get the disallowed profiles for the given profileTypeId
      const invalidProfiles = disallowedProfiles[profileTypeId] || [];

      // Check if any disallowed profile is present in profileConfig
      invalidProfiles.forEach((profile:any) => {
          if (profileConfiguration.hasOwnProperty(profile)) {
            Util.throwCustomError(
              403,
              ErrorMessage.INVALID_PROFILE_CONFIG,
              ErrorCode.INVALID_PROFILE_CONFIG
            );
          }
      });


      return;
    } catch (err) {
      this.error(
        `validateProfileConfiguration: user:${identId}  Error while validating the rf configuration :  ${Util.stringifyError(
          err
        )}`
      );
      throw err;
    }

  }

  async validateRFProfile(rfProfile:any, identId: any){
    try {

      this.debug(
        `/validateRFProfile -- user:${identId} rfProfile: ${JSON.stringify(rfProfile)}`
      );



      const validateRFService = ajv.compile(servicesProperty);
      const validService = validateRFService(rfProfile.services);

      this.debug(
        `/validateRFProfile -- user:${identId} validService: ${validService}`
      );

      if(!validService){
        Util.throwCustomError(
          403,
          ErrorMessage.INVALID_SERVICECONFIG,
          ErrorCode.INVALID_SERVICECONFIG
        );
      }

      for(let radioIndex in rfProfile.radios){
        const validateRadio = ajv.compile(radioProperty);
        const validRadio = validateRadio(rfProfile.radios[radioIndex]);

        this.debug(
          `/validateRFProfile -- user:${identId} validRadio: ${validRadio}`
        );

        if(!validRadio){
          Util.throwCustomError(
            403,
            ErrorMessage.INVALID_RADIO,
            ErrorCode.INVALID_RADIO
          );
        }

      }


      return;
    } catch (err) {
      this.error(
        `validateRFProfile:  Error while validating the rf configuration :  ${Util.stringifyError(
          err
        )}`
      );
      throw err;
    }

  }

  async validateRequestBody(profileConfiguration:any, profileTypeId: number, identId: any){
    try {

      this.debug(
        `/validateRequestBody -- user:${identId} profileConfiguration: ${JSON.stringify(profileConfiguration)} profileTypeId: ${profileTypeId}`
      );

      await this.validateProfileConfiguration(profileConfiguration, profileTypeId, identId);

      if(profileTypeId == 1){
        await this.validateAPProfile(profileConfiguration.apProfile, identId);
      }

      if(profileTypeId == 2){
        await this.validateRFProfile(profileConfiguration.rfProfile, identId);
      }

      if(profileTypeId == 3){
        await this.normalizeSwitchProfile(profileConfiguration.switchProfile);
        await this.validateSwitchProfile(profileConfiguration.switchProfile, identId);
      }

      return;
    } catch (err) {
      this.error(
        `validateRequestBody:  Error while validating the request body :  ${Util.stringifyError(
          err
        )}`
      );
      throw err;
    }

  }

  async getBlockedRadios(radios: any, identId:any){
    try {

      this.debug(
        `/getBlockedRadios -- user:${identId} radios: ${JSON.stringify(radios)}`
      );

      var blockedRadios = [] as any;

      radios.map((radio:any) => {
        if(!radio.enable){
          blockedRadios.push(radio.band);
        }
      });

      this.debug(
        `/getBlockedRadios -- user:${identId} blockedRadios: ${JSON.stringify(blockedRadios)}`
      );

      return blockedRadios;
    } catch (err) {
      this.error(
        `inheritAPProfile:  Error while creating the inherit configuration :  ${Util.stringifyError(
          err
        )}`
      );
      throw err;
    }

  }

  async generateRadios(configuration: any, addressLine: string, infraTypeId: number) {

    this.info(
      `/generateRadios -- user:unknown configuration : ${JSON.stringify(configuration)} addressLine: ${addressLine}`
    );

    let countryISO = await Util.getISOCountryCode(addressLine, infraTypeId);
    var oldRadios = JSON.parse(JSON.stringify(configuration["radios"]));
    if (
      oldRadios != undefined &&
      oldRadios != null &&
      Array.isArray(oldRadios) &&
      oldRadios.length
    ) {
      oldRadios = oldRadios
        .map((radio: any) => {
          var radio = radio;
          if (radio.enable) {
            delete radio.enable;
            radio.country = countryISO;

            if (radio.rates) {
              let rateObj: any = {
                "basic-rate": [],
                "supported-rates": [],
              };
              if (radio.rates == 12) {
                rateObj["basic-rate"] = [
                  12000, 18000, 24000, 36000, 48000, 54000,
                ];
                rateObj["supported-rates"] = [
                  12000, 18000, 24000, 36000, 48000, 54000,
                ];
              } else if (radio.rates == 24) {
                rateObj["basic-rate"] = [24000, 36000, 48000, 54000];
                rateObj["supported-rates"] = [24000, 36000, 48000, 54000];
              } else if (radio.rates == 36) {
                rateObj["basic-rate"] = [36000, 48000, 54000];
                rateObj["supported-rates"] = [36000, 48000, 54000];
              } else if (radio.rates == 48) {
                rateObj["basic-rate"] = [48000, 54000];
                rateObj["supported-rates"] = [48000, 54000];
              } else if (radio.rates == 54) {
                rateObj["basic-rate"] = [54000];
                rateObj["supported-rates"] = [54000];
              }

              radio.rates = rateObj;
            }

            radio["tx-power"] = TX_MAPPING[radio["tx-power"]];

            return radio;
          }
        })
        .filter((radio: any) => {
          if (radio) return radio;
        });
    } else {
      oldRadios = JSON.parse(
        JSON.stringify(defaulRFProfile.profileConfiguration.rfProfile.radios)
      );

      oldRadios = oldRadios.map((radio: any) => {
        var radio = radio;

        if (radio.enable) {
          delete radio.enable;
          radio["tx-power"] = TX_MAPPING[radio["tx-power"]];
          return radio;
        }
      });

      this.error(
        `/generateRadios -- user:unknown Default Radio Config Getting Pushed: ${JSON.stringify(
          oldRadios
        )}`
      );
    }
    configuration["radios"] = oldRadios;

    this.info(
      `/generateRadios -- user:unknown Configuration: ${JSON.stringify(
        configuration
      )}`
    );

    return configuration;
  }

  async buildRfConfig(infraItem: any, rfProfile: any) {

    this.info(
      `/buildRfConfig -- user:unknown infraItem: ${JSON.stringify(infraItem)} rfProfile: ${JSON.stringify(
        rfProfile
      )}`
    )

    var rfCopy = _.cloneDeep(rfProfile);

    const AP = await global.infraTypeCache.getInfraTypes(CATEGORY_AP);

    const findInfraVenue = `select venue_address, inf.infra_type_id from public."Venue" inner join
    (select venue_id, infra_type_id from public."Infrastructure" where infra_item_id=${infraItem.infraItemId}
    and infra_type_id in (${AP.join()}) and is_active=true) inf on public."Venue".venue_id = inf.venue_id`;

    const infra = await this.infrastructureRepository.execute(findInfraVenue);

    this.info(
      `/buildRfConfig -- user:unknown Infra Details : ${JSON.stringify(
        infra[0]
      )}`
    );

    if (rfCopy["radios"]) {
      rfCopy = await this.generateRadios(
        rfCopy,
        infra[0].venue_address.addressLine,
        infra[0].infra_type_id
      );
    }

    this.info(
      `/buildRfConfig -- user:unknown After generate radios configuration: ${JSON.stringify(
        rfCopy
      )}`
    )

    rfCopy = await this.validate6GHz(
      infra[0].infra_type_id,
      rfCopy
    );

    this.info(
      `/buildRfConfig -- user:unknown New Configuration: ${JSON.stringify(
        rfCopy
      )}`
    );

    return rfCopy;
  }

  async mergeAPProfile(inheritConfig: any, profileConfig:any){
    try {

      this.debug(
        `/mergeAPProfile -- inheritConfig : ${JSON.stringify(inheritConfig)} profileConfig: ${JSON.stringify(profileConfig)}`
      );

      var mergedConfig:any = _.cloneDeep(inheritConfig);
      let inheritPorts = {} as any;
      let finalPorts = [] as any;

      mergedConfig.ledsProfileValue = profileConfig.leds

      if(inheritConfig?.Ports && inheritConfig.Ports.length > 0){
        inheritConfig.Ports.map((prt:any) => {
          inheritPorts[prt.name] = {} as any;
          for(let key in prt){
            inheritPorts[prt.name][key] = prt[key];
          }
        })

        this.debug(
          `/mergeAPProfile -- inheritPorts : ${JSON.stringify(inheritPorts)}}`
        );

        profileConfig.Ports.map((prt:any) => {
          let localPortObj = _.cloneDeep(prt);

          for(let key in localPortObj){
            if(key !== 'name' && key !== 'ieee8021x')
              inheritPorts[prt.name][`${key}ProfileValue`] = localPortObj[key];
          }
          finalPorts.push(inheritPorts[prt.name]);
        })

        mergedConfig.Ports = finalPorts;
      }



      this.info(`/mergeAPProfile -- Configuration : ${JSON.stringify(mergedConfig)}`);

      return mergedConfig;
    } catch (err) {
      this.error(
        `mergeAPProfile:  Error while merging the inherit configuration :  ${Util.stringifyError(
          err
        )}`
      );
      throw err;
    }

  }

  async inheritAPProfile(inheritConfig: any, profileConfig:any){
    try {

      this.debug(
        `/inheritAPProfile -- inheritConfig : ${JSON.stringify(inheritConfig)} profileConfig: ${JSON.stringify(profileConfig)}`
      );

      var mergedConfig:any = _.cloneDeep(profileConfig);
      let inheritPorts = {} as any;
      let finalPorts = [] as any;

      if(inheritConfig?.leds != "inherit"){
        mergedConfig.leds = inheritConfig.leds;
      }

      if(inheritConfig?.Ports && inheritConfig.Ports.length > 0){
        inheritConfig.Ports.map((prt:any) => {
          inheritPorts[prt.name] = {} as any;
          for(let key in prt){
            if(prt[key] != "inherit"){
              inheritPorts[prt.name][key] = prt[key];
            }
          }
        })

        this.debug(
          `/inheritAPProfile -- inheritPorts : ${JSON.stringify(inheritPorts)}}`
        );

        profileConfig.Ports.map((prt:any) => {
          let localPortObj:any = _.cloneDeep(prt);

          if(inheritPorts[prt.name]) {

            const cleanInherit = Object.fromEntries(
              Object.entries(inheritPorts[prt.name])
                .filter(([_, value]) => value !== undefined && value !== null)
            );

            localPortObj = {
              ...localPortObj,
              ...cleanInherit
            };
          }
          finalPorts.push(localPortObj);
        })

        mergedConfig.Ports = finalPorts;
      }



      this.info(`/inheritAPProfile -- Configuration : ${JSON.stringify(mergedConfig)}`);

      return mergedConfig;
    } catch (err) {
      this.error(
        `inheritAPProfile:  Error while creating the inherit configuration :  ${Util.stringifyError(
          err
        )}`
      );
      throw err;
    }

  }

  async buildApConfig(infraItem: any, apProfile: any) {

    try {

      this.debug(
        `/buildApConfig -- macAddress [${
          infraItem.macAddress
        }]: apProfile ${JSON.stringify(
          apProfile
        )} InfraItem : ${JSON.stringify(infraItem)} deviceType : ${JSON.stringify(
          infraItem.infraTypeId
        )}`
      );

      var apCopy = _.cloneDeep(apProfile);

      var inheritData = await this.inheritRepository.findOne({where: {infraItemId: infraItem.infraItemId}});

      var specialTypeObj = await this.inheritAPProfile(inheritData?.inheritConfiguration,apCopy.InfraModels[infraItem.infraTypeId]);

      var ethernetArr = [] as any;

      var vlanMapping = {
        taggedVlans: {},
        untaggedVlans: { "0": [] }
      } as any;

      var data = {
        ethernet: [],
        unit: null,
        services: {},
        vlanMapping: {}
      } as any;

      data.services = apCopy.services;

      if (specialTypeObj !== undefined) {
        specialTypeObj.Ports.map((lan: any) => {
          let ethernetSubObj = {
            "select-ports": [lan.name],
            speed: lan.speed,
            enabled: lan.status,
            duplex: lan.duplex
          };

          if (lan.ieee8021x && lan.status) {
            data.services.ieee8021x.ports.push(lan.name);
          }

          if(lan.status){
            if (lan.vlan > 0) {
              if (vlanMapping.untaggedVlans[lan.vlan]) {
                vlanMapping.untaggedVlans[lan.vlan] = [...vlanMapping.untaggedVlans[lan.vlan], lan.name];
              } else {
                vlanMapping.untaggedVlans[lan.vlan] = [lan.name];
              }
            } else if (lan.vlan == 0) {
              if (vlanMapping.untaggedVlans["0"]) {
                vlanMapping.untaggedVlans["0"] = [...vlanMapping.untaggedVlans["0"], lan.name];
              } else {
                vlanMapping.untaggedVlans["0"] = [lan.name];
              }
            }

            if(lan?.taggedVlans && lan?.taggedVlans.length > 0){
              lan.taggedVlans.forEach((taggedVlan: number) => {
                if (vlanMapping.taggedVlans[taggedVlan]) {
                  vlanMapping.taggedVlans[taggedVlan] = [...vlanMapping.taggedVlans[taggedVlan], lan.name];
                } else {
                  vlanMapping.taggedVlans[taggedVlan] = [lan.name];
                }
              });
            }
          }


          if (lan.speed == "auto") {
            delete ethernetSubObj.speed;
          }

          if (lan.duplex == "auto") {
            delete ethernetSubObj.duplex;
          }

          ethernetArr.push(ethernetSubObj);
        });

        data.ethernet = ethernetArr;
      }

      data.vlanMapping = vlanMapping;

      if (specialTypeObj !== undefined) {
        data.unit = {
          "leds-active": specialTypeObj.leds,
          "random-password": data.services["random-password"],
          "system-password": "openwifi"
        };
      }

      return data;
    } catch (err) {
      this.error(
        `buildApConfig:  Error while building the AP configuration :  ${Util.stringifyError(
          err
        )}`
      );
      throw err;
    }

  }

  async verifyPortConfig(ports: any[], deviceType: any): Promise<boolean> {
    try {
      this.debug(
        `/verifyPortConfig -- ports Information: ${JSON.stringify(ports)} deviceType: ${JSON.stringify(deviceType)}`
      );

      // Validate input parameters
      if (!Array.isArray(ports)) {
        this.error(`Error: ports must be an array`);
        Util.throwCustomError(
          400,
          ErrorMessage.INVALID_PORT_CONFIG,
          ErrorCode.INVALID_PORT_CONFIG
        );
      }

      // Check if the number of ports matches the expected count
      if (ports.length !== deviceType.lanPort) {
        this.error(`Error: Port count mismatch. Expected ${deviceType.lanPort} ports, but received ${ports.length} ports`);
        Util.throwCustomError(
          400,
          ErrorMessage.INVALID_PORT_CONFIG,
          ErrorCode.INVALID_PORT_CONFIG
        );
      }

      // Extract port names and filter out null/undefined values
      const portNames = ports.filter((name: string) => name);

      // Check for duplicate port names
      const uniquePortNames = new Set(portNames);
      if (portNames.length !== uniquePortNames.size) {

        Util.throwCustomError(
          400,
          ErrorMessage.INVALID_PORT_CONFIG,
          ErrorCode.INVALID_PORT_CONFIG
        );
      }

      // Validate each port configuration
      const validateDownLink = ajv.compile(inheritPortsProperty);

      for (const port of ports) {
        const isValid = validateDownLink(port);
        this.info(`/verifyPortConfig -- Configuration : ${JSON.stringify(port)} valid: ${isValid}`);

        if (!isValid) {
          this.error(`Error: Invalid port configuration for port: ${port?.name || 'unknown'}`);
          Util.throwCustomError(
            400,
            `Invalid port configuration for port: ${port?.name || 'unknown'}`,
            ErrorCode.INVALID_PORT_CONFIG
          );
        }
      }

      return true;
    } catch (err) {
      this.error(
        `verifyPortConfig: Error while verifying port configuration: ${Util.stringifyError(err)}`
      );
      throw err;
    }
  }

  async defaultPortConfig() {
    try {
      const response = await global.infraTypeCache.listAll();

      this.debug(
        `/defaultPortConfig -- InfraType Information: ${JSON.stringify(
          response
        )}`
      );

      var res = {
        AP: {},
        Switch: {},
      } as any;
      response.map(async (item: any) => {
        if (item.infraCategory == 1) {
          res["AP"][item.infraTypeId] = await this.createDefaultPortConfig(
            item
          );
        } else if (item.infraCategory == 2) {
          res["Switch"][item.infraTypeId] =
            await this.generateSwitchDefaultConfig(item);
        }
      });

      this.info(`/defaultPortConfig -- Configuration : ${JSON.stringify(res)}`);

      return res;
    } catch (err) {
      this.error(
        `defaultPortConfig:  Error while creating the default port configuration :  ${Util.stringifyError(
          err
        )}`
      );
      throw err;
    }
  }

  generateSwitchPortConfig(infraTypeData: any) {
    try {
      var ports = {} as any;

      infraTypeData.ports["LAN"].map((lanPort: any) => {
        ports["Ethernet" + (lanPort.portNumber - 1)] = {
          duplex: "full",
          enabled: true,
          speed: lanPort.Speed,
          vlan: {
            mode: "Access",
            untaggedVlan: 1,
          },
          lldp:{
            "enabled": true,
            "8023TLV": true,
            "8021TLV": true,
            "MEDTLV": true,
          },
          ...(lanPort?.POELimit !== undefined && lanPort?.POELimit > 0 && {
            poe: {
              "admin-mode": true,
              detection: "4pt-dot3af",
              "power-limit": lanPort?.POELimit,
              priority: "high",
            }
          }),
          bpduGuard: {
            enabled: false,
            autoRecoveryIntvlSecs: 300,
          },
          stormControl: {
            broadcastPPS: 0,
            multicastPPS: 0,
            unknownUnicastPPS: 0,
          },
          isTrusted: true
        };
      });

      infraTypeData.ports["Uplink"].map((uplinkPort: any) => {
        ports["Ethernet" + (uplinkPort.portNumber - 1)] = {
          duplex: "full",
          enabled: true,
          speed: uplinkPort.Speed,
          vlan: {
            mode: "Access",
            untaggedVlan: 1,
          },
          lldp:{
            "enabled": true,
            "8023TLV": true,
            "8021TLV": true,
            "MEDTLV": true,
          },
          ...(uplinkPort?.POELimit !== undefined && uplinkPort?.POELimit > 0 && {
            poe: {
              "admin-mode": true,
              detection: "4pt-dot3af",
              "power-limit": uplinkPort?.POELimit,
              priority: "high",
            }
          }),
          bpduGuard: {
            enabled: false,
            autoRecoveryIntvlSecs: 300,
          },
          stormControl: {
            broadcastPPS: 0,
            multicastPPS: 0,
            unknownUnicastPPS: 0,
          },
          isTrusted: true
        };
      });

      return ports;
    } catch (err) {
      this.error(
        `generateSwitchPortConfig:  Error while creating the default switch port configuration :  ${Util.stringifyError(
          err
        )}`
      );
      throw err;
    }
  }

  async generateSwitchDefaultConfig(
    infraTypeData: any
  ): Promise<switchDefaultProfile> {
    try {
      this.info(
        `generateSwitchDefaultConfig -- InfraTypeData : ${JSON.stringify(
          infraTypeData
        )}`
      );

      var switchDefaultConfig: switchDefaultProfile = {
        portsConfiguration: this.generateSwitchPortConfig(infraTypeData),
        stpProtocol: "none",
        staticRouting: {},
        ieee8021x: {
          enable: false,
        },
        routes: {},
        portIsolation: {
          enable: false,
        },
        vlans: {
          "1": {
            name: "Vlan1(Default Vlan)",
          },
        },
        customize: false,
        jumboFrames: false,
        ntp: {
          enable: false,
          servers: []
        },
        portMirror: {
          enable: false,
          "mirror": []
        },
        ipSrcGuard: { enable: false }
      };

      this.info(
        `generateSwitchDefaultConfig -- Default Config : ${JSON.stringify(
          switchDefaultConfig
        )}`
      );

      return switchDefaultConfig;
    } catch (err) {
      this.error(
        `generateSwitchDefaultConfig:  Error while creating the default switch configuration :  ${Util.stringifyError(
          err
        )}`
      );
      throw err;
    }
  }

  async createDefaultPortConfig(infraTypeData: any) {
    try {
      var ports = [];

      if (infraTypeData.lanPort == 1) {
        let portConfig = JSON.parse(JSON.stringify(portConfiguration));
        ports.push(portConfig);
      } else {
        for (var i = 0; i < infraTypeData.lanPort; i++) {
          let portConfig = JSON.parse(JSON.stringify(portConfiguration));
          portConfig.name = "LAN" + (i + 1);
          ports.push(portConfig);
        }
      }

      const res = {
        infraTypeId: infraTypeData.infraTypeId,
        lanPort: infraTypeData.lanPort,
        uplinkPort: infraTypeData.uplinkPort,
        usbPort: infraTypeData.usbPort,
        leds: true,
        customize: false,
        Ports: ports,
      };

      this.info(
        `createDefaultPortConfig -- Configuration : ${JSON.stringify(res)}`
      );

      return res;
    } catch (err) {
      this.error(
        `createDefaultPortConfig:  Error while creating the default port configuration :  ${Util.stringifyError(
          err
        )}`
      );
      throw err;
    }
  }

  async deleteSwitchProfileFromInfraType(infraType: any) {
    try {
      this.debug(
        `/deleteSwitchProfileFromInfraType -- InfraType${JSON.stringify(
          infraType
        )}}`
      );

      var profiles = await this.profileRepository.find({
        where: { isActive: true, profileTypeId: 3 },
      });

      await PromisePool.withConcurrency(10)
        .for(profiles)
        .process(async (prf: any) => {
          try {
            let profileConfig = JSON.parse(
              JSON.stringify(prf.profileConfiguration.switchProfile)
            );

            this.debug(
              `/deleteSwitchProfileFromInfraType -- Configuration for switchProfile ${
                prf.profileId
              } : ${JSON.stringify(profileConfig)}`
            );

            delete profileConfig.switchModels[infraType.infraTypeId];
            prf.profileConfiguration.switchProfile = profileConfig;

            this.debug(
              `/deleteSwitchProfileFromInfraType -- Configuration for switchProfile ${
                prf.profileId
              } after deleting the infraType : ${JSON.stringify(profileConfig)}`
            );

            this.profileRepository.updateById(prf.profileId, {
              profileConfiguration: prf.profileConfiguration,
            });
          } catch (e) {
            this.error(
              `deleteSwitchProfileFromInfraType: [ProfileId:${
                prf.profileId
              }] Error while deleting infratype in the configuration :  ${Util.stringifyError(
                e
              )}`
            );
            return "";
          }
        });
    } catch (err) {
      this.error(
        `deleteSwitchProfileFromInfraType:  Error while deleting the infratype configuration :  ${Util.stringifyError(
          err
        )}`
      );
      throw err;
    }
  }

  async deleteAPProfileFromInfraType(infraType: any) {
    try {
      this.debug(
        `/deleteAPProfileFromInfraType -- InfraType${JSON.stringify(
          infraType
        )}}`
      );

      var profiles = await this.profileRepository.find({
        where: { isActive: true, profileTypeId: 1 },
      });

      await PromisePool.withConcurrency(10)
        .for(profiles)
        .process(async (prf: any) => {
          try {
            let profileConfig = JSON.parse(
              JSON.stringify(prf.profileConfiguration.apProfile)
            );

            this.debug(
              `/deleteAPProfileFromInfraType -- Configuration for ApProfile ${
                prf.profileId
              } : ${JSON.stringify(profileConfig)}`
            );

            delete profileConfig.InfraModels[infraType.infraTypeId];
            prf.profileConfiguration.apProfile = profileConfig;

            this.debug(
              `/deleteAPProfileFromInfraType -- Configuration for ApProfile ${
                prf.profileId
              } after deleting the infraType : ${JSON.stringify(profileConfig)}`
            );

            this.profileRepository.updateById(prf.profileId, {
              profileConfiguration: prf.profileConfiguration,
            });
          } catch (e) {
            this.error(
              `deleteAPProfileFromInfraType: [ProfileId:${
                prf.profileId
              }] Error while deleting infratype in the configuration :  ${Util.stringifyError(
                e
              )}`
            );
            return "";
          }
        });
    } catch (err) {
      this.error(
        `deleteAPProfileFromInfraType:  Error while deleting the infratype configuration :  ${Util.stringifyError(
          err
        )}`
      );
      throw err;
    }
  }

  async deleteProfileFromInfraType(infraTypeId: number) {
    try {
      const response = await global.infraTypeCache.get(infraTypeId);

      this.debug(
        `/deleteProfileFromInfraType -- InfraType${infraTypeId} Information: ${JSON.stringify(
          response
        )}`
      );

      if (response.infraCategory == 1) {
        this.deleteAPProfileFromInfraType(response);
      } else if (response.infraCategory == 2) {
        this.deleteSwitchProfileFromInfraType(response);
      }

      var refreshCache = await global.infraTypeCache._del(infraTypeId);
    } catch (err) {
      this.error(
        `deleteProfileFromInfraType:  Error while deleting the infratype configuration :  ${Util.stringifyError(
          err
        )}`
      );
      throw err;
    }
  }

  async createAPProfileFromInfraType(infraTypeData:any){
    try {
      this.debug(
        `/createAPProfileFromInfraType -- InfraType Information: ${JSON.stringify(
          infraTypeData
        )}`
      );

      var newInfraType = await this.createDefaultPortConfig(infraTypeData);

      var profiles = await this.profileRepository.find({
        where: { isActive: true, profileTypeId: 1 },
      });

      await PromisePool.withConcurrency(10)
        .for(profiles)
        .process(async (prf: any) => {
          try {
            let profileConfig = JSON.parse(
              JSON.stringify(prf.profileConfiguration.apProfile)
            );

            this.debug(
              `/createAPProfileFromInfraType -- Configuration for ApProfile ${
                prf.profileId
              } : ${JSON.stringify(profileConfig)}`
            );

            profileConfig.InfraModels[infraTypeData.infraTypeId] = newInfraType;
            prf.profileConfiguration.apProfile = profileConfig;

            this.debug(
              `/createAPProfileFromInfraType -- Configuration for ApProfile ${
                prf.profileId
              } after adding the infraType : ${JSON.stringify(profileConfig)}`
            );

            this.profileRepository.updateById(prf.profileId, {
              profileConfiguration: prf.profileConfiguration,
            });
          } catch (e) {
            this.error(
              `createAPProfileFromInfraType: [ApProfileId:${
                prf.profileId
              }] Error while adding infratype in the configuration :  ${Util.stringifyError(
                e
              )}`
            );
            return "";
          }
        });
    } catch (err) {
      this.error(
        `createAPProfileFromInfraType:  Error while updating the infratype configuration :  ${Util.stringifyError(
          err
        )}`
      );
      throw err;
    }
  }

  async createSwitchProfileFromInfraType(infraTypeData:any){
    try {
      this.debug(
        `/createSwitchProfileFromInfraType -- InfraType Information: ${JSON.stringify(
          infraTypeData
        )}`
      );

      var newInfraType = await this.generateSwitchDefaultConfig(infraTypeData);

      var profiles = await this.profileRepository.find({
        where: { isActive: true, profileTypeId: 3 },
      });

      await PromisePool.withConcurrency(10)
        .for(profiles)
        .process(async (prf: any) => {
          try {
            let profileConfig = JSON.parse(
              JSON.stringify(prf.profileConfiguration.switchProfile)
            );

            this.debug(
              `/createSwitchProfileFromInfraType -- Configuration for SwitchProfile ${
                prf.profileId
              } : ${JSON.stringify(profileConfig)}`
            );

            profileConfig.switchModels[infraTypeData.infraTypeId] = newInfraType;

            prf.profileConfiguration.switchProfile = profileConfig;

            this.debug(
              `/createSwitchProfileFromInfraType -- Configuration for SwitchProfile ${
                prf.profileId
              } after adding the infraType : ${JSON.stringify(profileConfig)}`
            );

            this.profileRepository.updateById(prf.profileId, {
              profileConfiguration: prf.profileConfiguration,
            });
          } catch (e) {
            this.error(
              `createSwitchProfileFromInfraType: [profileId:${
                prf.profileId
              }] Error while adding infratype in the configuration :  ${Util.stringifyError(
                e
              )}`
            );
            return "";
          }
        });
    } catch (err) {
      this.error(
        `createSwitchProfileFromInfraType:  Error while updating the infratype configuration :  ${Util.stringifyError(
          err
        )}`
      );
      throw err;
    }
  }

  async createProfileFromInfraType(infraTypeData: any) {
    try {
      this.debug(
        `/createProfileFromInfraType -- InfraType Information: ${JSON.stringify(
          infraTypeData
        )}`
      );

      if(infraTypeData.infraCategory == 1){
        this.createAPProfileFromInfraType(infraTypeData);
      }else if(infraTypeData.infraCategory == 2){
        this.createSwitchProfileFromInfraType(infraTypeData);
      }
    } catch (err) {
      this.error(
        `createProfileFromInfraType:  Error while updating the infratype configuration :  ${Util.stringifyError(
          err
        )}`
      );
      throw err;
    }
  }

  async updateSwitchProfileFromInfraType(infraTypeData:any){
    try {
      this.debug(
        `/updateSwitchProfileFromInfraType -- InfraType Information: ${JSON.stringify(
          infraTypeData
        )}`
      );

      var profiles = await this.profileRepository.find({
        where: { isActive: true, profileTypeId: 3 },
      });

      await PromisePool.withConcurrency(10)
        .for(profiles)
        .process(async (prf: any) => {
          try {
            let profileConfig = JSON.parse(
              JSON.stringify(prf.profileConfiguration.switchProfile)
            );

            this.debug(
              `/updateSwitchProfileFromInfraType -- Configuration for SwitchProfile ${
                prf.profileId
              } : ${JSON.stringify(profileConfig)}`
            );

            profileConfig.switchModels[infraTypeData.infraTypeId] = await this.updateSwitchPortConfig(infraTypeData, profileConfig.switchModels[infraTypeData.infraTypeId]);

            prf.profileConfiguration.switchProfile = profileConfig;

            this.debug(
              `/updateSwitchProfileFromInfraType -- Configuration for SwitchProfile ${
                prf.profileId
              } after adding the infraType : ${JSON.stringify(profileConfig)}`
            );

            this.profileRepository.updateById(prf.profileId, {
              profileConfiguration: prf.profileConfiguration,
            });
          } catch (e) {
            this.error(
              `updateSwitchProfileFromInfraType: [profileId:${
                prf.profileId
              }] Error while adding infratype in the configuration :  ${Util.stringifyError(
                e
              )}`
            );
            return "";
          }
        });
    } catch (err) {
      this.error(
        `updateSwitchProfileFromInfraType:  Error while updating the infratype configuration :  ${Util.stringifyError(
          err
        )}`
      );
      throw err;
    }
  }

  async updateProfileFromInfraType(infraTypeData: any) {
    try {
      this.debug(
        `/updateProfileFromInfraType -- InfraType Information: ${JSON.stringify(
          infraTypeData
        )}`
      );

      if(infraTypeData.infraCategory == 1){

      }else if(infraTypeData.infraCategory == 2){
        this.updateSwitchProfileFromInfraType(infraTypeData);
      }
    } catch (err) {
      this.error(
        `updateProfileFromInfraType:  Error while updating the infratype configuration :  ${Util.stringifyError(
          err
        )}`
      );
      throw err;
    }
  }

  async updatePortConfig(infraTypeData: any, profileInfraTypeData: any) {
    try {

      this.info(
        `updatePortConfig -- InfraTypeData : ${JSON.stringify(
          infraTypeData
        )} profileInfraTypeData: ${JSON.stringify(profileInfraTypeData)}`
      );

      if(infraTypeData.usbPort != profileInfraTypeData.usbPort){
        profileInfraTypeData.usbPort = infraTypeData.usbPort;
      }

      if(infraTypeData.uplinkPort != profileInfraTypeData.uplinkPort){
        profileInfraTypeData.uplinkPort = infraTypeData.uplinkPort;
      }

      if(infraTypeData.lanPort != profileInfraTypeData.lanPort){
        profileInfraTypeData.lanPort = infraTypeData.lanPort;

        var profileInfo = {} as any;
        var ports = [];

        for(var prt = 0; prt < profileInfraTypeData.Ports.length; prt++){
          profileInfo[profileInfraTypeData.Ports[prt].name] = profileInfo[profileInfraTypeData.Ports[prt]];
        }

        this.info(
          `updatePortConfig -- profileInfo: ${profileInfo}`
        );

        if (infraTypeData.lanPort == 1) {

          let portConfig = JSON.parse(JSON.stringify(portConfiguration));

          let lan = "LAN";
          let lan1 = "LAN1";

          if(profileInfo[lan]){

            portConfig.vlan = profileInfo[lan].vlan
            portConfig.speed = profileInfo[lan].speed
            portConfig.duplex = profileInfo[lan].duplex
            portConfig.status = profileInfo[lan].status
            portConfig.ieee8021x = profileInfo[lan].ieee8021x

          }else if(profileInfo[lan1]){

            portConfig.vlan = profileInfo[lan1].vlan
            portConfig.speed = profileInfo[lan1].speed
            portConfig.duplex = profileInfo[lan1].duplex
            portConfig.status = profileInfo[lan1].status
            portConfig.ieee8021x = profileInfo[lan1].ieee8021x

          }

          ports.push(portConfig);
        } else {
          for (var i = 0; i < infraTypeData.lanPort; i++) {

            let portConfig = JSON.parse(JSON.stringify(portConfiguration));

            portConfig.name = "LAN" + (i + 1);

            if(profileInfo[portConfig.name]){
              portConfig.vlan = profileInfo[portConfig.name].vlan
              portConfig.speed = profileInfo[portConfig.name].speed
              portConfig.duplex = profileInfo[portConfig.name].duplex
              portConfig.status = profileInfo[portConfig.name].status
              portConfig.ieee8021x = profileInfo[portConfig.name].ieee8021x
            }


            ports.push(portConfig);
          }
        }

        profileInfraTypeData.Ports = ports;
      }

      this.info(
        `updatePortConfig -- Configuration : ${JSON.stringify(profileInfraTypeData)}`
      );

      return profileInfraTypeData;
    } catch (err) {
      this.error(
        `updatePortConfig:  Error while updating the port configuration :  ${Util.stringifyError(
          err
        )}`
      );
      throw err;
    }
  }

  async updateSwitchPortConfig(
    infraTypeData: any,
    profileInfraTypeData: any
  ): Promise<switchDefaultProfile> {
    try {
      this.info(
        `updateSwitchPortConfig -- InfraTypeData : ${JSON.stringify(
          infraTypeData
        )} profileInfraTypeData: ${JSON.stringify(profileInfraTypeData)}`
      );

      var ethernetInfo:any = JSON.parse(JSON.stringify(profileInfraTypeData.portsConfiguration));


      var portsConfig= this.generateSwitchPortConfig(infraTypeData);

      for(let ethIndex in ethernetInfo){
        if(ethernetInfo[ethIndex]?.poe && ethernetInfo[ethIndex].poe["power-limit"] && portsConfig[ethIndex]?.poe && portsConfig[ethIndex].poe["power-limit"]){
          ethernetInfo[ethIndex].poe["power-limit"] = portsConfig[ethIndex].poe["power-limit"];
        }else if(!portsConfig[ethIndex]?.poe && ethernetInfo[ethIndex]?.poe){
          delete ethernetInfo[ethIndex].poe;
        }
      }

      this.info(
        `updateSwitchPortConfig -- Updated configuration : ${JSON.stringify(ethernetInfo)}`
      );

      profileInfraTypeData.portsConfiguration = ethernetInfo;


      this.info(
        `updateSwitchPortConfig -- Final Switch Model : ${JSON.stringify(profileInfraTypeData)}`
      );


      return profileInfraTypeData;
    } catch (err) {
      this.error(
        `updateSwitchPortConfig:  Error while updating the switch configuration :  ${Util.stringifyError(
          err
        )}`
      );
      throw err;
    }
  }

  async affectedInfraModels(
    requestModelData: any,
    dbModelData: any,
    profileId: number
  ) {
    try {
      this.debug(
        `/affectedInfraModels -- Information: Request ${JSON.stringify(
          requestModelData
        )}
        DB: ${JSON.stringify(dbModelData)}`
      );

      var affectedModels = [] as any;

      for (let key in requestModelData) {
        if (!isEqual(requestModelData[key], dbModelData[key])) {
          affectedModels.push(parseInt(key));
        }
      }

      this.debug(
        `/affectedInfraModels -- Models: ${JSON.stringify(affectedModels)}`
      );

      return affectedModels;
    } catch (err) {
      this.error(
        `affectedInfraModels:  Error while fetching the afffected InfraModels for AP Profile :  ${profileId}`
      );
      throw err;
    }
  }
}
