import {BindingScope, ContextTags, inject, injectable} from "@loopback/core";
import {repository} from "@loopback/repository";
import {isEqual} from "lodash";
import _ from 'lodash';
import Ajv from "ajv";
import {BaseLogger} from '../../../logging/base-logger';
import {InfrastructureRepository, OrganizationRepository, VenueRepository, WiredPortsRepository} from '../../../repositories';
import {InheritRepository} from '../../../repositories/inherit.repository';
import {ProfileRepository} from '../../../repositories/profile.repository';
import {UtilBindings} from '../keys';
import {CacheBindings, InfraModelCache} from '../../cache';
import {defaulRFProfile, defaultAPConfig, defaultSwitchProfile, euCodes, isoCodes, NUMBER_OF_LAG, portConfiguration, TX_MAPPING} from '../../../constants/constant';
import {modelsSwitchProfileProperty, switchEthernetProperty, switchServicesProperty} from '../../../models/switch-config';
import {apServicesProperty, inheritPortsProperty, modelProperty} from '../../../models/approfile';
import {radioProperty, servicesProperty} from '../../../models/rfprofile';
import {CATEGORY_AP} from '../../../constants';
import PromisePool from '@supercharge/promise-pool';
import {InfraType, switchablePortsOf, deriveInterfaceName} from '../../../models';
import {BackProcessUtil} from './backprocess-util.service';
import {ConfigUtil} from './config-util.service';
const ajv = new Ajv();

@injectable({tags: {[ContextTags.KEY]: UtilBindings.PROFILE_UTIL}, scope: BindingScope.SINGLETON})
export class ProfileUtil extends BaseLogger {
    constructor(
        @repository(InfrastructureRepository)
        public infrastructureRepository: InfrastructureRepository,
        @repository(InheritRepository)
        public inheritRepository: InheritRepository,
        @repository(VenueRepository)
        public venueRepository: VenueRepository,
        @repository(ProfileRepository)
        public profileRepository: ProfileRepository,
        @inject(CacheBindings.INFRA_MODEL_CACHE)
        public infraModelCache: InfraModelCache,
        @repository(WiredPortsRepository)
        public wiredPortsRepository: WiredPortsRepository,
        @inject(UtilBindings.CONFIG_UTIL) private configUtil: ConfigUtil,
        @repository(OrganizationRepository)
        public organizationRepository: OrganizationRepository,

    ) {
        super({identifier: "ProfileUtil"});
    }

    private async getEffectiveCapabilityOrgs(orgId: number) {
        const targetOrg = await this.organizationRepository.findOne({
            where: { orgId },
            fields: { parentPath: true }
        });

        const parentIds = targetOrg?.parentPath ?? [];

        const orgs = await this.organizationRepository.find({
            where: { orgId: { inq: [...parentIds, orgId] } },
            fields: { orgId: true, orgTypeId: true, capabilities: true }
        });

        const orgMap = new Map(orgs.map(o => [o.orgId, o]));

        let nearestMSPIndex = -1;
        for (let i = parentIds.length - 1; i >= 0; i--) {
            if (orgMap.get(parentIds[i])?.orgTypeId === CONSTANT.LEVEL_TYPE.MSP.ID) {
                nearestMSPIndex = i;
                break;
            }
        }

        const relevantOrgIds =
            nearestMSPIndex >= 0
                ? [...parentIds.slice(nearestMSPIndex), orgId]
                : [orgId];

        return relevantOrgIds.map(id => orgMap.get(id)).filter(Boolean);
    }

    async hasOrgCapability(
        orgId: number,
        predicate: (org: any) => boolean,
    ): Promise<boolean> {
        const orgs = await this.getEffectiveCapabilityOrgs(orgId);
        return orgs.some(predicate);
    }

    async canModifySSH(profileTypeId: number, orgId: number): Promise<boolean> {
        if (profileTypeId === 1) return this.hasOrgCapability(orgId, o => o?.capabilities?.ssh?.ap === true);
        if (profileTypeId === 3) return this.hasOrgCapability(orgId, o => o?.capabilities?.ssh?.switch === true);
        return false;
    }

    async canModifyRRM(orgId: number): Promise<boolean> {
        return this.hasOrgCapability(orgId, o => o?.capabilities?.rrm_advance_settings?.ok === true);
    }

    async G6Present(radios: any, logPrefix: string = "") {
        this.debugWithPrefix(logPrefix, `G6Present -- radios: ${JSON.stringify(radios)}`);
        if (!Array.isArray(radios)) {
            this.errorWithPrefix(logPrefix, `G6Present -- radios is not an array`);
            throw new Error("G6Present -- radios is not an array");
        }
        return radios?.includes("6G");
    }

    async validBands(radios: any, logPrefix: string = "") {
        this.debugWithPrefix(logPrefix, `validBands -- radios: ${JSON.stringify(radios)}`);
        if (!Array.isArray(radios)) {
            this.errorWithPrefix(logPrefix, `validBands -- radios is not an array`);
            throw new Error("validBands -- radios is not an array");
        }
        if (radios?.includes("6G") && (radios?.includes("2G") || radios?.includes("5G"))) {
            this.infoWithPrefix(logPrefix, `validBands -- 6G is present and (2G or 5G) is also present`);
            return false;
        }
        return true;
    }

    async checkRadios(radios: any, logPrefix: string = "") {
        this.debugWithPrefix(logPrefix, `checkRadios -- radios: ${JSON.stringify(radios)}`);
        if (!Array.isArray(radios)) {
            this.errorWithPrefix(logPrefix, `checkRadios -- radios is not an array`);
            throw new Error("checkRadios -- radios is not an array");
        }

        if (
            radios.filter((radio: any) => radio.band == "2G").length > 1 ||
            radios.filter((radio: any) => radio.band == "5G").length > 1 ||
            radios.filter((radio: any) => radio.band == "6G").length > 1
        )
            return false;
        return true;


    }

    validate6GHz(infraModel: any, newConfiguration: any, logPrefix: string = "") {
        try {
            const oldRadios = newConfiguration["radios"];
            if (!infraModel?.bands.includes("6G")) {
                if (oldRadios != null && Array.isArray(oldRadios) && oldRadios.length) {
                    newConfiguration["radios"] = oldRadios.filter((radio) => radio.band !== "6G");
                }
            }
            return newConfiguration;

        } catch (err) {
            this.errorWithPrefix(logPrefix,`validate6GHz:  Error while validating 6GHz band : `,err);
            throw err;
        }
    }

    validateModelVlanConfig(model: any, modelIndex: any, logPrefix: string = "") {
        try {
            if (!model.Ports || !Array.isArray(model.Ports)) {
                this.errorWithPrefix(logPrefix,`validateModelVlanConfig -- model.Ports is undefined or model.Ports is not an array`);
                return;
            }

            const isVLANIncludedInTaggedVlan = model.Ports.find((port: any) => port?.vlan && port?.taggedVlans && port?.taggedVlans?.length > 0 && port?.taggedVlans?.includes(port?.vlan));
            if (isVLANIncludedInTaggedVlan) {
                this.errorWithPrefix(logPrefix,`validateModelVlanConfig -- Model ${modelIndex}: Port ${isVLANIncludedInTaggedVlan.name} has invalid VLAN configuration - VLAN ${isVLANIncludedInTaggedVlan.vlan} cannot be both the port VLAN and in taggedVlans`);
                Util.throwCustomError(
                    403,
                    `Model ${modelIndex}: Port ${isVLANIncludedInTaggedVlan.name} has invalid VLAN configuration - VLAN ${isVLANIncludedInTaggedVlan.vlan} cannot be both the port VLAN and in taggedVlans`,
                    ErrorCode.INVALID_MODELCONFIG
                );
            }

            // Validate aggregate tagged VLANs across all ports does not exceed 20
            const allTaggedVlans = new Set<number>();
            model.Ports.forEach((port: any) => {
                if (port?.taggedVlans && Array.isArray(port.taggedVlans)) {
                    port.taggedVlans.forEach((v: number) => allTaggedVlans.add(v));
                }
            });
            if (allTaggedVlans.size > 20) {
                this.errorWithPrefix(logPrefix, `validateModelVlanConfig -- Model ${modelIndex}: Total unique tagged VLANs (${allTaggedVlans.size}) exceeds maximum of 20`);
                Util.throwCustomError(400, ErrorMessage.MAX_TAGGED_VLANS_EXCEEDED, ErrorCode.MAX_TAGGED_VLANS_EXCEEDED);
            }
        } catch (err) {
            this.errorWithPrefix(logPrefix,`validateModelVlanConfig: Error while validating VLAN configuration for model ${modelIndex}: `,err);
            throw err;
        }
    }

    async validateAPModel(requestModel: any, dbModel: any, identityId: any, logPrefix: string = "") {

        try {

            this.debugWithPrefix(logPrefix,`validateAPModel -- user: ${identityId} requestModel: ${JSON.stringify(requestModel)} dbModel: ${JSON.stringify(dbModel)}`);

            for (let modelIndex in requestModel) {
                const model = requestModel[modelIndex];
                const dbModelItem = dbModel[modelIndex];
                if (
                    model.downlinkPort !== dbModelItem.downlinkPort ||
                    model.uplinkPort !== dbModelItem.uplinkPort ||
                    model.usbPort !== dbModelItem.usbPort
                ) {
                    this.errorWithPrefix(logPrefix,`validateAPModel -- user: ${identityId}  Model ${modelIndex} has invalid configuration - Downlink port, Uplink port or USB port are not same as in DB`);
                    Util.throwCustomError(
                        400,
                        ErrorMessage.INVALID_APPROFILE_CHANGE,
                        ErrorCode.INVALID_APPROFILE_CHANGE
                    );
                }

                this.validateModelVlanConfig(model, modelIndex);

                let portsList = [] as any;

                if (dbModelItem.downlinkPort === 1) {
                    portsList.push("LAN");
                } else {
                    for (var i = 0; i < dbModelItem.downlinkPort; i++) {
                        let name = "LAN" + (i + 1);
                        portsList.push(name);
                    }
                }

                model.Ports.map((prt: any) => {
                    if (!portsList.includes(prt.name)) {
                        Util.throwCustomError(
                            400,
                            ErrorMessage.INVALID_APPROFILE_CHANGE,
                            ErrorCode.INVALID_APPROFILE_CHANGE
                        );
                    }
                })

            }



        } catch (err) {
            this.errorWithPrefix(logPrefix,`validateAPModel: user: ${identityId}  Error while validating AP Model : `,err);
            throw err;
        }
    }

    async validatePortMirror(modelProfile: any, identId: any, logPrefix: string = "") {
        try {

            this.debugWithPrefix(logPrefix,`validatePortMirror -- user:${identId} modelProfile: ${JSON.stringify(modelProfile)}`);

            if (modelProfile?.portMirror && modelProfile?.portMirror?.enable) {

                let portMirror = _.cloneDeep(modelProfile.portMirror)

                let analysisPortMap = {} as any;

                for (let mirrorIndex = 0; mirrorIndex < portMirror.mirror.length; mirrorIndex++) {

                    let eth = portMirror.mirror[mirrorIndex]["analysis-port"];

                    if (analysisPortMap[eth]) {
                        this.errorWithPrefix(logPrefix,`validatePortMirror -- user: ${identId} Error: Duplicate Analysis Port ${eth} found in the request`);
                        Util.throwCustomError(
                            400,
                            ErrorMessage.DUPLICATE_ANALYSIS_PORT,
                            ErrorCode.DUPLICATE_ANALYSIS_PORT
                        );
                    }


                    if (modelProfile.portsConfiguration[eth]?.vlan && modelProfile.portsConfiguration[eth].vlan?.mode == "Trunk") {
                        this.errorWithPrefix(logPrefix,`validatePortMirror -- user: ${identId} Error: Trunk Port can't be analysis port ${eth}`);
                        Util.throwCustomError(
                            400,
                            ErrorMessage.TRUNK_ANAYLYSIS_PORT,
                            ErrorCode.TRUNK_ANAYLYSIS_PORT
                        );
                    }

                    if (portMirror.mirror[mirrorIndex]["monitor-ports"].includes(eth)) {
                        this.errorWithPrefix(logPrefix,`validatePortMirror -- user: ${identId} Error: Analysis port and monitor port ${eth} cannot be same`);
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
            this.errorWithPrefix(logPrefix,`validatePortMirror:  Error while validating Port Mirror : `,err);
            throw err;
        }

    }

    async validatePortIsolation(modelProfile: any, identId: any, logPrefix: string = "") {
        try {

            this.debugWithPrefix(logPrefix,`validatePortIsolation -- user:${identId} modelProfile: ${JSON.stringify(modelProfile)}`);

            if (modelProfile?.portIsolation && modelProfile?.portIsolation?.enable) {

                let portIsolation = _.cloneDeep(modelProfile.portIsolation)

                for (let mirrorIndex = 0; mirrorIndex < portIsolation.sessions.length; mirrorIndex++) {

                    let downlink = portIsolation.sessions[mirrorIndex].downlink["interface-list"];
                    let uplink = portIsolation.sessions[mirrorIndex].uplink["interface-list"];

                    const duplicatePort = downlink.find((value: any) => uplink.includes(value));

                    if (duplicatePort) {
                        this.errorWithPrefix(logPrefix,`validatePortIsolation -- user: ${identId} Error: Found same Uplink and downlink port ${duplicatePort}`);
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
            this.errorWithPrefix(logPrefix,`validatePortIsolation: user:${identId} Error while validating Port Isolation : `,err);
            throw err;
        }

    }

    async validateVoiceVlan(modelProfile: any, identId: any, logPrefix: string = "") {
        try {
            this.debugWithPrefix(logPrefix,`validateVoiceVlan -- user:${identId} voiceVlanId: ${modelProfile?.voiceVlanId} vlans: ${JSON.stringify(modelProfile?.vlans)}`);

            if (modelProfile?.voiceVlanId) {
                let vlans = [] as any;
                for (let key in modelProfile.vlans) {
                    vlans.push(parseInt(key));
                }

                if (!vlans?.includes(modelProfile?.voiceVlanId)) {
                    this.errorWithPrefix(logPrefix,`validateVoiceVlan -- user: ${identId} Error: voiceVlanId ${modelProfile?.voiceVlanId} not found in the modelProfile vlans`);
                    Util.throwCustomError(
                        400,
                        ErrorMessage.INVALID_VOICE_VLAN,
                        ErrorCode.INVALID_VOICE_VLAN
                    );
                }
            }

        } catch (err) {
            this.errorWithPrefix(logPrefix,`validateVoiceVlan: user:${identId} Error while validating voiceVlan : `,err);
            throw err;
        }
    }

    async validateLAG(modelProfile: any, identId: any, logPrefix: string = "") {
        try {
            this.debugWithPrefix(logPrefix,`validateLAG -- user:${identId} modelProfile: ${JSON.stringify(modelProfile)}`);

            if (modelProfile?.lag && modelProfile?.lag?.length > 0) {

                // validation for max 28 lags
                if (modelProfile?.lag?.length == NUMBER_OF_LAG) {
                    this.errorWithPrefix(logPrefix,`validateLAG -- user: ${identId} max lag reached ${modelProfile?.lag?.length}`);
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
                        this.errorWithPrefix(logPrefix,`validateLAG -- user: ${identId} duplicate ${lagData?.lagId == lagId ? 'lag id' : 'lag name'} found lagId: ${lagData?.lagId} lagName: ${lagData?.lagName}`);
                        Util.throwCustomError(
                            400,
                            ErrorMessage.DUPLICATE_LAG,
                            ErrorCode.DUPLICATE_LAG
                        );
                    }
                    lagId = lagData?.lagId;
                    lagName = lagData?.lagName;

                    if (lagData?.ports?.length > 8) {
                        this.errorWithPrefix(logPrefix,`validateLAG -- user: ${identId} max lag ports [8] reached to ${lagData?.ports?.length}`);
                        Util.throwCustomError(
                            400,
                            ErrorMessage.MAX_LAG_PORTS,
                            ErrorCode.MAX_LAG_PORTS
                        );
                    }

                    if (Object.keys(lagData?.vlan)?.length == 0) {
                        this.errorWithPrefix(logPrefix,`validateLAG -- user: ${identId} required vlan for lag not found`);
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
                            (lagData?.dhcp?.enabled && accessVlanIP[accessVlanId]?.dhcp != undefined && accessVlanIP[accessVlanId]?.dhcp != lagData?.dhcp?.['relay-server']) ||
                            (nativeVlanFromVlans?.ipv4?.dhcp != undefined && nativeVlanFromVlans?.ipv4?.dhcp["relay-server"] != lagData?.dhcp?.['relay-server'])) {
                            this.errorWithPrefix(logPrefix,`validateLAG -- user: ${identId} different ip for lag vlan found`);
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
                                    this.errorWithPrefix(logPrefix,`validateLAG -- user: ${identId} different ip for lag vlan found`);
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
                            this.errorWithPrefix(logPrefix,`validateLAG -- user: ${identId} full duplex for lag not found, portData.duplex: ${portData.duplex}`);
                            Util.throwCustomError(
                                400,
                                ErrorMessage.FULL_DUPLEX_FOR_LAG,
                                ErrorCode.FULL_DUPLEX_FOR_LAG
                            );
                        }

                        if (portData.speed != portsConfig[lagData?.ports[j - 1]].speed) {
                            this.errorWithPrefix(logPrefix,`validateLAG -- user: ${identId} same speed portData.speed: ${portData.speed} portsConfig[lagData?.ports[j - 1]].speed: ${portsConfig[lagData?.ports[j - 1]].speed} for lag not found`);
                            Util.throwCustomError(
                                400,
                                ErrorMessage.SAME_SPEED_FOR_LAG,
                                ErrorCode.SAME_SPEED_FOR_LAG
                            );
                        }
                    }
                }

                const duplicatePort = this.findFirstDuplicate(allPorts);
                if (duplicatePort) {
                    this.errorWithPrefix(logPrefix,`validateLAG -- user: ${identId} port belongs to more than one lag, ${duplicatePort}`);
                    Util.throwCustomError(
                        400,
                        ErrorMessage.ONE_LAG_FOR_PORT,
                        ErrorCode.ONE_LAG_FOR_PORT
                    );
                }
            }
        } catch (err) {
            this.errorWithPrefix(logPrefix,`validateLAG: user:${identId} Error while validating LAG : `,err);
            throw err;
        }
    }
     findFirstDuplicate (arr: any) {
        const seen = new Set();

        // O(n) Time Complexity
        for (const element of arr) {
          // Check is O(1) on average for a Set
          if (seen.has(element)) {
            return element; // Found the duplicate
          }
          seen.add(element);
        }

        return undefined; // No duplicates found
      }
    async validateSwitchProfile(switchProfile: any, identId: any, logPrefix: string = '') {
        try {

            this.debugWithPrefix(logPrefix,`validateSwitchProfile -- user:${identId} switchProfile: ${JSON.stringify(switchProfile)}`);

            for (let modelIndex in switchProfile.switchModels) {

                const validateModels = ajv.compile(modelsSwitchProfileProperty);
                const validModel = validateModels(switchProfile.switchModels[modelIndex]);

                this.debugWithPrefix(logPrefix,`validateSwitchProfile -- user:${identId} modelIndex: ${modelIndex} validModel: ${validModel}`);

                if (!validModel) {
                    this.errorWithPrefix(logPrefix,`validateSwitchProfile -- user: ${identId} invalid model configuration for modelIndex: ${modelIndex}`);
                    Util.throwCustomError(
                        403,
                        `Model ${modelIndex} ${ErrorMessage.INVALID_MODELCONFIG}`,
                        ErrorCode.INVALID_MODELCONFIG
                    );
                }

                for (let ethIndex in switchProfile.switchModels[modelIndex].portsConfiguration) {

                    const validateEthernet = ajv.compile(switchEthernetProperty);
                    const validEthernet = validateEthernet(switchProfile.switchModels[modelIndex].portsConfiguration[ethIndex]);

                    this.debugWithPrefix(logPrefix,`validateSwitchProfile -- user:${identId} modelIndex: ${modelIndex} ethIndex:${ethIndex} validEthernet: ${validEthernet}`);

                    if (!validEthernet) {
                        this.errorWithPrefix(logPrefix,`validateSwitchProfile -- user: ${identId} invalid ethernet configuration for ethIndex: ${ethIndex}`);
                        Util.throwCustomError(
                            403,
                            `Ethernet ${ethIndex} ${ErrorMessage.INVALID_ETHERNET}`,
                            ErrorCode.INVALID_ETHERNET
                        );
                    }

                }

                await this.validatePortMirror(switchProfile.switchModels[modelIndex], identId, logPrefix);

                await this.validatePortIsolation(switchProfile.switchModels[modelIndex], identId, logPrefix);

                await this.validateLAG(switchProfile.switchModels[modelIndex], identId, logPrefix);

                await this.validateVoiceVlan(switchProfile.switchModels[modelIndex], identId, logPrefix);

                if (switchProfile.switchModels[modelIndex].vlans) {
                    for (const vlanId in switchProfile.switchModels[modelIndex].vlans) {
                        const vlan = switchProfile.switchModels[modelIndex].vlans[vlanId];

                        if (vlan?.ipv4) {

                            if (vlan?.ipv4?.arpInspect?.enable && !vlan?.ipv4?.dhcpSnooping?.enable) {
                                this.errorWithPrefix(logPrefix,`VLAN ${vlanId}, switch-model ${modelIndex} has arp-inspect enabled without dhcp-snooping`);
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

            this.debugWithPrefix(logPrefix,`validateSwitchProfile -- user:${identId} validService: ${validService}`);

            if (!validService) {
                this.errorWithPrefix(logPrefix,`validateSwitchProfile -- user: ${identId} invalid service configuration for switchProfile`);
                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_SERVICECONFIG,
                    ErrorCode.INVALID_SERVICECONFIG
                );
            }

            return;
        } catch (err) {
            this.errorWithPrefix(logPrefix,`validateSwitchProfile:  Error while validating the switch configuration : `,err);
            throw err;
        }

    }

    async getStormControlThresholds(speed: number) {
        if (speed >= 10000) {
            return {default: 1000, max: 14881000};
        } else if (speed == 1000) {
            return {default: 500, max: 1485000};
        } else {
            return {default: 500, max: 148500};
        }
    }


    async normalizePortConfig(portConfiguration: Record<string, any>, isInherit: boolean = false, logPrefix: string = '') {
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
                    if (port.bpduGuard?.autoRecoveryIntvlSecs) {
                        const interval = port.bpduGuard.autoRecoveryIntvlSecs;
                        if (typeof interval != "number" || interval < 30 || interval > 86400) {
                            this.errorWithPrefix(logPrefix,`Invalid auto-recovery-intvl-secs for port ${portId} interval: ${interval}`);
                            Util.throwCustomError(
                                403,
                                `${portId} has invalid auto-recovery-intvl-secs: must be between 30 and 86400`,
                                ErrorCode.INVALID_ETHERNET
                            );
                        }
                    } else {
                        port.bpduGuard = {
                            enabled: port.bpduGuard.enabled,
                            autoRecoveryIntvlSecs: 300,
                        };
                    }
                }
            }

            const speed = port.speed ?? 1000;
            const {default: defaultThreshold, max: maxThreshold} = await this.getStormControlThresholds(speed);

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
                        this.errorWithPrefix(logPrefix,`Invalid ${type} for port ${portId} with speed ${speed}`);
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


    async normalizeSwitchProfile(switchProfile: any, logPrefix: string = '') {

        try {
            this.debugWithPrefix(logPrefix,`normalizeSwitchProfile -- switchProfile: ${JSON.stringify(switchProfile)}`);

            for (let modelId in switchProfile.switchModels) {

                const model = switchProfile.switchModels[modelId];
                if (model.ipSrcGuard == undefined) {
                    this.debugWithPrefix(logPrefix,`normalizeSwitchProfile -- model: ${modelId} setting ipSrcGuard to default`);
                    model.ipSrcGuard = {
                        enable: false
                    };
                }

                await this.normalizePortConfig(model.portsConfiguration, false, logPrefix);
            }
        }
        catch (err) {
            this.errorWithPrefix(logPrefix,`normalizeSwitchProfile:  Error while normalizing the switch configuration : `,err);
            throw err;
        }
    }


    async validateAPProfile(apProfile: any, identId: any, logPrefix: string = '') {
        try {

            this.debugWithPrefix(logPrefix,`validateAPProfile -- user:${identId} apProfile: ${JSON.stringify(apProfile)}`);

            for (let modelIndex in apProfile.InfraModels) {
                const validateModels = ajv.compile(modelProperty);
                const validModel = validateModels(apProfile.InfraModels[modelIndex]);

                this.debugWithPrefix(logPrefix,`validateAPProfile -- user:${identId} modelIndex: ${modelIndex} validModel: ${validModel}`);

                if (!validModel || (modelIndex != apProfile.InfraModels[modelIndex].infraTypeId)) {
                    this.errorWithPrefix(logPrefix,`validateAPProfile -- user:${identId} modelIndex: ${modelIndex} invalid model configuration`);
                    Util.throwCustomError(
                        403,
                        `Model ${modelIndex} ${ErrorMessage.INVALID_MODELCONFIG}`,
                        ErrorCode.INVALID_MODELCONFIG
                    );
                }

            }


            const validateAPService = ajv.compile(apServicesProperty);
            const validService = validateAPService(apProfile.services);

            this.debugWithPrefix(logPrefix,`validateAPProfile -- user:${identId} validService: ${validService}`);

            if (!validService) {
                this.errorWithPrefix(logPrefix,`validateAPProfile -- user:${identId} invalid service configuration`);
                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_SERVICECONFIG,
                    ErrorCode.INVALID_SERVICECONFIG
                );
            }


            return;
        } catch (err) {
            this.errorWithPrefix(logPrefix,`validateAPProfile:  Error while validating the ap configuration : `,err);
            throw err;
        }

    }

    async validateProfileConfigurationStructure(profileConfiguration: any, profileTypeId: number, identId: string, logPrefix: string = ''): Promise<void> {
        try {

            this.infoWithPrefix(logPrefix,`validateProfileConfigurationStructure -- user:${identId} profileTypeId: ${profileTypeId} profileConfiguration: ${JSON.stringify(profileConfiguration)}`);

            // Check if profileConfiguration is an object
            if (typeof profileConfiguration !== 'object' || profileConfiguration === null || profileConfiguration === undefined) {
                this.errorWithPrefix(logPrefix,`Error: profileConfiguration must be an object`);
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
                    this.errorWithPrefix(logPrefix,`Error: apProfile is required for AP profile type`);
                    Util.throwCustomError(
                        400,
                        ErrorMessage.INVALID_PROFILE_CONFIG,
                        ErrorCode.INVALID_PROFILE_CONFIG
                    );
                }

                if ((!profileConfiguration?.apProfile?.services) || (typeof profileConfiguration?.apProfile?.services !== 'object')) {
                    this.errorWithPrefix(logPrefix,`Error: apProfile.services is required`);
                    Util.throwCustomError(
                        400,
                        ErrorMessage.INVALID_PROFILE_CONFIG,
                        ErrorCode.INVALID_PROFILE_CONFIG
                    );
                }

                if (!profileConfiguration?.apProfile?.InfraModels) {
                    this.errorWithPrefix(logPrefix,`Error: apProfile.InfraModels is required`);
                    Util.throwCustomError(
                        400,
                        ErrorMessage.INVALID_PROFILE_CONFIG,
                        ErrorCode.INVALID_PROFILE_CONFIG
                    );
                }
            } else if (profileTypeId === 2) {
                // RF Profile validation
                if (!profileConfiguration?.rfProfile) {
                    this.errorWithPrefix(logPrefix,`Error: rfProfile is required for RF profile type`);
                    Util.throwCustomError(
                        400,
                        ErrorMessage.INVALID_PROFILE_CONFIG,
                        ErrorCode.INVALID_PROFILE_CONFIG
                    );
                }

                if (!profileConfiguration?.rfProfile?.services) {
                    this.errorWithPrefix(logPrefix,`Error: rfProfile.services is required`);
                    Util.throwCustomError(
                        400,
                        ErrorMessage.INVALID_PROFILE_CONFIG,
                        ErrorCode.INVALID_PROFILE_CONFIG
                    );
                }

            } else if (profileTypeId === 3) {
                // Switch Profile validation
                if (!profileConfiguration?.switchProfile) {
                    this.errorWithPrefix(logPrefix,`Error: switchProfile is required for Switch profile type`);
                    Util.throwCustomError(
                        400,
                        ErrorMessage.INVALID_PROFILE_CONFIG,
                        ErrorCode.INVALID_PROFILE_CONFIG
                    );
                }

                if (!profileConfiguration?.switchProfile?.services) {
                    this.errorWithPrefix(logPrefix,`Error: switchProfile.services is required`);
                    Util.throwCustomError(
                        400,
                        ErrorMessage.INVALID_PROFILE_CONFIG,
                        ErrorCode.INVALID_PROFILE_CONFIG
                    );
                }

                if (!profileConfiguration?.switchProfile?.switchModels) {
                    this.errorWithPrefix(logPrefix,`Error: switchProfile.switchModels is required`);
                    Util.throwCustomError(
                        400,
                        ErrorMessage.INVALID_PROFILE_CONFIG,
                        ErrorCode.INVALID_PROFILE_CONFIG
                    );
                }
            } else {
                this.errorWithPrefix(logPrefix,`Error: Invalid profileTypeId: ${profileTypeId}`);
                Util.throwCustomError(
                    400,
                    ErrorMessage.INVALID_PROFILE_TYPE,
                    ErrorCode.INVALID_PROFILE_TYPE
                );
            }

        } catch (err) {
            this.errorWithPrefix(logPrefix,`validateProfileConfigurationStructure: Error validating profile configuration: `,err);
            throw err;
        }
    }

    async validateProfileConfiguration(profileConfiguration: any, profileTypeId: any, identId: any, logPrefix: string = '') {
        try {

            this.debugWithPrefix(logPrefix,`validateProfileConfiguration -- user:${identId} profileTypeId: ${profileTypeId} profileConfiguration: ${JSON.stringify(profileConfiguration)}`);

            if (Object.keys(profileConfiguration).length == 0) {
                this.errorWithPrefix(logPrefix,`validateProfileConfiguration -- user:${identId} profileTypeId: ${profileTypeId} profileConfiguration is empty`);
                Util.throwCustomError(
                    404,
                    ErrorMessage.EMPTY_BODY,
                    ErrorCode.EMPTY_BODY
                );
            }


            const disallowedProfiles: any = {
                1: ["rfProfile", "switchProfile"],
                2: ["apProfile", "switchProfile"],
                3: ["rfProfile", "apProfile"]
            };

            const allowedProfiles: any = {
                1: "apProfile",
                2: "rfProfile",
                3: "switchProfile"
            };

            if (!profileConfiguration.hasOwnProperty(allowedProfiles[profileTypeId])) {
                this.errorWithPrefix(logPrefix,`validateProfileConfiguration -- user:${identId} profileTypeId: ${profileTypeId} profileConfiguration does not have allowed profile: ${allowedProfiles[profileTypeId]}`);
                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_PROFILE_CONFIG,
                    ErrorCode.INVALID_PROFILE_CONFIG
                );
            }

            // Get the disallowed profiles for the given profileTypeId
            const invalidProfiles = disallowedProfiles[profileTypeId] || [];

            // Check if any disallowed profile is present in profileConfig
            invalidProfiles.forEach((profile: any) => {
                if (profileConfiguration.hasOwnProperty(profile)) {
                    this.errorWithPrefix(logPrefix,`validateProfileConfiguration -- user:${identId} profileTypeId: ${profileTypeId} profileConfiguration has disallowed profile: ${profile}`);
                    Util.throwCustomError(
                        403,
                        ErrorMessage.INVALID_PROFILE_CONFIG,
                        ErrorCode.INVALID_PROFILE_CONFIG
                    );
                }
            });


            return;
        } catch (err) {
            this.errorWithPrefix(logPrefix,`validateProfileConfiguration: user:${identId}  Error while validating the rf configuration :  `,err);
            throw err;
        }

    }

    async validateRFProfile(rfProfile: any, identId: any, logPrefix: string = '') {
        try {

            this.debugWithPrefix(logPrefix,`validateRFProfile -- user:${identId} rfProfile: ${JSON.stringify(rfProfile)}`);



            const validateRFService = ajv.compile(servicesProperty);
            const validService = validateRFService(rfProfile.services);

            this.debugWithPrefix(logPrefix,`validateRFProfile -- user:${identId} validService: ${validService}`);

            if (!validService) {
                this.errorWithPrefix(logPrefix,`validateRFProfile -- user:${identId} service is invalid`);
                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_SERVICECONFIG,
                    ErrorCode.INVALID_SERVICECONFIG
                );
            }

            for (let radioIndex in rfProfile.radios) {
                const validateRadio = ajv.compile(radioProperty);
                const validRadio = validateRadio(rfProfile.radios[radioIndex]);

                this.debugWithPrefix(logPrefix,`validateRFProfile -- user:${identId} validRadio: ${validRadio}`);

                if (!validRadio) {
                    this.errorWithPrefix(logPrefix,`validateRFProfile -- user:${identId} radio is invalid`);
                    Util.throwCustomError(
                        403,
                        ErrorMessage.INVALID_RADIO,
                        ErrorCode.INVALID_RADIO
                    );
                }

            }


            return;
        } catch (err) {
            this.errorWithPrefix(logPrefix,`validateRFProfile:  Error while validating the rf configuration :  `,err);
            throw err;
        }

    }

    async validateRequestBody(profileConfiguration: any, profileTypeId: number, identId: any, logPrefix: string = '') {
        try {

            this.debugWithPrefix(logPrefix,`validateRequestBody -- user:${identId} profileConfiguration: ${JSON.stringify(profileConfiguration)} profileTypeId: ${profileTypeId}`);

            await this.validateProfileConfiguration(profileConfiguration, profileTypeId, identId, logPrefix);

            if (profileTypeId == 1) {
                await this.validateAPProfile(profileConfiguration.apProfile, identId, logPrefix);
            }

            if (profileTypeId == 2) {
                await this.validateRFProfile(profileConfiguration.rfProfile, identId, logPrefix);
            }

            if (profileTypeId == 3) {
                await this.normalizeSwitchProfile(profileConfiguration.switchProfile, logPrefix);
                await this.validateSwitchProfile(profileConfiguration.switchProfile, identId, logPrefix);
            }

            return;
        } catch (err) {
            this.errorWithPrefix(logPrefix,`validateRequestBody:  Error while validating the request body :  `,err);
            throw err;
        }

    }

    async getBlockedRadios(radios: any, identId: any, logPrefix: string = '') {
        try {

            this.debugWithPrefix(logPrefix,`getBlockedRadios -- user:${identId} radios: ${JSON.stringify(radios)}`);

            const blockedRadios = radios.reduce((acc: any, radio: any) => {
                if (!radio.enable) {
                    acc.push(radio.band);
                }
                return acc;
            }, []);

            this.debugWithPrefix(logPrefix,`getBlockedRadios -- user:${identId} blockedRadios: ${JSON.stringify(blockedRadios)}`);

            return blockedRadios;
        } catch (err) {
            this.errorWithPrefix(logPrefix,`getBlockedRadios:  Error while getting the blocked radios :  `,err);
            throw err;
        }

    }
    getISOCountryCode(address: string): string {
        const i = address.lastIndexOf(",");
        let country = address.substring(i + 1).trim();

        return isoCodes[country] ?? "US";
    }

    async generateRadios(configuration: any, country?: string, addressLine?: string,infraModel?: any, logPrefix: string = '') {

        this.debugWithPrefix(logPrefix,`generateRadios -- user:unknown radios : ${JSON.stringify(configuration["radios"])} country: ${country}`);

        let iso: string;

        if (country && country.trim()) {
            iso = country.toUpperCase();
        } else if (addressLine) {
            iso = this.getISOCountryCode(addressLine);
        } else {
            iso = "US";
        }

        if (infraModel?.apCapabilities?.supportedCountries?.includes("EU") && euCodes.includes(iso)) {
            iso = "EU";
        }
        var oldRadios = configuration["radios"] ? JSON.parse(JSON.stringify(configuration["radios"])) : undefined;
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
                        radio.country = iso;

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

            this.errorWithPrefix(logPrefix,`generateRadios -- user:unknown Default Radio Config Getting Pushed: ${JSON.stringify(oldRadios)}`);
        }
        configuration["radios"] = oldRadios;

        this.infoWithPrefix(logPrefix,`generateRadios -- user:unknown radios: ${JSON.stringify(oldRadios)}`);

        return configuration;
    }

    async buildRfConfig(infraItem: any, rfProfile: any, options?: {logPrefix?: string, infraModel?: any, venue?: any}) {

        let {logPrefix = '', infraModel = null, venue = null} = options || {};
        this.infoWithPrefix(logPrefix,`buildRfConfig -- user:unknown infraItem: ${JSON.stringify(infraItem)} rfProfile: ${JSON.stringify(rfProfile )}`);

        var rfCopy = _.cloneDeep(rfProfile);

        infraModel = infraModel ?? await this.infraModelCache.get(infraItem.infraTypeId);

        const findInfraVenue = infraItem?.venueId
            ? `select country, venue_address as "venueAddress"
                from public."Venue"
                where venue_id = $1`
            : `select v.country,
                        v.venue_address as "venueAddress"
                from public."Venue" v
                inner join (
                    select venue_id
                    from public."Infrastructure"
                    where infra_item_id = $1
                    and is_active = true
                ) inf
                on v.venue_id = inf.venue_id`;

         venue = venue ?? (await this.infrastructureRepository.execute(findInfraVenue,[infraItem.venueId ?? infraItem.infraItemId]))[0];

        this.infoWithPrefix(logPrefix,`buildRfConfig -- user:unknown Infra Details : ${JSON.stringify(venue)}`);

       if (rfCopy["radios"]) {
       rfCopy = await this.generateRadios(
            rfCopy,
            venue?.country,
            venue?.venueAddress?.addressLine,
            infraModel,
            logPrefix
        );
    }

        this.infoWithPrefix(logPrefix,`buildRfConfig -- user:unknown After generate radios configuration: ${JSON.stringify(rfCopy)}`);

        rfCopy = this.validate6GHz(
            infraModel,
            rfCopy,
            logPrefix
        );

        this.infoWithPrefix(logPrefix,`buildRfConfig -- user:unknown New Configuration: ${JSON.stringify(rfCopy)}`);

        return rfCopy;
    }

    async mergeAPProfile(inheritConfig: any, profileConfig: any, suffix: string = 'ProfileValue',  logPrefix: string = '') {
        try {

            this.debugWithPrefix(logPrefix,`mergeAPProfile -- inheritConfig : ${JSON.stringify(inheritConfig)} profileConfig: ${JSON.stringify(profileConfig)}`);

            var mergedConfig: any = _.cloneDeep(inheritConfig);
            let inheritPorts = {} as any;
            let finalPorts = [] as any;

            mergedConfig.ledsProfileValue = profileConfig.leds

            if (inheritConfig?.Ports && inheritConfig.Ports.length > 0) {
                inheritConfig.Ports.map((prt: any) => {
                    inheritPorts[prt.name] = {} as any;
                    for (let key in prt) {
                        inheritPorts[prt.name][key] = prt[key];
                    }
                })

                this.debugWithPrefix(logPrefix,`mergeAPProfile -- inheritPorts : ${JSON.stringify(inheritPorts)}}`);

                profileConfig.Ports.map((prt: any) => {
                    if(!inheritPorts[prt.name]){
                        inheritPorts[prt.name] = {} as any;
                    }
                    let localPortObj = _.cloneDeep(prt);

                    for (let key in localPortObj) {
                        if (key !== 'name' && key !== 'ieee8021x')
                            inheritPorts[prt.name][`${key}${suffix}`] = localPortObj[key];
                    }
                    finalPorts.push(inheritPorts[prt.name]);
                })

                mergedConfig.Ports = finalPorts;
            }
            this.infoWithPrefix(logPrefix,`mergeAPProfile -- Configuration : ${JSON.stringify(mergedConfig)}`);

            return mergedConfig;
        } catch (err) {
            this.errorWithPrefix(logPrefix,`mergeAPProfile:  Error while merging the inherit configuration : `,err);
            throw err;
        }

    }

    inheritAPProfile(inheritConfig: any, profileConfig: any, logPrefix: string = '') {
        try {

            this.debugWithPrefix(logPrefix,`inheritAPProfile -- inheritConfig : ${JSON.stringify(inheritConfig)} profileConfig: ${JSON.stringify(profileConfig)}`);

            var mergedConfig: any = _.cloneDeep(profileConfig);
            let inheritPorts = {} as any;
            let finalPorts = [] as any;

            if (inheritConfig?.leds != "inherit") {
                mergedConfig.leds = inheritConfig.leds;
            }

            if (inheritConfig?.Ports && inheritConfig.Ports.length > 0) {
                inheritConfig.Ports.map((prt: any) => {
                    inheritPorts[prt.name] = {} as any;
                    for (let key in prt) {
                        if (prt[key] != "inherit") {
                            inheritPorts[prt.name][key] = prt[key];
                        }
                    }
                })

                this.debugWithPrefix(logPrefix,`inheritAPProfile -- inheritPorts : ${JSON.stringify(inheritPorts)}}`);

                profileConfig.Ports.map((prt: any) => {
                    let localPortObj: any = _.cloneDeep(prt);

                    if (inheritPorts[prt.name]) {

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



            this.infoWithPrefix(logPrefix,`inheritAPProfile -- Configuration : ${JSON.stringify(mergedConfig)}`);

            return mergedConfig;
        } catch (err) {
            this.errorWithPrefix(logPrefix,`inheritAPProfile:  Error while creating the inherit configuration : `,err);
            throw err;
        }

    }

    async buildApConfig(infraItem: any, apProfile: any, logPrefix: string = '') {

        try {

            this.debugWithPrefix(logPrefix,`buildApConfig -- macAddress [${infraItem.macAddress}] apProfile ${JSON.stringify(apProfile)} InfraItem : ${JSON.stringify(infraItem)} deviceType : ${JSON.stringify(infraItem.infraTypeId)}`);

            var apCopy = _.cloneDeep(apProfile);

            let inheritData:any = await this.inheritRepository.findOne({where: {infraItemId: infraItem.infraItemId}});

            let inheritConfiguration = inheritData?.inheritConfiguration || {};
            const wiredPortList = await this.wiredPortsRepository.find({
                    where: {infraItemId: infraItem.infraItemId},
                    order: ["portId ASC"],
                });
            const {mapIdtoName} = this.configUtil.getPortMapping(wiredPortList, 1);

            if (wiredPortList.length > 0) {
                inheritConfiguration.Ports = wiredPortList.map((p: any) => {
                    return {
                        name: mapIdtoName[p.portId],
                        ...p.portConfig,
                    };
                });
            }else{
                this.debugWithPrefix(logPrefix,`buildApConfig -- macAddress [${infraItem.macAddress}] apProfile ${JSON.stringify(apProfile)} InfraItem : ${JSON.stringify(infraItem)} deviceType : ${JSON.stringify(infraItem.infraTypeId)} - No wired ports found`);
            }
            var specialTypeObj = this.inheritAPProfile(inheritConfiguration, apCopy.InfraModels[infraItem.infraTypeId],logPrefix);

            var ethernetArr = [] as any;

            var vlanMapping = {
                taggedVlans: {},
                untaggedVlans: {"0": []}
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

                    if (lan.status) {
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

                        if (lan?.taggedVlans && lan?.taggedVlans.length > 0) {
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
                data.services["recovery-network"] = specialTypeObj?.recoveryNetwork;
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
            this.errorWithPrefix(logPrefix,`buildApConfig:  Error while building the AP configuration : `,err);
            throw err;
        }

    }

    async verifyPortConfig(ports: any[], deviceType: any, logPrefix: string = ''): Promise<boolean> {
        try {
            this.debugWithPrefix(logPrefix,`verifyPortConfig -- ports Information: ${JSON.stringify(ports)} deviceType: ${JSON.stringify(deviceType)}`);

            // Validate input parameters
            if (!Array.isArray(ports)) {
                this.errorWithPrefix(logPrefix,`Error: ports must be an array`);
                Util.throwCustomError(
                    400,
                    ErrorMessage.INVALID_PORT_CONFIG,
                    ErrorCode.INVALID_PORT_CONFIG
                );
            }

            // Check if the number of ports matches the expected count
            if (ports.length !== deviceType.downlinkPort) {
                this.errorWithPrefix(logPrefix,`Error: Port count mismatch. Expected ${deviceType.downlinkPort} ports, but received ${ports.length} ports`);
                Util.throwCustomError(
                    400,
                    ErrorMessage.INVALID_PORT_CONFIG,
                    ErrorCode.INVALID_PORT_CONFIG
                );
            }

            // Extract port names and filter out null/undefined values
            const portNames = ports.filter((name: string) => name);

            // Check for duplicate port names
            const duplicatePortNames = this.findFirstDuplicate(portNames);
            if (duplicatePortNames) {
                this.errorWithPrefix(logPrefix,`Error: Duplicate port names found: ${duplicatePortNames}`);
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
                this.infoWithPrefix(logPrefix,`verifyPortConfig -- Configuration : ${JSON.stringify(port)} valid: ${isValid}`);

                if (!isValid) {
                    this.errorWithPrefix(logPrefix,`Error: Invalid port configuration for port: ${port?.name || 'unknown'}`);
                    Util.throwCustomError(
                        400,
                        `Invalid port configuration for port: ${port?.name || 'unknown'}`,
                        ErrorCode.INVALID_PORT_CONFIG
                    );
                }
            }

            return true;
        } catch (err) {
            this.errorWithPrefix(logPrefix,`verifyPortConfig: Error while verifying port configuration: `,err);
            throw err;
        }
    }

    async defaultPortConfig(logPrefix: string = '') {
        try {
            const infraModels = await this.infraModelCache.listAll();
            if(infraModels.length == 0){
                this.errorWithPrefix(logPrefix,`defaultPortConfig:  No infra models found`);
                throw new Error("No infra models found");
            }
            return infraModels.reduce((acc: any, item: any) => {
                if (item.infraCategory == 1) {
                    acc["AP"][item.infraTypeId] = this.createDefaultPortConfig(item, logPrefix);
                } else if (item.infraCategory == 2) {
                    acc["Switch"][item.infraTypeId] = this.generateSwitchDefaultConfig(item,logPrefix);
                }
                return acc
            },{AP:{},Switch:{}});
        } catch (err) {
            this.errorWithPrefix(logPrefix,`defaultPortConfig:  Error while creating the default port configuration :  `,err);
            throw err;
        }
    }

    generateSwitchPortConfig(infraTypeData: any, logPrefix: string = '') {
        try {
            var ports = {} as any;

            for (const p of switchablePortsOf(infraTypeData)) {
                ports[deriveInterfaceName(p.portNumber)] = {
                    duplex: "full",
                    enabled: true,
                    speed: p.speed,
                    vlan: {
                        mode: "Access",
                        untaggedVlan: 1,
                    },
                    lldp: {
                        "enabled": true,
                        "8023TLV": true,
                        "8021TLV": true,
                        "MEDTLV": true,
                    },
                    ...(p.poeLimit > 0 && {
                        poe: {
                            "admin-mode": true,
                            detection: "4pt-dot3af",
                            "power-limit": p.poeLimit,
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
            }

            return ports;
        } catch (err) {
            this.errorWithPrefix(
                logPrefix,
                `generateSwitchPortConfig:  Error while creating the default switch port configuration :  `,
                err
            );
            throw err;
        }
    }

    generateSwitchDefaultConfig(
        infraTypeData: any,
        logPrefix: string = ''
    ): switchDefaultProfile {
        try {

            const switchDefaultConfig: switchDefaultProfile = {
                portsConfiguration: this.generateSwitchPortConfig(infraTypeData,logPrefix),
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
                ipSrcGuard: {enable: false}
            };

            return switchDefaultConfig;
        } catch (err) {
            this.errorWithPrefix(
                logPrefix,
                `generateSwitchDefaultConfig:  Error while creating the default switch configuration :  `,
                err
            );
            throw err;
        }
    }

    createDefaultPortConfig(infraTypeData: any, logPrefix: string = '') {
        try {
            var ports = [];

            if (infraTypeData.downlinkPort == 1) {
                let portConfig = JSON.parse(JSON.stringify(portConfiguration));
                ports.push(portConfig);
            } else {
                for (var i = 0; i < infraTypeData.downlinkPort; i++) {
                    let portConfig = JSON.parse(JSON.stringify(portConfiguration));
                    portConfig.name = "LAN" + (i + 1);
                    ports.push(portConfig);
                }
            }

            const res = {
                infraTypeId: infraTypeData.infraTypeId,
                downlinkPort: infraTypeData.downlinkPort,
                uplinkPort: infraTypeData.uplinkPort,
                usbPort: infraTypeData.usbPort,
                leds: true,
                customize: false,
                Ports: ports,
                recoveryNetwork: "disabled"
            };
            return res;
        } catch (err) {
            this.errorWithPrefix(
                logPrefix,
                `createDefaultPortConfig:  Error while creating the default port configuration :  `,
                err
            );
            throw err;
        }
    }

    async deleteSwitchProfileFromInfraType(infraType: any, logPrefix: string = '') {
        try {

            this.debugWithPrefix(
                logPrefix,
                `/deleteSwitchProfileFromInfraType -- InfraType${JSON.stringify(infraType)}}`
            );

            var profiles = await this.profileRepository.find({
                where: {isActive: true, profileTypeId: 3},
            });

            await PromisePool.withConcurrency(Math.min(profiles.length, 10))
                .for(profiles)
                .process(async (prf: any) => {
                    try {
                        let profileConfig = JSON.parse(
                            JSON.stringify(prf.profileConfiguration.switchProfile)
                        );

                        this.debugWithPrefix(
                            logPrefix,
                            `/deleteSwitchProfileFromInfraType -- Configuration for switchProfile ${prf.profileId
                            } : ${JSON.stringify(profileConfig)}`
                        );

                        delete profileConfig.switchModels[infraType.infraTypeId];
                        prf.profileConfiguration.switchProfile = profileConfig;

                        this.debugWithPrefix(
                            logPrefix,
                            `/deleteSwitchProfileFromInfraType -- Configuration for switchProfile ${prf.profileId
                            } after deleting the infraType : ${JSON.stringify(profileConfig)}`
                        );

                        await this.profileRepository.updateById(prf.profileId, {
                            profileConfiguration: prf.profileConfiguration,
                        });
                    } catch (e) {
                        this.errorWithPrefix(
                            logPrefix,
                            `deleteSwitchProfileFromInfraType: [ProfileId:${prf.profileId
                            }] Error while deleting infratype in the configuration :  `,
                            e
                        );
                        return "";
                    }
                });
        } catch (err) {
            this.errorWithPrefix(
                logPrefix,
                `deleteSwitchProfileFromInfraType:  Error while deleting the infratype configuration :  `,
                err
            );
            throw err;
        }
    }

    async deleteAPProfileFromInfraType(infraType: any, logPrefix: string = '') {
        try {

            this.debugWithPrefix(
                logPrefix,
                `/deleteAPProfileFromInfraType -- InfraType${JSON.stringify(infraType)}}`
            );

            var profiles = await this.profileRepository.find({
                where: {isActive: true, profileTypeId: 1},
            });

            await PromisePool.withConcurrency(Math.min(profiles.length, 10))
                .for(profiles)
                .process(async (prf: any) => {
                    try {
                        let profileConfig = JSON.parse(
                            JSON.stringify(prf.profileConfiguration.apProfile)
                        );

                        this.debugWithPrefix(
                            logPrefix,
                            `/deleteAPProfileFromInfraType -- Configuration for ApProfile ${prf.profileId
                            } : ${JSON.stringify(profileConfig)}`
                        );

                        delete profileConfig.InfraModels[infraType.infraTypeId];
                        prf.profileConfiguration.apProfile = profileConfig;

                        this.debugWithPrefix(
                            logPrefix,
                            `/deleteAPProfileFromInfraType -- Configuration for ApProfile ${prf.profileId
                            } after deleting the infraType : ${JSON.stringify(profileConfig)}`
                        );

                        await this.profileRepository.updateById(prf.profileId, {
                            profileConfiguration: prf.profileConfiguration,
                        });
                    } catch (e) {
                        this.errorWithPrefix(
                            logPrefix,
                            `deleteAPProfileFromInfraType: [ProfileId:${prf.profileId
                            }] Error while deleting infratype in the configuration :  `,e
                        );
                        return "";
                    }
                });
        } catch (err) {
            this.errorWithPrefix(
                logPrefix,
                `deleteAPProfileFromInfraType:  Error while deleting the infratype configuration :  `,
                err
            );
            throw err;
        }
    }

    async deleteProfileFromInfraType(infraTypeId: number, logPrefix: string = '') {
        try {
            const response = await this.infraModelCache.get(infraTypeId);

            this.debugWithPrefix(
                logPrefix,
                `deleteProfileFromInfraType -- InfraType${infraTypeId} Information: ${JSON.stringify(
                    response
                )}`
            );

            if (response?.infraCategory == 1) {
                this.deleteAPProfileFromInfraType(response);
            } else if (response?.infraCategory == 2) {
                this.deleteSwitchProfileFromInfraType(response);
            }
        } catch (err) {
            this.errorWithPrefix(
                logPrefix,
                `deleteProfileFromInfraType:  Error while deleting the infratype configuration :  `,
                err
            );
            throw err;
        }
    }

    async createAPProfileFromInfraType(infraTypeData: any, logPrefix: string = '') {
        try {
            this.debugWithPrefix(
                logPrefix,
                `/createAPProfileFromInfraType -- InfraType Information: ${JSON.stringify(
                    infraTypeData
                )}`
            );

            var newInfraType = this.createDefaultPortConfig(infraTypeData, logPrefix);

            var profiles = await this.profileRepository.find({
                where: {isActive: true, profileTypeId: 1},
            });

            await PromisePool.withConcurrency(Math.min(profiles.length, 10))
                .for(profiles)
                .process(async (prf: any) => {
                    try {
                        let profileConfig = JSON.parse(
                            JSON.stringify(prf.profileConfiguration.apProfile)
                        );

                        this.debugWithPrefix(
                            logPrefix,
                            `/createAPProfileFromInfraType -- Configuration for ApProfile ${prf.profileId
                            } : ${JSON.stringify(profileConfig)}`
                        );

                        profileConfig.InfraModels[infraTypeData.infraTypeId] = newInfraType;
                        prf.profileConfiguration.apProfile = profileConfig;

                        this.debugWithPrefix(
                            logPrefix,
                            `/createAPProfileFromInfraType -- Configuration for ApProfile ${prf.profileId
                            } after adding the infraType : ${JSON.stringify(profileConfig)}`
                        );

                        await this.profileRepository.updateById(prf.profileId, {
                            profileConfiguration: prf.profileConfiguration,
                        });
                    } catch (e) {
                        this.errorWithPrefix(
                            logPrefix,
                            `createAPProfileFromInfraType: [ApProfileId:${prf.profileId
                            }] Error while adding infratype in the configuration :  `,e
                        );
                        return "";
                    }
                });
        } catch (err) {
            this.errorWithPrefix(
                logPrefix,
                `createAPProfileFromInfraType:  Error while updating the infratype configuration :  `,
                err
            );
            throw err;
        }
    }

    async createSwitchProfileFromInfraType(infraTypeData: any, logPrefix: string = '') {
        try {
            this.debugWithPrefix(
                logPrefix,
                `/createSwitchProfileFromInfraType -- InfraType Information: ${JSON.stringify(
                    infraTypeData
                )}`
            );

            var newInfraType = this.generateSwitchDefaultConfig(infraTypeData, logPrefix);

            var profiles = await this.profileRepository.find({
                where: {isActive: true, profileTypeId: 3},
            });

            await PromisePool.withConcurrency(Math.min(profiles.length, 10))
                .for(profiles)
                .process(async (prf: any) => {
                    try {
                        let profileConfig = JSON.parse(
                            JSON.stringify(prf.profileConfiguration.switchProfile)
                        );

                        this.debugWithPrefix(
                            logPrefix,
                            `/createSwitchProfileFromInfraType -- Configuration for SwitchProfile ${prf.profileId
                            } : ${JSON.stringify(profileConfig)}`
                        );

                        profileConfig.switchModels[infraTypeData.infraTypeId] = newInfraType;

                        prf.profileConfiguration.switchProfile = profileConfig;

                        this.debugWithPrefix(
                            logPrefix,
                            `/createSwitchProfileFromInfraType -- Configuration for SwitchProfile ${prf.profileId
                            } after adding the infraType : ${JSON.stringify(profileConfig)}`
                        );

                        await this.profileRepository.updateById(prf.profileId, {
                            profileConfiguration: prf.profileConfiguration,
                        });
                    } catch (e) {
                        this.errorWithPrefix(
                            logPrefix,
                            `createSwitchProfileFromInfraType: [profileId:${prf.profileId
                            }] Error while adding infratype in the configuration :  `,
                            e
                        );
                        return "";
                    }
                });
        } catch (err) {
            this.errorWithPrefix(
                logPrefix,
                `createSwitchProfileFromInfraType:  Error while updating the infratype configuration :  `,
                err
            );
            throw err;
        }
    }

    async createProfileFromInfraType(infraTypeData: any, logPrefix: string = '') {
        try {
            this.debugWithPrefix(
                logPrefix,
                `/createProfileFromInfraType -- InfraType Information: ${JSON.stringify(
                    infraTypeData
                )}`
            );

            if (infraTypeData.infraCategory == 1) {
                await this.createAPProfileFromInfraType(infraTypeData, logPrefix);
            } else if (infraTypeData.infraCategory == 2) {
                await this.createSwitchProfileFromInfraType(infraTypeData, logPrefix);
            }
        } catch (err) {
            this.errorWithPrefix(
                logPrefix,
                `createProfileFromInfraType:  Error while updating the infratype configuration :  `,
                err
            );
            throw err;
        }
    }

    async updateSwitchProfileFromInfraType(infraTypeData: any, logPrefix: string = '') {
        try {
            this.debugWithPrefix(
                logPrefix,
                `/updateSwitchProfileFromInfraType -- InfraType Information: ${JSON.stringify(
                    infraTypeData
                )}`
            );

            var profiles = await this.profileRepository.find({
                where: {isActive: true, profileTypeId: 3},
            });

            await PromisePool.withConcurrency(Math.min(profiles.length, 10))
                .for(profiles)
                .process(async (prf: any) => {
                    try {
                        let profileConfig = JSON.parse(
                            JSON.stringify(prf.profileConfiguration.switchProfile)
                        );

                        this.debugWithPrefix(
                            logPrefix,
                            `/updateSwitchProfileFromInfraType -- Configuration for SwitchProfile ${prf.profileId
                            } : ${JSON.stringify(profileConfig)}`
                        );

                        profileConfig.switchModels[infraTypeData.infraTypeId] = await this.updateSwitchPortConfig(infraTypeData, profileConfig.switchModels[infraTypeData.infraTypeId]);

                        prf.profileConfiguration.switchProfile = profileConfig;

                        this.debugWithPrefix(
                            logPrefix,
                            `/updateSwitchProfileFromInfraType -- Configuration for SwitchProfile ${prf.profileId
                            } after adding the infraType : ${JSON.stringify(profileConfig)}`
                        );

                        await this.profileRepository.updateById(prf.profileId, {
                            profileConfiguration: prf.profileConfiguration,
                        });
                    } catch (e) {
                        this.errorWithPrefix(
                            logPrefix,
                            `updateSwitchProfileFromInfraType: [profileId:${prf.profileId
                            }] Error while adding infratype in the configuration :  `,
                            e
                        );
                        return "";
                    }
                });
        } catch (err) {
            this.errorWithPrefix(
                logPrefix,
                `updateSwitchProfileFromInfraType:  Error while updating the infratype configuration :  `,
                err
            );
            throw err;
        }
    }

    async updateProfileFromInfraType(infraTypeData: any, logPrefix: string = '') {
        try {
            this.debugWithPrefix(
                logPrefix,
                `updateProfileFromInfraType -- InfraType Information: ${JSON.stringify(
                    infraTypeData
                )}`
            );

            if (infraTypeData.infraCategory == 1) {

            } else if (infraTypeData.infraCategory == 2) {
                await this.updateSwitchProfileFromInfraType(infraTypeData, logPrefix);
            }
        } catch (err) {
            this.errorWithPrefix(
                logPrefix,
                `updateProfileFromInfraType:  Error while updating the infratype configuration :  `,
                err
            );
            throw err;
        }
    }

    async updatePortConfig(infraTypeData: any, profileInfraTypeData: any, logPrefix: string = '') {
        try {

            this.infoWithPrefix(
                logPrefix,
                `updatePortConfig -- InfraTypeData : ${JSON.stringify(
                    infraTypeData
                )} profileInfraTypeData: ${JSON.stringify(profileInfraTypeData)}`
            );

            if (infraTypeData.usbPort != profileInfraTypeData.usbPort) {
                profileInfraTypeData.usbPort = infraTypeData.usbPort;
            }

            if (infraTypeData.uplinkPort != profileInfraTypeData.uplinkPort) {
                profileInfraTypeData.uplinkPort = infraTypeData.uplinkPort;
            }

            if (infraTypeData.downlinkPort != profileInfraTypeData.downlinkPort) {
                profileInfraTypeData.downlinkPort = infraTypeData.downlinkPort;

                var profileInfo = {} as any;
                var ports = [];

                for (var prt = 0; prt < profileInfraTypeData.Ports.length; prt++) {
                    profileInfo[profileInfraTypeData.Ports[prt].name] = profileInfo[profileInfraTypeData.Ports[prt]];
                }

                this.infoWithPrefix(
                    logPrefix,
                    `updatePortConfig -- profileInfo: ${profileInfo}`
                );

                if (infraTypeData.downlinkPort == 1) {

                    let portConfig = JSON.parse(JSON.stringify(portConfiguration));

                    let lan = "LAN";
                    let lan1 = "LAN1";

                    if (profileInfo[lan]) {

                        portConfig.vlan = profileInfo[lan].vlan
                        portConfig.speed = profileInfo[lan].speed
                        portConfig.duplex = profileInfo[lan].duplex
                        portConfig.status = profileInfo[lan].status
                        portConfig.ieee8021x = profileInfo[lan].ieee8021x

                    } else if (profileInfo[lan1]) {

                        portConfig.vlan = profileInfo[lan1].vlan
                        portConfig.speed = profileInfo[lan1].speed
                        portConfig.duplex = profileInfo[lan1].duplex
                        portConfig.status = profileInfo[lan1].status
                        portConfig.ieee8021x = profileInfo[lan1].ieee8021x

                    }

                    ports.push(portConfig);
                } else {
                    for (var i = 0; i < infraTypeData.downlinkPort; i++) {

                        let portConfig = JSON.parse(JSON.stringify(portConfiguration));

                        portConfig.name = "LAN" + (i + 1);

                        if (profileInfo[portConfig.name]) {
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

            this.infoWithPrefix(
                logPrefix,
                `updatePortConfig -- Configuration : ${JSON.stringify(profileInfraTypeData)}`
            );

            return profileInfraTypeData;
        } catch (err) {
            this.errorWithPrefix(
                logPrefix,
                `updatePortConfig:  Error while updating the port configuration :  `,
                err
            );
            throw err;
        }
    }

    async updateSwitchPortConfig(
        infraTypeData: any,
        profileInfraTypeData: any,
        logPrefix: string = ''
    ): Promise<switchDefaultProfile> {
        try {
            this.infoWithPrefix(
                logPrefix,
                `updateSwitchPortConfig -- InfraTypeData : ${JSON.stringify(
                    infraTypeData
                )} profileInfraTypeData: ${JSON.stringify(profileInfraTypeData)}`
            );

            var ethernetInfo: any = JSON.parse(JSON.stringify(profileInfraTypeData.portsConfiguration));


            var portsConfig = this.generateSwitchPortConfig(infraTypeData);

            for (let ethIndex in ethernetInfo) {
                if (ethernetInfo[ethIndex]?.poe && ethernetInfo[ethIndex].poe["power-limit"] && portsConfig[ethIndex]?.poe && portsConfig[ethIndex].poe["power-limit"]) {
                    ethernetInfo[ethIndex].poe["power-limit"] = portsConfig[ethIndex].poe["power-limit"];
                } else if (!portsConfig[ethIndex]?.poe && ethernetInfo[ethIndex]?.poe) {
                    delete ethernetInfo[ethIndex].poe;
                }
            }

            this.infoWithPrefix(
                logPrefix,
                `updateSwitchPortConfig -- Updated configuration : ${JSON.stringify(ethernetInfo)}`
            );

            profileInfraTypeData.portsConfiguration = ethernetInfo;


            this.infoWithPrefix(
                logPrefix,
                `updateSwitchPortConfig -- Final Switch Model : ${JSON.stringify(profileInfraTypeData)}`
            );


            return profileInfraTypeData;
        } catch (err) {
            this.errorWithPrefix(
                logPrefix,
                `updateSwitchPortConfig:  Error while updating the switch configuration :  `,
                err
            );
            throw err;
        }
    }

    async affectedInfraModels(
        requestModelData: any,
        dbModelData: any,
        profileId: number,
        logPrefix: string = ''
    ) {
        try {
            this.debugWithPrefix(
                logPrefix,
                `affectedInfraModels -- Information: Request ${JSON.stringify(requestModelData)} DB: ${JSON.stringify(dbModelData)}`
            );

            var affectedModels = [] as any;

            for (let key in requestModelData) {
                if (!isEqual(requestModelData[key], dbModelData[key])) {
                    affectedModels.push(parseInt(key));
                }
            }

            this.debugWithPrefix(
                logPrefix,
                `affectedInfraModels -- Models: ${JSON.stringify(affectedModels)}`
            );

            return affectedModels;
        } catch (err) {
            this.errorWithPrefix(
                logPrefix,
                `affectedInfraModels:  Error while fetching the afffected InfraModels for AP Profile :  ${profileId}`,
                err
            );
            throw err;
        }
    }
    async createDefaultProfiles(orgId: number, identityId: string = "unknown", logPrefix: string = '', options?: any) {
            const prefix = `createDefaultProfiles: [${identityId}] [orgId:${orgId}]`;
            try {
                this.info(logPrefix, `${prefix} started`);
                const portConfig = await this.defaultPortConfig(logPrefix);

                this.info(logPrefix, `${prefix} setting default APProfile`);
                let apProfile = JSON.parse(JSON.stringify(defaultAPConfig));
                apProfile.orgId = orgId;
                apProfile.defaultProfile = true;
                apProfile.applyToOrg = true;
                apProfile.profileTypeId = 1;
                apProfile.profileConfiguration.apProfile.InfraModels = portConfig.AP;
                this.info(logPrefix, `${prefix} apProfile: ${JSON.stringify(apProfile)}`);

                this.info(logPrefix, `${prefix} setting default RFProfile`);
                let rfProfile = JSON.parse(JSON.stringify(defaulRFProfile));
                rfProfile.orgId = orgId;
                rfProfile.defaultProfile = true;
                rfProfile.applyToOrg = true;
                rfProfile.profileTypeId = 2;
                this.info(logPrefix, `${prefix} rfProfile: ${JSON.stringify(rfProfile)}`);

                this.info(logPrefix, `${prefix} setting default SwitchProfile`);
                let switchProfile = JSON.parse(JSON.stringify(defaultSwitchProfile));
                switchProfile.orgId = orgId;
                switchProfile.defaultProfile = true;
                switchProfile.applyToOrg = true;
                switchProfile.profileTypeId = 3;
                switchProfile.profileConfiguration.switchProfile.switchModels = portConfig.Switch;
                switchProfile.profileConfiguration.switchProfile.services["random-password"] = {
                    enable: true,
                    password: Util.getRandomString(10)
                };
                this.info(logPrefix, `${prefix} switchProfile: ${JSON.stringify(switchProfile)}`);

                await this.profileRepository.createAll([apProfile, rfProfile, switchProfile], options);
                this.info(logPrefix, `${prefix} done`);
            } catch (e) {
                this.error(logPrefix, `${prefix} Error `,e);
                throw e;
            }
        }
}
