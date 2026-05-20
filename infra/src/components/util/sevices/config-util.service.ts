

import {BindingScope, ContextTags, inject, injectable} from '@loopback/core';
import {UtilBindings} from '../keys';
import {BaseLogger} from '../../../logging/base-logger';
import {repository} from '@loopback/repository';
import {InfrastructureRepository} from '../../../repositories/infrastructure.repository';
import {InheritRepository} from '../../../repositories/inherit.repository';
import {AttachedNetworkRepository} from '../../../repositories/attached-network.repository';
import {InfraNetworkRepository} from '../../../repositories/infra-network.repository';
import {VenueRepository} from '../../../repositories/venue.repository';
import {ProfileRepository} from '../../../repositories/profile.repository';
import {InfraPasswordRepository} from '../../../repositories/infra-password.repository';
import {WiredPortsRepository} from '../../../repositories/wired-ports.repository';
import {CommandHistoryRepository} from '../../../repositories/command-history.repository';
import {EntityBindings} from '../../entity/keys';
import {EntityHandler} from '../../entity/services';
import {CloudEventUtil} from './cloudevent-util.service';
import {SmartRetryUtil} from './smartretry-util.service';
import {CATEGORY_AP, CONFIG_STATUS} from '../../../constants/string';
import {CacheBindings, InfraModelCache, VenueCache} from '../../cache';
import PromisePool from '@supercharge/promise-pool';
import {servicesObj} from '../../../constants/tiprestapi';
import {ERROR_DISCONNECTED_DEVICE, INHERIT} from '../../../constants';
import {CommandHistoryBindings, CommandHistoryBroadcaster} from '../../command-history';
import {deriveApInterfaceName, deriveInterfaceName, switchablePortsOf} from '../../../models';
import _ from "lodash";
const crypto = require("crypto");

const algorithm = "aes-256-cbc";
const keyValue: any = process.env.AES_KEY || "";
const key: any = Buffer.from(keyValue, "hex");
const ivValue: any = process.env.AES_IV || "";
const iv: any = Buffer.from(ivValue, "hex");

@injectable({tags: {[ContextTags.KEY]: UtilBindings.CONFIG_UTIL}, scope: BindingScope.SINGLETON})
export class ConfigUtil extends BaseLogger {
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
        @repository(InfraPasswordRepository)
        public infraPasswordRepository: InfraPasswordRepository,
        @repository(WiredPortsRepository)
        public wiredPortsRepository: WiredPortsRepository,
        @repository(CommandHistoryRepository)
        public commandHistoryRepository: CommandHistoryRepository,
        @inject(EntityBindings.ENTITY_HANDLER)
        private entityHandler: EntityHandler,
        @inject(UtilBindings.CLOUD_EVENT_UTIL)
        private cloudEvent: CloudEventUtil,
        @inject(UtilBindings.SMARTRETRY_UTIL)
        private smartRetry: SmartRetryUtil,
        @inject(CacheBindings.INFRA_MODEL_CACHE)
        private infraModelCache: InfraModelCache,
        @inject(CacheBindings.VENUE_CACHE)
        private venueCache: VenueCache,
        @inject(CommandHistoryBindings.BROADCASTER)
        private commandHistoryBroadcaster: CommandHistoryBroadcaster,
    ) {
        super({identifier: "ConfigUtil"});
    }
    getPortMapping(wiredPortList: any, infraCategory: number) {
        const mapNametoId: any = {};
        const mapIdtoName: any = {};
        const mapIdtoModifiedName: any = {};

        const deriveName = infraCategory == 1
            ? (portId: number) => deriveApInterfaceName(portId, wiredPortList.length)
            : infraCategory == 2
                ? (portId: number) => deriveInterfaceName(portId)
                : null;

        if (deriveName) {
            for (const port of wiredPortList) {
                const name = deriveName(port.portId);
                mapNametoId[name] = port.portId;
                mapIdtoName[port.portId] = name;
                mapIdtoModifiedName[port.portId] = port.portName;
            }
        }
        return {mapNametoId, mapIdtoName, mapIdtoModifiedName};
    }

    removeNullsDeep = (value: any): any => {
        // Remove null / undefined entirely
        if (value === null || value === undefined) {
            return undefined;
        }

        // Clean arrays (remove nulls & recurse)
        if (Array.isArray(value)) {
            const cleanedArray = value
            .map(item => this.removeNullsDeep(item))
            .filter(item => item !== undefined);

            return cleanedArray;
        }

        // Primitive values remain unchanged
        if (typeof value !== 'object') {
            return value;
        }

        // Clean objects
        const result: any = {};
        Object.keys(value).forEach(key => {
            const cleaned = this.removeNullsDeep(value[key]);
            if (cleaned !== undefined) {
                result[key] = cleaned;
            }
        });

        return result;
    };

    applyConfigPatch(identId: string, current: any, patch: any) {
        try {

            this.info(`applyConfigPatch: user${identId} applying config patch`);

            let mergedConfig = _.mergeWith({}, current ?? {}, patch ?? {}, (objValue, srcValue, key, object) => {

                if (srcValue === null) {
                    delete object[key];
                    return undefined;
                }
                if (Array.isArray(srcValue)) return srcValue; // replace arrays wholesale
                if (srcValue === undefined) return objValue;  // prevent accidental deletion
                return undefined; // default deep merge for objects/scalars
            });

            this.info(`applyConfigPatch: user${identId} merged config: ${JSON.stringify(mergedConfig)}`);

            var cleanedPatch = this.removeNullsDeep(mergedConfig);

            this.info(`applyConfigPatch: user${identId} cleaned patch: ${JSON.stringify(cleanedPatch)}`);

            return cleanedPatch;
        } catch (err) {
            this.error(`applyConfigPatch: user${identId} Failed to merge partial config: `, err);
            throw err;
        }
    }

    async validateSwitchPortPatch(identId: string, infraData: any, portsPatch: any[], logPrefix: string = ''): Promise<any> {
        const prefix = `validateSwitchPortPatch: user:${identId} [infraItemId:${infraData.infraItemId}]`;
        try {

            this.info(logPrefix, `${prefix} Validating switch port patch: ${JSON.stringify(portsPatch)}`);

            // Preload ports for infra
            const existingPorts = await this.wiredPortsRepository.find({where: {infraItemId: infraData.infraItemId}});
            const portIdSet = new Set<number>(existingPorts.map(p => Number(p.portId)));
            const vlanPortMap = {} as any;
            existingPorts.map(port => {
                const config = port?.portConfig as any;
                vlanPortMap[port.portId] = {
                    vlan: config.vlan,
                    taggedVlans: config.taggedVlans
                };
            });

            // Load infra to get model type
            const modelData: any = await this.infraModelCache.get(infraData.infraTypeId);

            let extraPorts: dynamicErrorBody[] = [];
            let errPossible = {
                lldpNotSupported: false,
                voiceVlanNotSupported: false,
                bpduNotSupported: false,
                stormControlNotSupported: false
            };

            portsPatch = portsPatch.filter((port: any, idx: number) => {
                const portId = Number(port?.portId);
                if (!portIdSet.has(portId)) {
                    this.warn(`Pruned ${`portId[${portId}]`} at index ${idx} from patch - does not exist on infra`);
                    let err: dynamicErrorBody = {
                        statusCode: 404,
                        portId: portId,
                        message: ErrorMessage.INVALID_PORT,
                        code: ErrorCode.INVALID_PORT,
                        infraItemId: infraData.infraItemId
                    }
                    extraPorts.push(err);
                    return false;
                }

                const config = port?.portConfig;

                if (config) {
                    const effectiveVlan = config.hasOwnProperty("vlan") ? config.vlan : vlanPortMap[portId]?.vlan;
                    const effectiveTagged = config.hasOwnProperty("taggedVlans") ? config.taggedVlans : vlanPortMap[portId]?.taggedVlans;

                    const taggedHasValues = Array.isArray(effectiveTagged) && effectiveTagged.length > 0;
                    const vlanIsInherit = !effectiveVlan || effectiveVlan === INHERIT;

                    if (taggedHasValues && vlanIsInherit) {
                        const path = config.hasOwnProperty("vlan") ? "portConfig.vlan" : "portConfig.taggedVlans";
                        let err: dynamicErrorBody = {
                            statusCode: 400,
                            portId: portId,
                            message: ErrorMessage.INVALID_VLAN_CONFIGURATION,
                            code: ErrorCode.INVALID_VLAN_CONFIGURATION,
                            infraItemId: infraData.infraItemId,
                            details: {path}
                        }
                        extraPorts.push(err);
                        return false;
                    }
                }
                return true;
            });

            this.debug(logPrefix, `${prefix} filtered invalid ports and vlan configuration for infraItemId: ${infraData.infraItemId}: ${JSON.stringify(portsPatch)}`);

            if (infraData.infraCategory == 2) {

                // Best-effort capability flags

                var lldpSupport = !!modelData?.switchCapabilities?.lldpSupport
                var voiceVlanSupport = !!modelData?.switchCapabilities?.voiceVlanSupport
                var bpduSupport = !!modelData?.switchCapabilities?.bpduSupport
                var stormControlSupport = !!modelData?.switchCapabilities?.stormControlSupport

                portsPatch = portsPatch.filter((port: any, idx: number) => {
                    const portId = Number(port?.portId);
                    const config = port?.portConfig;

                    if (!portId) {
                        return false;
                    }

                    if (!config) {
                        return true;
                    }

                    // Validate feature support by keys present in patch

                    if (config.hasOwnProperty('lldp') && !lldpSupport && (config.lldp.enabled !== INHERIT || config.lldp["8023TLV"] !== INHERIT || config.lldp["8021TLV"] !== INHERIT || config.lldp["MEDTLV"] !== INHERIT)) {
                        errPossible.lldpNotSupported = true;
                    }
                    if (config.hasOwnProperty('voiceVlan') && !voiceVlanSupport && (config.voiceVlan.voiceDetection !== INHERIT || config.voiceVlan.nonVoiceTraffic !== INHERIT)) {
                        errPossible.voiceVlanNotSupported = true;
                    }
                    if (config.hasOwnProperty('bpduGuard') && !bpduSupport && config.bpduGuard !== INHERIT) {
                        errPossible.bpduNotSupported = true;
                    }
                    if (config.hasOwnProperty('stormControl') && !stormControlSupport && config.stormControl !== INHERIT) {
                        errPossible.stormControlNotSupported = true;
                    }

                    // speed & poe
                    // 1) Helper: create error object
                    function buildPortError(portId: number, infraData: any, path: string): dynamicErrorBody {
                        return {
                            statusCode: 400,
                            portId,
                            message: ErrorMessage.INVALID_SWITCH_FEATURE_HARDWARE,
                            code: ErrorCode.INVALID_SWITCH_FEATURE_HARDWARE,
                            infraItemId: infraData.infraItemId,
                            infraDisplayName: infraData.infraDisplayName,
                            details: {path}
                        } as dynamicErrorBody;
                    }

                    // 2) Combine all port categories
                    const allPorts = switchablePortsOf(modelData);

                    // 3) Single validation loop
                    allPorts.forEach((port: any) => {
                        if (port.portNumber !== portId) return;

                        // Validate Speed
                        if (config.hasOwnProperty("speed")) {
                            const requestedSpeed = config.speed;
                            if (
                                requestedSpeed !== INHERIT &&
                                requestedSpeed !== "auto" &&
                                typeof requestedSpeed === "number" &&
                                port.speed < requestedSpeed
                            ) {
                                extraPorts.push(buildPortError(portId, infraData, "portConfig.speed"));
                                return false;
                            }
                        }

                        if (
                            config.hasOwnProperty("duplex") &&
                            config.duplex === "half" &&
                            !modelData?.switchCapabilities?.halfDuplexSupport
                        ) {
                            extraPorts.push(buildPortError(portId, infraData, "portConfig.duplex"));
                            return false;
                        }

                        // Validate POE power-limit
                        if (
                            config.hasOwnProperty("poe") &&
                            config.poe.hasOwnProperty("power-limit") &&
                            config.poe["power-limit"] > port.poeLimit &&
                            config.poe["power-limit"] !== INHERIT
                        ) {
                            extraPorts.push(buildPortError(portId, infraData, "portConfig.poe.power-limit"));
                            return false;
                        }
                    });

                    if (errPossible.lldpNotSupported || errPossible.voiceVlanNotSupported || errPossible.bpduNotSupported || errPossible.stormControlNotSupported) {
                        return false;
                    }

                    return true;
                });


                if (errPossible.lldpNotSupported) {
                    let err: dynamicErrorBody = {
                        statusCode: 400,
                        message: ErrorMessage.INVALID_SWITCH_FEATURE_HARDWARE,
                        code: ErrorCode.INVALID_SWITCH_FEATURE_HARDWARE,
                        infraItemId: infraData.infraItemId,
                        details: {path: "portConfig.lldp"}
                    }
                    extraPorts.push(err);
                }
                if (errPossible.voiceVlanNotSupported) {
                    let err: dynamicErrorBody = {
                        statusCode: 400,
                        message: ErrorMessage.INVALID_SWITCH_FEATURE_HARDWARE,
                        code: ErrorCode.INVALID_SWITCH_FEATURE_HARDWARE,
                        infraItemId: infraData.infraItemId,
                        details: {path: "portConfig.voiceVlan"}
                    }
                    extraPorts.push(err);
                }
                if (errPossible.bpduNotSupported) {
                    let err: dynamicErrorBody = {
                        statusCode: 400,
                        message: ErrorMessage.INVALID_SWITCH_FEATURE_HARDWARE,
                        code: ErrorCode.INVALID_SWITCH_FEATURE_HARDWARE,
                        infraItemId: infraData.infraItemId,
                        details: {path: "portConfig.bpdu"}
                    }
                    extraPorts.push(err);
                }
                if (errPossible.stormControlNotSupported) {
                    let err: dynamicErrorBody = {
                        statusCode: 400,
                        message: ErrorMessage.INVALID_SWITCH_FEATURE_HARDWARE,
                        code: ErrorCode.INVALID_SWITCH_FEATURE_HARDWARE,
                        infraItemId: infraData.infraItemId,
                        details: {path: "portConfig.stormControl"}
                    }
                    extraPorts.push(err);
                }

            }

            return {failures: extraPorts, filteredPorts: portsPatch};

        } catch (err) {
            this.errorWithPrefix(logPrefix, `${prefix} Error during validation : `, err);
        }
    }
    async getVlanIds(networkConfiguration: any, macAddress: any, logPrefix: string = '') {
        try {
            var vlanList = [] as any;

            var vlanMapping = {} as any;
            var portList = [] as any;

            if (networkConfiguration?.interfaces && networkConfiguration.interfaces.length > 0) {

                for (var interfaceIndex = 0; interfaceIndex < networkConfiguration.interfaces.length; interfaceIndex++) {

                    if (networkConfiguration.interfaces[interfaceIndex].vlan) {

                        vlanList.push(networkConfiguration.interfaces[interfaceIndex].vlan.id);

                        for (var ethernetIndex = 0; ethernetIndex < networkConfiguration.interfaces[interfaceIndex].ethernet.length; ethernetIndex++) {
                            portList = [...portList, ...networkConfiguration.interfaces[interfaceIndex].ethernet[ethernetIndex]["select-ports"]];
                        }

                        const portSet = new Set(portList);
                        portList = Array.from(portSet);
                        vlanMapping[networkConfiguration.interfaces[interfaceIndex].vlan.id] = portList;

                    }

                    if (networkConfiguration.interfaces[interfaceIndex].name == "WAN") {

                        vlanList.push(0);

                        for (var ethernetIndex = 0; ethernetIndex < networkConfiguration.interfaces[interfaceIndex].ethernet.length; ethernetIndex++) {
                            portList = [...portList, ...networkConfiguration.interfaces[interfaceIndex].ethernet[ethernetIndex]["select-ports"]];
                        }

                        const portSet = new Set(portList);
                        portList = Array.from(portSet);
                        vlanMapping[0] = portList;
                    }

                    portList = [];
                }
            }

            var returnObj = {
                vlanList: vlanList,
                vlanMapping: vlanMapping
            }

            this.infoWithPrefix(logPrefix, `getVlanIds: [macAddress:${macAddress}] : ${JSON.stringify(returnObj)}`);
            return returnObj
        } catch (err) {
            this.errorWithPrefix(logPrefix, `getVlanIds: [macAddress:${macAddress}] Error while getting the vlans : `, err);
        }
    }

    decryptRandomPassword(text: any, logPrefix: string = '') {
        try {

            let encryptedText = Buffer.from(text, 'hex');
            let decipher = crypto.createDecipheriv(algorithm, key, iv);
            let decrypted = decipher.update(encryptedText);
            decrypted = Buffer.concat([decrypted, decipher.final()]);

            return decrypted.toString();

        } catch (err) {
            this.errorWithPrefix(logPrefix, `decryptRandomPassword: Error while creating random password information : `, err);
            throw err;
        }
    }

    encryptRandomPassword(randompassword: string, logPrefix: string = '') {
        try {

            let cipher = crypto.createCipheriv(algorithm, key, iv);
            let encryptedPassword = cipher.update(randompassword);
            encryptedPassword = Buffer.concat([encryptedPassword, cipher.final()]);
            encryptedPassword = encryptedPassword.toString('hex')

            return encryptedPassword;

        } catch (err) {
            this.errorWithPrefix(logPrefix, `encryptRandomPassword: Error while creating random password information : `, err);
            throw err;
        }
    }

    async createRandomPassword(infraItemId: any, passwordTypeId: number, logPrefix: string = '', customPassword?: string) {
        try {

            this.infoWithPrefix(logPrefix, `createRandomPassword: params: infraItemId ${infraItemId} passwordType: ${passwordTypeId} userProvided: ${customPassword ? true : false}`);
            const randompassword = customPassword ?? Util.getRandomString(10);

            let encryptedPassword = this.encryptRandomPassword(randompassword);

            let data: any = {
                infraItemId: infraItemId,
                passwordTypeId: passwordTypeId,
                password: encryptedPassword
            }

            let res = await this.infraPasswordRepository.create(data);

            this.infoWithPrefix(logPrefix, `createRandomPassword: infraItemId ${infraItemId} res: ${JSON.stringify(res)}`);

            return res;

        } catch (err) {
            this.errorWithPrefix(logPrefix, `createRandomPassword: [infraItemId:${infraItemId}] Error while creating random password information : `, err);
            throw err;
        }
    }

    cloudHeaderBuilder(infraItemId: any, venueId: any, orgId: any, category: string): cloudheader {
        return {
            "shasta-org": orgId,
            "shasta-venue": venueId,
            "shasta-infra": infraItemId,
            "shasta-infra-category": category == CATEGORY_AP ? 1 : 2
        }
    }


    async createLLDPDescription(infraData: any, venueData: any, vlanList: any, logPrefix: string = '') {
        const prefix = `createLLDPDescription: [macAddress:${infraData?.macAddress}]`
        try {

            this.infoWithPrefix(logPrefix, `${prefix} params: infraData ${JSON.stringify(infraData)} venueData: ${JSON.stringify(venueData)} vlanList: ${JSON.stringify(vlanList)}`)


            var lldpDesc = JSON.parse(JSON.stringify(servicesObj));
            var modelData = await this.infraModelCache.get(infraData.infraTypeId);

            const devicePrefix = infraData.infraCategory == 2 ? `Switch - ` : `AP - `;
            var deviceName = `${devicePrefix}Name: ` + infraData.infraDisplayName;
            var apModel = `Model: ` + modelData?.infraType;
            var venue = `Venue: ` + venueData.venueName;

            // Convert VLAN list to ranges
            const sortedVlans = [...vlanList].sort((a, b) => a - b);
            const vlanRanges = [];
            let start = sortedVlans[0];
            let prev = start;

            for (let i = 1; i <= sortedVlans.length; i++) {
                if (i === sortedVlans.length || sortedVlans[i] !== prev + 1) {
                    if (start === prev) {
                        vlanRanges.push(start);
                    } else {
                        vlanRanges.push(`${start}-${prev}`);
                    }
                    if (i < sortedVlans.length) {
                        start = sortedVlans[i];
                    }
                }
                if (i < sortedVlans.length) {
                    prev = sortedVlans[i];
                }
            }

            this.infoWithPrefix(logPrefix, `${prefix} vlanRanges: ${JSON.stringify(vlanRanges)}`);

            var requiredVlan = `Required VLANs: ` + vlanRanges.join(', ');

            lldpDesc.lldp.describe = deviceName + `, ` + apModel + `, ` + venue + `, ` + requiredVlan;

            this.infoWithPrefix(logPrefix, `${prefix} lldp : ${JSON.stringify(lldpDesc.lldp)}`)

            return lldpDesc.lldp;
        } catch (err) {
            this.errorWithPrefix(logPrefix, `${prefix} Error while creating LLDP information : `, err);
        }
    }

    async smartRetryCallback(res: any, options: any, logPrefix: string = '') {
        const prefix = `smartRetryCallback: [macAddress:${options?.infrastructure?.macAddress}]`
        try {

            this.infoWithPrefix(logPrefix, `${prefix} response: ${JSON.stringify(res)} options: ${JSON.stringify(options)}`)
            const {infrastructure, lastUpdated, identityId} = options;

            let status = res.success ? "COMPLETED" : "FAILED";
            if (res["error_message"] && res["error_message"].includes("replaced")) {
                status = "REPLACED";
            }
            if (res["error_message"] && (res["error_message"].includes("skipped") || res["error_message"].includes(ERROR_DISCONNECTED_DEVICE))) {
                status = "SKIPPED";
            }

            const parsed = await this.entityHandler.parseResult(res, "CONFIGURE");
            const now = new Date().toISOString();

            await this.commandHistoryRepository.updateAll(
                {
                    status,
                    result: parsed.data.result,
                    statusDetails: parsed.data.error,
                    completedAt: now,
                    executedAt: now,
                },
                {
                    infraItemId: infrastructure.infraItemId,
                    macAddress: infrastructure.macAddress,
                    uuid: res.uuid,
                }
            );

            await this.commandHistoryBroadcaster.broadcastByKey({
                infraItemId: infrastructure.infraItemId,
                macAddress: infrastructure.macAddress,
                uuid: res.uuid,
            }, identityId);

            if (status === "REPLACED") {
                this.debugWithPrefix(logPrefix, `${prefix} command replaced — skipping status broadcast`);
                return;
            }

            if (res.success) {
                this.debugWithPrefix(logPrefix, `${prefix} command successfully completed`)
                await this.cloudEvent.publishConfigStatus(identityId, infrastructure, CONFIG_STATUS.SYNCED);
                this.smartRetry.removeFailedOperation(infrastructure.orgId, infrastructure, lastUpdated, identityId, "Configuration Success")
            } else if (status === "SKIPPED") {
                this.debugWithPrefix(logPrefix, `${prefix} Configuration Skipped`)
                await this.cloudEvent.publishConfigStatus(identityId, infrastructure, CONFIG_STATUS.QUEUED);
                this.smartRetry.addFailedOperation(infrastructure.orgId, infrastructure, infrastructure.operation, [], lastUpdated, identityId, "Configuration Skipped")
            } else if (res.error || res.error_message) {
                this.debugWithPrefix(logPrefix, `${prefix} Error: ${JSON.stringify(res)}`)
                await this.cloudEvent.publishConfigStatus(identityId, infrastructure, CONFIG_STATUS.FAILED);
                this.smartRetry.addFailedOperation(infrastructure.orgId, infrastructure, infrastructure.operation, [], lastUpdated, identityId, "Configuration Failure")
            }

        } catch (err) {
            this.errorWithPrefix(logPrefix, `${prefix} Error in smart callback functions : `, err);
        }
    }


    async batchPushInfraConfiguration(infraItems: any, identityId: string, time: any = '', logPrefix: string = '') {
        if (!infraItems?.length) {
            this.errorWithPrefix(logPrefix, `batchPushInfraConfiguration: No infraItems passed`);
            return;
        }
        infraItems?.sort((a: any, b: any) => b?.infraItemId - a?.infraItemId);

        this.infoWithPrefix(logPrefix, `batchPushInfraConfiguration: user:${identityId} totalItems: ${infraItems.length}`);

        await PromisePool.withConcurrency(Math.min(infraItems.length, 10))
            .for(infraItems)
            .process(async (infrastructure: any) => {
                await this.pushInfraConfiguration(infrastructure, {identityId, time, logPrefix})
            });

    }

    async pushInfraConfiguration(infrastructure: any, options: any) {
        const {identityId = '', time = '', logPrefix = '', venue = undefined} = {...options};
        const prefix = `pushInfraConfiguration: [macAddress:${infrastructure?.macAddress}]`;
        try {
            const infra = {...infrastructure};
            if (infra.macAddress) {
                var configuration = infra.configuration;
                this.infoWithPrefix(logPrefix, `${prefix} configuration: ${JSON.stringify(configuration)}`);
                await this.infrastructureRepository.updateById(infra.infraItemId, {configuration: configuration});
                this.infoWithPrefix(logPrefix, `${prefix} configuration updated at DB`);
                const venueData = venue ?? await this.venueCache.get(infra.venueId);
                if (!venueData) {
                    this.errorWithPrefix(logPrefix, `${prefix} Venue not found`);
                    return;
                }
                infra.siteId = venueData?.siteId;

                let lastUpdated = time || new Date()
                const options = {
                    callback: (response: any, options: any) => {
                        this.smartRetryCallback(response, {
                            infrastructure: infra,
                            lastUpdated: lastUpdated,
                            identityId: identityId,
                            logPrefix: logPrefix
                        })
                    }
                }

                infra.identityId = identityId;

                this.infoWithPrefix(logPrefix, `${prefix} Pushing configuration to device`);

                await this.cloudEvent.publishConfigStatus(identityId, infra, CONFIG_STATUS.IN_PROGRESS);
                const res = await this.entityHandler.createConfiguration(infra, options);

                if (res.error) {
                    this.infoWithPrefix(logPrefix, `${prefix} Error : `, res.error);

                    const alreadyRunningError = "Device is already executing a command.";
                    const errorReceived = Util.extractErrorMessage(res.error);

                    this.debugWithPrefix(logPrefix, `${prefix} Error Received: ${errorReceived}`)

                    if (
                        typeof errorReceived === "string" &&
                        (errorReceived.includes(alreadyRunningError) || errorReceived.includes("replaced"))
                    ) {
                        this.infoWithPrefix(logPrefix, `${prefix} Running other command: ${errorReceived}`)
                    } else if(typeof errorReceived === "string" &&
                        (errorReceived.includes("skipped") || errorReceived.includes(ERROR_DISCONNECTED_DEVICE))) {
                        this.debugWithPrefix(logPrefix, `${prefix} Configuration Skipped`)
                        await this.cloudEvent.publishConfigStatus(identityId, infra, CONFIG_STATUS.QUEUED);
                        await this.smartRetry.addFailedOperation(infra.orgId, infra, infra.operation, [], lastUpdated, identityId, "Configuration Skipped", logPrefix)
                    } else {
                        this.infoWithPrefix(logPrefix, `${prefix} Inserting into smartRetry`)
                        await this.cloudEvent.publishConfigStatus(identityId, infra, CONFIG_STATUS.FAILED);
                        await this.smartRetry.addFailedOperation(infra.orgId, infra, infra.operation, [], lastUpdated, identityId, "Configuration Failure", logPrefix)
                    }

                } else {
                    this.infoWithPrefix(logPrefix, `${prefix} Configuration pushed to device`);
                    await this.smartRetry.removeFailedOperation(infra.orgId, infra, lastUpdated, identityId, "Configuration Success", logPrefix)
                }
            }


        } catch (e) {
            this.errorWithPrefix(logPrefix, `${prefix} Error while pushing the configuration : `, e);
        }

    }

}
