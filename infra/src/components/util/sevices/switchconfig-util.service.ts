/***
 *
 * Service class for Switch Configuration
 * @file switchconfig.service.ts
 * @description Service class for Switch Configuration.
 * @author Parth Patel
 * @since 13th March 2023
 */
import {BindingScope, ContextTags, inject, injectable} from "@loopback/core";
import {repository} from "@loopback/repository";
import Ajv from "ajv";
import _ from "lodash";
import {UtilBindings} from '../keys';
import {BaseLogger} from '../../../logging';
import {InfrastructureRepository, VenueRepository, WiredPortsRepository, WiredPortNetworkMappingRepository, NetworkRepository} from '../../../repositories';
import {InheritRepository} from '../../../repositories/inherit.repository';
import {ProfileRepository} from '../../../repositories/profile.repository';
import {InfraPasswordRepository} from '../../../repositories/infra-password.repository';
import {APIClient, APIClientBindings} from '../../api-client';
import {ConfigUtil} from './config-util.service';
import {NetworkUtil} from './network-util.service';
import {ACCESS_NETWORK_SERVICE_TYPES, BASICLLDP, BUILT_NETWORK_TYPES, CATEGORY_SWITCH, DEFAULT_PORT_CONFIG, ethernetSwitchObj, INHERIT, loopDetectionInstanceObj, loopDetectionObj, MEDTLV, rtEventsObjs, sortPortMapping, switchMetricsObj, switchServicesObj, switchUnitObj, TLV8021, TLV8023, wanSwitchObj} from '../../../constants';
import {CacheBindings, InfraModelCache} from '../../cache';
import {powerLimitProperty} from '../../../models/switch-config';
import {switchablePortsOf, findPortByNumber, deriveInterfaceName, downlinkPortsOf, uplinkPortsOf, InterfaceRole} from '../../../models';
const ajv = new Ajv();
const ipaddr = require("ipaddr.js");


@injectable({tags: {[ContextTags.KEY]: UtilBindings.SWITCHCONFIG_UTIL}, scope: BindingScope.SINGLETON})
export class SwitchConfigUtil extends BaseLogger {
    constructor(
        @repository(VenueRepository)
        public venueRepository: VenueRepository,
        @repository(InfrastructureRepository)
        public infrastructureRepository: InfrastructureRepository,
        @repository(InheritRepository)
        public inheritRepository: InheritRepository,
        @repository(ProfileRepository)
        public profileRepository: ProfileRepository,
        @repository(InfraPasswordRepository)
        public infraPasswordRepository: InfraPasswordRepository,
        @repository(WiredPortsRepository)
        public wiredPortsRepository: WiredPortsRepository,
        @repository(WiredPortNetworkMappingRepository)
        public wiredPortNetworkMappingRepository: WiredPortNetworkMappingRepository,
        @repository(NetworkRepository)
        public networkRepository: NetworkRepository,
        @inject(UtilBindings.CONFIG_UTIL) private configUtil: ConfigUtil,
        @inject(UtilBindings.NETWORK_UTIL) private networkUtil: NetworkUtil,
        @inject(APIClientBindings.CLIENT) private apiClient: APIClient,
        @inject(CacheBindings.INFRA_MODEL_CACHE)
        public infraModelCache: InfraModelCache,

    ) {
        super({identifier: 'SwitchConfigUtil'});
    }

    validatePortModes(taggedVlans: any[], untaggedVlan: any, logPrefix: string = '') {
        try {
            this.infoWithPrefix(logPrefix,
                `validatePortModes taggedVlan: ${JSON.stringify(
                    taggedVlans
                )} untaggedVlan: ${JSON.stringify(untaggedVlan)}`
            );
            if (taggedVlans.includes(untaggedVlan)) {
                this.errorWithPrefix(logPrefix, `found untagged vlan in tagged vlans, untaggedVlan: ${untaggedVlan}`);
                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_PORT_CONFIG,
                    ErrorCode.INVALID_PORT_CONFIG
                );
            }

            return true;
        } catch (err) {
            this.errorWithPrefix(logPrefix, `validatePortModes -- Error: `, err);
        }
    }

    normalizePriority(value: number): number {
        const step = 4096;
        const max = 65535;
        if (value <= 0) return 0;

        const rounded = Math.ceil(value / step) * step;
        return Math.min(rounded, max);
    }

    markProperties(config: any, mark: boolean, logPrefix: string = '') {
        try {
            this.infoWithPrefix(logPrefix,
                `markProperties config: ${JSON.stringify(
                    config
                )} mark: ${JSON.stringify(mark)}`
            );

            for (let index in config) {
                config[index] = mark;
            }

            this.infoWithPrefix(logPrefix,
                `markProperties final config: ${JSON.stringify(
                    config
                )}`
            );

            return config;
        } catch (err) {
            this.errorWithPrefix(logPrefix, `markProperties -- Error:`, err);
        }
    }

    /**
     * Retrieves port-specific hardware capabilities from typeData
     * @param portNumber - Port number (1-indexed)
     * @param typeData - Infrastructure type data containing port specifications
     * @returns Object with maxSpeed and maxPoeLimit, or null if not found
     */
    private getPortHardwareSpec(portNumber: number, typeData: any): {maxSpeed: number, maxPoeLimit: number} | null {
        const portSpec = findPortByNumber(typeData, portNumber);
        if (!portSpec) return null;
        return {maxSpeed: portSpec.speed, maxPoeLimit: portSpec.poeLimit};
    }

    /**
     * Snaps a POE power value to the nearest valid enum value
     * Valid enums: [0, 4000, 7000, 15400, 30000, 45000, 60000, 75000, 90000]
     * @param requestedValue - Requested power limit in milliwatts
     * @returns Nearest valid enum value <= requestedValue, capped at 90000
     */
    private snapToValidPOEEnum(requestedValue: number): number {

        // Cap to maximum enum value
        const cappedValue = Math.min(requestedValue, 90000);

        // Find nearest valid enum <= cappedValue
        let nearestEnum = 0;
        for (const enumValue of powerLimitProperty.enum) {
            if (enumValue <= cappedValue) {
                nearestEnum = enumValue;
            } else {
                break;
            }
        }

        return nearestEnum;
    }

    /**
     * Optimizes a set of VLAN IDs into range objects
     * @param vlanIds - Set of VLAN IDs to optimize
     * @returns Array of range objects with start and end
     */
    private optimizeVlanRanges(vlanIds: Set<number>): Array<{start: number, end: number}> {
        if (vlanIds.size === 0) return [];

        const sortedVlans = Array.from(vlanIds).sort((a, b) => a - b);
        const ranges: Array<{start: number, end: number}> = [];

        let rangeStart = sortedVlans[0];
        let rangeEnd = sortedVlans[0];

        for (let i = 1; i < sortedVlans.length; i++) {
            if (sortedVlans[i] === rangeEnd + 1) {
                // Consecutive VLAN, extend the range
                rangeEnd = sortedVlans[i];
            } else {
                // Gap found, save current range and start new one
                ranges.push({start: rangeStart, end: rangeEnd});
                rangeStart = sortedVlans[i];
                rangeEnd = sortedVlans[i];
            }
        }

        // Push the last range
        ranges.push({start: rangeStart, end: rangeEnd});

        return ranges;
    }

    /**
     * Compares two semantic version strings
     * @param version1 - First version string (e.g., "2.5.1")
     * @param version2 - Second version string (e.g., "3.0.0")
     * @returns -1 if version1 < version2, 0 if equal, 1 if version1 > version2
     */
    private compareVersion(version1: string | undefined | null, version2: string): number {
        // Handle null/undefined - default to old version (treat as "0.0.0")
        if (!version1 || version1== "Unknown") {
            return -1;
        }

        try {
            // Remove 'v' prefix if present
            const v1 = version1.replace(/^v/i, '').trim();
            const v2 = version2.replace(/^v/i, '').trim();

            const parts1 = v1.split('.').map(p => parseInt(p, 10) || 0);
            const parts2 = v2.split('.').map(p => parseInt(p, 10) || 0);

            const maxLength = Math.max(parts1.length, parts2.length);

            for (let i = 0; i < maxLength; i++) {
                const part1 = parts1[i] || 0;
                const part2 = parts2[i] || 0;

                if (part1 > part2) return 1;
                if (part1 < part2) return -1;
            }

            return 0;
        } catch (err) {
            this.errorWithPrefix('', `compareVersion -- Error parsing versions: ${version1} vs ${version2}`, err);
            // On error, default to old version behavior
            return -1;
        }
    }

    async switchInfraConfigBuilder(
        infraData: any,
        identityId: any,
        logPrefix: string = '',
        vStackConfigOverride?: any
    ) {
        try {
            this.infoWithPrefix(logPrefix,
                `switchInfraConfigBuilder START -- user:${identityId} infraItemId:${infraData.infraItemId} venueId:${infraData.venueId} infraTypeId:${infraData.infraTypeId}`
            );
            this.debugWithPrefix(logPrefix,
                `switchInfraConfigBuilder -- Full infraData: ${JSON.stringify(infraData)}`
            );

            // Get infrastructure type data
            this.infoWithPrefix(logPrefix,
                `switchInfraConfigBuilder -- Fetching infrastructure type data for infraTypeId:${infraData.infraTypeId}`
            );
            const typeData: any = await this.infraModelCache.get(infraData.infraTypeId);
            this.debugWithPrefix(logPrefix,
                `switchInfraConfigBuilder -- Type data retrieved: Downlink ports:${downlinkPortsOf(typeData).length} Uplink ports:${uplinkPortsOf(typeData).length}`
            );

            // Get venue data
            this.infoWithPrefix(logPrefix,
                `switchInfraConfigBuilder -- Fetching venue data for venueId:${infraData.venueId}`
            );
            const venueData = await this.venueRepository.findOne({
                where: {venueId: infraData.venueId, isActive: true}
            });
            this.debugWithPrefix(logPrefix,
                `switchInfraConfigBuilder -- Venue data retrieved: venueName:${venueData?.venueName || 'N/A'}`
            );

            // Get VStack configuration — use caller-supplied snapshot
            let vStackConfig: any;
            if (vStackConfigOverride !== undefined && vStackConfigOverride !== null) {
                vStackConfig = vStackConfigOverride;
                this.debugWithPrefix(logPrefix,
                    `switchInfraConfigBuilder -- Using provided VStack config snapshot with keys: ${Object.keys(vStackConfig).join(', ')}`
                );
            } else {
                this.infoWithPrefix(logPrefix,
                    `switchInfraConfigBuilder -- Fetching VStack configuration for venueId:${infraData.venueId}`
                );
                const vstackData = await this.venueRepository.execute(
                    `SELECT vs.* FROM public."vstack" vs WHERE vs.venue_id = $1 AND vs.is_active = true`,
                    [infraData.venueId]
                );
                vStackConfig = vstackData?.[0]?.vstack_config || {};
                this.debugWithPrefix(logPrefix,
                    `switchInfraConfigBuilder -- VStack config retrieved with keys: ${Object.keys(vStackConfig).join(', ')}`
                );
            }

            // Build interfaces first as it's needed by switchLevelConfig
            this.infoWithPrefix(logPrefix,
                `switchInfraConfigBuilder -- Building interfaces component`
            );
            const interfaces = await this.buildInterfaces(infraData, vStackConfig, typeData, venueData, logPrefix);
            this.infoWithPrefix(logPrefix,
                `switchInfraConfigBuilder -- Interfaces built: ${interfaces.configuration.length} interface configs, ${interfaces.vlanMap.size} VLANs`
            );

            // Build configuration components in parallel
            this.infoWithPrefix(logPrefix,
                `switchInfraConfigBuilder -- Building remaining components in parallel (cloudHeader, ethernetPorts, switchLevelConfig, services, unit)`
            );
            const [cloudHeader, ethernetPorts, switchLevelConfig, services, unit] = await Promise.all([
                this.configUtil.cloudHeaderBuilder(infraData.infraItemId, infraData.venueId, infraData.orgId, CATEGORY_SWITCH),
                this.buildEthernetPorts(infraData, vStackConfig, typeData, logPrefix),
                this.buildSwitchLevelConfig(infraData, vStackConfig, typeData, interfaces, logPrefix),
                this.buildServices(infraData, vStackConfig, logPrefix),
                this.buildUnit(infraData, vStackConfig, interfaces, logPrefix)
            ]);
            this.infoWithPrefix(logPrefix,
                `switchInfraConfigBuilder -- All components built: ethernetPorts:${ethernetPorts.length} configs, switchLevelConfig keys:${Object.keys(switchLevelConfig).length}`
            );

            // Build LLDP description
            const vlanList = interfaces.vlanMap ? Array.from(interfaces.vlanMap) : [];
            const lldp = await this.configUtil.createLLDPDescription(infraData, venueData, vlanList, logPrefix);

            // Assemble final configuration
            const configuration: any = {
                "uuid": Math.floor(Date.now() / 1000),
                "cloud-header": cloudHeader,
                "unit": unit,
                "ethernet": ethernetPorts,
                "interfaces": interfaces.configuration,
                "switch": switchLevelConfig,
                "services": services,
                "metrics": _.cloneDeep(switchMetricsObj)
            };

            if (lldp) {
                configuration.services.lldp = lldp;
            }

            // Add globals for static routing if present
            if (vStackConfig?.switchConfig?.staticRouting?.blackhole?.length > 0 || vStackConfig?.switchConfig?.staticRouting?.unreachable?.length > 0) {
                configuration["globals"] = {};
                if (vStackConfig.switchConfig.staticRouting.blackhole?.length > 0) {
                    configuration["globals"]["ipv4-blackhole"] = vStackConfig.switchConfig.staticRouting.blackhole.map((item: any) => { delete item.name; return item; });
                }
                if (vStackConfig.switchConfig.staticRouting.unreachable?.length > 0) {
                    configuration["globals"]["ipv4-unreachable"] = vStackConfig.switchConfig.staticRouting.unreachable.map((item: any) => { delete item.name; return item; });
                }
            }

            // Check feature capabilities
            this.infoWithPrefix(logPrefix,
                `switchInfraConfigBuilder -- Checking feature capabilities for infraTypeId:${infraData.infraTypeId}`
            );
            const finalConfiguration = await this.checkFeatureCapabilities(configuration, infraData.infraTypeId, identityId, logPrefix);

            this.infoWithPrefix(logPrefix,
                `switchInfraConfigBuilder COMPLETED -- user:${identityId} infraItemId:${infraData.infraItemId} - Config summary: ${ethernetPorts.length} ethernet ports, ${interfaces.configuration.length} interfaces, ${interfaces.vlanMap.size} VLANs, ${Object.keys(switchLevelConfig).length} switch-level features`
            );

            return finalConfiguration;
        } catch (err) {
            this.errorWithPrefix(logPrefix,
                `switchInfraConfigBuilder -- user:${identityId} Error: `, err
            );
            throw err;
        }
    }

    async buildEthernetPorts(
        infraData: any,
        vStackConfig: any,
        typeData: any,
        logPrefix: string = ''
    ) {
        try {
            this.infoWithPrefix(logPrefix,
                `buildEthernetPorts -- infraItemId: ${infraData.infraItemId} Building ethernet ports configuration`
            );

            // Get WiredPorts configuration for this infrastructure
            const wiredPorts = await this.wiredPortsRepository.find({
                where: {infraItemId: infraData.infraItemId}
            });

            // Get network mappings for this infrastructure's ports
            const portNetworkMappings = await this.wiredPortNetworkMappingRepository.find({
                where: {infraItemId: infraData.infraItemId}
            });

            // Get all networks that are mapped to these ports
            const networkIds = [...new Set(portNetworkMappings.map(m => m.networkId))];
            const networks = networkIds.length > 0 ? await this.networkRepository.find({
                where: {networkId: {inq: networkIds}, isActive: true}
            }) : [];

            // Create network lookup map
            const networkMap = new Map();
            networks.forEach((network: any) => {
                networkMap.set(network.networkId, network);
            });

            // Group port mappings by portId
            const portMappingsMap = new Map<number, any[]>();
            portNetworkMappings.forEach((mapping: any) => {
                const list = portMappingsMap.get(mapping.portId) || [];
                list.push({networkId: mapping.networkId, network: networkMap.get(mapping.networkId)});
                portMappingsMap.set(mapping.portId, list);
            });

            // Create wiredPorts lookup map
            const wiredPortsMap = new Map();
            wiredPorts.forEach((port: any) => {
                wiredPortsMap.set(port.portId, port.portConfig);
            });

            const ethernetConfiguration: any[] = [];
            let dhcpSnoopingEnabled = false;
            let arpInspectEnabled = false;
            let ipSrcGuardEnabled = false;

            // Check if any network has security features enabled
            networks.forEach((network: any) => {
                let securitySettings = network?.configuration?.wired?.securitySettings;
                if (securitySettings && securitySettings?.dhcpSnooping) dhcpSnoopingEnabled = true;
                if (securitySettings && securitySettings?.arpInspect) arpInspectEnabled = true;
                if (securitySettings && securitySettings?.ipSrcGuard) ipSrcGuardEnabled = true;
            });

            // Get all switchable ports (downlink + uplink) from infrastructure type
            const allPorts = switchablePortsOf(typeData).map(p => deriveInterfaceName(p.portNumber));

            // Process each port
            this.debugWithPrefix(logPrefix,
                `buildEthernetPorts -- Processing ${allPorts.length} ports for infraItemId:${infraData.infraItemId}`
            );
            for (const portName of allPorts) {
                const portNumber = parseInt(portName.replace('Ethernet', '')) + 1;

                // Check if this is an uplink port
                const isUplinkPort = findPortByNumber(typeData, portNumber)?.interfaceRole === InterfaceRole.Uplink;

                // Get port hardware specifications
                const portHardwareSpec = this.getPortHardwareSpec(portNumber, typeData);
                this.debugWithPrefix(logPrefix,
                    `buildEthernetPorts -- Port ${portName}: Hardware spec maxSpeed:${portHardwareSpec?.maxSpeed || 'N/A'} maxPOE:${portHardwareSpec?.maxPoeLimit || 'N/A'} isUplink:${isUplinkPort}`
                );

                const ethObj: any = _.cloneDeep(ethernetSwitchObj);
                ethObj["select-ports"] = [portName];

                // Get port networks
                const portNetworks = portMappingsMap.get(portNumber) || [];
                this.debugWithPrefix(logPrefix,
                    `buildEthernetPorts -- Port ${portName}: Assigned to ${portNetworks.length} network(s)`
                );

                // Get wiredPort config (overrides)
                const portConfig: any = wiredPortsMap.get(portNumber) || {};

                // Build port configuration from networks (base configuration)
                let baseConfig: any = {};
                let networkIeee8021x: any = null;

                if (portNetworks.length > 0) {
                    let accessNetwork = null;
                    for (const portNetwork of portNetworks) {
                        const netServiceType = portNetwork.network?.networkServiceType;
                        if (ACCESS_NETWORK_SERVICE_TYPES.includes(netServiceType)) {
                            accessNetwork = portNetwork.network;
                            break;
                        }
                    }

                    let wiredConfig = accessNetwork?.configuration?.wired;

                    // Extract settings ONLY from access network
                    if (wiredConfig?.settings) {
                        const accessSettings = wiredConfig?.settings;

                        // Extract link settings from access network only
                        if (accessSettings?.link) {
                            baseConfig.enabled = accessSettings?.link?.enabled;
                            baseConfig.speed = accessSettings?.link?.speed;
                            baseConfig.duplex = accessSettings?.link?.duplex;
                        }

                        // Extract POE settings from access network only
                        if (accessSettings?.poe) {
                            baseConfig.poe = accessSettings?.poe;
                        }

                        // Extract LLDP settings from access network only
                        if (accessSettings?.lldp) {
                            baseConfig.lldp = accessSettings?.lldp;
                        }
                    } else {
                        // No access network found - apply default configuration for settings
                        baseConfig = _.cloneDeep(DEFAULT_PORT_CONFIG);
                    }

                    // Extract voice VLAN from vstack configuration
                    if (vStackConfig?.switchConfig?.voiceVlan) {
                        baseConfig.voiceVlan = _.cloneDeep(vStackConfig.switchConfig.voiceVlan);
                        delete baseConfig.voiceVlan.vlan;
                    }

                    // Extract authentication and security settings from ANY network
                    for (const portNetwork of portNetworks) {
                        const wiredConfig = portNetwork.network?.configuration?.wired;
                        if (!wiredConfig) continue;

                        // Extract security settings from any network
                        if (wiredConfig?.securitySettings) {
                            if (wiredConfig?.securitySettings.trustedPort !== undefined) {
                                baseConfig.trustedPort = wiredConfig?.securitySettings.trustedPort;
                            }
                            if (wiredConfig?.securitySettings.bpduGuard) {
                                baseConfig.bpduGuard = wiredConfig?.securitySettings.bpduGuard;
                            }
                            if (wiredConfig?.securitySettings.stormControl) {
                                baseConfig.stormControl = wiredConfig?.securitySettings.stormControl;
                            }
                            if (wiredConfig?.securitySettings.edgePort !== undefined) {
                                baseConfig.edgePort = wiredConfig?.securitySettings.edgePort;
                            }
                            if (wiredConfig?.securitySettings.ipSrcGuard !== undefined) {
                                baseConfig.ipSrcGuard = wiredConfig?.securitySettings.ipSrcGuard;
                            }
                        }

                        // Extract IEEE 802.1X authentication from any network
                        if (wiredConfig?.authenticationType?.ieee8021x && wiredConfig?.authenticationType?.ieee8021x?.enable) {
                            // Map new schema to port-level IEEE 802.1X settings
                            const advanceSettings = wiredConfig.authenticationType.advanceSettings || {};
                            networkIeee8021x = {
                                "host-mode": "multi-auth",
                                "is-authenticator": true,
                                "authentication-mode": "auto"
                            };

                            if(advanceSettings["guest-vlan"]) {
                                networkIeee8021x["guest-vlan"] = advanceSettings["guest-vlan"];
                            }

                            if(advanceSettings.macAuth && advanceSettings.macAuth["mac-address-bypass"]) {
                                networkIeee8021x["mac-address-bypass"] = advanceSettings.macAuth["mac-address-bypass"];
                                networkIeee8021x["mac-address-bypass-timeout-minutes"] = advanceSettings.macAuth["mac-address-bypass-timeout-minutes"] ?? 60;
                            }
                        }
                    }
                } else {
                    // No network association - apply default configuration
                    baseConfig = _.cloneDeep(DEFAULT_PORT_CONFIG);
                }

                const rawSpeed = (portConfig?.speed && portConfig.speed !== INHERIT) ? portConfig.speed : baseConfig?.speed;
                if (rawSpeed === "auto") {
                    if (portHardwareSpec?.maxSpeed) {
                        ethObj.speed = portHardwareSpec.maxSpeed;
                        ethObj.autoneg = true;
                    } else {
                        this.warnWithPrefix(logPrefix,
                            `buildEthernetPorts -- infraItemId: ${infraData.infraItemId} Port ${portName}: auto speed requested but hardware spec missing`
                        );
                    }
                } else if (typeof rawSpeed === "number") {
                    let finalSpeed = rawSpeed;
                    if (portHardwareSpec?.maxSpeed && finalSpeed > portHardwareSpec.maxSpeed) {
                        this.warnWithPrefix(logPrefix,
                            `buildEthernetPorts -- infraItemId: ${infraData.infraItemId} Port ${portName}: Capping final speed from ${finalSpeed} to hardware max ${portHardwareSpec.maxSpeed}`
                        );
                        finalSpeed = portHardwareSpec.maxSpeed;
                    }
                    ethObj.speed = finalSpeed;

                    if (finalSpeed >= 1000) {
                        ethObj.autoneg = true;
                    } else {
                        ethObj.autoneg = false;
                    }
                }

                const rawDuplex = (portConfig?.duplex && portConfig.duplex !== INHERIT) ? portConfig.duplex : baseConfig?.duplex;
                if (rawDuplex === "auto") {
                    ethObj.duplex = "full";
                    // Note: auto-neg is already set when speed: auto (see rawSpeed handling above).
                }
                else if (rawDuplex === "half") {
                    // Validate HW capability
                    if (!typeData?.switchCapabilities?.halfDuplexSupport) {
                        this.warnWithPrefix(logPrefix,
                            `buildEthernetPorts -- infraItemId: ${infraData.infraItemId} Port ${portName}: Half duplex requested but unsupported, forcing full`
                        );
                        ethObj.duplex = "full";
                    } else {
                        ethObj.duplex = "half";
                    }
                }
                else if (rawDuplex === "full") {
                    ethObj.duplex = "full";
                }

                if (portConfig.enabled !== undefined && portConfig.enabled !== INHERIT) {
                    ethObj.enabled = portConfig.enabled;
                } else if (baseConfig.enabled !== undefined) {
                    ethObj.enabled = baseConfig.enabled;
                }

                // POE configuration - transform from network format to ethernet format
                const transformPoeConfig = (poeConfig: any, portName: string, portHardwareSpec: any, logPrefix: string, contextRef: any): any => {
                    if (!poeConfig || typeof poeConfig !== 'object') return null;

                    let powerLimit: number;
                    let result: any;

                    // Check if already in ethernet format (from WiredPorts) or network format
                    if ('admin-mode' in poeConfig) {
                        // Already in ethernet format
                        powerLimit = poeConfig["power-limit"];
                        result = {
                            "admin-mode": poeConfig["admin-mode"],
                            "detection": poeConfig.detection,
                            "power-limit": powerLimit,
                            "priority": poeConfig.priority
                        };
                    } else {
                        // Network format, transform to ethernet format
                        powerLimit = poeConfig.powerLimitMWatt;
                        result = {
                            "admin-mode": poeConfig.enabled ?? true,
                            "detection": "4pt-dot3af",
                            "power-limit": powerLimit,
                            "priority": poeConfig.priority || "high"
                        };
                    }

                    // Cap and snap power-limit
                    if (powerLimit && powerLimit > 0) {
                        const originalPowerLimit = powerLimit;

                        // Cap to hardware maximum if spec available
                        if (portHardwareSpec && portHardwareSpec.maxPoeLimit !== undefined) {
                            if (powerLimit > portHardwareSpec.maxPoeLimit) {
                                powerLimit = portHardwareSpec.maxPoeLimit;
                                contextRef.warnWithPrefix(logPrefix,
                                    `buildEthernetPorts -- infraItemId: ${infraData.infraItemId} Port ${portName}: Capping POE power-limit from ${originalPowerLimit} to hardware max ${portHardwareSpec.maxPoeLimit}`
                                );
                            }
                        } else {
                            contextRef.warnWithPrefix(logPrefix,
                                `buildEthernetPorts -- infraItemId: ${infraData.infraItemId} Port ${portName}: Hardware spec not found, using POE power-limit ${powerLimit} without hardware validation`
                            );
                        }

                        // Snap to valid enum
                        const snappedPowerLimit = contextRef.snapToValidPOEEnum(powerLimit);
                        if (snappedPowerLimit !== powerLimit) {
                            contextRef.warnWithPrefix(logPrefix,
                                `buildEthernetPorts -- infraItemId: ${infraData.infraItemId} Port ${portName}: Snapping POE power-limit from ${powerLimit} to nearest valid enum ${snappedPowerLimit}`
                            );
                        }

                        result["power-limit"] = snappedPowerLimit;
                    }

                    return result;
                };

                // Skip POE configuration for uplink ports
                if (!isUplinkPort) {
                    if (portConfig.poe && typeof portConfig.poe === 'object') {
                        // Check if at least one nested property is not "inherit"
                        const hasNonInheritPoe = Object.values(portConfig.poe).some((val: any) => val !== INHERIT);
                        if (hasNonInheritPoe) {
                            // Start with base config (from network) and apply port-level overrides (from WiredPorts)
                            const basePoeTransformed = transformPoeConfig(baseConfig.poe, portName, portHardwareSpec, logPrefix, this);

                            // Calculate capped default power limit
                            let defaultPowerLimit = 30000;
                            if (portHardwareSpec && portHardwareSpec.maxPoeLimit !== undefined) {
                                if (defaultPowerLimit > portHardwareSpec.maxPoeLimit) {
                                    defaultPowerLimit = portHardwareSpec.maxPoeLimit;
                                }
                            }
                            defaultPowerLimit = this.snapToValidPOEEnum(defaultPowerLimit);

                            ethObj.poe = basePoeTransformed || {
                                "admin-mode": true,
                                "detection": "4pt-dot3af",
                                "power-limit": defaultPowerLimit,
                                "priority": "high"
                            };

                            // Apply port-level overrides (WiredPorts format: admin-mode, detection, power-limit, priority)
                            if (portConfig.poe["admin-mode"] !== INHERIT && portConfig.poe["admin-mode"] !== undefined) {
                                ethObj.poe["admin-mode"] = portConfig.poe["admin-mode"];
                            }
                            if (portConfig.poe.detection !== INHERIT && portConfig.poe.detection !== undefined) {
                                ethObj.poe["detection"] = portConfig.poe.detection;
                            }
                            if (portConfig.poe["power-limit"] !== INHERIT && portConfig.poe["power-limit"] !== undefined) {
                                let powerLimit = portConfig.poe["power-limit"];
                                const originalPowerLimit = powerLimit;

                                // Cap to hardware maximum if spec available
                                if (powerLimit && powerLimit > 0) {
                                    if (portHardwareSpec && portHardwareSpec.maxPoeLimit !== undefined) {
                                        if (powerLimit > portHardwareSpec.maxPoeLimit) {
                                            this.warnWithPrefix(logPrefix,
                                                `buildEthernetPorts -- infraItemId: ${infraData.infraItemId} Port ${portName}: Capping port override POE power-limit from ${originalPowerLimit} to hardware max ${portHardwareSpec.maxPoeLimit}`
                                            );
                                            powerLimit = portHardwareSpec.maxPoeLimit;
                                        }
                                    } else {
                                        this.warnWithPrefix(logPrefix,
                                            `buildEthernetPorts -- infraItemId: ${infraData.infraItemId} Port ${portName}: Hardware spec not found, using port override POE power-limit ${powerLimit} without hardware validation`
                                        );
                                    }

                                    // Snap to valid enum
                                    const snappedPowerLimit = this.snapToValidPOEEnum(powerLimit);
                                    if (snappedPowerLimit !== powerLimit) {
                                        this.warnWithPrefix(logPrefix,
                                            `buildEthernetPorts -- infraItemId: ${infraData.infraItemId} Port ${portName}: Snapping port override POE power-limit from ${powerLimit} to nearest valid enum ${snappedPowerLimit}`
                                        );
                                    }
                                    powerLimit = snappedPowerLimit;
                                }

                                ethObj.poe["power-limit"] = powerLimit;
                            }
                            if (portConfig.poe.priority !== INHERIT && portConfig.poe.priority !== undefined) {
                                ethObj.poe["priority"] = portConfig.poe.priority;
                            }
                        } else if (baseConfig.poe) {
                            ethObj.poe = transformPoeConfig(baseConfig.poe, portName, portHardwareSpec, logPrefix, this);
                        } else {
                            delete ethObj.poe;
                        }
                    } else if (baseConfig.poe) {
                        ethObj.poe = transformPoeConfig(baseConfig.poe, portName, portHardwareSpec, logPrefix, this);
                    } else {
                        delete ethObj.poe;
                    }
                } else {
                    // Uplink port - ensure no POE configuration
                    delete ethObj.poe;
                    this.debugWithPrefix(logPrefix,
                        `buildEthernetPorts -- Port ${portName}: Skipping POE config (uplink port)`
                    )
                }

                // LLDP configuration - check nested properties
                let lldpConfig: any;
                if (portConfig.lldp && typeof portConfig.lldp === 'object') {
                    // Check if at least one nested property is not "inherit"
                    const hasNonInheritLldp = Object.values(portConfig.lldp).some((val: any) => val !== INHERIT);
                    if (hasNonInheritLldp) {
                        lldpConfig = _.cloneDeep(baseConfig.lldp);
                        for (const key in portConfig.lldp) {
                            if (portConfig.lldp[key] !== INHERIT) {
                                lldpConfig[key] = portConfig.lldp[key];
                            }
                        }
                    } else {
                        lldpConfig = baseConfig.lldp;
                    }
                } else {
                    lldpConfig = baseConfig.lldp;
                }
                if (lldpConfig?.enabled) {
                    let lldpObj = _.cloneDeep(BASICLLDP);
                    if (lldpConfig["8021TLV"]) {
                        lldpObj = {...lldpObj, ..._.cloneDeep(TLV8021)};
                    } else if (lldpConfig["8021TLV"] === false) {
                        const markTLV8021 = this.markProperties(_.cloneDeep(TLV8021), false, logPrefix);
                        lldpObj = {...lldpObj, ...markTLV8021};
                    }
                    if (lldpConfig["8023TLV"]) {
                        lldpObj = {...lldpObj, ..._.cloneDeep(TLV8023)};
                    } else if (lldpConfig["8023TLV"] === false) {
                        const markTLV8023 = this.markProperties(_.cloneDeep(TLV8023), false, logPrefix);
                        lldpObj = {...lldpObj, ...markTLV8023};
                    }
                    if (lldpConfig["MEDTLV"]) {
                        lldpObj = {...lldpObj, ..._.cloneDeep(MEDTLV)};
                    } else if (lldpConfig["MEDTLV"] === false) {
                        const markMedTLV = this.markProperties(_.cloneDeep(MEDTLV), false, logPrefix);
                        lldpObj = {...lldpObj, ...markMedTLV};
                    }
                    ethObj["lldp-interface-config"] = lldpObj;
                } else if (lldpConfig?.enabled === false) {
                    const lldpObj = this.markProperties(
                        {..._.cloneDeep(BASICLLDP), ..._.cloneDeep(TLV8021), ..._.cloneDeep(TLV8023), ..._.cloneDeep(MEDTLV)},
                        false,
                        logPrefix
                    );
                    lldpObj["lldp-admin-status"] = "rx";
                    ethObj["lldp-interface-config"] = lldpObj;
                }

                if(typeData?.switchCapabilities?.["edgePortSupport"]){

                    ethObj["edge-port"] = (portConfig.edgePort !== undefined && portConfig.edgePort !== null && portConfig.edgePort !== INHERIT)
                        ? portConfig.edgePort
                        : (baseConfig.edgePort !== undefined ? baseConfig.edgePort : false);
                }
                // BPDU Guard - portConfig takes precedence, then baseConfig from network
                const bpduGuardConfig = (portConfig?.bpduGuard && portConfig.bpduGuard !== INHERIT) ? portConfig.bpduGuard : baseConfig?.bpduGuard;
                if (bpduGuardConfig?.enabled && typeData?.switchCapabilities?.["bpduSupport"]) {
                    ethObj["bpdu-guard"] = {
                        enabled: bpduGuardConfig.enabled,
                        "auto-recovery-secs": bpduGuardConfig.autoRecoveryIntvlSecs,
                    };
                    ethObj["edge-port"] = true;
                }

                // Storm Control - portConfig takes precedence, then baseConfig from network
                const stormControl = (portConfig?.stormControl && portConfig.stormControl !== INHERIT) ? portConfig.stormControl : baseConfig?.stormControl;
                if (stormControl && typeData?.switchCapabilities?.["stormControlSupport"]) {
                    const filteredStormControl: any = {};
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

                // Trusted port (security)
                const isTrusted = (portConfig.trustedPort && portConfig.trustedPort !== INHERIT) ? portConfig.trustedPort : baseConfig.trustedPort ?? false;
                if (isTrusted) {
                    this.debugWithPrefix(logPrefix,
                        `buildEthernetPorts -- Port ${portName}: Configured as trusted port with DHCP snooping:${dhcpSnoopingEnabled} ARP inspect:${arpInspectEnabled} IP Source Guard:${ipSrcGuardEnabled}`
                    );
                    if (dhcpSnoopingEnabled && typeData?.switchCapabilities?.["dhcpSnoopingSupport"]) {
                        ethObj["dhcp-snoop-port"] = {"dhcp-snoop-port-trust": true};
                        if (arpInspectEnabled && typeData?.switchCapabilities?.["arpInspectSupport"]) {
                            ethObj["ip-arp-inspect-port"] = {"trusted": true};
                        }
                        const ipSrcGuardConfig = (portConfig.ipSrcGuard !== undefined && portConfig.ipSrcGuard !== INHERIT) ? portConfig.ipSrcGuard : baseConfig.ipSrcGuard;
                        if (ipSrcGuardConfig && ipSrcGuardEnabled && typeData?.switchCapabilities?.["ipSrcGuardSupport"]) {
                            ethObj["ip-source-guard-port"] = {rule: "sip-mac", mode: "mac", "max-binding": 7, "bindings": []};
                        }
                    }
                }

                // IEEE 802.1X - Apply network-level authentication if enabled for this port
                if (networkIeee8021x && typeData?.switchCapabilities?.["ieee8021xSupport"]) {
                    // Check if this port is in the ieee8021xPorts list
                    this.debugWithPrefix(logPrefix,
                        `buildEthernetPorts -- Port ${portName}: Applying IEEE 802.1X from network config`
                    );

                    if(networkIeee8021x.hasOwnProperty("mac-address-bypass")){
                        networkIeee8021x["mac-address-bypass-timeout-minutes"] ??= 60;
                    }
                    ethObj["ieee8021x"] = networkIeee8021x;
                }
                // Port-level override from WiredPorts
                if (portConfig.ieee8021x && Object.keys(portConfig.ieee8021x).length > 0) {
                    this.debugWithPrefix(logPrefix,
                        `buildEthernetPorts -- Port ${portName}: Applying IEEE 802.1X port-level override`
                    );
                    ethObj["ieee8021x"] = portConfig.ieee8021x;
                }

                // Voice VLAN - check nested properties
                let voiceVlanConfig: any;
                if (portConfig.voiceVlan && typeof portConfig.voiceVlan === 'object') {
                    // Check if at least one nested property is not "inherit"
                    const hasNonInheritVoiceVlan = Object.values(portConfig.voiceVlan).some((val: any) => val !== INHERIT);
                    if (hasNonInheritVoiceVlan) {
                        voiceVlanConfig = _.cloneDeep(baseConfig.voiceVlan);
                        for (const key in portConfig.voiceVlan) {
                            if (portConfig.voiceVlan[key] !== INHERIT) {
                                voiceVlanConfig[key] = portConfig.voiceVlan[key];
                            }
                        }
                    } else {
                        voiceVlanConfig = baseConfig.voiceVlan;
                    }
                } else {
                    voiceVlanConfig = baseConfig.voiceVlan;
                }
                // const voiceVlanId = voiceVlanConfig?.vlanId || vStackConfig?.voiceVlanId;
                if (voiceVlanConfig && voiceVlanConfig.voiceDetection === "LLDP" && typeData?.switchCapabilities?.["voiceVlanSupport"]) {
                    ethObj["voice-vlan-intf-config"] = {
                        "voice-vlan-intf-mode": "auto",
                        "voice-vlan-intf-detect-voice": "lldp",
                        "voice-vlan-intf-priority": 5,
                        "voice-vlan-intf-security": voiceVlanConfig.nonVoiceTraffic === "Allowed" ? false : true
                    };
                }

                ethernetConfiguration.push(ethObj);
            }

            // Process LAG (Link Aggregation Groups) from VStack
            if (vStackConfig?.switchConfig?.portGroups?.lag?.length > 0 && typeData?.switchCapabilities?.["lagSupport"]) {
                vStackConfig.switchConfig.portGroups.lag.forEach((lagGroup: any) => {
                    if (lagGroup.infraItemId === infraData.infraItemId) {
                        lagGroup.ports.forEach((portName: string) => {
                            const portEth = ethernetConfiguration.find(e => e["select-ports"].includes(portName));
                            if (portEth) {
                                portEth["lacp-config"] = {
                                    "lacp-enable": true,
                                    "lacp-timeout": lagGroup?.timeout ?? "long",
                                    "lacp-port-admin-key": lagGroup.lagId
                                };
                            }
                        });
                    }
                });
            }

            this.infoWithPrefix(logPrefix,
                `buildEthernetPorts -- infraItemId: ${infraData.infraItemId} Built ${ethernetConfiguration.length} ethernet ports`
            );

            return ethernetConfiguration;
        } catch (err) {
            this.errorWithPrefix(logPrefix,
                `buildEthernetPorts -- infraItemId: ${infraData.infraItemId} Error: `, err
            );
            throw err;
        }
    }

    async buildInterfaces(
        infraData: any,
        vStackConfig: any,
        typeData: any,
        venueData: any,
        logPrefix: string = ''
    ) {
        try {
            this.infoWithPrefix(logPrefix,
                `buildInterfaces -- infraItemId: ${infraData.infraItemId} Building interface configuration`
            );

            // Collect security settings for switch-level configuration
            let dhcpSnoopingEnabled = false;
            let arpInspectEnabled = false;
            let switchIeee8021x: any = null;

            // Look up FABRIC network for the site to get mgmtVlan (mirrors AP_UPLINK lookup in network-util.service.ts)
            // Only honor mgmtVlan if the switch hardware supports it
            let mgmtVlanId = 0;
            let mgmtVlanPresent = false;
            const mgmtVlanSupport = !!typeData?.switchCapabilities?.["mgmtVlanSupport"];
            if (mgmtVlanSupport && venueData?.siteId && venueData?.vstack) {
                const fabricNetwork: any = await this.networkRepository.findOne({
                    where: {
                        siteId: venueData.siteId,
                        networkServiceType: 'FABRIC',
                        isActive: true
                    }
                });
                if (fabricNetwork?.configuration?.general?.mgmtVlan) {
                    mgmtVlanId = fabricNetwork.configuration.general.mgmtVlan;
                    this.infoWithPrefix(logPrefix,
                        `buildInterfaces -- Found mgmtVlan ${mgmtVlanId} for siteId ${venueData.siteId}`
                    );
                }
            } else if (!mgmtVlanSupport) {
                this.infoWithPrefix(logPrefix,
                    `buildInterfaces -- infraTypeId ${infraData.infraTypeId} does not support mgmtVlan; skipping mgmt_iface_priority emission`
                );
            }

            // Get port-network mappings and wired port configs in parallel
            const [portNetworkMappings, wiredPorts] = await Promise.all([
                this.wiredPortNetworkMappingRepository.find({
                    where: {infraItemId: infraData.infraItemId}
                }),
                this.wiredPortsRepository.find({
                    where: {infraItemId: infraData.infraItemId}
                })
            ]);

            // Create wiredPorts lookup map (portId -> portConfig)
            const wiredPortsMap = new Map<number, any>();
            wiredPorts.forEach((port: any) => {
                wiredPortsMap.set(port.portId, port.portConfig);
            });

            // Get all unique networks
            const networkIds = [...new Set(portNetworkMappings.map(m => m.networkId))];
            const networks = networkIds.length > 0 ? await this.networkRepository.find({
                where: {networkId: {inq: networkIds}, isActive: true}
            }) : [];

            // Create network lookup
            const networkMap = new Map();
            networks.forEach((network: any) => {
                networkMap.set(network.networkId, network);
            });

            // Build list of all available ports from infrastructure type (downlink + uplink), sorted for consistent comparison
            const allPorts = switchablePortsOf(typeData)
                .map(p => deriveInterfaceName(p.portNumber))
                .sort();

            // Build VLAN mapping: vlanId -> { untaggedPorts: [], taggedPorts: [], network: {} }
            this.infoWithPrefix(logPrefix,
                `buildInterfaces -- Building VLAN mapping from ${portNetworkMappings.length} port-network mappings`
            );
            const vlanMap = new Map<number, any>();
            const vlanLocalSet = new Set<number>();
            const assignedPorts = new Set<string>(); // Track ports assigned to any VLAN

            // Track port isolation settings: portName -> "Uplink" | "Downlink"
            const portIsolationMap = new Map<string, string>();

            // Track untagged VLANs per port for conflict resolution
            const portUntaggedVlanMap = new Map<string, number>();

            // Pre-generate VLAN ranges for built-in networks to avoid async issues in loop
            const builtInVlanCache = new Map<string, Array<{start: number, end: number}>>();
            const builtInNetworkTypes = new Set<string>();
            networks.forEach((network: any) => {
                if (BUILT_NETWORK_TYPES.includes(network.networkServiceType)) {
                    builtInNetworkTypes.add(network.networkServiceType);
                }
            });

            // Generate VLAN ranges for all built-in network types found
            for (const networkServiceType of builtInNetworkTypes) {
                const vlanRanges = await this.networkUtil.generateAutoVlanForBuiltIn(
                    infraData.orgId,
                    networkServiceType,
                    'switchconfig-util',
                    logPrefix,
                );
                builtInVlanCache.set(networkServiceType, vlanRanges);
                this.debugWithPrefix(logPrefix,
                    `buildInterfaces -- Pre-generated ${vlanRanges.length} VLAN ranges for built-in network type ${networkServiceType}`
                );
            }

            // Build VLAN → source access network map for settings propagation to trunking switches
            const sourceNetworkFilter: any = {orgId: infraData.orgId, isActive: true, builtIn: false};
            const allSourceNetworks = await this.networkRepository.find({where: sourceNetworkFilter});

            const vlanSourceNetworkMap = new Map<number, any>();
            for (const srcNetwork of allSourceNetworks) {
                const general = (srcNetwork as any).configuration?.general;
                const applyToFabric = general?.applyToFabric === true;
                const applyToAPUplink = general?.applyToAPUplink === true;
                if (!applyToFabric && !applyToAPUplink) continue;

                // Map untaggedVlan → source network
                if (general?.untaggedVlan != null && Number.isInteger(general.untaggedVlan)) {
                    if (vlanSourceNetworkMap.has(general.untaggedVlan)) {
                        this.debugWithPrefix(logPrefix,
                            `buildInterfaces -- VLAN ${general.untaggedVlan} source network collision: already mapped, overwriting`
                        );
                    }
                    vlanSourceNetworkMap.set(general.untaggedVlan, srcNetwork);
                }

                // Map taggedVlan ranges → source network
                for (const range of (general?.taggedVlan || [])) {
                    if (range?.start != null && range?.end != null) {
                        const start = Number(range.start);
                        const end = Number(range.end);
                        if (Number.isInteger(start) && Number.isInteger(end) && start >= 1 && end <= 4096 && start <= end) {
                            for (let v = start; v <= end; v++) {
                                vlanSourceNetworkMap.set(v, srcNetwork);
                            }
                        }
                    }
                }
            }
            this.debugWithPrefix(logPrefix,
                `buildInterfaces -- Built vlanSourceNetworkMap with ${vlanSourceNetworkMap.size} VLAN-to-source-network mappings from ${allSourceNetworks.length} non-built-in networks`
            );

            portNetworkMappings.forEach((mapping: any) => {
                const network = networkMap.get(mapping.networkId);
                if (!network) return;

                const portName = `Ethernet${mapping.portId - 1}`;

                // Extract port isolation settings from network
                const portIsolation = (network as any).configuration?.wired?.securitySettings?.portIsolation;
                if (portIsolation && portIsolation !== "NONE") {
                    // Map: "PROMISCUOUS" -> "Uplink", "ISOLATED" -> "Downlink"
                    const isolationMode = portIsolation === "PROMISCUOUS" ? "Uplink" : "Downlink";
                    portIsolationMap.set(portName, isolationMode);
                }

                // Get VLAN configuration
                const untaggedVlan = (network as any).configuration.general?.untaggedVlan;
                let taggedVlanRanges:any =  [];

                // For built-in networks, use pre-generated VLAN ranges from cache
                if(BUILT_NETWORK_TYPES.includes(network.networkServiceType) && network.configuration.general?.taggedVlan && (network.configuration.general.taggedVlan.length === 0)){
                    taggedVlanRanges = builtInVlanCache.get(network.networkServiceType) || [];
                    this.debugWithPrefix(logPrefix,
                        `buildInterfaces -- Using cached ${taggedVlanRanges.length} VLAN ranges for built-in network ${network.networkServiceType}`
                    );
                }else{
                    taggedVlanRanges = (network as any).configuration.general?.taggedVlan || [];
                }

                // Track untagged VLAN for this port
                if (untaggedVlan) {
                    portUntaggedVlanMap.set(portName, untaggedVlan);
                }

                // Expand and optimize tagged VLAN ranges
                const taggedVlanSet = new Set<number>();
                for (const range of taggedVlanRanges) {
                    if (range && typeof range === 'object' && range.start != null && range.end != null) {
                        const start = Number(range.start);
                        const end = Number(range.end);
                        if (Number.isInteger(start) && Number.isInteger(end) && start >= 2 && end <= 4096 && start <= end) {
                            for (let vlan = start; vlan <= end; vlan++) {
                                taggedVlanSet.add(vlan);
                            }
                        }
                    }
                }

                // Remove any tagged VLANs that conflict with untagged VLAN on this port
                const portUntaggedVlan = portUntaggedVlanMap.get(portName);
                if (portUntaggedVlan && taggedVlanSet.has(portUntaggedVlan)) {
                    taggedVlanSet.delete(portUntaggedVlan);
                    this.infoWithPrefix(logPrefix,
                        `buildInterfaces -- Filtered VLAN ${portUntaggedVlan} from tagged list on ${portName} (configured as untagged)`
                    );
                }

                const isTrunkMode = taggedVlanSet.size > 0;

                // Handle untagged VLAN - initialize if doesn't exist, always update network config
                if (untaggedVlan) {
                    // Initialize VLAN entry if it doesn't exist
                    if (!vlanMap.has(untaggedVlan)) {
                        vlanMap.set(untaggedVlan, {
                            untaggedPorts: [],
                            taggedPorts: [],
                        });
                    }

                    // Get existing entry and always update network config for untagged VLANs (they have priority)
                    const vlanEntry = vlanMap.get(untaggedVlan);
                    vlanEntry.network = network;
                    vlanEntry.dhcpSnooping = (network as any).configuration?.wired?.securitySettings?.dhcpSnooping;
                    vlanEntry.arpInspect = (network as any).configuration?.wired?.securitySettings?.arpInspect;

                    // Add port to untagged VLAN list
                    if (!vlanEntry.untaggedPorts.includes(portName)) {
                        vlanEntry.untaggedPorts.push(portName);
                    }
                    vlanLocalSet.add(untaggedVlan);
                    // Mark port as assigned only if it has a valid untagged VLAN
                    assignedPorts.add(portName);
                }

                // Add port to all tagged VLANs
                if (isTrunkMode) {
                    for (const vlanId of Array.from(taggedVlanSet)) {
                        if (!vlanMap.has(vlanId)) {
                            vlanMap.set(vlanId, {
                                untaggedPorts: [],
                                taggedPorts: [],
                                // network: network,
                                // dhcpSnooping: (network as any).configuration?.wired?.securitySettings?.dhcpSnooping,
                                // arpInspect: (network as any).configuration?.wired?.securitySettings?.arpInspect
                            });
                        }

                        const vlanEntry = vlanMap.get(vlanId);
                        if (!vlanEntry.taggedPorts.includes(portName)) {
                            vlanEntry.taggedPorts.push(portName);
                        }
                        vlanLocalSet.add(vlanId);
                    }
                    // Mark port as assigned only if it has valid tagged VLANs
                    // assignedPorts.add(portName);
                }
            });

            // Apply portConfig VLAN overrides from WiredPorts
            for (const [portId, portConfig] of wiredPortsMap.entries()) {
                if (!portConfig) continue;

                const portName = `Ethernet${portId - 1}`;
                const hasVlanOverride = portConfig.vlan !== undefined && portConfig.vlan !== INHERIT;
                const hasTaggedVlansOverride = portConfig.taggedVlans !== undefined && portConfig.taggedVlans !== INHERIT;

                if (!hasVlanOverride && !hasTaggedVlansOverride) continue;

                this.infoWithPrefix(logPrefix,
                    `buildInterfaces -- Applying portConfig VLAN overrides for ${portName}: vlan=${JSON.stringify(portConfig.vlan)}, taggedVlans=${JSON.stringify(portConfig.taggedVlans)}`
                );

                // Remove this port from all existing VLAN entries (since we're overriding)
                for (const [vlanId, vlanData] of vlanMap.entries()) {
                    vlanData.untaggedPorts = vlanData.untaggedPorts.filter((p: string) => p !== portName);
                    vlanData.taggedPorts = vlanData.taggedPorts.filter((p: string) => p !== portName);

                    // Clean up empty VLAN entries
                    if (vlanData.untaggedPorts.length === 0 && vlanData.taggedPorts.length === 0) {
                        vlanMap.delete(vlanId);
                        vlanLocalSet.delete(vlanId);
                    }
                }

                // Apply untagged VLAN override
                const overrideUntaggedVlan = hasVlanOverride ? portConfig.vlan : portUntaggedVlanMap.get(portName);
                if (overrideUntaggedVlan) {
                    if (!vlanMap.has(overrideUntaggedVlan)) {
                        vlanMap.set(overrideUntaggedVlan, {
                            untaggedPorts: [],
                            taggedPorts: [],
                        });
                    }
                    const vlanEntry = vlanMap.get(overrideUntaggedVlan);
                    if (!vlanEntry.untaggedPorts.includes(portName)) {
                        vlanEntry.untaggedPorts.push(portName);
                    }
                    vlanLocalSet.add(overrideUntaggedVlan);
                    assignedPorts.add(portName);
                    portUntaggedVlanMap.set(portName, overrideUntaggedVlan);
                }

                // Apply tagged VLANs override
                if (hasTaggedVlansOverride && Array.isArray(portConfig.taggedVlans)) {
                    for (const taggedVlanId of portConfig.taggedVlans) {
                        const vlanNum = Number(taggedVlanId);
                        if (!Number.isInteger(vlanNum) || vlanNum < 1 || vlanNum > 4096) continue;
                        // Skip if tagged VLAN conflicts with untagged
                        if (overrideUntaggedVlan && vlanNum === overrideUntaggedVlan) continue;

                        if (!vlanMap.has(vlanNum)) {
                            vlanMap.set(vlanNum, {
                                untaggedPorts: [],
                                taggedPorts: [],
                            });
                        }
                        const vlanEntry = vlanMap.get(vlanNum);
                        if (!vlanEntry.taggedPorts.includes(portName)) {
                            vlanEntry.taggedPorts.push(portName);
                        }
                        vlanLocalSet.add(vlanNum);
                    }
                }
            }

            // Propagate source access network settings to tagged-only VLAN entries (Settings Propagation Matrix)
            // This ensures trunking switches that carry VLANs only as tagged (via Fabric/AP Uplink)
            // receive IGMP snooping and conditional DHCP Relay settings from the originating access network
            const infraL3SVI = vStackConfig?.switchConfig?.l3SVIInterfaces?.find(
                (entry: any) => entry.infraItemId === infraData.infraItemId
            );

            for (const [vlanId, vlanData] of vlanMap.entries()) {
                // Pre-compute DHCP Relay eligibility for all VLANs: only if this switch has an L3 SVI for this VLAN
                const hasSVI = infraL3SVI?.interfaces?.some(
                    (iface: any) => iface.vlan === vlanId
                );
                vlanData.dhcpRelayEligible = !!hasSVI;

                // Skip VLANs that already have a network (they have untagged/access ports on this switch)
                if (vlanData.network) continue;
                // Skip VLANs with no tagged ports
                if (vlanData.taggedPorts.length === 0) continue;

                const sourceNetwork = vlanSourceNetworkMap.get(vlanId);
                if (!sourceNetwork) continue;

                this.debugWithPrefix(logPrefix,
                    `buildInterfaces -- Propagating settings from source network ${sourceNetwork.networkId} to tagged-only VLAN ${vlanId}`
                );

                // Attach source network for propagatable settings (IGMP snooping, conditional DHCP Relay)
                vlanData.network = sourceNetwork;
                vlanData.propagatedFromSource = true;

                // Do NOT set dhcpSnooping or arpInspect (edge-only features per propagation matrix)
            }

            // Build interface configuration
            const interfaceConfiguration: any[] = [];
            const pvidSupport = !!typeData?.switchCapabilities?.["pvidSupport"];
            let igmpConfig: any = {
                present: false,
                "igmp-snooping-enable": false,
                "querier-enable": false,
                "unknown-multicast-flood-control": false,
            };

            // Group VLANs by their port configuration to optimize ranges
            this.infoWithPrefix(logPrefix,
                `buildInterfaces -- Optimizing ${vlanMap.size} VLANs by grouping similar port configurations`
            );
            const portConfigMap = new Map<string, Set<number>>();

            for (const [vlanId, vlanData] of vlanMap.entries()) {
                // Create a unique key for this port configuration
                this.infoWithPrefix(logPrefix,
                    `buildInterfaces -- Processing VLAN ${vlanId} with ${vlanData.untaggedPorts.length} untagged ports and ${vlanData.taggedPorts.length} tagged ports and Data: ${JSON.stringify(vlanData)}`
                );
                const taggedPortsKey = vlanData.taggedPorts.sort().join(',');
                const untaggedPortsKey = vlanData.untaggedPorts.sort().join(',');

                // Include settings signature to prevent merging VLANs with different propagated configs
                const igmpSettings = vlanData?.network?.configuration?.wired?.settings?.igmp;
                const igmpSig = igmpSettings?.enable
                    ? `${igmpSettings.igmp?.version ?? 0}_${igmpSettings.igmp?.["fast-leave-enable"] ?? false}_${igmpSettings?.["unknown-multicast-flood-control"] ?? false}_${igmpSettings.igmp?.queryIntervalSec ?? 0}_${igmpSettings.igmp?.["proxy-reporting"]}`
                    : 'off';
                const dhcpRelayEligible = vlanData?.dhcpRelayEligible ?? false;
                const sviSubnet = infraL3SVI?.interfaces?.find((iface: any) => iface.vlan === vlanId)?.subnet ?? 'none';
                const dhcpSnoop = vlanData?.dhcpSnooping ?? false;
                const arpInspect = vlanData?.arpInspect ?? false;
                // Force the management VLAN into its own group so its dynamic-addressing override is not merged into a range
                const isMgmt = !!(mgmtVlanId && vlanId === mgmtVlanId);
                const settingsKey = `igmp=${igmpSig},relay=${dhcpRelayEligible},svi=${sviSubnet},snoop=${dhcpSnoop},arp=${arpInspect},mgmt=${isMgmt}`;
                const configKey = `tagged:${taggedPortsKey}|untagged:${untaggedPortsKey}|settings:${settingsKey}`;

                if (!portConfigMap.has(configKey)) {
                    portConfigMap.set(configKey, new Set<number>());
                }
                portConfigMap.get(configKey)!.add(vlanId);
            }

            this.debugWithPrefix(logPrefix,
                `buildInterfaces -- Grouped into ${portConfigMap.size} unique port configurations`
            );

            // Process each unique port configuration
            for (const [configKey, vlanSet] of portConfigMap.entries()) {
                const keyParts = configKey.split('|');
                const taggedPortsStr = keyParts[0].replace('tagged:', '');
                const untaggedPortsStr = keyParts[1].replace('untagged:', '');

                const taggedPorts = taggedPortsStr ? taggedPortsStr.split(',') : [];
                const untaggedPorts = untaggedPortsStr ? untaggedPortsStr.split(',') : [];

                // Get a sample VLAN to retrieve network configuration
                const sampleVlanId = Array.from(vlanSet)[0];
                const vlanData = vlanMap.get(sampleVlanId);

                // Optimize VLAN ranges
                const optimizedRanges = this.optimizeVlanRanges(vlanSet);

                // Check firmware version to determine if we should use ranges or individual VLANs
                const firmwareInfo = await this.apiClient.interMicroServiceCall({method: 'POST', url: `${process.env.FIRMWARE_URL}/firmware/upgrade/version/list`, data: { infraIds: [infraData.infraItemId] }});
                const firmwareVersion = firmwareInfo?.data?.find((firm: any) => firm.infraItemId === infraData.infraItemId)?.firmwareVersion;
                const supportsVlanRanges = this.compareVersion(firmwareVersion, "3.5") >= 0;

                let finalRanges: Array<{start: number, end: number}>;
                if (!supportsVlanRanges) {
                    // Firmware < 3.0 doesn't support range-start/range-end, expand to individual VLANs
                    this.infoWithPrefix(logPrefix,
                        `buildInterfaces -- infraItemId: ${infraData.infraItemId} Firmware ${firmwareVersion || 'unknown'} < 3.0: Expanding ${optimizedRanges.length} range(s) to individual VLANs`
                    );

                    finalRanges = [];
                    let totalVlans = 0;
                    for (const range of optimizedRanges) {
                        for (let vlanId = range.start; vlanId <= range.end; vlanId++) {
                            finalRanges.push({start: vlanId, end: vlanId});
                            totalVlans++;
                        }
                    }

                    if (totalVlans > 500) {
                        this.warnWithPrefix(logPrefix,
                            `buildInterfaces -- infraItemId: ${infraData.infraItemId} Large VLAN deployment detected: ${totalVlans} individual VLANs will be generated. Consider upgrading firmware to >= 3.0 for range support.`
                        );
                    }

                    this.infoWithPrefix(logPrefix,
                        `buildInterfaces -- infraItemId: ${infraData.infraItemId} Expanded to ${finalRanges.length} individual VLAN configurations`
                    );
                } else {
                    // Firmware >= 3.0 supports ranges
                    this.infoWithPrefix(logPrefix,
                        `buildInterfaces -- infraItemId: ${infraData.infraItemId} Firmware ${firmwareVersion} >= 3.0: Using optimized VLAN ranges (${optimizedRanges.length} range(s))`
                    );
                    finalRanges = optimizedRanges;
                }

                // Create interface objects for each VLAN or range
                for (const range of finalRanges) {
                    const interfaceObj: any = _.cloneDeep(wanSwitchObj);

                    // Set VLAN configuration with optimized format
                    if (range.start === range.end) {
                        // Single VLAN
                        interfaceObj.vlan = {
                            id: range.start,
                            proto: "802.1q"
                        };
                    } else {
                        // VLAN range
                        interfaceObj.vlan = {
                            "range-start": range.start,
                            "range-end": range.end,
                            proto: "802.1q"
                        };
                    }

                    // Compress port lists
                    const untaggedPortsCompressed = this.compressSelectPorts(
                        untaggedPorts.length > 0 ? [...untaggedPorts].sort() : undefined,
                        allPorts
                    );
                    const taggedPortsCompressed = this.compressSelectPorts(
                        taggedPorts.length > 0 ? [...taggedPorts].sort() : undefined,
                        allPorts
                    );

                    // Add untagged ports
                    if (untaggedPortsCompressed && untaggedPortsCompressed.length > 0) {
                        const localObj: any = {
                            "select-ports": untaggedPortsCompressed,
                            "vlan-tag": "un-tagged"
                        };
                        if (pvidSupport) {
                            localObj["pvid"] = true;
                        }
                        interfaceObj.ethernet.push(localObj);
                    }

                    // Add tagged ports
                    if (taggedPortsCompressed && taggedPortsCompressed.length > 0) {
                        interfaceObj.ethernet.push({
                            "select-ports": taggedPortsCompressed,
                            "vlan-tag": "tagged"
                        });
                    }

                    // STP instance
                    if (vStackConfig?.switchConfig?.loopbackProtocol?.protocol === "mstp") {
                        interfaceObj.vlan["stp-instance"] = 1;
                    }

                    // L3 configuration and security settings from network.configuration.wired
                    // Only add L3 config for the first VLAN in the range or if it's a single VLAN
                    // if (range.start === range.end || range.start === sampleVlanId) {}
                    const wiredConfig = vlanData?.network?.configuration?.wired;
                    let ipv4: any = {};

                    // Multicast/IGMP from network.configuration.wired.settings.igmp
                    const igmpSettings = wiredConfig?.settings?.igmp;
                    if (igmpSettings?.enable && typeData?.switchCapabilities?.["multicastSupport"]) {
                        igmpConfig["igmp-snooping-enable"] = true;
                        igmpConfig["present"] = true;

                        // Querier is only enabled when the switch is present in the vstack querier list
                        const isInQuerierList = Array.isArray(vStackConfig?.switchConfig?.igmpQuerier) &&
                            vStackConfig.switchConfig.igmpQuerier.some((q: any) => q.infraItemId === infraData.infraItemId);

                        if (igmpSettings.igmp?.["querier-enable"] && isInQuerierList) {
                            igmpConfig["querier-enable"] = true;
                        }
                        if (igmpSettings?.["unknown-multicast-flood-control"]) {
                            igmpConfig["unknown-multicast-flood-control"] = true;
                        }

                        // Determine querier-enable for this interface based on network setting AND vstack querier list
                        const effectiveQuerierEnable = (igmpSettings.igmp?.["querier-enable"] && isInQuerierList) ?? false;

                        // Build multicast config for interface
                        const igmpBlock: any = {
                            "snooping-enable": igmpSettings.igmp?.["snooping-enable"] ?? true,
                            version: igmpSettings.igmp?.version || 2,
                            "querier-enable": effectiveQuerierEnable,
                            "fast-leave-enable": igmpSettings.igmp?.["fast-leave-enable"] ?? false,
                            "query-interval": igmpSettings.igmp?.queryIntervalSec || 120,
                            "last-member-query-interval": igmpSettings.igmp?.lastMemberQueryIntervalSec*10 || 1000,
                            "max-response-time": igmpSettings.igmp?.maxResponseTimeSec*10 || 1000,
                            ...(igmpSettings.igmp?.["proxy-reporting"] != null ? {"proxy-reporting": igmpSettings.igmp["proxy-reporting"]} : {})
                        };

                        if (igmpSettings.igmp?.["mrouter-enable"] === true && typeData?.switchCapabilities?.["mRouterSupport"]) {
                            if (untaggedPorts.length > 0) {
                                igmpBlock.mrouter = { ports: [...untaggedPorts] };
                            }
                        }

                        const multicastConfig: any = {
                            "unknown-multicast-flood-control": igmpSettings["unknown-multicast-flood-control"] ?? true,
                            igmp: igmpBlock
                        };
                        ipv4.multicast = multicastConfig;
                    }

                    // DHCP Relay from network.configuration.wired.settings.dhcpRelay
                    // Only apply DHCP Relay if this switch has an L3 SVI configured for this VLAN
                    if (wiredConfig?.settings?.dhcpRelay && wiredConfig?.settings?.dhcpRelay?.enabled) {
                        const shouldApplyRelay = !!vlanData?.dhcpRelayEligible;
                        if (shouldApplyRelay) {
                            ipv4.dhcp = {
                                "relay-server": wiredConfig?.settings?.dhcpRelay['relay-server'],
                                "circuit-id-format": "string"
                            };
                        }
                    }

                    // DHCP Snooping from network.configuration.wired.securitySettings
                    if (vlanData?.dhcpSnooping && typeData?.switchCapabilities?.["dhcpSnoopingSupport"]) {
                        ipv4["dhcp-snoop-vlan-enable"] = true;
                        dhcpSnoopingEnabled = true;

                        // ARP Inspection from network.configuration.wired.securitySettings
                        if (vlanData?.arpInspect && typeData?.switchCapabilities?.["arpInspectSupport"]) {
                            ipv4["ip-arp-inspect-vlan"] = {"vlan-enable": true};
                            arpInspectEnabled = true;
                        }
                    }


                    // L2 SVI: Apply subnet and gateway from l3SVIInterfaces
                    // SVI VLANs are always single-VLAN entries (separated by grouping key)
                    const matchingSVI = (range.start === range.end)
                        ? infraL3SVI?.interfaces?.find((iface: any) => iface.vlan === range.start)
                        : undefined;

                    if (matchingSVI?.subnet) {
                        // Add subnet to ipv4 (convert single string to array format matching inherit path)
                        ipv4["subnet"] = [{prefix: matchingSVI.subnet}];

                        // Add gateway from static routing if routes match this SVI's subnet
                        if (vStackConfig?.switchConfig?.staticRouting?.route?.length > 0) {
                            const gatewayList: any[] = [];
                            for (const route of vStackConfig.switchConfig.staticRouting.route) {
                                try {
                                    const addr = ipaddr.parse(route.nexthop);
                                    if (addr.match(ipaddr.parseCIDR(matchingSVI.subnet))) {
                                        const routeCopy = {...route};
                                        delete routeCopy.name;
                                        gatewayList.push(routeCopy);
                                    }
                                } catch (e) {
                                    // Invalid IP, skip
                                }
                            }
                            if (gatewayList.length > 0) {
                                ipv4["gateway"] = gatewayList;
                            }
                        }
                    }

                    // Priority 1 is stamped on the configured mgmt VLAN; the priority 2 backup is stamped on VLAN 1 untagged after the main loop
                    const isMgmtRange = !!(mgmtVlanId && range.start === range.end && range.start === mgmtVlanId);
                    if (isMgmtRange) {
                        mgmtVlanPresent = true;
                        // Per PRD, priority 1 management interface MUST use dynamic addressing; preserve only multicast (IGMP) which is independent of L3 addressing
                        const mgmtIpv4: any = {addressing: "dynamic"};
                        if (ipv4.multicast) mgmtIpv4.multicast = ipv4.multicast;
                        interfaceObj["ipv4"] = mgmtIpv4;
                        interfaceObj["mgmt_iface_priority"] = 1;
                        // Mgmt VLAN must be tagged on every switch port; untaggedVlan is the only untagged VLAN in the Fabric network
                        interfaceObj.ethernet = [{
                            "select-ports": this.compressSelectPorts([...allPorts].sort(), allPorts) || ["Ethernet*"],
                            "vlan-tag": "tagged"
                        }];
                    } else if (Object.keys(ipv4).length > 0) {
                        // Per CLS-29: addressing defaults to dynamic; only switches to static when a specific subnet (IP) is set.
                        ipv4["addressing"] = ipv4["subnet"] ? "static" : "dynamic";
                        interfaceObj["ipv4"] = ipv4;
                    }

                    interfaceConfiguration.push(interfaceObj);
                }
            }

            // If FABRIC.mgmtVlan is configured but no port mapping yielded an interface for it, add a default management VLAN interface
            if (mgmtVlanId && !mgmtVlanPresent) {
                this.infoWithPrefix(logPrefix,
                    `buildInterfaces -- Management VLAN ${mgmtVlanId} not present in port mappings; adding default management VLAN interface`
                );
                const mgmtInterface: any = _.cloneDeep(wanSwitchObj);
                mgmtInterface.vlan = {id: mgmtVlanId, proto: "802.1q"};
                if (vStackConfig?.switchConfig?.loopbackProtocol?.protocol === "mstp") {
                    mgmtInterface.vlan["stp-instance"] = 1;
                }
                // Mgmt VLAN must be tagged on every switch port; untaggedVlan is the only untagged VLAN in the Fabric network
                mgmtInterface.ethernet = [{
                    "select-ports": this.compressSelectPorts([...allPorts].sort(), allPorts) || ["Ethernet*"],
                    "vlan-tag": "tagged"
                }];
                // ipv4 dynamic comes from the wanSwitchObj template default (CLS-29).
                mgmtInterface["mgmt_iface_priority"] = 1;
                interfaceConfiguration.push(mgmtInterface);
                vlanLocalSet.add(mgmtVlanId);
            }

            // Find unassigned ports (ports not in any VLAN) and add them to VLAN 1
            const unassignedPorts = allPorts.filter(port => !assignedPorts.has(port));

            if (unassignedPorts.length > 0) {
                this.infoWithPrefix(logPrefix,
                    `buildInterfaces -- Found ${unassignedPorts.length} unassigned ports, adding to VLAN 1: ${unassignedPorts.join(', ')}`
                );

                const compressedPorts = this.compressSelectPorts([...unassignedPorts].sort(), allPorts) || [];

                if (vlanLocalSet.has(1)) {
                    // VLAN 1 already exists from a network mapping — merge unassigned ports into it
                    const vlan1Interface = interfaceConfiguration.find(iface => iface.vlan.id === 1);
                    if (vlan1Interface) {
                        const untaggedEntry = vlan1Interface.ethernet.find((e: any) => e["vlan-tag"] === "un-tagged");
                        if (untaggedEntry) {
                            const existingPorts = Array.isArray(untaggedEntry["select-ports"]) ? untaggedEntry["select-ports"] : [];
                            untaggedEntry["select-ports"] = this.compressSelectPorts([...existingPorts, ...unassignedPorts].sort(), allPorts) || [];
                        } else {
                            vlan1Interface.ethernet.push({"select-ports": compressedPorts, "vlan-tag": "un-tagged"});
                        }
                    }
                } else {
                    // VLAN 1 doesn't exist yet — create it for the unassigned ports.
                    // ipv4 dynamic comes from the wanSwitchObj template default (CLS-29) so ucentral-client doesn't strip `ip dhcp`.
                    const interfaceObj: any = _.cloneDeep(wanSwitchObj);
                    interfaceObj.ethernet.push({"select-ports": compressedPorts, "vlan-tag": "un-tagged"});
                    if (vStackConfig?.switchConfig?.loopbackProtocol?.protocol === "mstp") {
                        interfaceObj.vlan["stp-instance"] = 1;
                    }
                    interfaceConfiguration.push(interfaceObj);
                }
            }

            // Stamp mgmt_iface_priority=2 on the VLAN 1 untagged interface as the backup management interface (only when a non-1 mgmt VLAN is configured)
            if (mgmtVlanId && mgmtVlanId !== 1) {
                const vlan1Interface = interfaceConfiguration.find(iface => iface?.vlan?.id === 1);
                if (vlan1Interface) {
                    vlan1Interface["mgmt_iface_priority"] = 2;
                }
            }

            // Collect switch-level IEEE 802.1X configuration from all networks
            const allRadiusServers: any[] = [];
            for (const network of networks) {
                const ieee8021xConfig = (network as any).configuration?.wired?.authenticationType?.ieee8021x;
                if (ieee8021xConfig?.enable) {
                    // Initialize switch IEEE 802.1X config with first network's base settings
                    if (!switchIeee8021x) {
                        switchIeee8021x = {"auth-control-enable": true}; // Default to true
                    }
                    // Collect all RADIUS servers from all networks
                    if (ieee8021xConfig.radius && Array.isArray(ieee8021xConfig.radius)) {
                        allRadiusServers.push(...ieee8021xConfig.radius);
                    }
                }
            }
            // Merge all collected RADIUS servers into switch config
            if (switchIeee8021x && allRadiusServers.length > 0) {
                switchIeee8021x.radius = allRadiusServers;
            }

            this.infoWithPrefix(logPrefix,
                `buildInterfaces -- infraItemId: ${infraData.infraItemId} Built ${interfaceConfiguration.length} interfaces`
            );

            return {
                configuration: interfaceConfiguration,
                vlanMap: vlanLocalSet,
                igmpConfig: igmpConfig,
                portIsolation: portIsolationMap,
                dhcpSnoopingEnabled: dhcpSnoopingEnabled,
                arpInspectEnabled: arpInspectEnabled,
                switchIeee8021x: switchIeee8021x
            };
        } catch (err) {
            this.errorWithPrefix(logPrefix,
                `buildInterfaces -- infraItemId: ${infraData.infraItemId} Error: `, err
            );
            throw err;
        }
    }

    async buildSwitchLevelConfig(
        infraData: any,
        vStackConfig: any,
        typeData: any,
        interfaces: any,
        logPrefix: string = ''
    ) {
        try {
            this.infoWithPrefix(logPrefix,
                `buildSwitchLevelConfig -- infraItemId: ${infraData.infraItemId} Building switch level configuration`
            );

            const switchConfig: any = {};

            // Loop detection (STP)
            if (vStackConfig?.switchConfig?.loopbackProtocol?.protocol && vStackConfig.switchConfig.loopbackProtocol.protocol !== "none" && typeData?.switchCapabilities?.["stpSupport"] && typeData?.switchCapabilities?.["stpSupport"].includes(vStackConfig?.switchConfig?.loopbackProtocol?.protocol)) {

                let currentPriority = 32768;
                if (Array.isArray(vStackConfig.switchConfig.loopbackProtocol.priority)) {
                    const priorityConfig = vStackConfig.switchConfig.loopbackProtocol.priority.find((p: any) => p.infraItemId === infraData.infraItemId);
                    if (priorityConfig) {
                        currentPriority = priorityConfig.priority;
                    }
                }

                this.infoWithPrefix(logPrefix,
                    `buildSwitchLevelConfig -- Configuring loop detection protocol:${vStackConfig.switchConfig.loopbackProtocol.protocol} priority:${currentPriority}`
                );
                switchConfig["loop-detection"] = _.cloneDeep(loopDetectionObj);
                switchConfig["loop-detection"]["protocol"] = vStackConfig.switchConfig.loopbackProtocol.protocol;

                const bridgePriority = this.normalizePriority(Number(currentPriority));
                const inst = [] as any;

                if (vStackConfig.switchConfig.loopbackProtocol.protocol === "mstp") {
                    // For MSTP, create instance per VLAN
                    if (interfaces?.vlanMap) {
                        interfaces.vlanMap.forEach((vlanId: number) => {
                            const obj: any = _.cloneDeep(loopDetectionInstanceObj);
                            obj.id = vlanId;
                            obj.priority = bridgePriority;
                            inst.push(obj);
                        });
                    }
                } else {
                    const obj: any = _.cloneDeep(loopDetectionInstanceObj);
                    obj.priority = bridgePriority;
                    inst.push(obj);
                }

                switchConfig["loop-detection"]["instances"] = inst;
            }
            switchConfig["rt-events"] = _.cloneDeep(rtEventsObjs);

            // Jumbo Frames
            if (vStackConfig?.switchConfig?.jumboFrames && typeData?.switchCapabilities?.["jumboFrameSupport"]) {
                switchConfig["jumbo-frames"] = vStackConfig.switchConfig.jumboFrames;
            }

            // LAG trunk balance method
            if (vStackConfig?.switchConfig?.portGroups?.lag?.length > 0 && typeData?.switchCapabilities?.["lagSupport"]) {
                const hasInfraLag = vStackConfig.switchConfig.portGroups.lag.some((lag: any) => lag.infraItemId === infraData.infraItemId);
                if (hasInfraLag) {
                    this.infoWithPrefix(logPrefix,
                        `buildSwitchLevelConfig -- Configuring LAG trunk balance method: src-dst-mac`
                    );
                    switchConfig["trunk-balance-method"] = "src-dst-mac";
                }
            }

            // Port Mirror
            if (vStackConfig?.switchConfig?.portGroups?.portMirror?.length > 0 && typeData?.switchCapabilities?.["portMirrorSupport"]) {
                const infraPortMirrors = vStackConfig.switchConfig.portGroups.portMirror.filter(
                    (pm: any) => pm.infraItemId === infraData.infraItemId
                );
                if (infraPortMirrors.length > 0) {
                    this.infoWithPrefix(logPrefix,
                        `buildSwitchLevelConfig -- Configuring ${infraPortMirrors.length} port mirror(s)`
                    );
                    switchConfig["port-mirror"] = infraPortMirrors.map((pm: any) => ({
                        "analysis-port": pm.analysisPort,
                        "monitor-ports": pm.monitorPorts
                    }));
                }
            }

            // Port Isolation
            if (interfaces?.portIsolation && interfaces.portIsolation.size > 0) {
                const uplinkPorts: string[] = [];
                const downlinkPorts: string[] = [];

                for (const [portName, isolationMode] of interfaces.portIsolation.entries()) {
                    if (isolationMode === "Uplink") {
                        uplinkPorts.push(portName);
                    } else if (isolationMode === "Downlink") {
                        downlinkPorts.push(portName);
                    }
                }

                // Only add port-isolation config if there are isolated (downlink) ports
                if (downlinkPorts.length > 0 && uplinkPorts.length > 0) {
                    switchConfig["port-isolation"] = {
                        sessions:[
                            {
                                "uplink": {
                                    "interface-list":uplinkPorts
                                },
                                "downlink": {
                                    "interface-list":downlinkPorts
                                },
                                id:1
                            }
                        ]
                    };
                }
            }


            let voiceVlanId: number | undefined = undefined;
            const voiceVlanConfig = vStackConfig?.switchConfig?.voiceVlan;
            if(voiceVlanConfig && voiceVlanConfig?.vlan && voiceVlanConfig?.voiceDetection && voiceVlanConfig?.voiceDetection === "LLDP" && typeData?.switchCapabilities?.["voiceVlanSupport"]){
                voiceVlanId = voiceVlanConfig.vlan;
                this.debugWithPrefix(logPrefix,
                    `buildInterfaces -- Detected voice VLAN ID ${voiceVlanId} from vStack configuration`
                );

                switchConfig["voice-vlan-config"] = {
                    "voice-vlan-id": voiceVlanId,
                    "voice-vlan-ageing-time": 1440
                };
            }

            // MLAG Configuration
            if (vStackConfig?.switchConfig?.portGroups?.mlag?.length > 0 && typeData?.switchCapabilities?.["mLagSupport"]) {
                const mclagDomains: any[] = [];

                // Iterate through MLAG groups to find those containing this infrastructure
                vStackConfig.switchConfig.portGroups.mlag.forEach((mlagGroup: any) => {
                    // Find the infrastructure object matching this infraItemId
                    const infraConfig = mlagGroup.infrastructures?.find(
                        (infra: any) => infra.infraItemId === infraData.infraItemId
                    );

                    if (infraConfig) {
                        // Build mclag-domain configuration
                        const mclagDomain: any = {
                            "mclag-domain": mlagGroup.mlagId,
                            "peer-link": {
                                "link-type": "port",
                                "port-id": infraConfig.peerPort
                            },
                            "system-priority": 32768,
                            "dual-active-detection": true,
                            "mclag-group": [
                                {
                                    "group-id": 1,
                                    "members": infraConfig.memberPorts,
                                    "lacp-config": {
                                        "lacp-enable": true,
                                        "lacp-role": "actor",
                                        "lacp-timeout": "long"
                                    }
                                }
                            ]
                        };

                        mclagDomains.push(mclagDomain);
                    }
                });

                if (mclagDomains.length > 0) {
                    switchConfig["mclag-config"] = {
                        "mclag-domains": mclagDomains
                    };

                    switchConfig["mc-lag"] = true;
                }
            }

            // DHCP Snooping and ARP Inspection Configuration
            // Use security settings collected during interface building (from interfaces object)
            if (interfaces?.dhcpSnoopingEnabled) {
                this.infoWithPrefix(logPrefix,
                    `buildSwitchLevelConfig -- Enabling DHCP Snooping for infraItemId: ${infraData.infraItemId}`
                );
                switchConfig["dhcp-snooping"] = {
                    "dhcp-snoop-enable": true,
                    "dhcp-snoop-mac-verify": true
                };
            }

            if (interfaces?.arpInspectEnabled) {
                this.infoWithPrefix(logPrefix,
                    `buildSwitchLevelConfig -- Enabling ARP Inspection for infraItemId: ${infraData.infraItemId}`
                );
                switchConfig["arp-inspect"] = {
                    "ip-arp-inspect": true
                };
            }

            // IEEE 802.1X Switch-Level Configuration
            // Use switch-level authentication settings collected during interface building
            if (interfaces?.switchIeee8021x) {
                this.infoWithPrefix(logPrefix,
                    `buildSwitchLevelConfig -- Enabling IEEE 802.1X switch-level authentication for infraItemId: ${infraData.infraItemId}`
                );
                switchConfig["ieee8021x"] = interfaces.switchIeee8021x;
            }

            this.infoWithPrefix(logPrefix,
                `buildSwitchLevelConfig -- infraItemId: ${infraData.infraItemId} Built switch configuration`
            );

            return switchConfig;
        } catch (err) {
            this.errorWithPrefix(logPrefix,
                `buildSwitchLevelConfig -- infraItemId: ${infraData.infraItemId} Error: `, err
            );
            throw err;
        }
    }

    async buildServices(
        infraData: any,
        vStackConfig: any,
        logPrefix: string = ''
    ) {
        try {
            this.infoWithPrefix(logPrefix,
                `buildServices -- infraItemId: ${infraData.infraItemId} Building services configuration`
            );

            const servObj: any = _.cloneDeep(switchServicesObj);

            // Management services
            if (vStackConfig?.switchConfig?.management) {
                if (vStackConfig.switchConfig.management.telnet !== undefined) {
                    servObj.telnet.enable = vStackConfig.switchConfig.management.telnet;
                }
                if (vStackConfig.switchConfig.management.ssh !== undefined) {
                    servObj.ssh.enable = vStackConfig.switchConfig.management.ssh;
                }
                if (vStackConfig.switchConfig.management.snmp !== undefined) {
                    servObj.snmp.enable = vStackConfig.switchConfig.management.snmp;
                }
                if (vStackConfig.switchConfig.management.https !== undefined) {
                    servObj.https.enable = vStackConfig.switchConfig.management.https;
                }
            }

            // NTP
            if (vStackConfig?.switchConfig?.ntp && Array.isArray(vStackConfig.switchConfig.ntp) && vStackConfig.switchConfig.ntp.length > 0) {
                servObj["ntp"] = {
                    "servers": vStackConfig.switchConfig.ntp
                };
            }

            this.infoWithPrefix(logPrefix,
                `buildServices -- infraItemId: ${infraData.infraItemId} Built services configuration`
            );

            return servObj;
        } catch (err) {
            this.errorWithPrefix(logPrefix,
                `buildServices -- infraItemId: ${infraData.infraItemId} Error: `, err
            );
            throw err;
        }
    }

    async buildUnit(
        infraData: any,
        vStackConfig: any,
        interfaces:any,
        logPrefix: string = ''
    ) {
        try {
            this.infoWithPrefix(logPrefix,
                `buildUnit -- infraItemId: ${infraData.infraItemId} Building unit configuration`
            );

            const unitObj: any = _.cloneDeep(switchUnitObj);

            // Random Password
            if (vStackConfig?.switchConfig?.management?.randomPassword) {
                const randomPassword = await this.infraPasswordRepository.findOne({
                    where: {infraItemId: infraData.infraItemId, isActive: true, passwordTypeId: 1}
                });
                if (randomPassword) {
                    unitObj["system-password"] = this.configUtil.decryptRandomPassword(randomPassword.password, logPrefix);
                }
            } else {
                unitObj["system-password"] = "openwifi";
            }

            if (interfaces?.igmpConfig?.present) {
                unitObj["multicast"] = {
                    "igmp-snooping-enable": true,
                    "querier-enable": interfaces.igmpConfig["querier-enable"] || false,
                    "unknown-multicast-flood-control": interfaces.igmpConfig["unknown-multicast-flood-control"] || false
                };
            }

            this.infoWithPrefix(logPrefix,
                `buildUnit -- infraItemId: ${infraData.infraItemId} Built unit configuration`
            );

            return unitObj;
        } catch (err) {
            this.errorWithPrefix(logPrefix,
                `buildUnit -- infraItemId: ${infraData.infraItemId} Error: `, err
            );
            throw err;
        }
    }

    async validateUplinkPorts(macAddress: any, orgId: any, portsConfiguration: any, identityId: any, logPrefix: string = '') {
        try {

            this.infoWithPrefix(logPrefix, `validateUplinkPorts --user:${identityId} macAddress:${macAddress} orgId:${orgId} Validating uplink ports for Inherit: ${JSON.stringify(portsConfiguration)}`);

            const portStats = await this.apiClient.interMicroServiceCall({method: 'GET', url: `${process.env.TELEMETRY_URL}/infrastructure/${macAddress}/port-statistics?orgId=${orgId}`})
            if (portStats.error) {
                this.errorWithPrefix(logPrefix, `Port statistics Error`, portStats.error);
            } else {
                this.infoWithPrefix(logPrefix, `Port statistics response for switch: ${JSON.stringify(portStats.data)}`);
            }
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

            this.infoWithPrefix(logPrefix, `UplinkPortData: ${JSON.stringify(uplinkPoe)}`);

            for (const port of Object.keys(uplinkPoe)) {
                if (
                    uplinkPoe[port] &&
                    ((portsConfiguration[port].vlan !== "inherit" && portsConfiguration[port].vlan?.untaggedVlan !== 1) ||
                        portsConfiguration[port].enabled === false)) {
                    this.errorWithPrefix(logPrefix, `Invalid uplink settings for port: ${port}`);
                    Util.throwCustomError(
                        403,
                        ErrorMessage.INVALID_UPLINK_SETTINGS,
                        ErrorCode.INVALID_UPLINK_SETTINGS
                    );
                }
            }



        } catch (err) {
            this.errorWithPrefix(logPrefix, `validateUplinkPorts -- Error:`, err);
            Util.throwInternalError(err);
        }
    }

    async verifyConfiguration(
        switchConfig: any,
        downlinkPort: any,
        uplink: any,
        identId: any,
        macAddress: any,
        downlinkValidation: any,
        uplinkValidation: any,
        logPrefix: string = ''
    ) {
        try {
            this.infoWithPrefix(logPrefix,
                `verifyConfiguration -- user:${identId} Given Data: macAddress ${macAddress} Config ${JSON.stringify(
                    switchConfig
                )} DownlinkPort ${downlinkPort} Uplink ${JSON.stringify(uplink)}`
            );

            var finalResponse = true;
            let ethernetDownLinkKeys = {} as any;
            let ethernetUpLinkKeys = {} as any;

            for (let i = 0; i < downlinkPort; i++) {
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
                        switchConfig[key].vlan.taggedVlans,
                        logPrefix
                    );
                }
            }

            for (let key in ethernetDownLinkKeys) {
                if (!ethernetDownLinkKeys[key]) {
                    this.errorWithPrefix(logPrefix, `Invalid downlink settings for port: ${key}`);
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

                this.debugWithPrefix(logPrefix,
                    `verifyConfiguration -- user:${identId} macAddress ${macAddress} key ${key} Downlink swaggerValidation ${JSON.stringify(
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
                    this.errorWithPrefix(logPrefix, `Invalid uplink settings for port: ${key}`);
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

                this.debugWithPrefix(logPrefix,
                    `verifyConfiguration -- user:${identId} macAddress ${macAddress} key ${key} Uplink swaggerValidation ${JSON.stringify(
                        valid
                    )}`
                );

                if (!valid) {
                    finalResponse = false;
                    break;
                }
            }

            return finalResponse;
        } catch (err) {
            this.errorWithPrefix(logPrefix,
                `verifyConfiguration -- user:${identId} Error: `,
                err
            );
        }
    }

    async removeInheritVlan(switchConfig: any, infraItemId: any, macAddress: any, logPrefix: string = '') {
        try {
            this.infoWithPrefix(logPrefix,
                `removeInheritVlan macAddress: ${macAddress} switchConfig: ${JSON.stringify(
                    switchConfig
                )} infraItemId: ${infraItemId}`
            );

            const inheritData = await this.inheritRepository.findOne({
                where: {infraItemId: infraItemId},
            });
            var conf: any = inheritData?.inheritConfiguration;

            for (let id in conf?.vlans) {
                if (!switchConfig.vlans.hasOwnProperty(id)) {
                    // Preserve user-declared SVIs / per-infra overrides on custom VLANs
                    // (VLAN ids not declared in the venue/switch profile). Without this,
                    // the override is silently dropped after save.
                    const vlanEntry = conf.vlans[id] ?? {};
                    const hasCustomConfig =
                        (Array.isArray(vlanEntry?.subnet) && vlanEntry.subnet.length > 0)
                        || vlanEntry?.dhcpSnooping !== undefined
                        || vlanEntry?.arpInspect !== undefined;
                    if (hasCustomConfig) {
                        continue;
                    }
                    delete conf.vlans[id];
                }
            }

            await this.inheritRepository.updateById(
                inheritData?.inheritId,
                {inheritConfiguration: conf}
            );
            this.infoWithPrefix(logPrefix,
                `removeInheritVlan macAddress: ${macAddress} updated successfully`
            );
        } catch (error) {
            this.errorWithPrefix(logPrefix,
                `removeInheritVlan -- macAddress: ${macAddress} Error: `,
                error
            );
        }
    }

    async updateSwitchConfiguration(
        infraData: any,
        switchConfig: any,
        deviceType: any,
        identityId: any,
        logPrefix: string = ''
    ) {
        try {
            this.infoWithPrefix(logPrefix,
                `/updateSwitchConfiguration -- user:${identityId} Given Data: ${JSON.stringify(
                    switchConfig
                )} infraItemId : ${JSON.stringify(
                    infraData.infraItemId
                )} infraData : ${JSON.stringify(infraData)}`
            );

            if (switchConfig["lag"]?.length > 0) {
                switchConfig.portsConfiguration = this.overwriteVlanLAG(switchConfig.lag, switchConfig.portsConfiguration, identityId);
            }

            var buildConfig = await Promise.all([
                this.enablePort(_.cloneDeep(switchConfig), infraData, logPrefix),
                this.enableVlan(_.cloneDeep(switchConfig), deviceType, infraData?.macAddress, infraData?.infraItemId, logPrefix),
                this.switchServiceBuilder(_.cloneDeep(switchConfig), infraData, logPrefix),
                this.removeInheritVlan(_.cloneDeep(switchConfig), infraData.infraItemId, infraData?.macAddress, logPrefix),
                this.configUtil.cloudHeaderBuilder(infraData.infraItemId, infraData.venueId, infraData.orgId, CATEGORY_SWITCH),
                this.venueRepository.findOne({where: {venueId: infraData.venueId, isActive: true}})
            ]);

            var vlanList = [] as any;
            buildConfig[1]?.vlanMap.forEach((value: any) => {
                vlanList.push(value);
            });

            var lldp = await this.configUtil.createLLDPDescription(infraData, buildConfig[5], vlanList, logPrefix);

            // Build switch block from scratch to prevent stale config from leaking through
            const switchBlock: any = {};

            // Loop detection (STP)
            if (switchConfig?.stpProtocol && switchConfig?.stpProtocol !== "none") {
                switchBlock["loop-detection"] = _.cloneDeep(loopDetectionObj);
                switchBlock["loop-detection"]["protocol"] = switchConfig?.stpProtocol;

                const inst = [] as any;
                const bridgePriority = this.normalizePriority(Number(switchConfig?.stpBridgePriority || 32768));

                if (switchConfig?.stpProtocol === "mstp") {
                    buildConfig[1]?.vlanMap.forEach((value) => {
                        let obj: any = _.cloneDeep(loopDetectionInstanceObj);
                        obj.id = value;
                        obj.priority = bridgePriority;
                        inst.push(obj);
                    });
                } else {
                    let obj: any = _.cloneDeep(loopDetectionInstanceObj);
                    obj.priority = bridgePriority;
                    inst.push(obj);
                }

                switchBlock["loop-detection"]["instances"] = inst;
            }

            switchBlock["rt-events"] = _.cloneDeep(rtEventsObjs);

            // Jumbo Frames
            if (switchConfig?.jumboFrames) {
                switchBlock["jumbo-frames"] = switchConfig.jumboFrames;
            } else {
                switchBlock["jumbo-frames"] = false;
            }

            // LAG trunk balance method
            if (switchConfig["lag"]?.length > 0) {
                switchBlock["trunk-balance-method"] = "src-dst-mac";
            }

            // Port Mirror
            if (switchConfig?.portMirror && switchConfig.portMirror.enable) {
                let portMirrorUpdated = [] as any;

                if (switchConfig.portMirror.mirror.length > 0) {
                    switchConfig.portMirror.mirror.map((mr: any) => {
                        let monitorArray = [] as any;

                        if (mr["monitor-ports"].length > 0) {
                            mr["monitor-ports"].map((port: any) => {
                                monitorArray.push("Ethernet" + port);
                            })
                        }

                        portMirrorUpdated.push({
                            "analysis-port": ("Ethernet" + mr["analysis-port"]),
                            "monitor-ports": monitorArray
                        });
                    })
                }

                switchBlock["port-mirror"] = portMirrorUpdated;
            }

            // IEEE 802.1X
            if (switchConfig.ieee8021x.enable) {
                delete switchConfig.ieee8021x.enable;
                switchBlock["ieee8021x"] = switchConfig.ieee8021x;
            }

            // Port Isolation
            if (switchConfig["portIsolation"].enable) {
                delete switchConfig["portIsolation"].enable;
                switchBlock["port-isolation"] = switchConfig["portIsolation"];
            }

            // Voice VLAN
            if (switchConfig?.voiceVlanId) {
                switchBlock["voice-vlan-config"] = {
                    "voice-vlan-id": switchConfig?.voiceVlanId,
                    "voice-vlan-ageing-time": 1440
                };
            }

            // DHCP Snooping and ARP Inspection (derived from VLAN config)
            if (switchConfig?.vlans) {
                let vlanDhcpSnoopEnabled = false;
                let vlanArpInspectEnabled = false;

                Object.values(switchConfig.vlans).forEach((vlan: any) => {
                    if (vlan?.ipv4?.dhcpSnooping?.enable) {
                        vlanDhcpSnoopEnabled = true;
                    }
                    if (vlan?.ipv4?.arpInspect?.enable) {
                        vlanArpInspectEnabled = true;
                    }
                });

                if (vlanDhcpSnoopEnabled) {
                    switchBlock["dhcp-snooping"] = {
                        "dhcp-snoop-enable": true,
                        "dhcp-snoop-mac-verify": true
                    };
                }

                if (vlanArpInspectEnabled) {
                    switchBlock["arp-inspect"] = {
                        "ip-arp-inspect": true
                    };
                }
            }

            // Assemble final configuration from scratch
            var infrastructureConfig: any = {
                "uuid": Math.floor(Date.now() / 1000),
                "cloud-header": buildConfig[4],
                "unit": buildConfig[2]?.unit,
                "ethernet": buildConfig[0],
                "interfaces": buildConfig[1]?.configuration,
                "switch": switchBlock,
                "services": buildConfig[2]?.services,
                "metrics": _.cloneDeep(switchMetricsObj)
            };

            if (lldp) {
                infrastructureConfig.services.lldp = lldp;
            }

            if (buildConfig[1]?.igmpConfig["present"]) {
                infrastructureConfig.unit["multicast"]["igmp-snooping-enable"] = buildConfig[1]?.igmpConfig["igmp-snooping-enable"];
                infrastructureConfig.unit["multicast"]["querier-enable"] = buildConfig[1]?.igmpConfig["querier-enable"];
                infrastructureConfig.unit["multicast"]["unknown-multicast-flood-control"] = buildConfig[1]?.igmpConfig["unknown-multicast-flood-control"];
            }

            // Globals (static routing)
            const globals: any = {};
            if (switchConfig?.staticRouting?.blackhole?.length > 0) {
                globals["ipv4-blackhole"] = switchConfig.staticRouting.blackhole;
            }
            if (switchConfig?.staticRouting?.unreachable?.length > 0) {
                globals["ipv4-unreachable"] = switchConfig.staticRouting.unreachable;
            }
            if (Object.keys(globals).length > 0) {
                infrastructureConfig["globals"] = globals;
            }

            infrastructureConfig = await this.checkFeatureCapabilities(infrastructureConfig, infraData.infraTypeId, identityId, logPrefix);

            this.infoWithPrefix(logPrefix,
                `updateSwitchConfiguration -- user:${identityId} macAddress: ${infraData?.macAddress} Final Infrastructure Configuration: Config ${JSON.stringify(
                    infrastructureConfig
                )} `
            );

            return infrastructureConfig;
        } catch (err) {
            this.errorWithPrefix(logPrefix,
                `/updateSwitchConfiguration -- user:${identityId} infraItemId : ${infraData.infraItemId} Error:`,
                err
            );
        }
    }

    async checkFeatureCapabilities(infraConfig: any, infraTypeId: any, identityId: any, logPrefix: string = '') {

        try {
            this.infoWithPrefix(logPrefix,
                `checkFeatureCapabilities -- user:${identityId} infraTypeId : ${JSON.stringify(infraTypeId)}
          infraConfig: ${JSON.stringify(infraConfig)}`
            );

            const typeData: any = await this.infraModelCache.get(infraTypeId);

            delete infraConfig.public_ip_lookup;


            if (typeData && typeData?.switchCapabilities) {

                if (!typeData?.switchCapabilities["jumboFrameSupport"]) {
                    delete infraConfig.switch["jumbo-frames"];
                }

                if (!typeData?.switchCapabilities["lagSupport"]) {
                    delete infraConfig.switch["trunk-balance-method"];
                }

                if (!typeData?.switchCapabilities["voiceVlanSupport"]) {
                    delete infraConfig.switch["voice-vlan-config"];
                }

                if (!typeData?.switchCapabilities["mLagSupport"]) {
                    delete infraConfig.switch["mclag-config"];
                    delete infraConfig.switch["mc-lag"];
                }
            }

            this.infoWithPrefix(logPrefix,
                `checkFeatureCapabilities -- user:${identityId} after removing features infraConfig: ${JSON.stringify(infraConfig)}`
            );


            return infraConfig;

        } catch (err) {
            this.errorWithPrefix(logPrefix,
                `checkFeatureCapabilities -- user:${identityId} Error: `, err
            );
        }
    }

    overwriteVlanLAG(lagConfig: any, portsConfig: any, identityId: any, logPrefix: string = '') {

        try {
            this.infoWithPrefix(logPrefix,
                `overwriteVlanLAG -- user:${identityId} lagConfig: ${JSON.stringify(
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


            this.infoWithPrefix(logPrefix,
                `overwriteVlanLAG -- user:${identityId} final configuration: ${JSON.stringify(portsConfigClone)}`
            );

            return portsConfigClone;
        } catch (err) {
            this.errorWithPrefix(logPrefix,
                `overwriteVlanLAG -- user:${identityId} Error: `, err
            );
        }
    }

    async mergeConfiguration(
        switchConfiguration: any,
        profileConfiguration: any,
        suffix: string = 'ProfileValue',
        identityId: any,
        logPrefix: string = ''
    ) {
        try {
            this.infoWithPrefix(logPrefix,
                `mergeConfiguration -- user:${identityId} Given Data switchConfiguration: ${JSON.stringify(
                    switchConfiguration
                )} profileConfiguration: ${JSON.stringify(profileConfiguration)}`
            );

            var mergedConfig: any = _.cloneDeep(switchConfiguration);

            for (let eth in profileConfiguration.portsConfiguration) {
                for (let ethItem in profileConfiguration.portsConfiguration[eth]) {


                    if (ethItem === "vlan") {
                        if (mergedConfig.portsConfiguration[eth]?.vlan && mergedConfig.portsConfiguration[eth]?.vlan !== "inherit") {
                            mergedConfig.portsConfiguration[eth].vlan = typeof mergedConfig.portsConfiguration[eth].vlan === 'object'
                                                                                    ? { "inherit": false, ...mergedConfig.portsConfiguration[eth].vlan }
                                                                                    : mergedConfig.portsConfiguration[eth].vlan;
                        } else {
                            mergedConfig.portsConfiguration[eth].vlan = {"inherit": true, ...profileConfiguration.portsConfiguration[eth].vlan}
                        }
                    }
                    mergedConfig.portsConfiguration[eth][`${ethItem}${suffix}`] = profileConfiguration.portsConfiguration[eth][ethItem]

                }
            }

            let profileVlans: any = _.cloneDeep(profileConfiguration.vlans);

            for (let id in profileConfiguration.vlans) {
                if (profileVlans[id]?.ipv4?.dhcpSnooping) {
                    delete profileVlans[id]["ipv4"].dhcpSnooping;
                    profileVlans[id]["ipv4"]["dhcpSnooping" + suffix] = profileConfiguration.vlans[id]["ipv4"].dhcpSnooping;
                }

                if (profileVlans[id]?.ipv4?.arpInspect) {
                    delete profileVlans[id]["ipv4"].arpInspect;
                    profileVlans[id]["ipv4"]["arpInspect" + suffix] = profileConfiguration.vlans[id]["ipv4"].arpInspect;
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
                        profileVlans[id]["ipv4"]["dhcpSnooping" + suffix] = switchConfiguration.vlans[id].dhcpSnooping;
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

            this.infoWithPrefix(logPrefix,
                `mergeConfiguration -- user:${identityId} merged configuration: ${JSON.stringify(mergedConfig)}`
            );

            return mergedConfig;
        } catch (err) {
            this.errorWithPrefix(logPrefix,
                `mergeConfiguration -- user:${identityId} Error: `, err
            );
        }
    }

    async vlanInherit(
        switchVlan: any,
        profileVlan: any,
        identityId: any,
        inheritRow: any,
        logPrefix: string = ''
    ) {
        try {
            this.infoWithPrefix(logPrefix,
                `vlanInherit -- user:${identityId} Given Data switchVlan: ${JSON.stringify(switchVlan)} profileVlan: ${JSON.stringify(
                    profileVlan
                )}`
            );

            let mergeVlan = _.cloneDeep(profileVlan);
            const clearedVlans: any = {};
            const taggedVlanIds = Array.isArray(profileVlan?.taggedVlans) ? profileVlan.taggedVlans: [];

            for (let id in switchVlan) {
                if (mergeVlan.hasOwnProperty(id)) {
                    if (!mergeVlan[id]?.ipv4) {
                        mergeVlan[id].ipv4 = {};
                    }
                    const vlanOverride = switchVlan[id];

                    if (vlanOverride.hasOwnProperty('subnet') && vlanOverride.subnet != null && vlanOverride.subnet.length > 0) {
                        mergeVlan[id].ipv4["subnet"] = vlanOverride.subnet;
                    }

                    if (vlanOverride.hasOwnProperty('dhcpSnooping') && vlanOverride.dhcpSnooping != null) {
                        mergeVlan[id].ipv4["dhcpSnooping"] = vlanOverride.dhcpSnooping;
                    }

                    if (vlanOverride.hasOwnProperty('arpInspect') && vlanOverride.arpInspect != null) {
                        mergeVlan[id].ipv4["arpInspect"] = vlanOverride.arpInspect;
                    }
                } else {
                    if (taggedVlanIds.includes(Number(id))) {
                        continue;
                    }
                    clearedVlans[id] = {
                    subnet: []
                };
              }
            }

            if (inheritRow?.inheritId && Object.keys(clearedVlans).length > 0) {
              const updatedInheritConfig = _.cloneDeep(inheritRow.inheritConfiguration);
              for (const vlanId in clearedVlans) {
                updatedInheritConfig.vlans[vlanId] = {
                    ...(updatedInheritConfig.vlans[vlanId] || {}),
                    subnet: []
                };
              }

              await this.inheritRepository.updateById(inheritRow.inheritId,{inheritConfiguration: updatedInheritConfig,});
            }

            return mergeVlan;
        } catch (err) {
            this.errorWithPrefix(logPrefix,
                `vlanInherit -- user:${identityId} Error: `, err
            );
        }
    }

    async portInherit(switchPort: any, profilePort: any, identityId: any, logPrefix: string = '') {
        try {
            this.infoWithPrefix(logPrefix,
                `portInherit -- user:${identityId} Given Data switchPort: ${JSON.stringify(switchPort)} profilePort: ${JSON.stringify(
                    profilePort
                )}`
            );

            let mergePort: any = _.cloneDeep(profilePort);

            for (let eth in switchPort) {
                if (!mergePort[eth]) {
                    continue;
                }

                for (let prt in switchPort[eth]) {
                    if (!mergePort[eth].hasOwnProperty(prt)) {
                        continue;
                    }

                    if (prt === "poe" || prt === "lldp" || prt === "voiceVlan") {
                        if (typeof mergePort[eth][prt] === 'object' && mergePort[eth][prt] !== null) {
                            for (let key in switchPort[eth][prt]) {
                                if (switchPort[eth][prt][key] !== "inherit") {
                                    mergePort[eth][prt][key] = switchPort[eth][prt][key];
                                }
                            }
                        }
                    } else if (switchPort[eth][prt] !== "inherit") {
                        mergePort[eth][prt] = switchPort[eth][prt];
                    }
                }
            }

            return mergePort;
        } catch (err) {
            this.errorWithPrefix(logPrefix,
                `portInherit -- user:${identityId} Error: `, err
            );
        }
    }

    async createInheritConfiguration(
        switchConfiguration: any,
        profileConfiguration: any,
        identityId: any,
        inheritRow: any,
        logPrefix: string = ''
    ) {
        try {
            this.infoWithPrefix(logPrefix,
                `createInheritConfiguration -- user:${identityId} Given Data switchConfiguration: ${JSON.stringify(
                    switchConfiguration
                )} profileConfiguration: ${JSON.stringify(profileConfiguration)}`
            );

            var inherit = await Promise.all([
                this.portInherit(
                    switchConfiguration.portsConfiguration,
                    profileConfiguration.portsConfiguration,
                    identityId,
                    logPrefix
                ),
                this.vlanInherit(
                    switchConfiguration.vlans,
                    profileConfiguration.vlans,
                    identityId,
                    inheritRow,
                    logPrefix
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
        identityId: any,
        logPrefix: string = ''
    ) {
        try {
            this.infoWithPrefix(logPrefix,
                `inheritBuilder -- user:${identityId} Given Data infraData: ${JSON.stringify(
                    infraData
                )} switchProfileConfiguration: ${profileConfig} deviceType: ${JSON.stringify(
                    deviceType
                )}`
            );

            const [switchConfig, wiredPortList]: any = await Promise.all([
                this.inheritRepository.findOne({where: {infraItemId: infraData.infraItemId}}),
                this.wiredPortsRepository.find({
                    where: {infraItemId: infraData.infraItemId},
                    order: ["portId ASC"],
                })
            ]);
            const {mapIdtoName} = this.configUtil.getPortMapping(wiredPortList, 2);

            if (wiredPortList.length > 0) {
                switchConfig.inheritConfiguration.portsConfiguration = wiredPortList.reduce((acc: any, p: any) => {
                    // Clone the portConfig to avoid modifying the original
                    const portConfig = {...p.portConfig};

                    // Transform vlan structure from flat to nested object
                    if (portConfig.vlan !== undefined && portConfig.vlan !== "inherit") {
                        const untaggedVlan = portConfig.vlan;
                        const taggedVlans = portConfig.taggedVlans;

                        // Determine mode based on presence of tagged VLANs
                        const mode = (taggedVlans && taggedVlans !== "inherit" && taggedVlans.length > 0) ? "Trunk" : "Access";

                        // Create nested vlan object
                        portConfig.vlan = {
                            mode: mode,
                            untaggedVlan: untaggedVlan,
                            taggedVlans: taggedVlans || []
                        };

                        // Remove the old taggedVlans property
                        delete portConfig.taggedVlans;
                    }

                    // Rename trustedPort to isTrusted
                    if (portConfig.hasOwnProperty('trustedPort')) {
                        portConfig.isTrusted = portConfig.trustedPort;
                        delete portConfig.trustedPort;
                    }

                    portConfig.name = "";
                    acc[mapIdtoName[p.portId]] = portConfig;
                    return acc;
                }, {});
            } else {
                this.debugWithPrefix(logPrefix, `inheritBuilder -- No wired ports found for infraItemId: ${infraData.infraItemId}`);
            }
            var buildConf = _.cloneDeep(profileConfig);

            var inheritObj = await this.createInheritConfiguration(
                switchConfig.inheritConfiguration,
                profileConfig,
                identityId,
                switchConfig,
                logPrefix
            );

            buildConf.portsConfiguration = inheritObj.portsConfiguration;
            buildConf.vlans = inheritObj.vlans;

            var configuration = await this.updateSwitchConfiguration(
                infraData,
                buildConf,
                deviceType,
                identityId,
                logPrefix
            );

            await this.infrastructureRepository.updateById(infraData.infraItemId, {
                configuration: configuration,
            });

            return configuration;
        } catch (err) {
            this.errorWithPrefix(logPrefix,
                `inheritBuilder -- user:${identityId} Error: `, err
            );
        }
    }

    async switchServiceBuilder(switchConfig: any, infraData: any, logPrefix: string = '') {
        try {
            this.infoWithPrefix(logPrefix,
                `switchServiceBuilder -- user:unknown macAddress: ${infraData?.macAddress} Given Data: Config ${JSON.stringify(
                    switchConfig
                )}} `
            );

            var servObj: any = _.cloneDeep(switchServicesObj);
            let unitObj: any = _.cloneDeep(switchUnitObj);

            let randomPassword = await this.infraPasswordRepository.findOne({where: {infraItemId: infraData?.infraItemId, isActive: true, passwordTypeId: 1}});

            for (let key in switchConfig.services) {
                if (key != "random-password") {
                    servObj[key].enable = switchConfig.services[key];
                }

                if (key == "random-password" && switchConfig.services[key].enable) {
                    unitObj["system-password"] = switchConfig.services[key].password;
                    if (randomPassword) {
                        unitObj["system-password"] = this.configUtil.decryptRandomPassword(randomPassword?.password, logPrefix);
                    }
                } else if (key == "random-password" && switchConfig.services[key].enable == false) {
                    unitObj["system-password"] = "openwifi";
                }
            }

            this.infoWithPrefix(logPrefix,
                `switchServiceBuilder -- user:unknown macAddress: ${infraData?.macAddress} Config Build: ${JSON.stringify(
                    servObj
                )}} `
            );

            if (switchConfig?.ntp && switchConfig?.ntp.enable) {
                delete switchConfig.ntp.enable;
                servObj["ntp"] = switchConfig.ntp;
            }

            let response = {
                services: servObj,
                unit: unitObj,
            };

            return response;
        } catch (err) {
            this.errorWithPrefix(logPrefix,
                `switchServiceBuilder -- user:unknown macAddress: ${infraData?.macAddress} Error:`, err);
        }
    }

    async enablePort(switchProfile: any, infraData: any, logPrefix: string = '') {
        try {
            this.infoWithPrefix(logPrefix,
                `enablePort -- user:unknown macAddress: ${infraData?.macAddress} Given Data: Config ${JSON.stringify(
                    switchProfile
                )}} `
            );

            let typeData: any = await this.infraModelCache.get(infraData?.infraTypeId);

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

                    const portNumber = parseInt(key.replace('Ethernet', '')) + 1;
                    const portHardwareSpec = this.getPortHardwareSpec(portNumber, typeData);

                    if (!portsConfig[key].enabled) {
                        ethObj.enabled = portsConfig[key].enabled;
                    }

                    if (portsConfig[key].speed) {
                        const rawSpeed = portsConfig[key].speed;

                        if (rawSpeed === "auto") {
                            if (portHardwareSpec?.maxSpeed) {
                                ethObj.speed = portHardwareSpec.maxSpeed;
                                ethObj.autoneg = true;
                            } else {
                                this.warnWithPrefix(logPrefix,
                                    `enablePort -- infraItemId: ${infraData.infraItemId} Port ${key}: auto speed but hardware spec missing`
                                );
                            }
                        } else if (typeof rawSpeed === "number") {
                            let finalSpeed = rawSpeed;

                            if (portHardwareSpec?.maxSpeed && finalSpeed > portHardwareSpec.maxSpeed) {
                                this.warnWithPrefix(logPrefix,
                                    `enablePort -- infraItemId: ${infraData.infraItemId} Port ${key}: Capping speed from ${finalSpeed} to ${portHardwareSpec.maxSpeed}`
                                );
                                finalSpeed = portHardwareSpec.maxSpeed;
                            }
                            ethObj.speed = finalSpeed;

                            if (finalSpeed >= 1000) {
                                ethObj.autoneg = true;

                            } else {
                                ethObj.autoneg = false;
                            }
                        }
                    }

                    if (portsConfig[key].duplex) {
                        const rawDuplex = portsConfig[key].duplex;
                        if (rawDuplex === "auto") {
                            ethObj.duplex = "full"
                        }
                        else if (rawDuplex === "half") {
                            if (!typeData?.switchCapabilities?.halfDuplexSupport) {
                                this.warnWithPrefix(logPrefix,
                                    `enablePort -- infraItemId: ${infraData.infraItemId} Port ${key}: Half duplex unsupported, forcing full`
                                );
                                ethObj.duplex = "full";
                            } else {
                                ethObj.duplex = "half";
                            }
                        }
                        else if (rawDuplex === "full") {
                            ethObj.duplex = "full";
                        }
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

                    if (portsConfig[key]?.lldp && portsConfig[key]?.lldp?.enabled) {

                        let lldpObj = _.cloneDeep(BASICLLDP);
                        let tlv8021Clone = _.cloneDeep(TLV8021);
                        let tlv8023Clone = _.cloneDeep(TLV8023);
                        let medtlvClone = _.cloneDeep(MEDTLV);

                        if (portsConfig[key]?.lldp["8021TLV"]) {
                            lldpObj = {...lldpObj, ...tlv8021Clone};
                        } else if (portsConfig[key]?.lldp["8021TLV"] == false) {

                            let markTLV8021 = this.markProperties(tlv8021Clone, false, logPrefix);
                            lldpObj = {...lldpObj, ...markTLV8021}

                        }

                        if (portsConfig[key]?.lldp["8023TLV"]) {
                            lldpObj = {...lldpObj, ...tlv8023Clone};
                        } else if (portsConfig[key]?.lldp["8023TLV"] == false) {

                            let markTLV8023 = this.markProperties(tlv8023Clone, false, logPrefix);
                            lldpObj = {...lldpObj, ...markTLV8023}

                        }

                        if (portsConfig[key]?.lldp["MEDTLV"]) {
                            lldpObj = {...lldpObj, ...medtlvClone};
                        } else if (portsConfig[key]?.lldp["MEDTLV"] == false) {

                            let markMedTLV = this.markProperties(medtlvClone, false, logPrefix);
                            lldpObj = {...lldpObj, ...markMedTLV}

                        }

                        ethObj["lldp-interface-config"] = lldpObj;

                    } else if (portsConfig[key]?.lldp && portsConfig[key]?.lldp?.enabled == false) {


                        let basiclldpClone = _.cloneDeep(BASICLLDP);
                        let tlv8021Clone = _.cloneDeep(TLV8021);
                        let tlv8023Clone = _.cloneDeep(TLV8023);
                        let medtlvClone = _.cloneDeep(MEDTLV);
                        let lldpObj = {...basiclldpClone, ...tlv8021Clone, ...tlv8023Clone, ...medtlvClone};

                        lldpObj = this.markProperties(lldpObj, false, logPrefix);
                        lldpObj["lldp-admin-status"] = "rx";

                        ethObj["lldp-interface-config"] = lldpObj;

                    }

                    if (portsConfig[key]["lacp-config"] && typeData?.switchCapabilities["lagSupport"]) {
                        ethObj["lacp-config"] = portsConfig[key]["lacp-config"];
                    }

                    if (switchProfile["voiceVlanId"] && portsConfig[key]["voiceVlan"] && portsConfig[key]["voiceVlan"]["voiceDetection"] == "LLDP" && typeData?.switchCapabilities["voiceVlanSupport"]) {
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
                            "auto-recovery-secs": portsConfig[key].bpduGuard.autoRecoveryIntvlSecs,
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
                            ethObj["dhcp-snoop-port"] = {"dhcp-snoop-port-trust": true};

                            if (arpInspectEnabled) {
                                ethObj["ip-arp-inspect-port"] = {"trusted": true};
                            }

                            // removing feature from switch profile
                            // if (switchProfile?.ipSrcGuard?.enable) {
                            //     ethObj["ip-source-guard-port"] = {
                            //         "max-binding": 20,
                            //         rule: "sip-mac",
                            //         mode: "mac",
                            //         "bindings": []
                            //     };
                            // }
                        }
                    }

                    ethernetConfiguration.push(ethObj);
                }
            }

            this.infoWithPrefix(logPrefix,
                `enablePort -- user:unknown macAddress: ${infraData?.macAddress} Config Build: ${JSON.stringify(
                    ethernetConfiguration
                )}} `
            );

            return ethernetConfiguration;
        } catch (err) {
            this.errorWithPrefix(logPrefix,
                `enablePort -- user:unknown macAddress: ${infraData?.macAddress} Error:`, err
            );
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
            v4["ip-arp-inspect-vlan"] = {"vlan-enable": true};
        } else {
            delete v4?.arpInspect;
        }

        // Per CLS-29: addressing defaults to dynamic; static only when a specific subnet is configured.
        const hasValidSubnet = Array.isArray(v4.subnet) && v4.subnet.some((s: any) =>
            s && typeof s === 'object' && typeof s.prefix === 'string' && s.prefix.trim().length > 0
        );
        v4["addressing"] = hasValidSubnet ? "static" : "dynamic";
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
                    cur["subnet"] = [{prefix: entry.svip}];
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
    private toConsecutiveRanges(ids: number[]): {start: number; end: number}[] {
        if (!ids || ids.length === 0) return [];
        const out: {start: number; end: number}[] = [];
        let start = ids[0];
        let prev = ids[0];
        for (let i = 1; i < ids.length; i++) {
            const cur = ids[i];
            if (cur === prev + 1) {
                prev = cur;
                continue;
            }
            out.push({start, end: prev});
            start = prev = cur;
        }
        out.push({start, end: prev});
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

    async enableVlan(switchConfig: any, deviceType: any, macAddress: any, infraItemId?: number, logPrefix: string = '') {
        try {
            this.infoWithPrefix(logPrefix,
                `enableVlan -- user:unknown macAddress: ${macAddress} start`
            );

            const interfaceConfiguration: any[] = [];
            const taggedMapping = new Map<number, string[]>();
            const untaggedMapping = new Map<number, string[]>();
            const l3sviMap = new Map<number, any>();
            const vlanLocalMap = new Set<number>();
            const blockSwitchConfig = switchConfig.portsConfiguration || {};
            const pvidSupport = !!deviceType?.switchCapabilities?.["pvidSupport"];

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
                    const localObj: any = {"select-ports": untagPorts, "vlan-tag": "un-tagged"};
                    if (pvidSupport) localObj["pvid"] = true;
                    interfaceObj.ethernet.push(localObj);
                }
                if (tagPorts && tagPorts.length) {
                    interfaceObj.ethernet.push({"select-ports": tagPorts, "vlan-tag": "tagged"});
                }

                if (switchConfig.stpProtocol === "mstp") {
                    interfaceObj.vlan["stp-instance"] = 1;
                }

                const ipv4Raw = l3sviMap.get(vlanId);
                if (ipv4Raw) {
                    if (ipv4Raw?.multicast?.igmp?.mrouter === true && deviceType?.switchCapabilities?.["mRouterSupport"]) {
                        const mRouterPorts = [
                            ...(untaggedMapping.get(vlanId) || []),
                            ...(taggedMapping.get(vlanId) || []),
                        ].sort();
                        if (mRouterPorts.length > 0) {
                            ipv4Raw.multicast.igmp.mrouter = { ports: mRouterPorts };
                        } else {
                            delete ipv4Raw.multicast.igmp.mrouter;
                        }
                    }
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
            };
            const l2Groups = new Map<string, L2Group>();

            for (const vlanId of l2Vlans.sort((a, b) => a - b)) {
                const untagPorts = this.compressSelectPorts([...(untaggedMapping.get(vlanId) || [])].sort(), allPorts);
                const tagPorts = this.compressSelectPorts([...(taggedMapping.get(vlanId) || [])].sort(), allPorts);

                const sig = JSON.stringify({untag: untagPorts || [], tag: tagPorts || []});
                const g = l2Groups.get(sig) ?? {key: sig, vlanIds: [], untagPorts, tagPorts};
                g.vlanIds.push(vlanId);
                l2Groups.set(sig, g);
            }

            // Check firmware version to determine if we should use ranges or individual VLANs
            let supportsVlanRanges = false;
            if (infraItemId) {
                try {
                    const firmwareInfo = await this.apiClient.interMicroServiceCall({method: 'POST', url: `${process.env.FIRMWARE_URL}/firmware/upgrade/version/list`, data: { infraIds: [infraItemId] }});
                    const firmwareVersion = firmwareInfo?.data?.find((firm: any) => firm.infraItemId === infraItemId)?.firmwareVersion;
                    supportsVlanRanges = this.compareVersion(firmwareVersion, "3.5") >= 0;
                    this.infoWithPrefix(logPrefix,
                        `enableVlan -- mac:${macAddress} infraItemId:${infraItemId} firmware:${firmwareVersion || 'unknown'} supportsVlanRanges:${supportsVlanRanges}`
                    );
                } catch (err) {
                    this.errorWithPrefix(logPrefix,
                        `enableVlan -- mac:${macAddress} infraItemId:${infraItemId} firmware check failed, falling back to individual VLANs`, err
                    );
                }
            }

            for (const g of l2Groups.values()) {
                if (supportsVlanRanges) {
                    const ranges = this.toConsecutiveRanges(g.vlanIds);

                    for (const r of ranges) {
                        const interfaceObj: any = _.cloneDeep(wanSwitchObj);
                        if (r.end > r.start) {
                            interfaceObj.vlan = {
                                "range-start": r.start,
                                "range-end": r.end,
                                proto: "802.1q"
                            };
                        } else {
                            interfaceObj.vlan.id = r.start;
                        }

                        if (g.untagPorts && g.untagPorts.length) {
                            const localObj: any = {"select-ports": g.untagPorts, "vlan-tag": "un-tagged"};
                            if (pvidSupport) localObj["pvid"] = true;
                            interfaceObj.ethernet.push(localObj);
                        }
                        if (g.tagPorts && g.tagPorts.length) {
                            interfaceObj.ethernet.push({"select-ports": g.tagPorts, "vlan-tag": "tagged"});
                        }

                        if (switchConfig.stpProtocol === "mstp") {
                            interfaceObj.vlan["stp-instance"] = 1;
                        }

                        interfaceConfiguration.push(interfaceObj);
                    }
                } else {
                    for (let vlanId of g.vlanIds) {
                        const interfaceObj: any = _.cloneDeep(wanSwitchObj);
                        interfaceObj.vlan.id = vlanId;

                        if (g.untagPorts && g.untagPorts.length) {
                            const localObj: any = {"select-ports": g.untagPorts, "vlan-tag": "un-tagged"};
                            if (pvidSupport) localObj["pvid"] = true;
                            interfaceObj.ethernet.push(localObj);
                        }
                        if (g.tagPorts && g.tagPorts.length) {
                            interfaceObj.ethernet.push({"select-ports": g.tagPorts, "vlan-tag": "tagged"});
                        }

                        if (switchConfig.stpProtocol === "mstp") {
                            interfaceObj.vlan["stp-instance"] = 1;
                        }

                        interfaceConfiguration.push(interfaceObj);
                    }
                }
            }

            // Ensure VLAN 1 existence as empty interface if still not present anywhere
            if (!vlan1Present) {
                const interfaceObj: any = _.cloneDeep(wanSwitchObj);
                interfaceObj.ethernet.push({"select-ports": [], "vlan-tag": "un-tagged"});
                if (switchConfig.stpProtocol === "mstp") {
                    interfaceObj.vlan["stp-instance"] = 1;
                }
                interfaceConfiguration.push(interfaceObj);
            }

            this.infoWithPrefix(logPrefix,
                `/enableVlan -- user:unknown mac:${macAddress} built ${interfaceConfiguration.length} vlan interfaces`
            );

            return {
                configuration: interfaceConfiguration,
                vlanMap: vlanLocalMap,
                igmpConfig: igmpConfig,
            };
        } catch (err) {
            this.errorWithPrefix(logPrefix,
                `enableVlan -- user:unknown macAddress: ${macAddress} Error:`, err
            );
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

    /**
     * Transforms nested VLAN configuration to flattened structure
     * @param portConfig - Port configuration object with nested vlan structure
     * @returns Port configuration with flattened vlan fields
     */
    flattenVlanConfig(portConfig: any): any {
        if (!portConfig) {
            return portConfig;
        }

        const flattened = { ...portConfig };

        // Symmetric reverse of the trustedPort → isTrusted migration in nestVlanConfig
        // so any caller (not just the controller) gets the flat-storage shape.
        if (flattened.isTrusted !== undefined) {
            flattened.trustedPort = flattened.isTrusted;
            delete flattened.isTrusted;
        }

        // taggedVlans at the port root is only valid as a non-empty array; strip any
        // other shape (e.g. stale "inherit" string from past saves, empty array noise).
        if ('taggedVlans' in flattened
            && (!Array.isArray(flattened.taggedVlans) || flattened.taggedVlans.length === 0)) {
            delete flattened.taggedVlans;
        }

        if (!portConfig.vlan || typeof portConfig.vlan !== 'object') {
            return flattened;
        }

        const vlanObj = portConfig.vlan;

        if (vlanObj.inherit === true) {
            flattened.vlan = INHERIT;
        } else if (vlanObj.untaggedVlan !== undefined && vlanObj.untaggedVlan !== null) {
            flattened.vlan = vlanObj.untaggedVlan;
        } else {
            // Object form without untaggedVlan/inherit:true is invalid; fall back to inherit
            // to avoid persisting an object in the flat schema.
            flattened.vlan = INHERIT;
        }

        if (Array.isArray(vlanObj.taggedVlans) && vlanObj.taggedVlans.length > 0) {
            flattened.taggedVlans = vlanObj.taggedVlans;
        } else {
            delete flattened.taggedVlans;
        }

        return flattened;
    }

    /**
     * True when portConfig.vlan is the nested object form but lacks `untaggedVlan` —
     * the inherit schema accepts nested vlan with optional fields, so a payload like
     * `{mode:"Trunk", taggedVlans:[30]}` is schema-valid but semantically broken.
     */
    isInvalidPortVlanPayload(portConfig: any): boolean {
        if (!portConfig || portConfig.vlan === undefined || portConfig.vlan === null) return false;
        const vlan = portConfig.vlan;
        if (typeof vlan !== 'object') return false;
        if (Array.isArray(vlan)) return true;
        return vlan.untaggedVlan === undefined || vlan.untaggedVlan === null;
    }

    /**
     * Transforms flattened VLAN configuration to nested structure
     * @param portConfig - Port configuration object with flattened vlan structure
     * @returns Port configuration with nested vlan fields
     */
    nestVlanConfig(portConfig: any): any {
        if (!portConfig) {
            return portConfig;
        }

        const nested = { ...portConfig };

        if (portConfig?.trustedPort != undefined) {
            nested.isTrusted = portConfig.trustedPort;
            delete nested.trustedPort;
        }

        // taggedVlans never belongs at the port root; valid values are re-added
        // under nested.vlan below for the Trunk case.
        if ('taggedVlans' in nested) {
            delete nested.taggedVlans;
        }

        // Check if vlan is already an object (already nested)
        if (portConfig.vlan && typeof portConfig.vlan === 'object') {
            return nested;
        }

        // Build nested vlan object
        const vlanObj: any = {};


        // Handle numeric vlan (untaggedVlan)
        if (portConfig.vlan !== undefined && portConfig.vlan !== null && typeof portConfig.vlan === 'number') {
            vlanObj.untaggedVlan = portConfig.vlan;
            vlanObj.mode = "Access";
            vlanObj.taggedVlans = [];
        }

        // Handle taggedVlans
        if (portConfig.taggedVlans !== undefined && Array.isArray(portConfig.taggedVlans) && portConfig.taggedVlans.length > 0) {
            vlanObj.taggedVlans = portConfig.taggedVlans;
            vlanObj.mode = "Trunk";
        }

        // Only nest if we have vlan data
        if (Object.keys(vlanObj).length > 0) {
            nested.vlan = vlanObj;
        }

        return nested;
    }

}
