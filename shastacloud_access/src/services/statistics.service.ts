import { BindingScope, inject, injectable } from '@loopback/core';
import { repository } from '@loopback/repository';
import { Response, RestBindings } from "@loopback/rest";
import { BaseLogger } from '../logging';
import { OrganizationRepository } from '../repositories';
import { InfraDbDataSource } from '../datasources';
import { Util } from '../global';
import { SwitchConfigService, APConfigService, TelDataService, OrgUtility, NetworkUtilService } from "../services";
import { CATEGORY_AP, compareSpeedDuplex } from "../constants";
import { CacheBindings, InfraModelCache } from '../components';

function getWANStats(object: any, key: any) {
    // Convert target key to lower case for comparison
    const normalizedKey = key.toLowerCase();

    // Iterate over the object keys and compare them with the normalized key
    for (let originalKey in object) {
        if (originalKey.toLowerCase() === normalizedKey) {
            return object[originalKey];  // Return the value corresponding to the original key
        }
    }
    // If the key does not exist, return undefined or a default value
    return undefined;
}

// Helper function to convert VLAN ranges to primitive numbers
function expandVlanRanges(vlans: any[]): number[] {
    const result: number[] = [];
    for (const vlan of vlans) {
        if (typeof vlan === 'number') {
            // Already a primitive number
            result.push(vlan);
        } else if (vlan && typeof vlan === 'object' && 'start' in vlan && 'end' in vlan) {
            // Range object: expand {start: 10, end: 12} -> [10, 11, 12]
            for (let i = vlan.start; i <= vlan.end; i++) {
                result.push(i);
            }
        } else if (typeof vlan === 'string') {
            // String representation, try to parse as number
            const parsed = parseInt(vlan, 10);
            if (!isNaN(parsed)) {
                result.push(parsed);
            }
        }
    }
    return result.sort((a, b) => a - b);
}

@injectable({scope: BindingScope.REQUEST})
export class StatisticsService extends BaseLogger {
  constructor(
    @repository(OrganizationRepository)
    public organizationRepository: OrganizationRepository,
    @inject("services.org-service") private orgUtil: OrgUtility,
    @inject('datasources.infra_db') private infraDataSource: InfraDbDataSource,
    @inject("services.switchconfig-service") private switchConfigService: SwitchConfigService,
    @inject("services.apconfig-service") private apConfigService: APConfigService,
    @inject("services.teldata-service") private telDataService: TelDataService,
    @inject("services.network-util-service") private networkUtilService: NetworkUtilService,
    @inject(RestBindings.Http.RESPONSE) protected response: Response,
    @inject(CacheBindings.INFRA_MODEL_CACHE) private infraModelCache: InfraModelCache,
  ) {
    super();
  }

  async getSwitchStatisticsData(params: any): Promise<any> {
    try {
        let { id, columns, filter, interval, search = '', orderBy = 'Port', order = 'ASC', getCount = false, identId = 'system', validationRequired = false } = params;

        const perfStart = Date.now();
        const perf = (label: string) => this.info(`[PERF] ${label}: +${Date.now() - perfStart}ms`);

        const responseArray = await this.infraDataSource.execute(
            `SELECT 
            infra_item_id as "infraItemId", 
            infra_type_id as "infraTypeId", 
            mac_address as "macAddress" ,
            "Infrastructure".org_id as "orgId",
            "Infrastructure".venue_id as "venueId",
            configuration,
            "Infrastructure".switch_profile_id as "switchProfileId",
            infra_category as "infraCategory",
            vstack
        FROM "Infrastructure" 
        join "Venue" on ("Venue".venue_id = "Infrastructure".venue_id)
        WHERE "infra_item_id" = $1 AND "Infrastructure".is_active = true AND "enabled" = true and status != 'PENDING'`, [id]);

        const response = responseArray && responseArray.length > 0 ? responseArray[0] : null;
        perf('1. infraDB query');

        if (!response) {
            this.error(`Error: ${ErrorMessage.INFRASTRUCTURE_NOT_FOUND}`);
            this.response.status(404);
            Util.throwCustomError(
                404,
                ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
                ErrorCode.INFRASTRUCTURE_NOT_FOUND
            );
        }

        if (!response?.macAddress) {
            this.error(`Error: Shell Infrastructure ${id} found`);
            this.response.status(404);
            Util.throwCustomError(
                404,
                ErrorMessage.SHELL_STATISTICS,
                ErrorCode.SHELL_STATISTICS
            );
        }

        // if infrastructure is not a switch then throw error
        if (response?.infraCategory !== 2) {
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

        if (validationRequired) {
            const validateOrg = await this.orgUtil.verifyParent(
                response?.orgId ? response?.orgId : -1
            );
            perf('2. verifyParent');
            this.orgUtil.verifyVenueLevel({
                venueId: response?.venueId,
                sessionId: response?.orgId,
            });
            if (!validateOrg) {
                this.error(`Error: ${ErrorMessage.INVALID_ORGANIZATION}`);
                this.response.status(403);
                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_ORGANIZATION,
                    ErrorCode.INVALID_ORGANIZATION
                );
            }
        }
        
        let portsConfig = {} as any;
        if (response.vstack) {
            const mapInheritValue = (link: any) => {
                let inheritValue = {} as any;
                for (const key in link) {
                    inheritValue[key + 'ProfileValue'] = link[key];
                }
                return inheritValue;
            }
            const wiredPortList = await this.infraDataSource.execute(`with res as(select wp.*,wpn.network_id from "WiredPorts" wp
                left join "WiredPortNetworkMapping" wpn on (wp.infra_item_id = wpn.infra_item_id and wp.port_id = wpn.port_id)
                where wp.infra_item_id = $1)
                select res.infra_item_id as "infraItemId", res.port_id as "portId",res.port_config as "portConfig",res.port_name as "portName", res.notes as "notes",
                net.network_service_type as "networkServiceType",
                coalesce(configuration -> 'wired' -> 'settings' -> 'link','{}'::json) as link,
                coalesce(configuration -> 'wired' -> 'settings' -> 'poe','{}'::json) as poe,
                coalesce(configuration -> 'wired' -> 'settings' -> 'lldp','{}'::json) as lldp,
                coalesce(configuration -> 'wired' -> 'settings' -> 'voiceVlan','{}'::json) as "voiceVlan",
                coalesce((configuration -> 'wired' -> 'securitySettings' ->> 'trustedPort')::boolean,false) as "trustedPort",
                coalesce(configuration -> 'wired' -> 'securitySettings' -> 'bpduGuard','{}'::json) as "bpduGuard",
                coalesce(configuration -> 'wired' -> 'securitySettings' -> 'stormControl','{}'::json) as "stormControl",
                coalesce(configuration -> 'general' -> 'taggedVlan','[]'::json) as "taggedVlan",
                coalesce(configuration -> 'general' -> 'untaggedVlan',null) as vlan
                
                from res
                left join "Network" net on (res.network_id is not null and res.network_id = net.network_id)
                order by port_id asc`, [id])

            const builtInTypesPresent = new Set<string>();
            for (const p of (wiredPortList as any[])) {
                if ((p.networkServiceType === 'FABRIC' || p.networkServiceType === 'AP_UPLINK')
                    && Array.isArray(p.taggedVlan) && p.taggedVlan.length === 0) {
                    builtInTypesPresent.add(p.networkServiceType);
                }
            }
            const autoVlanByType = new Map<string, Array<{start: number, end: number}>>();
            for (const t of builtInTypesPresent) {
                autoVlanByType.set(t, await this.networkUtilService.generateAutoVlanForBuiltIn(response?.orgId, t, identId, this.toString()));
            }

            const ports = wiredPortList.map((p: any) => {
                const isBuiltIn = p.networkServiceType === 'FABRIC' || p.networkServiceType === 'AP_UPLINK';
                const useAutoVlan = isBuiltIn && Array.isArray(p.taggedVlan) && p.taggedVlan.length === 0;
                const taggedVlan = useAutoVlan ? (autoVlanByType.get(p.networkServiceType) ?? p.taggedVlan) : p.taggedVlan;
                return {
                    portId: p.portId,
                    portName: p.portName,
                    portConfig: {...p.portConfig,...mapInheritValue({...p.link, poe:p.poe, lldp:p.lldp, voiceVlan:p.voiceVlan, trustedPort:p.trustedPort, bpduGuard:p.bpduGuard, stormControl:p.stormControl, taggedVlan:taggedVlan, vlan:p.vlan})},
                    notes: p.notes ?? null
                }
            })
            const { mapIdtoName } = this.switchConfigService.getPortMapping(wiredPortList, response?.infraCategory!);
            if (wiredPortList.length > 0) {
            
                portsConfig = ports.reduce((acc: any, p: any) => {
                    const key = mapIdtoName[p.portId];
                    acc[key] = {
                        ...p.portConfig,
                        name: "",
                        notes: p.notes ?? null
                    };
                    return acc;
                }, {});

            }
        } else {
            const wiredPortList = await this.infraDataSource.execute(`
                select 
                    infra_item_id as "infraItemId", 
                    port_id as "portId", 
                    port_config as "portConfig", 
                    port_name as "portName", 
                    notes as "notes" 
                from "WiredPorts" where infra_item_id = $1 order by port_id asc`, [id]);

            const { mapNametoId, mapIdtoName } = this.switchConfigService.getPortMapping(wiredPortList, response?.infraCategory!);
            const portNotesMap = wiredPortList.reduce((acc: any, p: any) => {
                acc[p.portId] = p.notes ?? null;
                return acc;
            }, {});

            let tempInheritConfiguration = {} as any;
            if (wiredPortList.length > 0) {
                tempInheritConfiguration.portsConfiguration = wiredPortList.reduce((acc: any, p: any) => {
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
            }

            let profileRes: any = await this.infraDataSource.execute(`select * from "Profile" where "profile_id" = $1`, [response?.switchProfileId]);
            profileRes = profileRes && profileRes.length > 0 ? profileRes[0] : null;

            const prfConfig = profileRes?.profile_configuration?.switchProfile?.switchModels[response?.infraTypeId!];
            const mergedConfig = await this.switchConfigService.mergeConfiguration(
                tempInheritConfiguration,
                prfConfig,
                "ProfileValue",
                identId,
                this.toString()
            );

            portsConfig = mergedConfig?.portsConfiguration;
            portsConfig = Object.keys(portsConfig).reduce((acc: any, key: any) => {
                const portId = mapNametoId[key];
                acc[key] = {
                    ...portsConfig[key],
                    notes: portNotesMap[portId] ?? null
                };
                return acc;
            }, {});

        }

        perf('3. portsConfig (WiredPorts + profile merge)');

        // for switch overview page
        if (!interval) {
            columns = `Port, Status, Speed, Native VLAN, Trunk VLAN, Traffic, Errors, PoE, Connected To, LoopDetection`;
        }

        // Call telemetry service to get port statistics
        const telDataParams = {
            macAddress: response?.macAddress!,
            orgId: response?.orgId!,
            columns: columns,
            ...(interval && { interval }),
        };

        const portStats = await this.telDataService.getTelData(telDataParams);
        perf('4. getTelData (telemetry service)');

        let infraTypeRes: any = await this.infraDataSource.execute(`select * from "InfraType" where infra_type_id = $1`, [response?.infraTypeId]);
        perf('5. InfraType query');
        let uplinkPorts = [] as any;
        let uplinkData = infraTypeRes?.[0]?.ports?.Uplink as any;
        uplinkData?.map((port: any) => {
            uplinkPorts.push(port.portNumber)
        })

        var data = {} as any;
        var tipResponse = portStats;
        var finalResponse = {
            EthernetStatus: {},
            devices: {},
            downstream: {}
        } as any;
        var lldp = {} as any;
        var load = {} as any;

        if (tipResponse) {
            if (tipResponse["linkState"]) {
                if (tipResponse["linkState"].upstream) {
                    for (let key in tipResponse["linkState"].upstream) {

                        data[key] = {} as any;
                        data[key]['key'] = key;

                        let connectedStatus =
                            tipResponse["linkState"].upstream[key].carrier;

                        if (connectedStatus) {

                            //if (columns?.includes('Status') || filter == 'Connected') {
                            data[key]['status'] = "Connected"
                            //}

                            //if (columns?.includes('Speed')) {
                            data[key]['speed'] = tipResponse["linkState"].upstream[key].speed,
                                data[key]['duplex'] = tipResponse["linkState"].upstream[key].duplex
                            //}
                        } else {
                            //if (columns?.includes('Status') || filter == 'Connected') {
                            data[key]['status'] = "Disconnected"
                            //}
                            //if (columns?.includes('Speed')) {
                            data[key]['speed'] = null;
                            data[key]['duplex'] = null;
                            //}
                        }

                        if (tipResponse["linkState"].upstream[key]["transceiver-info"]) {
                            let sfpData = tipResponse["linkState"].upstream[key]["transceiver-info"];
                            if (sfpData != undefined) {
                                data[key]['vendorName'] = sfpData["vendor-name"] || '';
                                data[key]['partNumber'] = sfpData["part-number"] || 0;
                                data[key]['temperature'] = sfpData["temperature"] ? parseFloat(parseFloat(sfpData["temperature"]).toFixed(2)) : 0;
                                data[key]['rxPower'] = sfpData["rx-optical-power"] ? parseFloat(parseFloat(sfpData["rx-optical-power"]).toFixed(2)) : 0;
                                data[key]['txPower'] = sfpData["tx-optical-power"] ? parseFloat(parseFloat(sfpData["tx-optical-power"]).toFixed(2)) : 0;
                            }
                        }

                        const portConfigData = portsConfig[key];
                        data[key]['name'] = portConfigData?.name || null;
                        data[key]['portNumber'] = parseInt(key.split('Ethernet')[1]) + 1;

                        if (columns?.includes('Notes')) {
                            data[key]['notes'] = portConfigData?.notes || null;
                        }

                        if (columns?.includes('Native VLAN')) {
                            if (response.vstack) {
                                // For vstack: Use vlan if it has a value and is not inherit/0/undefined/null, otherwise use vlanProfileValue
                                const vlanValue = portConfigData?.vlan;
                                const vlanProfileValue = portConfigData?.vlanProfileValue;

                                data[key]['nativeVLAN'] = null;
                                
                                if (vlanValue && vlanValue !== 'inherit' && vlanValue !== 0) {
                                    data[key]['nativeVLAN'] = vlanValue;
                                } else if (vlanProfileValue && vlanProfileValue !== 0) {
                                    data[key]['nativeVLAN'] = vlanProfileValue;
                                }
                            }
                            else{
                                // For non-vstack: Handle legacy structure
                                data[key]['nativeVLAN'] = null;
                                if (portConfigData.vlan == undefined || portConfigData.vlan['inherit'] == true) {
                                    if (portConfigData.vlanProfileValue) {
                                        data[key]['nativeVLAN'] = portConfigData.vlanProfileValue['untaggedVlan'] || null;
                                    }
                                } else if (portConfigData.vlan['inherit'] == undefined || portConfigData.vlan['inherit'] == false) {
                                    data[key]['nativeVLAN'] = portConfigData.vlan['untaggedVlan'] || null;
                                }
                            }
                        }

                        if (columns?.includes('Trunk VLAN')) {
                            if (response.vstack) {
                                const taggedVlans = portConfigData?.taggedVlans;
                                const taggedVlanProfileValue = portConfigData?.taggedVlanProfileValue;
                                
                                data[key]['trunkVLAN'] = null;
                                if (taggedVlans && taggedVlans !== 'inherit' && Array.isArray(taggedVlans) && taggedVlans.length > 0) {
                                    data[key]['trunkVLAN'] = expandVlanRanges(taggedVlans);
                                } else if (taggedVlanProfileValue && Array.isArray(taggedVlanProfileValue) && taggedVlanProfileValue.length > 0) {
                                    data[key]['trunkVLAN'] = expandVlanRanges(taggedVlanProfileValue);
                                }
                            }
                            else {
                                data[key]['trunkVLAN'] = null;
                                if (portConfigData.vlan == undefined || portConfigData.vlan['inherit'] == true) {
                                    if (portConfigData.vlanProfileValue && portConfigData.vlanProfileValue['mode'] == 'Trunk') {
                                        data[key]['trunkVLAN'] = portConfigData.vlanProfileValue['taggedVlans'] || null;
                                    }
                                } else if (portConfigData.vlan['inherit'] == undefined || portConfigData.vlan['inherit'] == false) {
                                    if (portConfigData.vlan['mode'] == 'Trunk') {
                                        data[key]['trunkVLAN'] = portConfigData.vlan['taggedVlans'] || null;
                                    }
                                }
                            }
                        }

                        const portData = portStats?.portsData?.find((item: any) => item.port === key.toLowerCase())
                        // console.log("portData", portData)
                        data[key]['isUplinkPort'] = portData?.isUplinkPort || false;

                        if (columns?.includes('PoE') || filter == 'POE') { data[key]['poe'] = portData?.PoE != undefined ? parseFloat(parseFloat(portData?.PoE).toFixed(2)) : null }
                        if (columns?.includes('TxTraffic')) { data[key]['txTraffic'] = portData?.txTraffic != undefined ? parseInt(portData?.txTraffic) : null }
                        if (columns?.includes('RxTraffic')) { data[key]['rxTraffic'] = portData?.rxTraffic != undefined ? parseInt(portData?.rxTraffic) : null }
                        if (columns?.includes('TxDrops') || filter == 'Errors') { data[key]['txDropped'] = portData?.txDropped != undefined ? parseInt(portData?.txDropped) : null }
                        if (columns?.includes('RxDrops') || filter == 'Errors') { data[key]['rxDropped'] = portData?.rxDropped != undefined ? parseInt(portData?.rxDropped) : null }
                        if (columns?.includes('TxError') || filter == 'Errors') { data[key]['txError'] = portData?.txError != undefined ? parseInt(portData?.txError) : null }
                        if (columns?.includes('RxError') || filter == 'Errors') { data[key]['rxError'] = portData?.rxError != undefined ? parseInt(portData?.rxError) : null }
                        if (columns?.includes('TxPackets')) { data[key]['txPackets'] = portData?.txPackets != undefined ? parseInt(portData?.txPackets) : null }
                        if (columns?.includes('RxPackets')) { data[key]['rxPackets'] = portData?.rxPackets != undefined ? parseInt(portData?.rxPackets) : null }
                        if (columns?.includes('TxRate')) { data[key]['txRate'] = portData?.txRate != undefined ? portData?.txRate : null }
                        if (columns?.includes('RxRate')) { data[key]['rxRate'] = portData?.rxRate != undefined ? portData?.rxRate : null }
                        if (columns?.includes('Traffic')) { data[key]['traffic'] = portData?.traffic != undefined ? portData?.traffic : null }
                        if (columns?.includes('Errors')) { data[key]['errors'] = portData?.errors != undefined ? portData?.errors : null }
                        if (columns?.includes('LoopDetection')) { data[key]['loopDetection'] = portData?.loopDetection != undefined ? portData?.loopDetection : null }
                        if (columns?.includes('Connected To')) { data[key]['connectedTo'] = portData?.connectedTo ?? null }
                    }
                }
            }

            if (tipResponse["lldpPeers"]) {
                if (tipResponse["lldpPeers"].upstream) {
                    for (let key in tipResponse["lldpPeers"].upstream) {
                        load[key] = tipResponse["lldpPeers"].upstream[key];
                    }
                }
            }

            if (tipResponse["lldpPeers"]) {
                if (tipResponse["lldpPeers"].downstream) {
                    for (let key in tipResponse["lldpPeers"].downstream) {
                        lldp[key] = tipResponse["lldpPeers"].downstream[key];
                    }
                }
            }

            if (tipResponse["publicIP"]) {
                finalResponse.publicIp = tipResponse["publicIP"];
            } else {
                finalResponse.publicIp = "Unavailable";
            }

            // Inline helper to reset port stats
            const resetPortStats = (data: any, key: string, columns: string[]) => {
                columns = columns.map(col => col.trim());
                if (columns?.includes('TxPackets')) { data[key]['txPackets'] = 0 }
                if (columns?.includes('RxPackets')) { data[key]['rxPackets'] = 0 }
                if (columns?.includes('TxRate')) { data[key]['txRate'] = 0 }
                if (columns?.includes('RxRate')) { data[key]['rxRate'] = 0 }
                if (columns?.includes('TxTraffic')) { data[key]['txTraffic'] = 0 }
                if (columns?.includes('RxTraffic')) { data[key]['rxTraffic'] = 0 }
                if (columns?.includes('TxDrops')) { data[key]['txDropped'] = 0 }
                if (columns?.includes('RxDrops')) { data[key]['rxDropped'] = 0 }
                if (columns?.includes('TxError')) { data[key]['txError'] = 0 }
                if (columns?.includes('RxError')) { data[key]['rxError'] = 0 }
                // if (columns?.includes('PoE')) { data[key]['poe'] = 0 }
                if (columns?.includes('Traffic')) { data[key]['traffic'] = [] }
                if (columns?.includes('Errors')) { data[key]['errors'] = [] }
                if (columns?.includes('LoopDetection')) { data[key]['loopDetection'] = {} }
            };

            let conf: any = response?.configuration;

            if (conf?.ethernet) {
                conf.ethernet.map((eth: any) => {
                    let obj = {
                        name: eth["select-ports"][0],
                        status: eth.enabled,
                        speed: eth.speed ? eth.speed : "Auto",
                        duplex: eth.duplex ? eth.duplex : "Auto",
                    };

                    for (let key in data) {
                        if (obj.name == key) {
                            if (obj.status == false) {
                                data[key].status = "Blocked";
                                resetPortStats(data, key, columns.split(','));
                            } else if (data[key].status == "Disconnected") {
                                data[key].status = "Disconnected";
                                resetPortStats(data, key, columns.split(','));
                            } else if (obj.speed == "Auto") {
                                if (
                                    data[key].status == "Connected" &&
                                    (data[key].speed < compareSpeedDuplex.speed ||
                                        data[key].duplex != compareSpeedDuplex.duplex)
                                    && !uplinkPorts?.includes(data[key].portNumber)
                                ) {
                                    data[key].status = "Warning";
                                    let speedValue = `${compareSpeedDuplex.speed / 1000} Gbps`
                                    if (compareSpeedDuplex.speed < 1000) {
                                        speedValue = `${compareSpeedDuplex.speed} Mbps`
                                    }
                                    if (data[key].speed < compareSpeedDuplex.speed && data[key].duplex != compareSpeedDuplex.duplex) {
                                        data[key]['warningReason'] = `Operational speed is less than ${speedValue} and duplex is not ${compareSpeedDuplex.duplex}`
                                    } else if (data[key].speed < compareSpeedDuplex.speed) {
                                        data[key]['warningReason'] = `Operational speed is less than ${speedValue}`
                                    } else if (data[key].duplex != compareSpeedDuplex.duplex) {
                                        data[key]['warningReason'] = `Operational duplex is not ${compareSpeedDuplex.duplex}`
                                    }
                                } else {
                                    data[key].status = "Connected";
                                }
                            } else if (
                                data[key].status == "Connected" &&
                                (data[key].speed < obj.speed ||
                                    data[key].duplex != obj.duplex)
                                && !uplinkPorts?.includes(data[key].portNumber)
                            ) {
                                data[key].status = "Warning";
                                let speedValue = `${obj.speed / 1000} Gbps`
                                if (obj.speed < 1000) {
                                    speedValue = `${obj.speed} Mbps`
                                }
                                if (data[key].speed < obj.speed && data[key].duplex != obj.duplex) {
                                    data[key]['warningReason'] = `Operational speed is less than ${speedValue} and duplex is not ${obj.duplex}`
                                } else if (data[key].speed < obj.speed) {
                                    data[key]['warningReason'] = `Operational speed is less than ${speedValue}`
                                } else if (data[key].duplex != obj.duplex) {
                                    data[key]['warningReason'] = `Operational duplex is not ${obj.duplex}`
                                }
                            } else {
                                data[key].status = "Connected";
                            }

                            // if (!interval && data[key].status == "Disconnected") {
                            //     data[key].poe = 0;
                            // }

                            if(data[key].poe == null){
                                data[key].poe = 0;
                            }
                        }
                    }
                });
            }

            finalResponse.EthernetStatus = data;
            finalResponse.devices = load;
            finalResponse.downstream = lldp;

            if (filter != 'All') {
                finalResponse.EthernetStatus = Object.fromEntries(
                    Object.entries(finalResponse.EthernetStatus).filter(([key, value]) => {
                        const port = value as any;
                        if (filter == 'Connected') return port.status === "Connected"
                        if (filter == 'POE') return port.poe > 0
                        if (filter == 'Errors') return (port.txError > 0 || port.rxError > 0 || port.txDropped > 0 || port.rxDropped > 0)
                    }
                    )
                );
            }

            if (search) {
                const isNumericSearch = /^\d+$/.test(search);
                const searchNumber = parseInt(search, 10);

                const sortedEntries = Object.entries(finalResponse.EthernetStatus).sort(([keyA, valueA], [keyB, valueB]) => {
                    const numA = (valueA as any).portNumber;
                    const numB = (valueB as any).portNumber;
                    return numA - numB;
                });

                let foundNext = false;
                finalResponse.EthernetStatus = Object.fromEntries(
                    sortedEntries.filter(([key, value]) => {
                        const portName = (value as any).name?.toLowerCase();
                        const portNumber = (value as any).portNumber;

                        if (isNumericSearch) {
                            if (portName && portName.includes(search)) {
                                return true;
                            }

                            if (portNumber !== null) {
                                if (portNumber === searchNumber || (!foundNext && portNumber > searchNumber)) {
                                    foundNext = true;
                                    return true;
                                }
                            }

                            return false;
                        } else {
                            return portName?.includes(search?.toLowerCase());
                        }
                    })
                );
            }

            finalResponse.EthernetStatus = this.switchConfigService.sortEthernetStatus(orderBy, order, finalResponse.EthernetStatus);

            let index = 0;
            Object.entries(finalResponse.EthernetStatus).forEach(([key, value]) => {
                (value as any)['index'] = index;
                index++;
            });

            perf('6. port data processing + filtering + sorting');

            if (getCount == true) {
                var count = {
                    "All": Object.keys(data)?.length ? Object.keys(data)?.length : 0,
                    "Connected": 0,
                    "POE": 0,
                    "Errors": 0
                }

                Object.entries(data).forEach(([key, value]) => {
                    const port = value as any;
                    if (port.status === "Connected") count.Connected++;
                    if (port.poe > 0) count.POE++;
                    if (port.txError > 0 || port.rxError > 0 || port.txDropped > 0 || port.rxDropped > 0) count.Errors++;
                });

                finalResponse.count = count;
            }
        }
        perf('7. TOTAL getSwitchStatisticsData complete');
        return finalResponse;
    } catch (error: any) {
      this.error(`getSwitchStatisticsData: Error: `, error);
      Util.throwInternalError(error);
      throw error;
    }
  }

  async getAPStatisticsData(params: any): Promise<any> {
    try {
        let { id, columns, filter, interval, search = '', orderBy = 'Port', order = 'ASC', getCount = false, identId = 'system', validationRequired = false } = params;
        const responseArray = await this.infraDataSource.execute(
            `select 
                i.infra_item_id as "infraItemId", 
                i.infra_type_id as "infraTypeId", 
                i.infra_category as "infraCategory",
                i.mac_address as "macAddress" ,
                i.org_id as "orgId",
                i.venue_id as "venueId",
                i.configuration,
                i.ap_profile_id as "apProfileId",
                v.vstack
            from "Infrastructure" i
            join "Venue" v on (v.venue_id = i.venue_id)
            where i.infra_item_id = $1 and i.is_active = true and i.enabled = true and i.status != 'PENDING'`, [id]);

        const response = responseArray && responseArray.length > 0 ? responseArray[0] : null;

        this.debug(`infraRepo findOne response: ${JSON.stringify(response)}`);

        if (!response) {
            this.error(`Error: ${ErrorMessage.INFRASTRUCTURE_NOT_FOUND}`);

            Util.throwCustomError(
                404,
                ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
                ErrorCode.INFRASTRUCTURE_NOT_FOUND
            );
        }

        if (!response?.macAddress) {
            this.error(`Error: Shell Infrastructure ${id} found`);
            Util.throwCustomError(
                404,
                ErrorMessage.SHELL_STATISTICS,
                ErrorCode.SHELL_STATISTICS
            );
        }

        const apTypes = await this.infraModelCache.getInfraTypes(CATEGORY_AP);

        if (!apTypes.includes(response?.infraTypeId!)) {
            this.error(
                `infraItemId: ${id} Error: ${ErrorMessage.AP_OPERATION}`
            );

            Util.throwCustomError(
                403,
                ErrorMessage.AP_OPERATION,
                ErrorCode.AP_OPERATION
            );
        }

        const infraTypeCheck = await this.infraModelCache.get(response?.infraTypeId || 0);

        if (!infraTypeCheck) {
            this.error(`Error: ${ErrorMessage.INFRATYPE_NOT_FOUND}`);
            Util.throwCustomError(
                404,
                ErrorMessage.INFRATYPE_NOT_FOUND,
                ErrorCode.INFRATYPE_NOT_FOUND
            );
        }

        if (validationRequired) {
            const validateOrg = await this.orgUtil.verifyParent(response?.orgId!);
            this.debug(`ValidateOrg result: ${validateOrg}`);

            if (!validateOrg) {
                this.error(`Error: ${ErrorMessage.INVALID_ORGANIZATION}`);
                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_ORGANIZATION,
                    ErrorCode.INVALID_ORGANIZATION
                );
            }

            this.orgUtil.verifyVenueLevel({
                venueId: response?.venueId,
                sessionId: response?.orgId,
            });
        }

        let portsConfig = [];
        if (response?.vstack) {

            const mapInheritValue = (obj: any) => {
                let inheritValue = {} as any;
                for (const key in obj) {
                    inheritValue[key + 'InheritValue'] = obj[key];
                }
                return inheritValue;
            }

            const wiredPortList = await this.infraDataSource.execute(`
                with res as (
                    select 
                        wp.*,
                        coalesce(wpn.network_id, vpn.network_id) as network_id
                    from "WiredPorts" wp
                    left join "WiredPortNetworkMapping" wpn 
                        on (wp.infra_item_id = wpn.infra_item_id and wp.port_id = wpn.port_id)
                    left join lateral (select network_id from "VenueNetworkPortMapping" where venue_id = $2 and infra_type_id = $3 and port_id = wp.port_id limit 1) vpn on (wpn.network_id is null)
                    where wp.infra_item_id = $1
                )
                select 
                    res.infra_item_id as "infraItemId", 
                    res.port_id as "portId", res.port_config as "portConfig", 
                    res.port_name as "portName", res.notes as "notes",
                    coalesce(configuration -> 'wired' -> 'settings' -> 'link', '{}'::json) as link
                from res
                left join "Network" net on (res.network_id is not null and res.network_id = net.network_id)
                order by port_id asc
            `, [id, response?.venueId, response?.infraTypeId]);

            const ports = wiredPortList.map((p: any) => {
                return {
                    portId: p.portId,
                    portName: p.portName,
                    portConfig: {
                        ...p.portConfig,
                        ...mapInheritValue({
                            speed: p.link?.speed,
                            duplex: p.link?.duplex,
                            status: p.link?.enabled
                        })},
                    notes: p.notes ?? null
                }
            })
            
            const { mapIdtoName, mapIdtoModifiedName } = this.switchConfigService.getPortMapping(wiredPortList, response?.infraCategory!);
            if (wiredPortList.length > 0) {
                portsConfig = ports.map((p: any) => {
                    const key = mapIdtoName[p.portId];
                    return {
                        name: key,
                        modifiedName: mapIdtoModifiedName[p.portId],
                        ...p.portConfig,
                        notes: p.notes ?? null
                    };
                });
            }
            
        } else {

            let profileRes: any = await this.infraDataSource.execute(`select * from "Profile" where "profile_id" = $1`, [response?.apProfileId]);
            profileRes = profileRes && profileRes.length > 0 ? profileRes[0] : null;

            if (profileRes == null) {
                this.error(`profileId: ${response?.apProfileId} Error: No Profile ${response?.apProfileId} found`);
                Util.throwCustomError(
                    404,
                    ErrorMessage.PROFILE_NOT_FOUND,
                    ErrorCode.PROFILE_NOT_FOUND
                );
            }

            const wiredPortList = await this.infraDataSource.execute(`
                select 
                    infra_item_id as "infraItemId", 
                    port_id as "portId", 
                    port_config as "portConfig", 
                    port_name as "portName", notes as "notes" 
                from "WiredPorts" where infra_item_id = $1 order by port_id asc`, [id]);

            let tempInheritConfiguration = {} as any;
            const { mapNametoId, mapIdtoName, mapIdtoModifiedName } = this.switchConfigService.getPortMapping(wiredPortList, response?.infraCategory!);

            if (wiredPortList.length > 0) {
                tempInheritConfiguration.Ports = wiredPortList.map((p: any) => {
                    return {
                        name: mapIdtoName[p.portId],
                        modifiedName: mapIdtoModifiedName[p.portId],
                        ...p.portConfig,
                    };
                });
            }

            const portNotesMap: Record<number, string> = {};
            wiredPortList.forEach((p: any) => {
                if (p.notes) portNotesMap[p.portId] = p.notes;
            });

            const mergedConfig = await this.apConfigService.mergeAPProfile(
                tempInheritConfiguration,
                profileRes?.profile_configuration.apProfile.InfraModels[response?.infraTypeId!],
                "InheritValue",
                identId
            );

            portsConfig = mergedConfig?.Ports?.map((p: any) => {
                const portId = mapNametoId[p.name];
                return {
                    ...p,
                    notes: portNotesMap?.[portId] ?? null
                };
            });
        }

        const telDataParams = {
            macAddress: response?.macAddress!,
            orgId: response?.orgId!,
            columns: columns,
            ...(interval && { interval }),
        };

        const portStats = await this.telDataService.getTelData(telDataParams);
        this.info(`Port statistics response for AP: ${JSON.stringify(portStats)}`);

        var tipResponse = portStats;
        var uplinkPort = {} as any;
        var downlinkPort = {} as any;
        var lldpInformation = {} as any;
        var lldpWanInfo = {} as any;
        var lldpLanInfo = {} as any;
        let maxSpeed = 0;
        let upLinkMaxSpeed = 0;

        if (infraTypeCheck?.ports["LAN"].length > 0) {
            maxSpeed = infraTypeCheck?.ports["LAN"][0]["Speed"];
        }

        if (infraTypeCheck?.ports["Uplink"].length > 0) {
            upLinkMaxSpeed = infraTypeCheck?.ports["Uplink"][0]["Speed"];
        }

        if (tipResponse) {
            if (tipResponse["linkState"]) {
                if (
                    tipResponse["linkState"].upstream &&
                    infraTypeCheck?.ports["Uplink"].length > 0
                ) {
                    for (let key in tipResponse["linkState"].upstream) {
                        let connectedStatus = tipResponse["linkState"].upstream[key].carrier;

                        if (connectedStatus) {
                            uplinkPort[key] = {
                                status: "Connected",
                                speed: tipResponse["linkState"].upstream[key].speed,
                                duplex: tipResponse["linkState"].upstream[key].duplex,
                            };
                        } else {
                            uplinkPort[key] = {
                                status: "Disconnected",
                            };
                        }

                        if (columns?.includes('Native VLAN')) {
                            uplinkPort[key]['nativeVLAN'] = null
                            // For uplink-port we don't have native VLAN information.
                        }

                        if (columns?.includes('Trunk VLAN')) {
                            uplinkPort[key]['trunkVLAN'] = null
                            // For uplink-port we don't have trunk VLAN information.
                        }

                        if (columns?.includes('Notes')) {
                            uplinkPort[key]['notes'] = null;
                        }

                        const portData = portStats?.portsData?.find((item: any) => item.port.toLowerCase() === key.toLowerCase())

                        if (columns?.includes('TxTraffic')) { uplinkPort[key]['txTraffic'] = portData?.txTraffic != undefined ? parseInt(portData?.txTraffic) : null }
                        if (columns?.includes('RxTraffic')) { uplinkPort[key]['rxTraffic'] = portData?.rxTraffic != undefined ? parseInt(portData?.rxTraffic) : null }
                        if (columns?.includes('TxDrops') || filter == 'Errors') { uplinkPort[key]['txDropped'] = portData?.txDropped != undefined ? parseInt(portData?.txDropped) : null }
                        if (columns?.includes('RxDrops') || filter == 'Errors') { uplinkPort[key]['rxDropped'] = portData?.rxDropped != undefined ? parseInt(portData?.rxDropped) : null }
                        if (columns?.includes('TxError') || filter == 'Errors') { uplinkPort[key]['txError'] = portData?.txError != undefined ? parseInt(portData?.txError) : null }
                        if (columns?.includes('RxError') || filter == 'Errors') { uplinkPort[key]['rxError'] = portData?.rxError != undefined ? parseInt(portData?.rxError) : null }
                        if (columns?.includes('TxPackets')) { uplinkPort[key]['txPackets'] = portData?.txPackets != undefined ? parseInt(portData?.txPackets) : null }
                        if (columns?.includes('RxPackets')) { uplinkPort[key]['rxPackets'] = portData?.rxPackets != undefined ? parseInt(portData?.rxPackets) : null }
                        if (columns?.includes('TxRate')) { uplinkPort[key]['txRate'] = portData?.txRate != undefined ? portData?.txRate : null }
                        if (columns?.includes('RxRate')) { uplinkPort[key]['rxRate'] = portData?.rxRate != undefined ? portData?.rxRate : null }
                        if (columns?.includes('Traffic')) { uplinkPort[key]['traffic'] = portData?.traffic != undefined ? portData?.traffic : null }
                        if (columns?.includes('Errors')) { uplinkPort[key]['errors'] = portData?.errors != undefined ? portData?.errors : null }
                        if (columns?.includes('Connected To')) { uplinkPort[key]['connectedTo'] = portData?.connectedTo ?? null }

                    }
                }

                if (
                    tipResponse["linkState"].downstream &&
                    infraTypeCheck?.ports["LAN"].length > 0
                ) {
                    for (let key in tipResponse["linkState"].downstream) {
                        let connectedStatus = tipResponse["linkState"].downstream[key].carrier;

                        if (connectedStatus) {
                            downlinkPort[key] = {
                                status: "Connected",
                                speed: tipResponse["linkState"].downstream[key].speed,
                                duplex: tipResponse["linkState"].downstream[key].duplex,
                            };
                        } else {
                            downlinkPort[key] = {
                                status: "Disconnected",
                            };
                        }

                        const portCfg = portsConfig.find((p: { name: string }) => p.name === key);
                        downlinkPort[key]['name'] = portCfg?.name || null;
                        downlinkPort[key]['portNumber'] = parseInt(key.split('LAN')[1]);

                        if (columns?.includes('Notes')) {
                        downlinkPort[key]['notes'] = portCfg?.notes ?? null;
                        }

                        if (columns?.includes('Native VLAN')) {
                            downlinkPort[key]['nativeVLAN'] = null
                            if (portCfg != undefined) {
                                if (portCfg?.vlan == 'inherit') {
                                    if (portCfg?.vlanInheritValue) {
                                        downlinkPort[key]['nativeVLAN'] = portCfg?.vlanInheritValue || null;
                                    }
                                } else if (portCfg?.vlan != 'inherit') {
                                    downlinkPort[key]['nativeVLAN'] = portCfg?.vlan || null;
                                }
                            }
                        }

                        if (columns?.includes('Trunk VLAN')) {
                            downlinkPort[key]['trunkVLAN'] = null
                            if (portCfg != undefined) {
                                if (portCfg?.vlan == 'inherit') {
                                    if (portCfg?.taggedVlansInheritValue) {
                                        downlinkPort[key]['trunkVLAN'] = portCfg?.taggedVlansInheritValue || null;
                                    }
                                } else if (portCfg?.vlan != 'inherit') {
                                    downlinkPort[key]['trunkVLAN'] = portCfg?.taggedVlans || null;
                                }
                            }
                        }

                        const portData = portStats?.portsData?.find((item: any) => item.port.toLowerCase() === key.toLowerCase())

                        if (columns?.includes('TxTraffic')) { downlinkPort[key]['txTraffic'] = portData?.txTraffic != undefined ? parseInt(portData?.txTraffic) : null }
                        if (columns?.includes('RxTraffic')) { downlinkPort[key]['rxTraffic'] = portData?.rxTraffic != undefined ? parseInt(portData?.rxTraffic) : null }
                        if (columns?.includes('TxDrops') || filter == 'Errors') { downlinkPort[key]['txDropped'] = portData?.txDropped != undefined ? parseInt(portData?.txDropped) : null }
                        if (columns?.includes('RxDrops') || filter == 'Errors') { downlinkPort[key]['rxDropped'] = portData?.rxDropped != undefined ? parseInt(portData?.rxDropped) : null }
                        if (columns?.includes('TxError') || filter == 'Errors') { downlinkPort[key]['txError'] = portData?.txError != undefined ? parseInt(portData?.txError) : null }
                        if (columns?.includes('RxError') || filter == 'Errors') { downlinkPort[key]['rxError'] = portData?.rxError != undefined ? parseInt(portData?.rxError) : null }
                        if (columns?.includes('TxPackets')) { downlinkPort[key]['txPackets'] = portData?.txPackets != undefined ? parseInt(portData?.txPackets) : null }
                        if (columns?.includes('RxPackets')) { downlinkPort[key]['rxPackets'] = portData?.rxPackets != undefined ? parseInt(portData?.rxPackets) : null }
                        if (columns?.includes('TxRate')) { downlinkPort[key]['txRate'] = portData?.txRate != undefined ? portData?.txRate : null }
                        if (columns?.includes('RxRate')) { downlinkPort[key]['rxRate'] = portData?.rxRate != undefined ? portData?.rxRate : null }
                        if (columns?.includes('Traffic')) { downlinkPort[key]['traffic'] = portData?.traffic != undefined ? portData?.traffic : null }
                        if (columns?.includes('Errors')) { downlinkPort[key]['errors'] = portData?.errors != undefined ? portData?.errors : null }
                        if (columns?.includes('Connected To')) { downlinkPort[key]['connectedTo'] = portData?.connectedTo ?? null }
                    }
                }
            }

            if (tipResponse["lldpPeers"]) {
                if (tipResponse["lldpPeers"].upstream) {
                    for (let key in tipResponse["lldpPeers"].upstream) {
                        lldpWanInfo[key] = tipResponse["lldpPeers"].upstream[key];
                    }
                } 
                    
                if (tipResponse["lldpPeers"]?.downstream) {
                    for (let key in tipResponse["lldpPeers"]?.downstream) {
                        lldpLanInfo[key] = tipResponse["lldpPeers"]?.downstream[key];
                    }
                }
            }
        }

        let conf: any = response?.configuration;
        if (Object.keys(downlinkPort).length === 1 && Object.keys(downlinkPort)[0] === "LAN1") {
            downlinkPort["LAN"] = downlinkPort["LAN1"];
            delete downlinkPort["LAN1"];
        }

        const resetPortStats = (data: any, key: string, columns: string[]) => {
            columns = columns.map(col => col.trim());
            if (columns?.includes('TxPackets')) { data[key]['txPackets'] = 0 }
            if (columns?.includes('RxPackets')) { data[key]['rxPackets'] = 0 }
            if (columns?.includes('TxRate')) { data[key]['txRate'] = 0 }
            if (columns?.includes('RxRate')) { data[key]['rxRate'] = 0 }
            if (columns?.includes('TxTraffic')) { data[key]['txTraffic'] = 0 }
            if (columns?.includes('RxTraffic')) { data[key]['rxTraffic'] = 0 }
            if (columns?.includes('TxDrops')) { data[key]['txDropped'] = 0 }
            if (columns?.includes('RxDrops')) { data[key]['rxDropped'] = 0 }
            if (columns?.includes('TxError')) { data[key]['txError'] = 0 }
            if (columns?.includes('RxError')) { data[key]['rxError'] = 0 }
            if (columns?.includes('Traffic')) { data[key]['traffic'] = [] }
            if (columns?.includes('Errors')) { data[key]['errors'] = [] }
        };

        if (conf?.ethernet) {
            conf.ethernet.map((eth: any) => {
                let obj = {
                    name: eth["select-ports"][0],
                    status: eth.enabled,
                    speed: eth.speed ? eth.speed : "Auto",
                    duplex: eth.duplex ? eth.duplex : "Auto",
                };

                for (let key in downlinkPort) {
                    if (obj.name == key || (obj.name == "LAN1" && key == "LAN")) {
                        if (obj.status == false) {
                            downlinkPort[key].status = "Blocked";
                            resetPortStats(downlinkPort, key, columns.split(','));
                        } else if (downlinkPort[key].status == "Disconnected") {
                            downlinkPort[key].status = "Disconnected";
                            resetPortStats(downlinkPort, key, columns.split(','));
                        } else if (obj.speed == "Auto") {
                            if (
                                downlinkPort[key].status == "Connected" &&
                                (downlinkPort[key].speed < compareSpeedDuplex.speed ||
                                    downlinkPort[key].duplex != compareSpeedDuplex.duplex)
                            ) {
                                downlinkPort[key].status = "Warning";
                            } else {
                                downlinkPort[key].status = "Connected";
                            }
                        } else if (
                            downlinkPort[key].status == "Connected" &&
                            (downlinkPort[key].speed < obj.speed ||
                                downlinkPort[key].duplex != obj.duplex)
                        ) {
                            downlinkPort[key].status = "Warning";
                        } else {
                            downlinkPort[key].status = "Connected";
                        }
                    }
                }
            });
        }

        if (conf?.services != undefined) {
            if (conf?.services?.lldp != undefined) {
                lldpInformation = conf?.services?.lldp;
            }
        }

        for (let key in uplinkPort) {
            if (
                uplinkPort[key].status == "Connected" &&
                (uplinkPort[key].speed < compareSpeedDuplex.speed ||
                    uplinkPort[key].duplex != compareSpeedDuplex.duplex)
            ) {
                uplinkPort[key].status = "Warning";
            }
        }

        type FinalResponseType = {
            uplinkPort: any;
            downlinkPort: any;
            lldpInformation: any;
            lldpWanInfo: any;
            lldpLanInfo: any;
            count?: {
                All: number;
                Connected: number;
                Errors: number;
            };
        };

        const finalResponse: FinalResponseType = { uplinkPort, downlinkPort, lldpInformation, lldpWanInfo, lldpLanInfo };

        if (filter != 'All') {
            finalResponse.uplinkPort = Object.fromEntries(
                Object.entries(uplinkPort).filter(([key, value]) => {
                    const port = value as any;
                    if (filter == 'Connected') return port.status === "Connected"
                    if (filter == 'Errors') return (port.txError > 0 || port.rxError > 0 || port.txDropped > 0 || port.rxDropped > 0)
                })
            );

            finalResponse.downlinkPort = Object.fromEntries(
                Object.entries(downlinkPort).filter(([key, value]) => {
                    const port = value as any;
                    if (filter == 'Connected') return port.status === "Connected"
                    if (filter == 'Errors') return (port.txError > 0 || port.rxError > 0 || port.txDropped > 0 || port.rxDropped > 0)
                })
            );
        }

        if (search) {
            const isNumericSearch = /^\d+$/.test(search);
            const searchNumber = parseInt(search, 10);

            const sortedUplinkEntries = Object.entries(finalResponse.uplinkPort).sort(([keyA, valueA], [keyB, valueB]) => {
                const numA = (valueA as any).portNumber;
                const numB = (valueB as any).portNumber;
                return numA - numB;
            });

            let foundNext = false;
            finalResponse.uplinkPort = Object.fromEntries(
                sortedUplinkEntries.filter(([key, value]) => {
                    const portName = key.toLowerCase();
                    const portNumber = (value as any).portNumber;

                    if (isNumericSearch) {
                        if (portName && portName.includes(search!)) {
                            return true;
                        }

                        if (portNumber != null) {
                            if (portNumber === searchNumber || (!foundNext && portNumber > searchNumber)) {
                                foundNext = true;
                                return true;
                            }
                        }

                        return false;
                    }
                    if('uplink (poe)'.includes(search?.toLowerCase())) return true;
                    return portName?.includes(search?.toLowerCase()!);
                })
            );

            const sortedDownlinkEntries = Object.entries(finalResponse.downlinkPort).sort(([keyA, valueA], [keyB, valueB]) => {
                const numA = (valueA as any).portNumber;
                const numB = (valueB as any).portNumber;
                return numA - numB;
            });

            let _foundNext = false;

            finalResponse.downlinkPort = Object.fromEntries(
                sortedDownlinkEntries.filter(([key, value]) => {
                    const portName = (value as any).name?.toLowerCase();
                    const portNumber = (value as any).portNumber;

                    if (isNumericSearch) {
                        // if (portName && portName.includes(search)) {
                        //     return true;
                        // }

                        if (portNumber != null) {
                            if (portNumber === searchNumber || (!_foundNext && portNumber > searchNumber)) {
                                _foundNext = true;
                                return true;
                            }
                        }
                        return false;
                    }
                    return portName?.includes(search?.toLowerCase());
                })
            );
        }

        finalResponse.downlinkPort = this.switchConfigService.sortEthernetStatus(orderBy, order, finalResponse.downlinkPort);

        if (getCount == true) {
            const uplink_count = Object.keys(uplinkPort)?.length ? Object.keys(uplinkPort)?.length : 0
            const downlink_count = Object.keys(downlinkPort)?.length ? Object.keys(downlinkPort)?.length : 0

            var count = {
                "All": uplink_count + downlink_count,
                "Connected": 0,
                "Errors": 0
            }

            for (let key in uplinkPort) {
                const port = uplinkPort[key] as any;
                if (port.status === "Connected") count.Connected += 1
                if (port.txError > 0 || port.rxError > 0 || port.txDropped > 0 || port.rxDropped > 0) count.Errors += 1
            }

            for (let key in downlinkPort) {
                const port = downlinkPort[key] as any;
                if (port.status === "Connected") count.Connected += 1
                if (port.txError > 0 || port.rxError > 0 || port.txDropped > 0 || port.rxDropped > 0) count.Errors += 1
            }
            finalResponse.count = count
        }

        return finalResponse
    }
    catch (error: any) {
        this.error(`getAPStatisticsData: Error: `, error);
        Util.throwInternalError(error);
        throw error;
    }
  }
}