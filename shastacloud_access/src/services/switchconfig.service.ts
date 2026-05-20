import { BindingScope, inject, injectable } from "@loopback/core";
import { Request, RestBindings } from "@loopback/rest";
import _ from "lodash";
import {
  sortPortMapping
} from "../constants";
import { BaseLogger } from "../logging";

@injectable({ scope: BindingScope.TRANSIENT })
export class SwitchConfigService extends BaseLogger {
  constructor(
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
          mergedConfig.portsConfiguration[eth][`${ethItem}${suffix}`] = profileConfiguration.portsConfiguration[eth][ethItem]

        }
      }

      let profileVlans:any = _.cloneDeep(profileConfiguration.vlans);

      for (let id in profileConfiguration.vlans) {
        if (profileVlans[id]?.ipv4?.dhcpSnooping) {
          delete profileVlans[id]["ipv4"].dhcpSnooping;
          profileVlans[id]["ipv4"]["dhcpSnooping"+suffix] = profileConfiguration.vlans[id]["ipv4"].dhcpSnooping;
        }

        if (profileVlans[id]?.ipv4?.arpInspect) {
          delete profileVlans[id]["ipv4"].arpInspect;
          profileVlans[id]["ipv4"]["arpInspect"+suffix] = profileConfiguration.vlans[id]["ipv4"].arpInspect;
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
            profileVlans[id]["ipv4"]["dhcpSnooping"+suffix] = switchConfiguration.vlans[id].dhcpSnooping;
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
        `mergeConfiguration -- user:${identityId} Error: `,err
      );
    }
  }
    getPortMapping(wiredPortList: any, infraCategory: number) {
        let mapNametoId: any = {};
        let mapIdtoName: any = {};
        let mapIdtoModifiedName: any = {};
        if (wiredPortList.length > 0) {
            if (infraCategory == 1) {


                for (let i = 0; i < wiredPortList.length; i++) {
                    if (wiredPortList.length == 1) {
                        mapNametoId['LAN'] = wiredPortList[i].portId;
                        mapIdtoName[wiredPortList[i].portId] = 'LAN';
                        mapIdtoModifiedName[wiredPortList[i].portId] = wiredPortList[i].portName;
                    } else {
                        mapNametoId['LAN' + wiredPortList[i].portId] = wiredPortList[i].portId;
                        mapIdtoName[wiredPortList[i].portId] = 'LAN' + wiredPortList[i].portId;
                        mapIdtoModifiedName[wiredPortList[i].portId] = wiredPortList[i].portName;
                    }
                }
            }

            if (infraCategory == 2) {
                for (let i = 0; i < wiredPortList.length; i++) {
                    mapNametoId['Ethernet' + (wiredPortList[i].portId - 1)] = wiredPortList[i].portId;
                    mapIdtoName[wiredPortList[i].portId] = 'Ethernet' + (wiredPortList[i].portId - 1);
                    mapIdtoModifiedName[wiredPortList[i].portId] = wiredPortList[i].portName;
                }
            }
        }
        return {mapNametoId, mapIdtoName, mapIdtoModifiedName};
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
