import {BindingScope, inject, injectable} from "@loopback/core";
import {repository} from "@loopback/repository";
import {Request, RestBindings} from "@loopback/rest";
import _ from 'lodash';
import {InfraFunctionService} from '.';
import {TipBindings, TipRestAPI} from '../components';
import {CATEGORY_AP, maverickSSIDObj, metricsObj, radSecStaticConfiguration, servicesObj, wanVlanObj} from '../constants';
import {BaseLogger} from "../logging";
import {
  InfraPasswordRepository,
  InfrastructureRepository,
  InheritRepository,
  ProfileRepository,
  VenueRepository,
} from "../repositories";
import {NetworkService} from './network.service';
import {TextEncoder} from 'util';
import { createHash } from "crypto";
import moment from "moment-timezone";
const crypto = require("crypto");

@injectable({scope: BindingScope.TRANSIENT})
export class APConfigService extends BaseLogger {
  constructor(
    @repository(InfrastructureRepository)
    public infrastructureRepository: InfrastructureRepository,
    @repository(InheritRepository)
    public inheritRepository: InheritRepository,
    @repository(VenueRepository)
    public venueRepository: VenueRepository,
    @repository(ProfileRepository)
    public profileRepository: ProfileRepository,
    @inject(TipBindings.REST_API) public tipService: TipRestAPI,
    @inject("services.function-service") private infraFunction: InfraFunctionService,
    @repository(InfraPasswordRepository)
    public infraPasswordRepository: InfraPasswordRepository,
    @inject("services.network-service") private networkService: NetworkService,
    @inject(RestBindings.Http.REQUEST, {optional: true})
    protected req: Request
  ) {
    super({
      method: req?.method || "apconfigservice",
      identifier: `user:${(req?.headers?.user as any)?.sub || "apConfigService"}`,
      url: req?.url || "URL//",
      os: Util.currentOS(req?.headers),
      browser: Util.currentBrowser(req?.headers)
    });
  }

  async getVlanIds(ethernetData: any, venueId: any, infraItemId: any, inheritData: any) {
    try {
      var vlanList = [] as any;
      var inheritLans = [] as any;

      this.info(`getVlanIds: infraItemId : ${infraItemId} venueId : ${venueId} ethernetData: ${JSON.stringify(ethernetData)}`);

      let networkGetQuery = `select network.network_id, network.configuration from public."Network" network inner join (select * from public."AttachedNetwork" where venueid = ${venueId}) attnet on attnet.networkid = network.network_id and network.is_active=true`

      let attachedNetwork = await this.infrastructureRepository.execute(networkGetQuery);

      this.info(`getVlanIds: venueId : ${venueId} networks: ${JSON.stringify(attachedNetwork)}`);

      attachedNetwork.map((network: any) => {
        if (network.configuration.vlan && !vlanList.includes(network.configuration.vlan)) {
          vlanList.push(network.configuration.vlan);
        }
      })

      this.info(`getVlanIds: venueId : ${venueId} networkVlan: ${JSON.stringify(vlanList)}`);

      inheritData.inheritConfiguration.Ports.map((prt: any) => {
        if (prt.vlan != "inherit" && !vlanList.includes(prt.vlan) && (prt.status != false)) {
          vlanList.push(prt.vlan);
        }

        if (prt.taggedVlans && Array.isArray(prt.taggedVlans)) {
          prt.taggedVlans.forEach((taggedVlan: number) => {
            if (!vlanList.includes(taggedVlan) && prt.status) {
              vlanList.push(taggedVlan);
            }
          });
        }

        if (prt.vlan == "inherit") {
          inheritLans.push(prt.name);
        }
      })

      this.info(`getVlanIds: venueId : ${venueId} inheritVlan: ${JSON.stringify(vlanList)}`);

      ethernetData.Ports.map((prt: any) => {
        if (inheritLans.includes(prt.name)) {
          if (prt.vlan && prt.status) {
            vlanList.push(prt.vlan)
          }
        }
      })

      this.info(`getVlanIds: VLANS for infraItemId:${infraItemId} final vlan list : ${JSON.stringify(vlanList)}`);
      return vlanList;
    } catch (err) {
      this.error(
        `getVlanIds: [infraItemId:${infraItemId}] Error while getting the vlans : ${Util.stringifyError(err)}`
      );
    }
  }

  async unitBuilder(infraItemId: any, apProfileData: any): Promise<apUnit> {

    try {

      this.info(`unitBuilder: params: InfraItemId ${JSON.stringify(infraItemId)} apProfileData: ${JSON.stringify(apProfileData)}`)

      let unit:  apUnit = _.cloneDeep(apProfileData.unit)

      if(unit['random-password']){
        let randomPassword = await this.infraPasswordRepository.findOne({where:{infraItemId: infraItemId, isActive:true, passwordTypeId: 1}});

        if(randomPassword){
          unit["system-password"] = this.infraFunction.decryptRandomPassword(randomPassword.password);
        }
      }

      this.info(`unitBuilder: infraItemId: ${infraItemId} unit: ${JSON.stringify(unit)}`)

      return unit;

    } catch (err) {
      this.error(
        `unitBuilder: [infraItemId:${infraItemId}] Error while creating unit information :  ${Util.stringifyError(err)}`
      );

      throw err;
    }

  }

  async metricsBuilder(infraItemId: any): Promise<apMetrics> {
    try {

      this.info(`unitBuilder: params: InfraItemId ${infraItemId}`)

      let metrics: apMetrics = _.cloneDeep(metricsObj);

      this.info(`unitBuilder: infraItemId: ${infraItemId} unit: ${JSON.stringify(metrics)}`)

      return metrics;

    } catch (err) {
      this.error(
        `metricsBuilder: [infraItemId:${infraItemId}] Error while creating metrics information :  ${Util.stringifyError(err)}`
      );

      throw err;
    }
  }

  async servicesBuilder(infraData: any, venueData: any, apProfileServices: any, rfProfileData: any, vxLanConfiguration: any, vlanList: any) {
    try {

      this.info(`servicesBuilder: params: InfraItemId ${infraData.infraItemId} InfraData:${JSON.stringify(infraData)}
      venueData: ${venueData} apProfileServices: ${JSON.stringify(apProfileServices)}
      rfProfileData : ${JSON.stringify(rfProfileData)}
      vxLanConfiguration: ${JSON.stringify(vxLanConfiguration)} vlanList: ${JSON.stringify(vlanList)}`)

      let services: any = _.cloneDeep(servicesObj);
      let ieee80211xRadSec = false;

      services.lldp = await this.infraFunction.createLLDPDescription(infraData, venueData, vlanList);

      this.info(`servicesBuilder: infraItemId: ${infraData.infraItemId} lldp information: ${JSON.stringify(services)}`)

      for (let serviceIndex in apProfileServices) {
        if (Object.keys(apProfileServices[serviceIndex]).length > 0) {
          services[serviceIndex] = apProfileServices[serviceIndex];
        }
      }

      for (let serviceIndex in rfProfileData.services) {
        if (Object.keys(rfProfileData.services[serviceIndex]).length > 0) {
          services[serviceIndex] = rfProfileData.services[serviceIndex];
        }
      }

      if (services?.ieee8021x) {

        if (Object.keys(services?.ieee8021x).length > 0) {
          if (services.ieee8021x["radius"]["nas-identifier"] == "") {
            services.ieee8021x["radius"]["nas-identifier"] = venueData.radiusLocation
          }

          let nasId = services.ieee8021x["radius"]["nas-identifier"];

          if (services.ieee8021x["radSec"]) {
            ieee80211xRadSec = true;

            let radSecProperties = {
              "acct-server-addr": radSecStaticConfiguration.host,
              "acct-server-port": radSecStaticConfiguration.accountingPort,
              "acct-server-secret": radSecStaticConfiguration.secret,
              "auth-server-addr": radSecStaticConfiguration.host,
              "auth-server-port": radSecStaticConfiguration.authenticationPort,
              "auth-server-secret": radSecStaticConfiguration.secret,
              "nas-identifier": nasId
            }

            services.ieee8021x["radius"] = {...services.ieee8021x["radius"], ...radSecProperties}

          }

          delete services.ieee8021x["radSec"];

        } else {
          delete services.ieee8021x;
        }

      }

      if (services["radius-proxy"]?.enable) {
        delete services["radius-proxy"].enable;

        if (services["radius-proxy"]?.realms && services["radius-proxy"].realms.length) {
          services["radius-proxy"]?.realms.map((realm: any) => {
            if (realm["use-local-certificates"]) {
              delete realm["ca-certificate"]
              delete realm["certificate"]
              delete realm["private-key"]
            }
          })
        }

        // 1. Get all network IDs from both sources
        const attachedNetworkQuery = `select networkid from public."AttachedNetwork" where venueid = ${infraData.venueId}`;
        const infraNetworkQuery = `select network_id from public."InfraNetwork" where infra_item_id = ${infraData.infraItemId}`;

        const attachedNetworkIds = (await this.infrastructureRepository.execute(attachedNetworkQuery)).map((n: any) => n.networkid);
        const infraNetworkIds = (await this.infrastructureRepository.execute(infraNetworkQuery)).map((n: any) => n.network_id);

        const allNetworkIds = Array.from(new Set([...attachedNetworkIds, ...infraNetworkIds]));

        // 2. Fetch all corresponding Network records
        var networks: any = [];
        if (allNetworkIds.length > 0) {
          const networkQuery = `select configuration from public."Network" where network_id in (${allNetworkIds.join(',')}) and is_active=true`;
          networks = await this.infrastructureRepository.execute(networkQuery);
        }

        // 3. Check for radSec
        const anyRadSec = networks.some((net: any) => net.configuration?.radSec);

        // 4. Remove radius-proxy if no network has radSec
        if (!(anyRadSec || (services?.ieee8021x && ieee80211xRadSec))) {
          delete services["radius-proxy"];
        }


      } else {
        delete services["radius-proxy"];
      }

      this.info(`servicesBuilder: infraItemId: ${infraData.infraItemId} after nasid services: ${JSON.stringify(services)}`)

      if (vxLanConfiguration && Object.keys(vxLanConfiguration).length > 0) {
        services["vxlan_evpn"] = vxLanConfiguration.vxlan_evpn
      }

      services["admin-ui"] = _.cloneDeep(maverickSSIDObj);
      services["admin-ui"]["wifi-key"] = Util.getRandomString(10);

      let randomPassword = await this.infraPasswordRepository.findOne({where:{infraItemId: infraData.infraItemId, isActive:true, passwordTypeId: 2}});

      if(randomPassword){
        services["admin-ui"]["wifi-key"] = this.infraFunction.decryptRandomPassword(randomPassword.password);
      }

      this.info(`servicesBuilder: infraItemId: ${infraData.infraItemId} final services: ${JSON.stringify(services)}`)

      return services;

    } catch (err) {
      this.error(
        `servicesBuilder: [infraItemId:${infraData.infraItemId}] Error while creating services information :  ${Util.stringifyError(err)}`
      );
    }
  }

  async radiosBuilder(infraData: any, rfProfileData: any) {
    try {

      this.info(`radiosBuilder: params: InfraItemId ${infraData.infraItemId} InfraData:${JSON.stringify(infraData)} rfProfileData : ${JSON.stringify(rfProfileData)}`)

      let radios = _.cloneDeep(rfProfileData.radios);


      this.info(`radiosBuilder: infraItemId: ${infraData.infraItemId} unit: ${JSON.stringify(radios)}`)

      return radios;

    } catch (err) {
      this.error(
        `radiosBuilder: [infraItemId:${infraData.infraItemId}] Error while creating radios information :  ${Util.stringifyError(err)}`
      );
    }
  }

  async ethernetBuilder(infraItemId: any, apProfileData: any): Promise<apEthernet> {
    try {

      this.info(`unitBuilder: params: InfraItemId ${infraItemId} apProfileData: ${JSON.stringify(apProfileData)}`)

      let ethernet: apEthernet = _.cloneDeep(apProfileData.ethernet);

      this.info(`unitBuilder: infraItemId: ${infraItemId} unit: ${JSON.stringify(ethernet)}`)

      return ethernet;

    } catch (err) {
      this.error(
        `ethernetBuilder: [infraItemId:${infraItemId}] Error while creating ethernet information :  ${Util.stringifyError(err)}`
      );

      throw err;
    }
  }

  async interfaceBuilder(infraData: any, allowedRadios: any, services: any, vxLanConfig: any, vlanMap: any, venueData: any, atf: boolean, identityId: any) {
    try {

      this.info(`interfaceBuilder:user:${identityId} InfraItemId ${infraData.infraItemId} InfraData:${JSON.stringify(infraData)}
      allowedRadios : ${JSON.stringify(allowedRadios)} services: ${JSON.stringify(services)}
      vxLanConfig: ${JSON.stringify(vxLanConfig)} vlanMap: ${JSON.stringify(vlanMap)}
      venueData: ${JSON.stringify(venueData)}
      atf: ${atf}`)

      var copyVxLAN: any = [];
      if (vxLanConfig && Object.keys(vxLanConfig).length > 0) {
        vxLanConfig.vxlan_evpn.vlans.map((vlan: any) => copyVxLAN.push(vlan.vlan_id));
      }

      let venueTimeZoneOffset = moment().tz(venueData.timeZone).utcOffset();

      let interfaces = await this.networkService.buildSSIDs(infraData, atf, identityId, venueTimeZoneOffset);

      this.info(`interfaceBuilder: infraItemId: ${infraData.infraItemId} initial interfaces: ${JSON.stringify(interfaces)}`)

      if (interfaces.length > 0) {
        interfaces.map((intf: any) => {
          intf.services = services;

          if (intf?.ssids) {
            intf.ssids.map(async (net: any) => {
              net["wifi-bands"] = net["wifi-bands"].filter((band: any) => allowedRadios.includes(band));

              // revert mpsk 6G encryption changes if 6G is not supported for the hardware
              if (!net["wifi-bands"]?.includes('6G') && net?.encryption?.proto == 'mpsk-radius') {
                net.encryption.proto = 'psk2-radius';
              }

              // set encryption key value
              if (net?.encryption?.proto == 'mpsk-radius') {
                let venueData : any = await this.venueRepository.findById(infraData?.venueId);
                net.encryption.key = await this.generateDeterministicRandomString(venueData?.venueAddress?.addressLine || `OpenWifi-${infraData.venueId}`,10) || `OpenWifi-${infraData.venueId}`;
              }

              if (net?.radius) {
                if (net.radius["nas-identifier"] == "") {
                  net.radius["nas-identifier"] = venueData.radiusLocation;
                }
              }

              if (net?.captive) {
                if (net.captive["nasid"] == "") {
                  net.captive["nasid"] = venueData.radiusLocation;
                }
              }

            })
          }
        })
      }

      this.info(`interfaceBuilder: infraItemId: ${infraData.infraItemId} interfaces after custom nasid and blocked radios : ${JSON.stringify(interfaces)}`)

      // Handle untagged VLANs
      for (let key in vlanMap.untaggedVlans) {
        vlanMap.untaggedVlans[key] = vlanMap.untaggedVlans[key].filter((portValue: any) => portValue !== "WAN*");
        let vlanPresent = false;

        for (var interfaceIndex = 0; interfaceIndex < interfaces.length; interfaceIndex++) {
          if (parseInt(key) == 0) {
            if (interfaces[interfaceIndex].name == "WAN") {
              let portList = ["WAN*", ...vlanMap.untaggedVlans[key]];
              const portSet = new Set(portList);
              portList = Array.from(portSet);
              interfaces[interfaceIndex].ethernet[0]["select-ports"] = portList;
            }
          } else {
            if (interfaces[interfaceIndex]?.vlan?.id == parseInt(key)) {
              vlanPresent = true;

              let newEthObj = {
                "select-ports": vlanMap.untaggedVlans[key],
                "vlan-tag": "un-tagged"
              }
              let EthArray = [];
              EthArray.push(newEthObj);

              if (!copyVxLAN.includes(parseInt(key))) {
                let wanEthObj = {
                  "select-ports": ["WAN*"],
                  "vlan-tag": "tagged"
                }
                EthArray.push(wanEthObj);
              }

              interfaces[interfaceIndex].ethernet = EthArray;
            }
          }

          if (copyVxLAN.includes(interfaces[interfaceIndex]?.vlan?.id)) {
            for (var ethernetIndex = 0; ethernetIndex < interfaces[interfaceIndex].ethernet.length; ethernetIndex++) {
              interfaces[interfaceIndex].ethernet[ethernetIndex]["select-ports"] = interfaces[interfaceIndex].ethernet[ethernetIndex]["select-ports"].filter((ethernet: any) => ethernet != "WAN*");
            }

            interfaces[interfaceIndex].ethernet = interfaces[interfaceIndex].ethernet.filter((eth: any) => eth["select-ports"].length > 0);
          }
        }

        if (!vlanPresent && parseInt(key) != 0) {
          var vlanInt = JSON.parse(JSON.stringify(wanVlanObj));
          let EthArray = [];
          vlanInt.name = "LANv" + key
          vlanInt.vlan = {
            "id": parseInt(key)
          }
          let newEthObj = {
            "select-ports": vlanMap.untaggedVlans[key],
            "vlan-tag": "un-tagged"
          }
          EthArray.push(newEthObj);

          if (!copyVxLAN.includes(parseInt(key))) {
            let wanEthObj = {
              "select-ports": ["WAN*"],
              "vlan-tag": "tagged"
            }
            EthArray.push(wanEthObj);
          }

          vlanInt.ethernet = EthArray;
          interfaces.push(vlanInt);
        }
      }

      // Handle tagged VLANs
      for (let key in vlanMap.taggedVlans) {
        vlanMap.taggedVlans[key] = vlanMap.taggedVlans[key].filter((portValue: any) => portValue !== "WAN*");
        let vlanPresent = false;

        for (var interfaceIndex = 0; interfaceIndex < interfaces.length; interfaceIndex++) {
          if (interfaces[interfaceIndex]?.vlan?.id == parseInt(key)) {
            vlanPresent = true;

            interfaces[interfaceIndex].ethernet.map((eth: any) => {
              if (eth["vlan-tag"] == "tagged") {
                eth["select-ports"] = [...eth["select-ports"], ...vlanMap.taggedVlans[key]];
              }
            })
            break;
          }
        }

        if (!vlanPresent && parseInt(key) != 0) {
          var vlanInt = JSON.parse(JSON.stringify(wanVlanObj));
          let EthArray = [];
          vlanInt.name = "LANv" + key
          vlanInt.vlan = {
            "id": parseInt(key)
          }
          let newEthObj = {
            "select-ports": [
              ...vlanMap.taggedVlans[key],
              ...(!copyVxLAN.includes(parseInt(key)) ? ["WAN*"] : [])
            ],
            "vlan-tag": "tagged"
          }
          EthArray.push(newEthObj);


          vlanInt.ethernet = EthArray;
          interfaces.push(vlanInt);
        }
      }

      this.info(`interfaceBuilder: infraItemId: ${infraData.infraItemId} final interfaces: ${JSON.stringify(interfaces)}`)

      return interfaces;

    } catch (err) {
      this.error(
        `interfaceBuilder: [infraItemId:${infraData.infraItemId}] Error while creating interface information :  ${Util.stringifyError(err)}`
      );
    }
  }


  async infraConfigBuilder(infraData: any, apProfileData: any, rfProfileData: any, identityId: any) {
    try {

      this.info(`infraConfigBuilder: user:${identityId} InfraItemId ${infraData.infraItemId} InfraData: ${JSON.stringify(infraData)}`)

      const associatedData: any = await Promise.all([
        this.inheritRepository.findOne({where: {infraItemId: infraData.infraItemId}}),
        this.profileRepository.findOne({where: {profileId: infraData.apProfileId, isActive: true}}),
        this.venueRepository.findOne({where: {venueId: infraData.venueId, isActive: true}}),
      ])

      let vlanMapping = _.cloneDeep(apProfileData.vlanMapping);
      delete apProfileData.vlanMapping;

      var vlanList = await this.getVlanIds(associatedData[1]?.profileConfiguration.apProfile.InfraModels[infraData.infraTypeId], associatedData[2].venueId, infraData.infraItemId, associatedData[0]);

      const apConfigParts = await Promise.all([
        this.infraFunction.cloudHeaderBuilder(infraData.infraItemId, infraData.venueId, infraData.orgId, CATEGORY_AP),
        this.unitBuilder(infraData.infraItemId, apProfileData),
        this.ethernetBuilder(infraData.infraItemId, apProfileData),
        this.metricsBuilder(infraData.infraItemId),
        this.radiosBuilder(infraData, rfProfileData),
        this.servicesBuilder(infraData, associatedData[2], apProfileData.services, rfProfileData, infraData.vxLanConfiguration, vlanList)
      ])

      let allowedRadios = [] as any;
      apConfigParts[4].map((radio: any) => {allowedRadios.push(radio.band)});

      let ssidATF = false;

      apConfigParts[4].map((radio: any) => {
        if (radio.hasOwnProperty("airtime-mode") && radio["airtime-mode"] == 2) {
          ssidATF = true;
        }
      });

      let servicesArray = [] as any;
      for (let key in apConfigParts[5]) {
        if (key !== "rrm" && key !== "vxlan_evpn" && key !== "radius-proxy") {
          servicesArray.push(key);
        }
      }

      this.info(`infraConfigBuilder: params: InfraItemId ${infraData.infraItemId} allowedRadios: ${JSON.stringify(allowedRadios)} servicesArray: ${JSON.stringify(servicesArray)} vlanMap : ${JSON.stringify(vlanMapping)}`)

      const interfaces = await this.interfaceBuilder(infraData, allowedRadios, servicesArray, infraData.vxLanConfiguration, vlanMapping, associatedData[2], ssidATF, identityId);

      var apConfiguration: apConfig = {
        "uuid": Math.floor(Date.now() / 1000),
        "cloud-header": apConfigParts[0],
        "unit": apConfigParts[1],
        "metrics": apConfigParts[3],
        "ethernet": apConfigParts[2],
        "interfaces": interfaces,
        "radios": apConfigParts[4],
        "services": apConfigParts[5]
      }

      this.info(`infraConfigBuilder: InfraItemId ${infraData.infraItemId} final configuration: ${JSON.stringify(apConfiguration)}`)


      return apConfiguration;

    } catch (err) {
      this.error(
        `infraConfigBuilder: [infraItemId:${infraData.infraItemId}] Error while creating whole configuration information :  ${Util.stringifyError(err)}`
      );

      throw err;
    }
  }

  async generateDeterministicRandomString(input: string, length: number) {
    const encoder = new TextEncoder();

    const hashHex = createHash("sha256").update(input).digest("hex");

    const characters = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789@#!^%$&";
    let randomString = "";

    for (let i = 0; i < length; i++) {
      const index = parseInt(hashHex.substring(i * 2, i * 2 + 2), 16) % characters.length;
      randomString += characters[index];
    }

    return randomString;
  }
}
