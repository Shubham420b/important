import {BindingScope, ContextTags, inject, injectable} from "@loopback/core";
import {repository} from "@loopback/repository";
import _ from 'lodash';
import {createHash} from "crypto";
import {BaseLogger} from '../../../logging';
import {UtilBindings} from '../keys';
import {InfrastructureRepository, NetworkRepository, VenueRepository, WiredPortNetworkMappingRepository, VenueNetworkPortMappingRepository, WiredPortsRepository} from '../../../repositories';
import {InheritRepository} from '../../../repositories/inherit.repository';
import {ProfileRepository} from '../../../repositories/profile.repository';
import {TipBindings, TipRestAPI} from '../../tip';
import {InfraPasswordRepository} from '../../../repositories/infra-password.repository';
import {CloudEventUtil} from './cloudevent-util.service';
import {ConfigUtil} from './config-util.service';
import {NetworkUtil} from './network-util.service';
import {ACCESS_NETWORK_SERVICE_TYPES, apUnitObj, CATEGORY_AP, ethernetApObj, INHERIT, maverickSSIDObj, metricsObj, radSecStaticConfiguration, servicesObj, wanVlanObj} from '../../../constants';
import {CacheBindings, InfraModelCache} from '../../cache';
import {downlinkPortsOf, findPortByNumber, deriveInterfaceName, deriveApInterfaceName} from '../../../models';

@injectable({tags: {[ContextTags.KEY]: UtilBindings.APCONFIG_UTIL}, scope: BindingScope.SINGLETON})
export class APConfigUtil extends BaseLogger {
    constructor(
        @repository(InfrastructureRepository)
        public infrastructureRepository: InfrastructureRepository,
        @repository(InheritRepository)
        public inheritRepository: InheritRepository,
        @repository(VenueRepository)
        public venueRepository: VenueRepository,
        @repository(ProfileRepository)
        public profileRepository: ProfileRepository,
        @repository(InfraPasswordRepository)
        public infraPasswordRepository: InfraPasswordRepository,
        @repository(NetworkRepository)
        public networkRepository: NetworkRepository,
        @repository(WiredPortsRepository)
        public wiredPortsRepository: WiredPortsRepository,
        @repository(WiredPortNetworkMappingRepository)
        public wiredPortNetworkMappingRepository: WiredPortNetworkMappingRepository,
        @repository(VenueNetworkPortMappingRepository)
        public venueNetworkPortMappingRepository: VenueNetworkPortMappingRepository,
        @inject(TipBindings.REST_API) public tipService: TipRestAPI,
        @inject(UtilBindings.CONFIG_UTIL) private configUtil: ConfigUtil,
        @inject(CacheBindings.INFRA_MODEL_CACHE) public infraModelCache: InfraModelCache,
        @inject(UtilBindings.NETWORK_UTIL) private networkUtil: NetworkUtil,
        @inject(UtilBindings.CLOUD_EVENT_UTIL) private cloudEventUtil: CloudEventUtil,
    ) {
        super({identifier: "APConfigUtil"});
    }

    async getVlanIds(ethernetData: any, venueId: any, infraItemId: any, options?: {logPrefix?: string, attachedNetwork?: any, inheritData: any}) {
        let {logPrefix = '', attachedNetwork, inheritData} = options || {};
        try {
            var vlanList = [] as any;
            var inheritLans = [] as any;

            this.infoWithPrefix(logPrefix, `getVlanIds: infraItemId : ${infraItemId} venueId : ${venueId} ethernetData: ${JSON.stringify(ethernetData)}`);

            let networkGetQuery = `select network.network_id, network.configuration from public."Network" network inner join (select * from public."AttachedNetwork" where venueid = $1) attnet on attnet.networkid = network.network_id and network.is_active=true`

            attachedNetwork = attachedNetwork ?? await this.infrastructureRepository.execute(networkGetQuery, [venueId]);

            this.infoWithPrefix(logPrefix, `getVlanIds: venueId : ${venueId} networks: ${JSON.stringify(attachedNetwork)}`);

            attachedNetwork?.map((network: any) => {
                if (network.configuration.vlan && !vlanList.includes(network.configuration.vlan)) {
                    vlanList.push(network.configuration.vlan);
                }
            })

            this.infoWithPrefix(logPrefix, `getVlanIds: venueId : ${venueId} networkVlan: ${JSON.stringify(vlanList)}`);

            inheritData?.inheritConfiguration?.Ports?.map((prt: any) => {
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

            this.infoWithPrefix(logPrefix, `getVlanIds: venueId : ${venueId} inheritVlan: ${JSON.stringify(vlanList)}`);

            ethernetData?.Ports?.map((prt: any) => {
                if (inheritLans.includes(prt.name)) {
                    if (prt.vlan && prt.status) {
                        vlanList.push(prt.vlan)
                    }
                }
            })

            this.infoWithPrefix(logPrefix, `getVlanIds: VLANS for infraItemId:${infraItemId} final vlan list : ${JSON.stringify(vlanList)}`);
            return vlanList;
        } catch (err) {
            this.errorWithPrefix(logPrefix,
                `getVlanIds: [infraItemId:${infraItemId}] Error while getting the vlans `, err
            );
        }
    }

    async unitBuilder(infraItemId: any, apProfileData: any, logPrefix: string = ''): Promise<apUnit> {

        try {

            this.infoWithPrefix(logPrefix, `unitBuilder: params: InfraItemId ${JSON.stringify(infraItemId)} apProfileData: ${JSON.stringify(apProfileData)}`)

            let unit: apUnit = _.cloneDeep(apProfileData.unit)

            if (unit['random-password']) {
                let randomPassword = await this.infraPasswordRepository.findOne({where: {infraItemId: infraItemId, isActive: true, passwordTypeId: 1}});

                if (!randomPassword) {
                    this.infoWithPrefix(logPrefix, `unitBuilder: infraItemId: ${infraItemId} No active random password found, generating new one`);
                    randomPassword = await this.configUtil.createRandomPassword(infraItemId, 1, logPrefix);
                }

                unit["system-password"] = this.configUtil.decryptRandomPassword(randomPassword.password, logPrefix);
            }

            this.infoWithPrefix(logPrefix, `unitBuilder: infraItemId: ${infraItemId} unit: ${JSON.stringify(unit)}`)

            return unit;

        } catch (err) {
            this.errorWithPrefix(logPrefix,
                `unitBuilder: [infraItemId:${infraItemId}] Error while creating unit information `, err
            );

            throw err;
        }

    }

    async metricsBuilder(infraItemId: any, logPrefix: string = ''): Promise<apMetrics> {
        try {


            let metrics: apMetrics = _.cloneDeep(metricsObj);


            return metrics;

        } catch (err) {
            this.errorWithPrefix(logPrefix,
                `metricsBuilder: [infraItemId:${infraItemId}] Error while creating metrics information `, err
            );

            throw err;
        }
    }

    async servicesBuilder(infraData: any, venueData: any, apProfileServices: any, rfProfileData: any, vxLanConfiguration: any, vlanList: any, logPrefix: string = '') {
        try {

            this.infoWithPrefix(logPrefix, `servicesBuilder: params: InfraItemId ${infraData.infraItemId} InfraData:${JSON.stringify(infraData)}
      venueData: ${venueData} apProfileServices: ${JSON.stringify(apProfileServices)}
      rfProfileData : ${JSON.stringify(rfProfileData)}
      vxLanConfiguration: ${JSON.stringify(vxLanConfiguration)} vlanList: ${JSON.stringify(vlanList)}`)

            let services: any = _.cloneDeep(servicesObj);
            let ieee80211xRadSec = false;

            services.lldp = await this.configUtil.createLLDPDescription(infraData, venueData, vlanList, logPrefix);

            this.infoWithPrefix(logPrefix, `servicesBuilder: infraItemId: ${infraData.infraItemId} lldp information: ${JSON.stringify(services)}`)

            for (let serviceIndex in apProfileServices) {
                if (apProfileServices[serviceIndex] && Object.keys(apProfileServices[serviceIndex]).length > 0) {
                    services[serviceIndex] = apProfileServices[serviceIndex];
                }
            }

            for (let serviceIndex in rfProfileData.services) {
                if (rfProfileData.services[serviceIndex] && Object.keys(rfProfileData.services[serviceIndex]).length > 0) {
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
                const attachedNetworkQuery = `select networkid from public."AttachedNetwork" where venueid = $1`;
                const infraNetworkQuery = `select network_id from public."InfraNetwork" where infra_item_id = $1`;

                const attachedNetworkIds = (await this.infrastructureRepository.execute(attachedNetworkQuery, [infraData.venueId]))?.map((n: any) => n.networkid) || [];
                const infraNetworkIds = (await this.infrastructureRepository.execute(infraNetworkQuery, [infraData.infraItemId]))?.map((n: any) => n.network_id) || [];

                const allNetworkIds = Util.sanitizeNumericArray(Array.from(new Set([...attachedNetworkIds, ...infraNetworkIds])));

                // 2. Fetch all corresponding Network records
                var networks: any = [];
                if (allNetworkIds.length > 0) {
                    const placeholders = allNetworkIds.map((_: any, i: number) => `$${i + 1}`).join(',');
                    const networkQuery = `select configuration from public."Network" where network_id in (${placeholders}) and is_active=true`;
                    networks = await this.infrastructureRepository.execute(networkQuery, allNetworkIds);
                }

                // 3. Check for radSec
                const anyRadSec = networks.some((net: any) => (net.configuration?.radSec == true) || (net.configuration?.wireless && net.configuration?.wireless?.aaa && net.configuration?.wireless?.aaa?.radSec == true));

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

            if (services?.["recovery-network"] == "enabled") {
                services["admin-ui"] = _.cloneDeep(maverickSSIDObj);
                services["admin-ui"]["wifi-key"] = Util.getRandomString(10);

                let randomPassword = await this.infraPasswordRepository.findOne({where: {infraItemId: infraData.infraItemId, isActive: true, passwordTypeId: 2}});

                if (randomPassword) {
                    services["admin-ui"]["wifi-key"] = this.configUtil.decryptRandomPassword(randomPassword.password, logPrefix);
                }

                delete services?.["recovery-network"];
            } else {
                delete services?.["recovery-network"];
            }

            this.infoWithPrefix(logPrefix, `servicesBuilder: infraItemId: ${infraData.infraItemId} final services: ${JSON.stringify(services)}`)

            return services;

        } catch (err) {
            this.errorWithPrefix(logPrefix,
                `servicesBuilder: [infraItemId:${infraData.infraItemId}] Error while creating services information :`, err
            );
        }
    }

    async radiosBuilder(infraData: any, rfProfileData: any, logPrefix: string = '') {
        try {

            let radios = _.cloneDeep(rfProfileData.radios);
            return radios;

        } catch (err) {
            this.errorWithPrefix(logPrefix,
                `radiosBuilder: [infraItemId:${infraData.infraItemId}] Error while creating radios information :`, err
            );
        }
    }

    async ethernetBuilder(infraItemId: any, apProfileData: any, logPrefix: string = ''): Promise<apEthernet> {
        try {

            let ethernet: apEthernet = _.cloneDeep(apProfileData.ethernet);


            return ethernet;

        } catch (err) {
            this.errorWithPrefix(logPrefix,
                `ethernetBuilder: [infraItemId:${infraItemId}] Error while creating ethernet information :`, err
            );

            throw err;
        }
    }

    async interfaceBuilder(infraData: any, allowedRadios: any, services: any, vxLanConfig: any, vlanMap: any, venueData: any, atf: boolean, identityId: any, logPrefix: string = '') {
        try {

            this.infoWithPrefix(logPrefix, `interfaceBuilder:user:${identityId} InfraItemId ${infraData.infraItemId} InfraData:${JSON.stringify(infraData)}
      allowedRadios : ${JSON.stringify(allowedRadios)} services: ${JSON.stringify(services)}
      vxLanConfig: ${JSON.stringify(vxLanConfig)} vlanMap: ${JSON.stringify(vlanMap)}
      venueData: ${JSON.stringify(venueData)}
      atf: ${atf}`)

            var copyVxLAN: any = [];
            if (vxLanConfig && Object.keys(vxLanConfig).length > 0) {
                vxLanConfig.vxlan_evpn?.vlans?.map((vlan: any) => copyVxLAN.push(vlan.vlan_id));
            }



            let interfaces = await this.networkUtil.buildSSIDs(infraData, atf, identityId, venueData, logPrefix);

            this.infoWithPrefix(logPrefix, `interfaceBuilder: infraItemId: ${infraData.infraItemId} initial interfaces: ${JSON.stringify(interfaces)}`)

            if (interfaces.length > 0) {
                for (const intf of interfaces) {
                    intf.services = services;

                    if (intf?.ssids) {
                        const validNets = intf.ssids.filter((net: any) => net != null);
                        for (const net of validNets) {
                                net["wifi-bands"] = net["wifi-bands"]?.filter((band: any) => allowedRadios.includes(band));

                                // revert mpsk 6G encryption changes if 6G is not supported for the hardware
                                if (!net["wifi-bands"]?.includes('6G') && net?.encryption?.proto == 'mpsk-radius') {
                                    net.encryption.proto = 'psk2-radius';
                                }

                                // set encryption key value
                                if (net?.encryption?.proto == 'mpsk-radius') {
                                    let venueData: any = await this.venueRepository.findById(infraData?.venueId);
                                    net.encryption.key = await this.generateDeterministicRandomString(venueData?.venueAddress?.addressLine || `OpenWifi-${infraData.venueId}`, 10) || `OpenWifi-${infraData.venueId}`;
                                }

                                if (net?.radius) {
                                    if (net.radius["nas-identifier"] == "") {
                                        net.radius["nas-identifier"] = venueData.radiusLocation;
                                    }
                                }

                                if (net['pass-point'] !== undefined) {
                                    const venuePasspoint = venueData.passpoint || {};
                                    const hasVenueGroup = venuePasspoint.venue_group !== undefined &&
                                        venuePasspoint.venue_group !== null;

                                    const hasVenueType = venuePasspoint.venue_type !== undefined &&
                                        venuePasspoint.venue_type !== null;

                                    if (hasVenueGroup || hasVenueType) {

                                        net['pass-point']['venue-group'] = venuePasspoint.venue_group ?? 0;
                                        net['pass-point']['venue-type'] = venuePasspoint.venue_type ?? 0;

                                        // Only set venue-name from venue data if the network doesn't already have one
                                        if (!net['pass-point']['venue-name'] || net['pass-point']['venue-name'].length === 0) {
                                            const venueName = venueData.venueName;
                                            net['pass-point']['venue-name'] = [`eng:${venueName}`];
                                        }
                                    }

                                }

                                if (net?.captive) {
                                    if (net.captive["nasid"] == "") {
                                        net.captive["nasid"] = venueData.radiusLocation;
                                    }
                                }
                        }
                    }
                }
            }

            this.infoWithPrefix(logPrefix, `interfaceBuilder: infraItemId: ${infraData.infraItemId} interfaces after custom nasid and blocked radios : ${JSON.stringify(interfaces)}`)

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

            // Handle tagged VLANs (max 20 allowed per AP)
            let taggedVlanKeys = Object.keys(vlanMap.taggedVlans);
            if (taggedVlanKeys.length > 20) {
                this.errorWithPrefix(logPrefix, `interfaceBuilder: infraItemId: ${infraData.infraItemId} tagged VLAN limit exceeded: ${taggedVlanKeys.length} tagged VLANs found, maximum 20 allowed`);
                taggedVlanKeys = taggedVlanKeys.slice(0, 20);
            }
            for (let key of taggedVlanKeys) {
                vlanMap.taggedVlans[key] = vlanMap.taggedVlans[key].filter((portValue: any) => portValue !== "WAN*");
                let vlanPresent = false;

                for (var interfaceIndex = 0; interfaceIndex < interfaces.length; interfaceIndex++) {
                    if (interfaces[interfaceIndex]?.vlan?.id == parseInt(key)) {
                        vlanPresent = true;

                        interfaces[interfaceIndex].ethernet?.map((eth: any) => {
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

            this.infoWithPrefix(logPrefix, `interfaceBuilder: infraItemId: ${infraData.infraItemId} final interfaces: ${JSON.stringify(interfaces)}`)

            return interfaces;

        } catch (err) {
            this.errorWithPrefix(logPrefix,
                `interfaceBuilder: [infraItemId:${infraData.infraItemId}] Error while creating interface information :`, err
            );
            throw err;
        }
    }


    async infraConfigBuilder(infraData: any, apProfileData: any, rfProfileData: any, options?: {identityId?: string, logPrefix?: string, venue?: any, inheritData?: any, apProfile?: any, attachedNetwork?: any}) {
        const {identityId = '', logPrefix = '', venue, inheritData, apProfile, attachedNetwork} = options || {};
        try {

            this.infoWithPrefix(logPrefix, `infraConfigBuilder: user:${identityId} InfraItemId ${infraData.infraItemId} InfraData: ${JSON.stringify(infraData)}`)

            const associatedData: any = await Promise.all([
                !inheritData ? this.inheritRepository.findOne({where: {infraItemId: infraData.infraItemId}}) : Promise.resolve(inheritData),
                !apProfile ? this.profileRepository.findOne({where: {profileId: infraData.apProfileId, isActive: true}}) : Promise.resolve(apProfile),
                !venue ? this.venueRepository.findOne({where: {venueId: infraData.venueId, isActive: true}}) : Promise.resolve(venue),
                this.wiredPortsRepository.find({
                    where: {infraItemId: infraData.infraItemId},
                    order: ["portId ASC"],
                })
            ])
            let _inheritData = associatedData[0];
            const wiredPortList = associatedData[3];
            const {mapIdtoName} = this.configUtil.getPortMapping(wiredPortList, 1);

            if (wiredPortList.length > 0) {
                _inheritData.inheritConfiguration.Ports = wiredPortList.map((p: any) => {
                    return {
                        name: mapIdtoName[p.portId],
                        ...p.portConfig,
                    };
                });
            } else {
                this.debugWithPrefix(logPrefix, `infraConfigBuilder -- macAddress [${infraData.macAddress}] apProfile ${JSON.stringify(apProfile)} infraItemId : ${infraData.infraItemId} deviceType : ${infraData.infraTypeId} - No wired ports found`);
            }

            let vlanMapping = _.cloneDeep(apProfileData.vlanMapping);
            delete apProfileData.vlanMapping;

            const vlanList = await this.getVlanIds(associatedData[1]?.profileConfiguration.apProfile.InfraModels[infraData.infraTypeId], infraData.venueId, infraData.infraItemId, {inheritData: associatedData[0], logPrefix, attachedNetwork});

            const apConfigParts = await Promise.all([
                this.unitBuilder(infraData.infraItemId, apProfileData, logPrefix),
                this.servicesBuilder(infraData, associatedData[2], apProfileData.services, rfProfileData, infraData.vxLanConfiguration, vlanList, logPrefix)
            ])
            const cloudHeader = this.configUtil.cloudHeaderBuilder(infraData.infraItemId, infraData.venueId, infraData.orgId, CATEGORY_AP);
            const metrics: apMetrics = _.cloneDeep(metricsObj);
            const ethernet: apEthernet = _.cloneDeep(apProfileData.ethernet);
            const radioData = _.cloneDeep(rfProfileData.radios);
            let allowedRadios = [] as any;
            radioData?.map((radio: any) => {allowedRadios.push(radio.band)});

            let ssidATF = false;

            radioData?.map((radio: any) => {
                if (radio.hasOwnProperty("airtime-mode") && radio["airtime-mode"] == 2) {
                    ssidATF = true;
                }
            });

            let servicesArray = [] as any;
            for (let key in apConfigParts[1]) {
                if (key !== "rrm" && key !== "vxlan_evpn" && key !== "radius-proxy") {
                    servicesArray.push(key);
                }
            }

            this.infoWithPrefix(logPrefix, `infraConfigBuilder: params: InfraItemId ${infraData.infraItemId} allowedRadios: ${JSON.stringify(allowedRadios)} servicesArray: ${JSON.stringify(servicesArray)} vlanMap : ${JSON.stringify(vlanMapping)}`)

            const interfaces = await this.interfaceBuilder(infraData, allowedRadios, servicesArray, infraData.vxLanConfiguration, vlanMapping, associatedData[2], ssidATF, identityId, logPrefix);
            console.log(JSON.stringify(interfaces, null, 2))
            var apConfiguration: apConfig = {
                "uuid": Math.floor(Date.now() / 1000),
                "cloud-header": cloudHeader,
                "unit": apConfigParts[0],
                "metrics": metrics,
                "ethernet": ethernet,
                "interfaces": interfaces,
                "radios": radioData,
                "services": apConfigParts[1]
            }

            this.infoWithPrefix(logPrefix, `infraConfigBuilder: InfraItemId ${infraData.infraItemId} final configuration: ${JSON.stringify(apConfiguration)}`)


            return apConfiguration;

        } catch (err) {
            this.errorWithPrefix(logPrefix,
                `infraConfigBuilder: [infraItemId:${infraData.infraItemId}] Error while creating whole configuration information :`, err
            );

            throw err;
        }
    }

    async generateDeterministicRandomString(input: string, length: number) {
        const hashHex = createHash("sha256").update(input).digest("hex");

        const characters = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789@#!^%$&";
        let randomString = "";

        for (let i = 0; i < length; i++) {
            const index = parseInt(hashHex.substring(i * 2, i * 2 + 2), 16) % characters.length;
            randomString += characters[index];
        }

        return randomString;
    }

    /**
     * Build the radios configuration for an AP based on its RF profile.
     * @param infraData - Infrastructure data containing rfProfileId, infraItemId, etc.
     * @param logPrefix - Optional log prefix for tracing.
     * @returns Array of radio configuration objects.
     */
    async buildApRadios(
        infraData: any,
        rfProfileData: any,
        logPrefix: string = '',
        identityId: any = ''
    ) {
        try {
            if (!rfProfileData?.radios) {
                this.infoWithPrefix(logPrefix, `buildApRadios -- user: ${identityId} infraItemId: ${infraData.infraItemId} No radios defined in RF profile`);
                return [];
            }
            const radioData = _.cloneDeep(rfProfileData?.radios);
            let allowedRadios = [] as any;
            radioData?.map((radio: any) => {allowedRadios.push(radio.band)});

            let ssidATF = false;

            radioData?.map((radio: any) => {
                if (radio.hasOwnProperty("airtime-mode") && radio["airtime-mode"] == 2) {
                    ssidATF = true;
                }
            });
            this.infoWithPrefix(logPrefix, `buildApRadios -- user: ${identityId} infraItemId: ${infraData.infraItemId} allowedRadios: ${JSON.stringify(allowedRadios)} ssidATF: ${ssidATF}`)
            return radioData
        } catch (err) {
            this.errorWithPrefix(logPrefix,
                `buildApRadios -- user: ${identityId} infraItemId: ${infraData.infraItemId} Error: `, err
            );
            throw err;
        }
    }

    async buildApServices(
        infraData: any,
        venueData: any,
        rfProfileData: any,
        vStackConfig: any,
        wiredPortMappings: any,
        venuePortMappings: any,
        vlanList: any,
        logPrefix: string = '',
        identityId: any = '',
        wiredPortList: any[] = []
    ) {
        try {

            this.infoWithPrefix(logPrefix, `buildApServices -- user: ${identityId} infraItemId: ${infraData.infraItemId} InfraData:${JSON.stringify(infraData)}
            venueData: ${JSON.stringify(venueData)}
            rfProfileData : ${JSON.stringify(rfProfileData)}
            vStackConfig: ${JSON.stringify(vStackConfig)}
            vlanList: ${JSON.stringify(vlanList)}`)

            let services: any = _.cloneDeep(servicesObj);
            let ieee80211xRadSec = false;

            services.lldp = await this.configUtil.createLLDPDescription(infraData, venueData, vlanList, logPrefix);

            this.infoWithPrefix(logPrefix, `buildApServices -- user: ${identityId} infraItemId: ${infraData.infraItemId} lldp information: ${JSON.stringify(services)}`)

            if (vStackConfig?.apConfig?.management?.ssh) {
                services["ssh"] = {"port": 22};
            }

            for (let serviceIndex in (rfProfileData?.services ?? {})) {
                if (rfProfileData?.services?.[serviceIndex] && Object.keys(rfProfileData?.services?.[serviceIndex]).length > 0) {
                    services[serviceIndex] = rfProfileData?.services?.[serviceIndex];
                }
            }

            // Combine all network ids
            const allNetworkIds = Util.sanitizeNumericArray([
                ...wiredPortMappings?.map((n: any) => n.networkId) || [],
                ...venuePortMappings?.map((n: any) => n.networkId) || []
            ]);

            // Find the network with the earliest created_at from the Network table
            let earliestNetwork: any = null;

            if (allNetworkIds.length > 0) {
                // Fetch all networks with their configuration from the Network table and pick the earliest
                // Only select networks where configuration.wired.authenticationType.ieee8021x exists (is not null)
                const placeholders = allNetworkIds.map((_: any, i: number) => `$${i + 1}`).join(',');
                const networkQuery = `
                    select network_id, network_name, configuration
                    from public."Network"
                    where network_id in (${placeholders})
                      and is_active=true
                      and (configuration->'wired'->'authenticationType'->'ieee8021x') is not null
                    order by created_at asc;
                `;
                const earliestNetworks = await this.infrastructureRepository.execute(networkQuery, allNetworkIds);
                if (earliestNetworks && earliestNetworks.length > 0) {
                    earliestNetwork = {networkId: earliestNetworks[0].network_id, configuration: earliestNetworks[0].configuration};
                    if (earliestNetworks.length > 1 && !infraData.ieeeNtwkAlr) {
                        const networkNames = [earliestNetworks[0].network_name];
                        this.infoWithPrefix(logPrefix, `buildApServices -- user: ${identityId} infraItemId: ${infraData.infraItemId} raising IEEE 802.1X network alarm for networks: ${JSON.stringify(networkNames)}`);
                        this.cloudEventUtil.createNetworkAlarm(infraData, networkNames, identityId, "Multiple networks with IEEE 802.1X authentication detected", "alr_15");
                        this.infrastructureRepository.updateById(infraData.infraItemId, {ieeeNtwkAlr: true});
                    } else if (earliestNetworks.length <= 1 && infraData.ieeeNtwkAlr) {
                        this.infoWithPrefix(logPrefix, `buildApServices -- user: ${identityId} infraItemId: ${infraData.infraItemId} clearing IEEE 802.1X network alarm, networks reduced to ${earliestNetworks.length}`);
                        this.cloudEventUtil.createAlertAck(infraData, identityId);
                        this.infrastructureRepository.updateById(infraData.infraItemId, {ieeeNtwkAlr: false});
                    }
                } else if (infraData.ieeeNtwkAlr) {
                    this.infoWithPrefix(logPrefix, `buildApServices -- user: ${identityId} infraItemId: ${infraData.infraItemId} clearing IEEE 802.1X network alarm, no IEEE networks found`);
                    this.cloudEventUtil.createAlertAck(infraData, identityId);
                    this.infrastructureRepository.updateById(infraData.infraItemId, {ieeeNtwkAlr: false});
                }
            }

            let networkConfig = earliestNetwork?.configuration || {};
            let ieee8021xObj = networkConfig?.wired?.authenticationType?.ieee8021x || {};
            var nasId = "";
            // You can now use earliestNetwork.networkId as needed
            if (ieee8021xObj && Object.keys(ieee8021xObj).length > 0) {
                if (ieee8021xObj["enable"]) {
                    services["ieee8021x"] = {
                        "use-local-certificates": true,
                        "mode": "radius",
                        "radius": {},
                        "ports": []
                    };
                    const portIds: string[] = [];
                    wiredPortMappings?.forEach((mapping: any) => {
                        if (mapping.networkId === earliestNetwork?.networkId) {
                            portIds.push(deriveApInterfaceName(mapping.portId, wiredPortList.length));
                        }
                    });
                    venuePortMappings?.forEach((mapping: any) => {
                        if (mapping.networkId === earliestNetwork?.networkId) {
                            portIds.push(deriveApInterfaceName(mapping.portId, wiredPortList.length));
                        }
                    });
                    services["ieee8021x"]["ports"] = portIds;
                    let ieee8021xRadiusObj = ieee8021xObj["radius"][0] || {};
                    if (networkConfig?.wired?.authenticationType?.advanceSettings?.nasId) {
                        if (networkConfig.wired.authenticationType.advanceSettings.nasId?.type == "Venue") {
                            services["ieee8021x"]["radius"]["nas-identifier"] = venueData.radiusLocation
                        } else if (networkConfig.wired.authenticationType.advanceSettings.nasId?.type == "Custom") {
                            services["ieee8021x"]["radius"]["nas-identifier"] = networkConfig.wired.authenticationType.advanceSettings.nasId.id;
                        }
                    }

                    nasId = services["ieee8021x"]["radius"]["nas-identifier"];

                    services["ieee8021x"]["radius"]["auth-server-addr"] = ieee8021xRadiusObj["server-host"];
                    services["ieee8021x"]["radius"]["auth-server-port"] = ieee8021xRadiusObj["server-authentication-port"];
                    services["ieee8021x"]["radius"]["auth-server-secret"] = ieee8021xRadiusObj["server-key"];
                    services["ieee8021x"]["radius"]["mac-address-bypass"] = networkConfig.wired.authenticationType.advanceSettings?.macAuth["mac-address-bypass"];

                } else {
                    delete services["ieee8021x"];
                }

            }

            services["radius-proxy"] = networkConfig?.wireless?.radSecSettings || {};
            if (services["radius-proxy"]?.enable) {
                delete services["radius-proxy"].enable;

                ieee80211xRadSec = true;
                let radSecProperties = {
                    "acct-server-addr": radSecStaticConfiguration.host,
                    "acct-server-port": radSecStaticConfiguration.accountingPort,
                    "acct-server-secret": radSecStaticConfiguration.secret,
                    // "auth-server-addr": radSecStaticConfiguration.host,
                    // "auth-server-port": radSecStaticConfiguration.authenticationPort,
                    // "auth-server-secret": radSecStaticConfiguration.secret,
                    "nas-identifier": nasId
                }

                services["ieee8021x"]["radius"] = {...services["ieee8021x"]["radius"], ...radSecProperties}

                if (services["radius-proxy"]?.realms && services["radius-proxy"].realms.length) {
                    services["radius-proxy"]?.realms.map((realm: any) => {
                        if (realm["use-local-certificates"]) {
                            delete realm["ca-certificate"]
                            delete realm["certificate"]
                            delete realm["private-key"]
                        }
                    })
                }

                // 2. Fetch all corresponding Network records
                var networks: any = [];
                if (allNetworkIds.length > 0) {
                    const placeholders = allNetworkIds.map((_: any, i: number) => `$${i + 1}`).join(',');
                    const networkQuery = `select configuration from public."Network" where network_id in (${placeholders}) and is_active=true`;
                    networks = await this.infrastructureRepository.execute(networkQuery, allNetworkIds);
                }

                // 3. Check for radSec
                const anyRadSec = networks.some((net: any) => (net.configuration?.radSec == true) || (net.configuration?.wireless && net.configuration?.wireless?.aaa && net.configuration?.wireless?.aaa?.radSec == true));

                // 4. Remove radius-proxy if no network has radSec
                if (!(anyRadSec || (services?.["ieee8021x"] && ieee80211xRadSec))) {
                    delete services["radius-proxy"];
                }


            } else {
                delete services["radius-proxy"];
            }

            this.infoWithPrefix(logPrefix, `buildApServices -- user: ${identityId} infraItemId: ${infraData.infraItemId} after nasid services: ${JSON.stringify(services)}`)

            if (infraData?.vxLanConfiguration && Object.keys(infraData.vxLanConfiguration).length > 0) {
                services["vxlan_evpn"] = infraData.vxLanConfiguration.vxlan_evpn
            }

            services["recovery-network"] = vStackConfig?.apConfig?.recoveryNetwork || "disabled";
            if (services?.["recovery-network"] == "enabled") {
                services["admin-ui"] = _.cloneDeep(maverickSSIDObj);
                services["admin-ui"]["wifi-key"] = Util.getRandomString(10);

                let randomPassword = await this.infraPasswordRepository.findOne({where: {infraItemId: infraData.infraItemId, isActive: true, passwordTypeId: 2}});

                if (randomPassword) {
                    services["admin-ui"]["wifi-key"] = this.configUtil.decryptRandomPassword(randomPassword.password, logPrefix);
                }

                delete services?.["recovery-network"];
            } else {
                delete services?.["recovery-network"];
            }

            this.infoWithPrefix(logPrefix, `buildApServices -- user: ${identityId} infraItemId: ${infraData.infraItemId} final services: ${JSON.stringify(services)}`)

            return services;


        } catch (err) {
            this.errorWithPrefix(logPrefix,
                `buildApServices -- user: ${identityId} infraItemId: ${infraData.infraItemId} Error: `, err
            );
            throw err;
        }
    }

    async buildApEthernetPorts(
        infraData: any,
        typeData: any,
        wiredPorts: any,
        wiredPortMappings: any,
        venuePortMappings: any,
        allNetworks: any[],
        logPrefix: string = '',
        identityId: any = ''
    ) {
        try {
            this.infoWithPrefix(logPrefix,
                `buildApEthernetPorts -- user: ${identityId} infraItemId: ${infraData.infraItemId} Building ethernet ports configuration`
            );

            const networkMap = new Map();
            allNetworks.forEach((network: any) => {
                networkMap.set(network.networkId, network);
            });

            // Filter to only access-type network mappings, one entry per port
            const filterToAccessType = (mappings: any[]): any[] => {
                const portMap = new Map<number, any>();
                (mappings || [])
                    .filter((mapping: any) => {
                        const network = networkMap.get(mapping.networkId);
                        return network && ACCESS_NETWORK_SERVICE_TYPES.includes(network.networkServiceType);
                    })
                    .forEach((mapping: any) => {
                        if (!portMap.has(mapping.portId)) {
                            portMap.set(mapping.portId, mapping);
                        }
                    });
                return Array.from(portMap.values());
            };

            const dedupedWiredMappings = filterToAccessType(wiredPortMappings);
            const dedupedVenueMappings = filterToAccessType(venuePortMappings);

            // Merge mappings with infra taking priority
            // Create a map of portId -> networkId from deduped infra mappings
            const infraPortMap = new Map<number, number>();
            dedupedWiredMappings.forEach((mapping: any) => {
                infraPortMap.set(mapping.portId, mapping.networkId);
            });

            // Build final port network mappings list starting with deduped infra mappings
            const portNetworkMappings: Array<{portId: number, networkId: number, infraItemId: number}> = dedupedWiredMappings.map((mapping: any) => ({
                portId: mapping.portId,
                networkId: mapping.networkId,
                infraItemId: mapping.infraItemId
            }));

            // Add deduped venue mappings only for ports not already mapped at infra level
            dedupedVenueMappings.forEach((mapping: any) => {
                if (!infraPortMap.has(mapping.portId)) {
                    portNetworkMappings.push({
                        portId: mapping.portId,
                        networkId: mapping.networkId,
                        infraItemId: infraData.infraItemId
                    });
                }
            });

            this.infoWithPrefix(logPrefix,
                `buildApEthernetPorts -- user: ${identityId} infraItemId: ${infraData.infraItemId} Port mappings after merge: ${JSON.stringify(portNetworkMappings)}`
            );

            // Group port mappings by portId
            const portMappingsMap = new Map<number, any[]>();
            portNetworkMappings.forEach((mapping: any) => {
                const list = portMappingsMap.get(mapping.portId) || [];
                list.push({networkId: mapping.networkId, network: networkMap.get(mapping.networkId)});
                portMappingsMap.set(mapping.portId, list);
            });

            // Create wiredPorts lookup map
            const wiredPortsMap = new Map();
            const allPorts: string[] = [];
            wiredPorts.forEach((port: any) => {
                wiredPortsMap.set(port.portId, port.portConfig);
                allPorts.push(deriveApInterfaceName(port.portId, wiredPorts.length));
            });

            const ethernetConfiguration: any[] = [];

            const portNameToNumber = new Map<string, number>(
                downlinkPortsOf(typeData).map(p => [deriveInterfaceName(p.portNumber), p.portNumber])
            );

            // Helper function to get port hardware specifications
            const getPortHardwareSpec = (portNumber: number, typeData: any): {maxSpeed: number} | null => {
                const portSpec = findPortByNumber(typeData, portNumber);
                return portSpec ? {maxSpeed: portSpec.speed} : null;
            };

            // Process each port
            for (const portName of allPorts) {
                const portNumber = portNameToNumber.get(portName) || 0;

                // Get port hardware specifications
                const portHardwareSpec = getPortHardwareSpec(portNumber, typeData);
                this.infoWithPrefix(logPrefix,
                    `buildApEthernetPorts -- user: ${identityId} infraItemId: ${infraData.infraItemId} Port ${portName}: Hardware spec maxSpeed:${portHardwareSpec?.maxSpeed || 'N/A'}`
                );

                const ethObj: any = _.cloneDeep(ethernetApObj);
                ethObj["select-ports"] = [portName];

                // Get port networks
                const portNetworks = portMappingsMap.get(portNumber) || [];
                this.infoWithPrefix(logPrefix,
                    `buildApEthernetPorts -- user: ${identityId} infraItemId: ${infraData.infraItemId} Port ${portName}: Assigned to ${portNetworks.length} network(s)`
                );

                // Get wiredPort config (overrides)
                const portConfig: any = wiredPortsMap.get(portNumber) || {};

                // Build port configuration from networks (base configuration)
                let baseConfig: any = {};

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

                    }
                }

                const rawSpeed = (portConfig?.speed && portConfig.speed !== INHERIT) ? portConfig.speed : baseConfig?.speed;
                if (rawSpeed === "auto") {
                    delete ethObj.speed; // auto-negotiation will determine speed, so we don't set it here
                } else if (typeof rawSpeed === "number") {
                    ethObj.speed = rawSpeed;
                    if (ethObj.speed && portHardwareSpec?.maxSpeed && ethObj.speed > portHardwareSpec.maxSpeed) {
                        this.infoWithPrefix(logPrefix,
                            `buildApEthernetPorts -- user: ${identityId} infraItemId: ${infraData.infraItemId} Port ${portName}: Capping final speed from ${ethObj.speed} to hardware max ${portHardwareSpec.maxSpeed}`
                        );
                        ethObj.speed = portHardwareSpec.maxSpeed;
                    }
                }

                const rawDuplex = (portConfig?.duplex && portConfig.duplex !== INHERIT) ? portConfig.duplex : baseConfig?.duplex;
                if (rawDuplex === "auto") {
                    delete ethObj.duplex;
                    // Note: auto-negotiation will determine duplex, so we don't set it here.
                }
                else if (rawDuplex === "half") {
                    ethObj.duplex = "half";
                }
                else if (rawDuplex === "full") {
                    ethObj.duplex = "full";
                }

                if (portConfig.enabled !== undefined && portConfig.enabled !== INHERIT) {
                    ethObj.enabled = portConfig.enabled;
                } else if (baseConfig.enabled !== undefined) {
                    ethObj.enabled = baseConfig.enabled;
                }

                ethernetConfiguration.push(ethObj);
            }

            this.infoWithPrefix(logPrefix,
                `buildApEthernetPorts -- user: ${identityId} infraItemId: ${infraData.infraItemId} ethernet ports: ${JSON.stringify(ethernetConfiguration)}`
            );

            return ethernetConfiguration;
        } catch (err) {
            this.errorWithPrefix(logPrefix,
                `buildApEthernetPorts -- user: ${identityId} infraItemId: ${infraData.infraItemId} Error: `, err
            );
            throw err;
        }
    }

    async buildApUnit(
        infraData: any,
        vStackConfig: any,
        logPrefix: string = '',
        identityId: any = ''
    ) {
        try {
            this.infoWithPrefix(logPrefix,
                `buildApUnit -- user: ${identityId} infraItemId: ${infraData.infraItemId} Building unit configuration`
            );

            const unitObj: any = _.cloneDeep(apUnitObj);

            //Leds
            if (vStackConfig?.apConfig?.leds != undefined) {
                unitObj["leds-active"] = vStackConfig.apConfig.leds;
            }

            // Random Password
            if (vStackConfig?.apConfig?.management?.randomPassword) {
                let randomPassword = await this.infraPasswordRepository.findOne({
                    where: {infraItemId: infraData.infraItemId, isActive: true, passwordTypeId: 1}
                });

                if (!randomPassword) {
                    this.infoWithPrefix(logPrefix, `buildApUnit: infraItemId: ${infraData.infraItemId} No active random password found, generating new one`);
                    randomPassword = await this.configUtil.createRandomPassword(infraData.infraItemId, 1, logPrefix);
                }

                unitObj["random-password"] = true;
                unitObj["system-password"] = this.configUtil.decryptRandomPassword(randomPassword.password, logPrefix);
            }

            this.infoWithPrefix(logPrefix,
                `buildApUnit -- user: ${identityId} infraItemId: ${infraData.infraItemId} unit configuration: ${JSON.stringify(unitObj)}`
            );

            return unitObj;
        } catch (err) {
            this.errorWithPrefix(logPrefix,
                `buildApUnit -- user: ${identityId} infraItemId: ${infraData.infraItemId} Error: `, err
            );
            throw err;
        }
    }

    async apInfraConfigBuilder(
        infraData: any,
        rfProfileData: any,
        identityId: any,
        logPrefix: string = ''
    ) {
        try {
            this.infoWithPrefix(logPrefix,
                `apInfraConfigBuilder -- user:${identityId} infraItemId: ${infraData.infraItemId} infraData: ${JSON.stringify(infraData)}`
            );
            this.infoWithPrefix(logPrefix,
                `apInfraConfigBuilder -- user:${identityId} infraItemId: ${infraData.infraItemId} rfProfileData: ${JSON.stringify(rfProfileData)}`
            );

            // Get infrastructure type data
            const typeData: any = await this.infraModelCache.get(infraData.infraTypeId);
            this.infoWithPrefix(logPrefix,
                `apInfraConfigBuilder -- user:${identityId} infraItemId: ${infraData.infraItemId} Type data: ${JSON.stringify(typeData)}`
            );

            // Get venue data
            const venueData = await this.venueRepository.findOne({
                where: {venueId: infraData.venueId, isActive: true}
            });
            this.infoWithPrefix(logPrefix,
                `apInfraConfigBuilder -- user:${identityId} infraItemId: ${infraData.infraItemId} Venue data: ${JSON.stringify(venueData)}`
            );

            // Get VStack configuration for the venue
            // Prefer siteId, then fall back to venueId, then infraData.venueId
            const vStackVenueId = venueData?.siteId ?? venueData?.venueId ?? infraData.venueId;
            let vStackConfig: any = {};
            if (vStackVenueId == null) {
                this.infoWithPrefix(
                    logPrefix,
                    `apInfraConfigBuilder -- user:${identityId} infraItemId: ${infraData.infraItemId} Unable to determine vStack venueId (siteId/venueId/infraData.venueId all null/undefined); using empty vStack configuration.`
                );
            } else {
                const vstackData = await this.venueRepository.execute(
                    `SELECT vs.* FROM public."vstack" vs WHERE vs.venue_id = $1 AND vs.is_active = true`,
                    [vStackVenueId]
                );
                vStackConfig = vstackData?.[0]?.vstack_config || {};
            }
            this.infoWithPrefix(logPrefix,
                `apInfraConfigBuilder -- user:${identityId} infraItemId: ${infraData.infraItemId} VStack config data: ${JSON.stringify(vStackConfig)}`
            );

            // Get wired ports
            const wiredPortList = await this.wiredPortsRepository.find({where: {infraItemId: infraData.infraItemId}, order: ["portId ASC"]});
            this.infoWithPrefix(logPrefix,
                `apInfraConfigBuilder -- user:${identityId} infraItemId: ${infraData.infraItemId} Wired ports data: count:${wiredPortList.length} ports:${JSON.stringify(wiredPortList)}`
            );

            // Get wired port to network mappings
            const wiredPortNetworks = await this.wiredPortNetworkMappingRepository.find({where: {infraItemId: infraData.infraItemId}});
            this.infoWithPrefix(logPrefix,
                `apInfraConfigBuilder -- user:${identityId} infraItemId: ${infraData.infraItemId} Wired port to network mappings: count:${wiredPortNetworks.length} mappings:${JSON.stringify(wiredPortNetworks)}`
            );

            // Get venue wired port to network mappings
            const venuePortNetworks = await this.venueNetworkPortMappingRepository.find({where: {venueId: infraData.venueId, infraTypeId: infraData.infraTypeId}});
            this.infoWithPrefix(logPrefix,
                `apInfraConfigBuilder -- user:${identityId} infraItemId: ${infraData.infraItemId} Venue wired port to network mappings: count:${venuePortNetworks.length} mappings:${JSON.stringify(venuePortNetworks)}`
            );

            // Collect all unique network IDs from both mapping sources
            const allNetworkIds = [
                ...wiredPortNetworks?.map((m: any) => m.networkId) || [],
                ...venuePortNetworks?.map((m: any) => m.networkId) || []
            ].filter((id, idx, arr) => id != null && arr.indexOf(id) === idx);

            // Get network configurations for all involved wired networks
            const allWiredNetworkData = allNetworkIds.length > 0
                ? await this.networkRepository.find({
                    where: {networkId: {inq: allNetworkIds}, isActive: true}
                })
                : [];

            const vlanList = await this.getVlanIdsV2(infraData, wiredPortNetworks, venuePortNetworks, allWiredNetworkData, {inheritData: wiredPortList, logPrefix, identityId});
            this.infoWithPrefix(logPrefix,
                `apInfraConfigBuilder -- user:${identityId} infraItemId: ${infraData.infraItemId} VLAN list created: ${JSON.stringify(vlanList)}`
            );

            const services = await this.buildApServices(infraData, venueData, rfProfileData, vStackConfig, wiredPortNetworks, venuePortNetworks, vlanList, logPrefix, identityId, wiredPortList);
            this.infoWithPrefix(logPrefix,
                `apInfraConfigBuilder -- user:${identityId} infraItemId: ${infraData.infraItemId} Services data: ${JSON.stringify(services)}`
            );

            const radioData = _.cloneDeep(rfProfileData?.radios);
            let allowedRadios = [] as any;
            radioData?.map((radio: any) => {allowedRadios.push(radio.band)});

            let ssidATF = false;

            radioData?.map((radio: any) => {
                if (radio.hasOwnProperty("airtime-mode") && radio["airtime-mode"] == 2) {
                    ssidATF = true;
                }
            });

            let servicesArray = [] as any;
            for (let key in services) {
                if (key !== "rrm" && key !== "vxlan_evpn" && key !== "radius-proxy") {
                    servicesArray.push(key);
                }
            }

            // Get VLAN mapping for interfaces
            let vlanMapping = await this.createVlanMapping(infraData, wiredPortList, wiredPortNetworks, venuePortNetworks, allWiredNetworkData, identityId, logPrefix);
            this.infoWithPrefix(logPrefix,
                `apInfraConfigBuilder -- user:${identityId} infraItemId: ${infraData.infraItemId} params: allowedRadios: ${JSON.stringify(allowedRadios)} servicesArray: ${JSON.stringify(servicesArray)} vlanMap : ${JSON.stringify(vlanMapping)}`
            );

            // Build configuration components in parallel
            const [cloudHeader, ethernetPorts, radios, interfaces, unit] = await Promise.all([
                this.configUtil.cloudHeaderBuilder(infraData.infraItemId, infraData.venueId, infraData.orgId, CATEGORY_AP),
                this.buildApEthernetPorts(infraData, typeData, wiredPortList, wiredPortNetworks, venuePortNetworks, allWiredNetworkData, logPrefix, identityId),
                this.buildApRadios(infraData, rfProfileData, logPrefix, identityId),
                this.interfaceBuilder(infraData, allowedRadios, servicesArray, infraData?.vxLanConfiguration, vlanMapping, venueData, ssidATF, identityId, logPrefix),
                this.buildApUnit(infraData, vStackConfig, logPrefix, identityId)
            ]);

            // Assemble final configuration
            const configuration: any = {
                "uuid": Math.floor(Date.now() / 1000),
                "cloud-header": cloudHeader,
                "unit": unit,
                "metrics": _.cloneDeep(metricsObj),
                "ethernet": ethernetPorts,
                "interfaces": interfaces,
                "services": services,
                "radios": radios
            };

            this.infoWithPrefix(logPrefix,
                `apInfraConfigBuilder -- user:${identityId} infraItemId:${infraData.infraItemId} Final configuration: ${JSON.stringify(configuration)}`
            );

            return configuration;
        } catch (err) {
            this.errorWithPrefix(logPrefix,
                `apInfraConfigBuilder -- user:${identityId} infraItemId:${infraData.infraItemId} Error: `, err
            );
            throw err;
        }

    }

    async getVlanIdsV2(infraData: any, wiredPortNetworks: any, venuePortNetworks: any, allWiredNetworkData: any, options?: {logPrefix?: string, attachedNetwork?: any, inheritData: any, identityId?: string}) {
        let {logPrefix = '', attachedNetwork, inheritData, identityId} = options || {};
        try {
            var vlanList = [] as any;
            var inheritLans = [] as any;
            let infraItemId = infraData.infraItemId;
            let venueId = infraData.venueId;

            this.infoWithPrefix(logPrefix, `getVlanIdsV2 -- user: ${identityId} infraItemId: ${infraItemId} venueId : ${venueId}`);

            let networkGetQuery = `select network.network_id, network.configuration from public."Network" network inner join (select * from public."WiredPortNetworkMapping" where infra_item_id = $1) wpnm on wpnm.network_id = network.network_id and network.is_active=true`

            attachedNetwork = attachedNetwork ?? await this.infrastructureRepository.execute(networkGetQuery, [infraItemId]);
            const attachedNetworkQuery = `select networkid as network_id from public."AttachedNetwork" where venueid = $1`;
            const infraNetworkQuery = `select network_id from public."InfraNetwork" where infra_item_id = $1`;

            const attachedNetworkIds = (await this.infrastructureRepository.execute(attachedNetworkQuery, [venueId]))?.map((n: any) => n.network_id);
            const infraNetworkIds = (await this.infrastructureRepository.execute(infraNetworkQuery, [infraItemId]))?.map((n: any) => n.network_id);

            const allNetworkIds = Util.sanitizeNumericArray(Array.from(new Set([
                ...attachedNetworkIds,
                ...infraNetworkIds
            ])));

            attachedNetwork = [];
            if (allNetworkIds.length > 0) {
                const placeholders = allNetworkIds.map((_: any, i: number) => `$${i + 1}`).join(',');
                const networkQuery = `select network_id, configuration from public."Network" where network_id in (${placeholders}) and is_active=true`;
                attachedNetwork = await this.infrastructureRepository.execute(networkQuery, allNetworkIds);
            }

            this.infoWithPrefix(logPrefix, `getVlanIdsV2 -- user: ${identityId} infraItemId: ${infraItemId} networks: ${JSON.stringify(attachedNetwork)}`);

            attachedNetwork?.map((network: any) => {
                if (network.configuration.vlan && !vlanList.includes(network.configuration.vlan)) {
                    vlanList.push(network.configuration.vlan);
                }
                if (network.configuration.general.untaggedVlan && !vlanList.includes(network.configuration.general.untaggedVlan)) {
                    vlanList.push(network.configuration.general.untaggedVlan);
                }
                if (Array.isArray(network.configuration.general.taggedVlan)) {
                    network.configuration.general.taggedVlan.forEach((taggedVlan: number) => {
                        if (!vlanList.includes(taggedVlan)) {
                            vlanList.push(taggedVlan);
                        }
                    });
                }
            })

            this.infoWithPrefix(logPrefix, `getVlanIdsV2 -- user: ${identityId} infraItemId: ${infraItemId} networkVlan: ${JSON.stringify(vlanList)}`);

            // Add VLANs from wiredPorts
            inheritData?.map((prt: any) => {
                const portConfig = prt.portConfig || {};
                if (portConfig.vlan != "inherit" && !vlanList.includes(portConfig.vlan) && (portConfig.status != false)) {
                    vlanList.push(portConfig.vlan);
                }

                if (portConfig.taggedVlans && Array.isArray(portConfig.taggedVlans)) {
                    portConfig.taggedVlans.forEach((taggedVlan: number) => {
                        if (!vlanList.includes(taggedVlan) && portConfig.status) {
                            vlanList.push(taggedVlan);
                        }
                    });
                }

                if (portConfig.vlan == "inherit") {
                    inheritLans.push(prt.portId);
                }
            });

            let wiredNetworks = [...wiredPortNetworks, ...venuePortNetworks];
            let wiredNetworksConfig = allWiredNetworkData;

            this.infoWithPrefix(logPrefix, `getVlanIdsV2 -- user: ${identityId} infraItemId: ${infraItemId} wiredNetworkData: ${JSON.stringify(allWiredNetworkData)}`);

            if (wiredNetworksConfig.length > 0) {
                // Create a map of port_id to network configuration
                const portIdToNetworkConfig = new Map<number, any>();
                wiredNetworks.forEach((mapping: any) => {
                    const networkConfig = wiredNetworksConfig.find((network: any) =>
                        wiredNetworks.some((m: any) => m.portId === mapping.portId && mapping.networkId === network.networkId)
                    );
                    if (networkConfig) {
                        portIdToNetworkConfig.set(mapping.portId, networkConfig.configuration);
                    }
                });

                wiredNetworks.forEach((port: any) => {
                    if (inheritLans.includes(port.portId)) {
                        const networkConfig = portIdToNetworkConfig.get(port.portId);
                        if (networkConfig) {
                            if (networkConfig.vlan && !vlanList.includes(networkConfig.vlan)) {
                                vlanList.push(networkConfig.vlan);
                            }
                            if (networkConfig.general?.untaggedVlan && !vlanList.includes(networkConfig.general.untaggedVlan) && networkConfig.wired.settings?.link?.enabled) {
                                vlanList.push(networkConfig.general.untaggedVlan);
                            }
                            if (Array.isArray(networkConfig.general?.taggedVlan) && networkConfig.wired.settings?.link?.enabled) {
                                networkConfig.general.taggedVlan.forEach((taggedVlan: number) => {
                                    if (!vlanList.includes(taggedVlan)) {
                                        vlanList.push(taggedVlan);
                                    }
                                });
                            }
                        }
                    }
                });
            }

            this.infoWithPrefix(logPrefix, `getVlanIdsV2 -- user: ${identityId} infraItemId: ${infraItemId} Final vlan list : ${JSON.stringify(vlanList)}`);
            return vlanList;
        } catch (err) {
            this.errorWithPrefix(logPrefix,
                `getVlanIdsV2 -- user: ${identityId} infraItemId: ${infraData?.infraItemId} Error while getting the vlans `, err
            );
        }
    }

    /**
     * Creates a VLAN mapping for the given infrastructure and wired port list.
     * This function determines which ports are assigned to which VLANs (tagged and untagged),
     * considering both direct infra-level and venue-level port-to-network mappings,
     * and resolves inheritance and port status.
     *
     * @param infraData - Infrastructure data object
     * @param wiredPortList - List of wired ports for the infra item
     * @param identityId - User or identity ID (for logging)
     * @param logPrefix - Optional log prefix for tracing
     * @returns VLAN mapping object with taggedVlans and untaggedVlans
     */
    async createVlanMapping(infraData: any, wiredPortList: any, wiredPortMappings: any, venuePortMappings: any, allWiredNetworkData: any, identityId: any, logPrefix: string = '') {
        try {
            this.infoWithPrefix(logPrefix, `createVlanMapping -- user: ${identityId} infraItemId:${infraData?.infraItemId}`);

            // Initialize VLAN mapping structure
            let vlanMapping = {
                taggedVlans: {},
                untaggedVlans: {"0": []}
            } as any;

            // Fetch network configurations for all involved networks
            const networks = allWiredNetworkData;

            // Build a map of portId to portName and portConfig for quick lookup
            const portIdToInfo = new Map<number, {portName: string, portConfig: any}>();
            wiredPortList.forEach((port: any) => {
                portIdToInfo.set(port.portId, {
                    portName: port.portName || (wiredPortList.length === 1 ? 'LAN' : `LAN${port.portId}`),
                    portConfig: port.portConfig
                });
            });

            // Build a combined list of port mappings with resolved status and configs
            const portMappings: Array<{portId: number, portName: string, portConfig: any, networkId: number, networkConfig: any, status: boolean}> = [];

            // Add infra-level mappings
            wiredPortMappings.forEach((mapping: any) => {
                const network: any = networks.find((n: any) => n.networkId === mapping.networkId);
                const portInfo: any = portIdToInfo.get(mapping.portId) || {};
                let status;
                if (portInfo.portConfig?.status !== undefined && portInfo.portConfig.status !== 'inherit') {
                    status = portInfo.portConfig.status;
                } else {
                    status = network?.configuration?.wired?.settings?.link?.enabled;
                }
                portMappings.push({
                    portId: mapping.portId,
                    portName: wiredPortList.length === 1 ? 'LAN' : `LAN${mapping.portId}`,
                    portConfig: portInfo.portConfig,
                    networkId: mapping.networkId,
                    networkConfig: network ? network.configuration : undefined,
                    status
                });
            });

            // Add venue-level mappings only if not already mapped at infra level
            venuePortMappings.forEach((mapping: any) => {
                if (!wiredPortMappings.some((m: any) => m.portId === mapping.portId)) {
                    const network: any = networks.find((n: any) => n.networkId === mapping.networkId);
                    const portInfo: any = portIdToInfo.get(mapping.portId) || {};
                    let status;
                    if (portInfo.portConfig?.status !== undefined && portInfo.portConfig.status !== 'inherit') {
                        status = portInfo.portConfig.status;
                    } else {
                        status = network?.configuration?.wired?.settings?.link?.enabled;
                    }
                    portMappings.push({
                        portId: mapping.portId,
                        portName: wiredPortList.length === 1 ? 'LAN' : `LAN${mapping.portId}`,
                        portConfig: portInfo.portConfig,
                        networkId: mapping.networkId,
                        networkConfig: network ? network.configuration : undefined,
                        status
                    });
                }
            });

            this.debugWithPrefix(logPrefix, `createVlanMapping -- user: ${identityId} infraItemId: ${infraData?.infraItemId} portMappings ${JSON.stringify(portMappings)}`);

            // Build VLAN mapping based on portMappings
            portMappings.forEach((port: any) => {
                if (port.status) {
                    // Handle untagged VLANs
                    if (port?.portConfig?.vlan !== undefined && port.portConfig.vlan !== 'inherit') {
                        const vlan = port.portConfig.vlan;
                        if (vlan > 0) {
                            if (vlanMapping.untaggedVlans[vlan]) {
                                vlanMapping.untaggedVlans[vlan] = [...vlanMapping.untaggedVlans[vlan], port.portName];
                            } else {
                                vlanMapping.untaggedVlans[vlan] = [port.portName];
                            }
                        } else if (vlan == 0) {
                            if (vlanMapping.untaggedVlans["0"]) {
                                vlanMapping.untaggedVlans["0"] = [...vlanMapping.untaggedVlans["0"], port.portName];
                            } else {
                                vlanMapping.untaggedVlans["0"] = [port.portName];
                            }
                        }
                    } else if (port.portConfig?.vlan === 'inherit') {
                        // Inherit untagged VLAN from network config if present
                        const inheritedVlan = port.networkConfig?.general?.untaggedVlan;
                        if (inheritedVlan !== undefined) {
                            if (vlanMapping.untaggedVlans[inheritedVlan]) {
                                vlanMapping.untaggedVlans[inheritedVlan] = [...vlanMapping.untaggedVlans[inheritedVlan], port.portName];
                            } else {
                                vlanMapping.untaggedVlans[inheritedVlan] = [port.portName];
                            }
                        }
                    }

                    // Handle tagged VLANs
                    if (port?.portConfig?.taggedVlans && port.portConfig.taggedVlans.length > 0) {
                        port.portConfig.taggedVlans.forEach((taggedVlan: number) => {
                            if (vlanMapping.taggedVlans[taggedVlan]) {
                                vlanMapping.taggedVlans[taggedVlan] = [...vlanMapping.taggedVlans[taggedVlan], port.portName];
                            } else {
                                vlanMapping.taggedVlans[taggedVlan] = [port.portName];
                            }
                        });
                    } else if (port.portConfig?.vlan === 'inherit') {
                        // Inherit tagged VLANs from network config if present
                        const inheritedTaggedVlans = port.networkConfig?.general?.taggedVlan;
                        if (inheritedTaggedVlans && inheritedTaggedVlans.length > 0) {
                            inheritedTaggedVlans.forEach((taggedVlan: number) => {
                                if (vlanMapping.taggedVlans[taggedVlan]) {
                                    vlanMapping.taggedVlans[taggedVlan] = [...vlanMapping.taggedVlans[taggedVlan], port.portName];
                                } else {
                                    vlanMapping.taggedVlans[taggedVlan] = [port.portName];
                                }
                            });
                        }
                    }
                }
            });

            // Validate total tagged VLANs does not exceed 20
            const taggedVlanCount = Object.keys(vlanMapping.taggedVlans).length;
            if (taggedVlanCount > 20) {
                this.errorWithPrefix(logPrefix, `createVlanMapping -- user: ${identityId} infraItemId:${infraData?.infraItemId} tagged VLAN limit exceeded: ${taggedVlanCount} tagged VLANs found, maximum 20 allowed`);
                Util.throwCustomError(400, ErrorMessage.MAX_TAGGED_VLANS_EXCEEDED, ErrorCode.MAX_TAGGED_VLANS_EXCEEDED);
            }

            return vlanMapping;
        } catch (err) {
            this.errorWithPrefix(logPrefix,
                `createVlanMapping -- user: ${identityId} infraItemId:${infraData?.infraItemId} Error while creating vlan map `, err
            );
        }
    }
}
