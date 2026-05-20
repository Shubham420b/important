import {BindingScope, inject, injectable} from "@loopback/core";
import {repository} from "@loopback/repository";
import {CATEGORY_AP, blockClientConfig, bridgeConfiguration, enterpriseSecurityMapping, passPhraseSecurityMapping, radSecStaticConfiguration, ssidMPSK, ssidOpenAAAObj, ssidOpenObj, ssidPskObj, ssidWPA2, wanObj, wanVlanObj} from "../constants";
import {
  AttachedNetworkRepository,
  InfraNetworkRepository,
  InfrastructureRepository,
  NetworkRepository,
  VenueRepository
} from "../repositories";
import {Request, RestBindings} from '@loopback/rest';
import {BaseLogger} from '../logging';
import _ from "lodash";
import {NUMBER_OF_SSID} from '../global';
import {CloudEventService} from './cloudevent.service';
import {ProfileService} from './profile.service';
import {RADIUS_REGEX} from '../models';
import {TipBindings, TipRestAPI} from '../components';
const crypto = require("crypto");

const algorithm = "aes-256-cbc";
const keyValue: any = process.env.AES_KEY || "";
const key: any = Buffer.from(keyValue, "hex");
const ivValue: any = process.env.AES_IV || "";
const iv: any = Buffer.from(ivValue, "hex");

@injectable({scope: BindingScope.TRANSIENT})
export class NetworkService extends BaseLogger{
  constructor(
    @repository(InfrastructureRepository)
    public infrastructureRepository: InfrastructureRepository,
    @repository(VenueRepository)
    public venueRepository: VenueRepository,
    @repository(NetworkRepository)
    public networkRepository: NetworkRepository,
    @repository(AttachedNetworkRepository)
    public attachedNetworkRepository: AttachedNetworkRepository,
    @repository(InfraNetworkRepository)
    public infraNetworkRepository: InfraNetworkRepository,
    @inject(TipBindings.REST_API) public tipService: TipRestAPI,
    @inject("services.profile-service") private profileService: ProfileService,
    @inject("services.cloudevent-service") private cloudEvent: CloudEventService,
    @inject(RestBindings.Http.REQUEST, {optional: true})
    protected req: Request,
  ) {
    super({
      method: req?.method || 'networkService',
      identifier: `user:${(req?.headers?.user as any)?.sub || 'networkService'}`,
      url: req?.url || 'URL//',
      os: Util.currentOS(req?.headers),
      browser: Util.currentBrowser(req?.headers)
    })
  }

  generateRoamingOKC(identityId:any) {
    try {
      this.info(`generateRoamingOKC: [${identityId}]`)

      let roamingKey = crypto.randomBytes(32).toString("hex");
      let cipher = crypto.createCipheriv(algorithm, key, iv);
      let encrypted = cipher.update(roamingKey);
      encrypted = Buffer.concat([encrypted, cipher.final()]);

      encrypted = encrypted.toString("hex")

      if (encrypted.length < 64) {
        encrypted = encrypted.padEnd(64, "0"); // Pad with zeros if too short
      } else if (encrypted.length > 64) {
        encrypted = encrypted.substring(0, 64); // Truncate if too long
      }

      return encrypted;

    } catch (error) {
      this.error(`generateRoamingOKC: [${identityId}] Error: ${Util.stringifyError(error)}`)
    }
    }

  async validateExternalServer(network:any, identityId:any){
    try {

      this.info(`validateExternalServer: user:${identityId} network: ${JSON.stringify(network)}`)

      if(!network.configuration.radSec){

        if (!network.configuration.radius) {
          Util.throwCustomError(
            422,
            ErrorMessage.RADIUS_REQUIRED,
            ErrorCode.RADIUS_REQUIRED
          );
        }
        if (
          !RADIUS_REGEX.test(
            network.configuration.radius
          )
        ) {
          Util.throwCustomError(
            422,
            ErrorMessage.INVALID_RADIUS_HOST,
            ErrorCode.INVALID_RADIUS_HOST
          );
        }
        if (!network.configuration.AuthPort) {
          Util.throwCustomError(
            422,
            ErrorMessage.AUTHORIZATION_PORT_REQUIRED,
            ErrorCode.AUTHORIZATION_PORT_REQUIRED
          );
        }
        if (!network.configuration.AccPort) {
          Util.throwCustomError(
            422,
            ErrorMessage.ACCOUNTING_PORT_REQUIRED,
            ErrorCode.ACCOUNTING_PORT_REQUIRED
          );
        }
        if (!network.configuration.secret) {
          Util.throwCustomError(
            422,
            ErrorMessage.ACCOUNTING_PORT_REQUIRED,
            ErrorCode.ACCOUNTING_PORT_REQUIRED
          );
        }

      }

      if (network.configuration.enable_COA) {
        if (!network.configuration.COA_host) {
          Util.throwCustomError(
            422,
            ErrorMessage.COA_CONFIG_REQUIRED,
            ErrorCode.COA_CONFIG_REQUIRED
          );
        }
        if (!network.configuration.COA_port) {
          Util.throwCustomError(
            422,
            ErrorMessage.COA_CONFIG_REQUIRED,
            ErrorCode.COA_CONFIG_REQUIRED
          );
        }
        if (!network.configuration.COA_secret) {
          Util.throwCustomError(
            422,
            ErrorMessage.COA_CONFIG_REQUIRED,
            ErrorCode.COA_CONFIG_REQUIRED
          );
        }
      }

    } catch (err) {
      this.error(
        `validateExternalServer: user:${identityId} Error while validating external server :  ${Util.stringifyError(err)}`
      );
      Util.throwInternalError(err);
    }
  }

  async validatePassPhraseNetwork(network:any, identityId:any){
    try {

      this.info(`validatePassPhraseNetwork: user:${identityId} network: ${JSON.stringify(network)}`)

      if(!network.configuration.securityType){
        Util.throwCustomError(
          422,
          ErrorMessage.SECURITY_TYPE_REQUIRED,
          ErrorCode.SECURITY_TYPE_REQUIRED
        );
      }

      if (network.configuration.securityType != "WPA3" && network.configuration.securityType != "WPA3-Transition") {
        const present6G = await this.profileService.G6Present(
          network.configuration.wifiBands
        );

        if (present6G) {
          this.error(
            `Error: You cannot enable 6G Band in this network`
          );
          Util.throwCustomError(
            400,
            ErrorMessage.G6_NOT_SUPPORTED,
            ErrorCode.G6_NOT_SUPPORTED
          );
        }
      }


      if (!network.configuration.aaaMacAuth) {
        if (network.configuration.radius) {
          Util.throwCustomError(
            422,
            ErrorMessage.RADIUS_NOT_REQUIRED,
            ErrorCode.RADIUS_NOT_REQUIRED
          );
        }
      }

      if (!network.configuration.password) {
        this.error(
          `Error: Password is required`
        );
        Util.throwCustomError(
          422,
          ErrorMessage.PASSWORD_REQUIRED,
          ErrorCode.PASSWORD_REQUIRED
        );
      }

      if(network.configuration.securityType === "WPA3"){
        if(network.configuration.ieee80211w !== "required"){
          this.error(
            `Error: Invalid IEEE80211W parameter sent`
          );
          Util.throwCustomError(
            422,
            ErrorMessage.INVALID_80211W,
            ErrorCode.INVALID_80211W
          );
        }
      }

      if(network.configuration.securityType === "WPA3-Transition"){
        if(network.configuration.ieee80211w === "disabled"){
          this.error(
            `Error: Invalid IEEE80211W parameter sent`
          );
          Util.throwCustomError(
            422,
            ErrorMessage.INVALID_80211W,
            ErrorCode.INVALID_80211W
          );
        }
      }

      if (network.configuration.aaaMacAuth) {

        await this.validateExternalServer(network, identityId);

      }




    } catch (err) {
      this.error(
        `validatePassPhraseNetwork: user:${identityId} Error validating passphrase network :  ${Util.stringifyError(err)}`
      );
      Util.throwInternalError(err);
    }
  }

  async validateOpenNetwork(network:any, identityId:any){
    try {

      this.info(`validateOpenNetwork: user:${identityId} network: ${JSON.stringify(network)}`)

      if (!network.configuration.aaaMacAuth) {
        if (network.configuration.radius) {
          Util.throwCustomError(
            422,
            ErrorMessage.RADIUS_NOT_REQUIRED,
            ErrorCode.RADIUS_NOT_REQUIRED
          );
        }
      }

      if (network.configuration.password) {
        this.error(
          `Error: Open Network doesn't has passwords`
        );
        Util.throwCustomError(
          422,
          ErrorMessage.PASSWORD_NOT_REQUIRED,
          ErrorCode.PASSWORD_NOT_REQUIRED
        );
      }

      if (network.configuration.aaaMacAuth) {

        await this.validateExternalServer(network, identityId);

      }


    } catch (err) {
      this.error(
        `validateOpenNetwork: user:${identityId} Error validating open network :  ${Util.stringifyError(err)}`
      );
      Util.throwInternalError(err);
    }
  }

  async validateNetworkRequest(network:any, identId: any){

    try {
      this.info(`validateNetworkRequest:user:${identId} network: ${JSON.stringify(network)}`);

      if (!network) {
        this.error(
          `Error: No body sent by user ${identId}`
        );
        Util.throwCustomError(
          400,
          ErrorMessage.EMPTY_BODY,
          ErrorCode.EMPTY_BODY
        );
      }

      if (Object.keys(network).length == 0) {
        this.error(
          `Error: ${ErrorMessage.EMPTY_BODY
          }`
        );
        Util.throwCustomError(
          400,
          ErrorMessage.EMPTY_BODY,
          ErrorCode.EMPTY_BODY
        );
      }

      if (network?.networkName !== network?.configuration?.name) {
        this.error(
          `Error: Network Name and SSID doesn't match`
        );
        Util.throwCustomError(
          422,
          ErrorMessage.SSID_NOT_MATCH,
          ErrorCode.SSID_NOT_MATCH
        );
      }

      if (network.configuration.clientIsolation != 'NETWORK' && network.configuration.allowedMacs?.length > 0) {
        this.error(`Error: ${ErrorMessage.CLIENT_ISOLATION_FOR_NETWORK}`);
        Util.throwCustomError(
          422,
          ErrorMessage.CLIENT_ISOLATION_FOR_NETWORK,
          ErrorCode.CLIENT_ISOLATION_FOR_NETWORK
        );
      }

      const isPassphrase: boolean = await networkTypeCache.isPassphrase(network.networkTypeId)

      const isPublic: boolean = await networkTypeCache.isPublic(network.networkTypeId)

      const isEnterprise_AAA: boolean = await networkTypeCache.isEnterprise_AAA(network.networkTypeId)

      const isMPSK: boolean = await networkTypeCache.isMPSK(network.networkTypeId)

      if(network?.configuration?.wifiBands.includes("6G") && (isPublic || isEnterprise_AAA)){
        this.error(
          `Error: You cannot enable 6G Band in this network`
        );
        Util.throwCustomError(
          400,
          ErrorMessage.G6_NOT_SUPPORTED,
          ErrorCode.G6_NOT_SUPPORTED
        );
      }

      if((isEnterprise_AAA || isMPSK) && network?.configuration?.captive){
        this.error(
          `Error: Captive portal is not supported by these network types`
        );
        Util.throwCustomError(
          400,
          ErrorMessage.CAPTIVE_NOT_SUPPORTED,
          ErrorCode.CAPTIVE_NOT_SUPPORTED
        );
      }

      if(isEnterprise_AAA){
        if(!network.configuration.securityType){
          Util.throwCustomError(
            422,
            ErrorMessage.SECURITY_TYPE_REQUIRED,
            ErrorCode.SECURITY_TYPE_REQUIRED
          );
        }
      }

      if(isPassphrase){
        await this.validatePassPhraseNetwork(network, identId);
      }else if(isPublic){
        await this.validateOpenNetwork(network, identId);
      }


      if (isMPSK || isEnterprise_AAA) {

        if (network?.configuration?.password) {
          Util.throwCustomError(
            422,
            ErrorMessage.PASSWORD_NOT_REQUIRED,
            ErrorCode.PASSWORD_NOT_REQUIRED
          );
        }

        await this.validateExternalServer(network, identId);

      }else{
        if(network?.configuration?.roamingOKC){
          this.error(
            `Error: ${ErrorMessage.OKC_NOT_SUPPORTED}`
          );
          Util.throwCustomError(
            422,
            ErrorMessage.OKC_NOT_SUPPORTED,
            ErrorCode.OKC_NOT_SUPPORTED
          );
        }
      }

      const networkTypeObj = await global.networkTypeCache.get(
        network.networkTypeId
      );
      this.debug(
        `networkTypeObj: ${JSON.stringify(networkTypeObj)}`
      );
      if (!networkTypeObj) {
        this.error(
          `Error: ${ErrorMessage.NETWORKTYPE_NOT_FOUND}`
        );
        Util.throwCustomError(
          422,
          ErrorMessage.NETWORKTYPE_NOT_FOUND,
          ErrorCode.NETWORKTYPE_NOT_FOUND
        );
      }


    } catch (e) {
      this.error(
        `validateNetworkRequest: Error while validating request :  ${Util.stringifyError(e)}`
      );
      Util.throwInternalError(e);
    }
  }

  async createVenueNetworks(venues:any, networkId:number, identityId:any){
    try {

      this.info(`createVenueNetworks: user:${identityId} venues ${JSON.stringify(venues)} networkId: ${networkId}`)

      if (!venues || (Array.isArray(venues) && !venues.length)) {
        return;
      }

      const insertQuery = `insert into public."AttachedNetwork" (networkid,venueid) values ${venues.map((id: number) => `(${networkId},${id})`).join()};`;

      this.info(`deleteVenueNetworks: user:${identityId} query: ${JSON.stringify(insertQuery)}`)

      let response = await this.attachedNetworkRepository.execute(insertQuery);

      return response;

    } catch (err) {
      this.error(
        `createVenueNetworks: user:${identityId} Error while creating venue networks :  ${Util.stringifyError(err)}`
      );
    }
  }

  async deleteVenueNetworks(venues:any, networkId:number, identityId:any){
    try {

      this.info(`deleteVenueNetworks: user:${identityId} venues ${JSON.stringify(venues)} networkId: ${networkId}`)

      if (!venues || (Array.isArray(venues) && !venues.length)) {
        return;
      }

      const deleteQuery = `delete from public."AttachedNetwork" where venueid in(${venues.join(',')}) and networkid = ${networkId}`;

      this.info(`deleteVenueNetworks: user:${identityId} query: ${JSON.stringify(deleteQuery)}`)

      let response = await this.attachedNetworkRepository.execute(deleteQuery);

      return response;

    } catch (err) {
      this.error(
        `deleteVenueNetworks: user:${identityId} Error while deleting venue networks :  ${Util.stringifyError(err)}`
      );
    }
  }

  async createInfraNetworks(infrastructures:any, networkId:number, identityId:any){
    try {

      this.info(`createInfraNetworks: user:${identityId} infrastructures ${JSON.stringify(infrastructures)} networkId: ${networkId}`)

      if (!infrastructures || (Array.isArray(infrastructures) && !infrastructures.length)) {
        return;
      }

      const insertQuery = `insert into public."InfraNetwork" (network_id,infra_item_id) values ${infrastructures.map((id: number) => `(${networkId},${id})`).join()};`;

      this.info(`createInfraNetworks: user:${identityId} query: ${JSON.stringify(insertQuery)}`)

      let response = await this.infrastructureRepository.execute(insertQuery);

      return response;

    } catch (err) {
      this.error(
        `createInfraNetworks: user:${identityId} Error while creating infra networks :  ${Util.stringifyError(err)}`
      );
    }
  }

  async deleteInfraNetworks(infrastructures:any, networkId:number, identityId:any){
    try {

      this.info(`deleteInfraNetworks: user:${identityId} infrastructures ${JSON.stringify(infrastructures)} networkId: ${networkId}`)

      if (!infrastructures || (Array.isArray(infrastructures) && !infrastructures.length)) {
        return;
      }

      const deleteQuery = `delete from public."InfraNetwork" where infra_item_id in(${infrastructures.join(',')}) and network_id = ${networkId}`;

      this.info(`deleteInfraNetworks: user:${identityId} query: ${JSON.stringify(deleteQuery)}`)

      let response = await this.infrastructureRepository.execute(deleteQuery);

      return response;

    } catch (err) {
      this.error(
        `deleteInfraNetworks: user:${identityId} Error while deleting infra networks :  ${Util.stringifyError(err)}`
      );
    }
  }

  async unassignSameVenueNetwork(venues: any, orgId: any, networkName: any, newNetworkId: any, identId: any){
    try {
      this.info(`unassignSameVenueNetwork: user:${identId} Venues ${JSON.stringify(venues)} orgId: ${orgId} networkName: ${networkName} newNetworkId: ${newNetworkId}`);

      if (!venues || (Array.isArray(venues) && !venues.length)) {
        return;
      }

      venues.map(async (venueId:any) => {

        // Use parameterized query to prevent SQL injection
        const selectQuery = `select network_name,network_id from public."Network" network
          inner join (select networkid from public."AttachedNetwork" where venueid = $1) net
          on network.network_id = net.networkid
          where network.network_name = $2 and network.network_id != $3 and network.is_active = true`;

        let networkList:any = await this.networkRepository.execute(selectQuery, [venueId, networkName, newNetworkId]);

        this.info(`unassignSameNetwork: Venue ${venueId} networks: ${JSON.stringify(networkList)}`);

        networkList = networkList.map((net:any) => net.network_id);

        if(networkList.length > 0){
          let deleteQuery = `delete from public."AttachedNetwork" where venueid = ${venueId} and networkid in (${networkList.join()})`

          let response = await this.attachedNetworkRepository.execute(deleteQuery);

          this.info(`unassignSameNetwork: Venue ${venueId} orgId: ${orgId} networkName: ${networkName} response: ${response}`);
        }

      })

    } catch (e) {
      this.error(
        `unassignSameVenueNetwork: user:${identId} Error while removing same venue networks :  ${Util.stringifyError(e)}`
      );
      Util.throwInternalError(e);
    }
  }


  async unassignSameInfraNetwork(infrastructures: any, orgId: any, networkName: any, newNetworkId: any, identId: any){
    try {
      this.info(`unassignSameInfraNetwork: user:${identId} infrastructures ${JSON.stringify(infrastructures)} orgId: ${orgId} networkName: ${networkName} newNetworkId: ${newNetworkId}`);

      if (!infrastructures || (Array.isArray(infrastructures) && !infrastructures.length)) {
        return;
      }

      infrastructures.map(async (infraId:any) => {

        // Use parameterized query to prevent SQL injection
        const selectQuery = `select network_name,network.network_id from public."Network" network
          inner join (select network_id from public."InfraNetwork" where infra_item_id = $1) net
          on network.network_id = net.network_id
          where network.network_name = $2 and network.network_id != $3 and network.is_active = true`;

        let networkList:any = await this.networkRepository.execute(selectQuery, [infraId, networkName, newNetworkId]);

        this.info(`unassignSameNetwork: InfraItemId ${infraId} networks: ${JSON.stringify(networkList)}`);

        networkList = networkList.map((net:any) => net.network_id);

        if(networkList.length > 0){
          let deleteQuery = `delete from public."InfraNetwork" where infra_item_id = ${infraId} and network_id in (${networkList.join()})`

          let response = await this.infrastructureRepository.execute(deleteQuery);

          this.info(`unassignSameNetwork: infraItemId ${infraId} orgId: ${orgId} networkName: ${networkName} response: ${response}`);
        }

      })

    } catch (e) {
      this.error(
        `unassignSameInfraNetwork: user:${identId} Error while removing same Infra networks :  ${Util.stringifyError(e)}`
      );
      Util.throwInternalError(e);
    }
  }

  async unassignSameNetwork(venues: any, orgId: any, networkName: any, newNetworkId: any, infrastructures: any, identId: any){
    try {
      this.info(`unassignSameNetwork: user:${identId} Venues ${JSON.stringify(venues)} orgId: ${orgId} networkName: ${networkName} newNetworkId: ${newNetworkId} infrastructures: ${JSON.stringify(infrastructures)}`);

      var ven = _.cloneDeep(venues);;
      var infras = _.cloneDeep(infrastructures);

      await this.unassignSameVenueNetwork(ven, orgId ,networkName, newNetworkId, identId);

      await this.unassignSameInfraNetwork(infras, orgId ,networkName, newNetworkId, identId);


    } catch (e) {
      this.error(
        `unassignSameNetwork: user:${identId} Error while removing same networks :  ${Util.stringifyError(e)}`
      );
      Util.throwInternalError(e);
    }
  }

  async buildSSIDs(infraData:any, atf:boolean, identId: any, timeZoneOffset: number){
    try {
      this.info(`buildSSIDs: user:${identId} infraData: ${JSON.stringify(infraData)} atf: ${atf}`);

      let ntkAlert = false;
      let venueId = infraData.venueId;
      let infraItemId = infraData.infraItemId;

      const networksAttached = await Promise.all([
        this.infraNetworkRepository.find({where: {infraItemId: infraItemId}}),
        this.attachedNetworkRepository.find({where: {venueId: venueId}})
      ])

      this.info(`buildSSIDs: user:${identId} venueId ${venueId} attachednetworks: ${JSON.stringify(networksAttached[0])}`);
      this.info(`buildSSIDs: user:${identId} infraItemId ${infraItemId}  attachednetworks: ${JSON.stringify(networksAttached[1])}`);

      let infraNets = networksAttached[0].map((net:any) => net.networkId);
      let venueNets = networksAttached[1].map((net:any) => {
        if(!infraNets.includes(net.networkId) && net.networkId){
          return net.networkId;
        }
      });

      let infraSets = new Set(infraNets);
      let venueSets = new Set(venueNets);

      infraNets = Array.from(infraSets);
      venueNets = Array.from(venueSets);

      var networksRemoveFromVenue = 0;
      var venueNetworks = _.cloneDeep(venueNets);

      this.info(`buildSSIDs: user:${identId} venueId ${venueId} count: ${venueNets.length} networks: ${JSON.stringify(venueNets)}`);
      this.info(`buildSSIDs: user:${identId} infraItemId ${infraItemId} count: ${infraNets.length} networks: ${JSON.stringify(infraNets)}`);

      if((infraNets.length + venueNets.length) > NUMBER_OF_SSID){
        networksRemoveFromVenue = (venueNets.length + infraNets.length) - NUMBER_OF_SSID;

        this.info(`buildSSIDs: user:${identId} infraItemId: ${infraItemId} networksRemoveFromVenue ${networksRemoveFromVenue}`);

        if((!infraData.networkAlert)){

          let netId:any = venueNets.slice().sort((a, b) => b - a).slice(0, networksRemoveFromVenue);
          venueNetworks = venueNetworks.filter((networkId:any) => !netId.includes(networkId));

          const remaningNetworks = await this.networkRepository.find({
            where: {
              networkId: {inq: netId},
              isActive: true,
            }
          })

          this.info(`buildSSIDs: user:${identId} infraItemId: ${infraItemId} networksUnassigned ${JSON.stringify(remaningNetworks)}`);

          let netNames = remaningNetworks.map((net:any) => net.networkName);

          this.cloudEvent.createNetworkAlarm(infraData, netNames,identId);
          ntkAlert = true;
          this.infrastructureRepository.updateById(infraItemId, {networkAlert: true});

        }
      }

      if((!ntkAlert) && infraData.networkAlert) {
        this.cloudEvent.createAlertAck(infraData, identId);
        this.infrastructureRepository.updateById(infraItemId, {networkAlert: false});
      }


      let networksData = await Promise.all([
        this.networkRepository.find({
          where: {networkId: {inq:infraNets}, isActive: true},
          limit: NUMBER_OF_SSID
        }),
        this.networkRepository.find({
          where: {networkId: {inq:venueNetworks}, isActive: true},
          order: ['networkId ASC']
        }),

      ])

      let createNets = [] as any;
      let presentNetworkNames = [] as any;

      networksData[0].map((net:any) => {
        if(!presentNetworkNames.includes(net.networkName)){
          presentNetworkNames.push(net.networkName);
          createNets.push(net);
        }
      })

      networksData[1].map((net:any) => {
        if(!presentNetworkNames.includes(net.networkName)){
          presentNetworkNames.push(net.networkName);
          createNets.push(net);
        }
      })

      this.info(`buildSSIDs: user:${identId} infraItemId: ${infraItemId} venueNetworks ${JSON.stringify(networksData[1])}`);
      this.info(`buildSSIDs: user:${identId} infraItemId: ${infraItemId} InfraNetworks ${JSON.stringify(networksData[0])}`);

      let mergedData = await this.mergeSSIDs(createNets, infraItemId, identId);
      this.info(`buildSSIDs: user:${identId} infraItemId: ${infraItemId} mergedNetworks ${JSON.stringify(mergedData)}`);

      let interfaces = await this.createInterfaces(mergedData, atf, timeZoneOffset);

      this.info(`buildSSIDs: user:${identId} infraItemId: ${infraItemId} interfaces ${JSON.stringify(interfaces)}`);

      return interfaces

    } catch (e) {
      this.error(
        `unassignSameNetwork: user:${identId} Error while removing same networks :  ${Util.stringifyError(e)}`
      );
      Util.throwInternalError(e);
    }
  }

  async mergeSSIDs(networks: any, infraItemId: any, identityId: any) {

    try {

      this.info(`mergeSSIDs: user:${identityId} infraItemId: ${infraItemId} networks ${JSON.stringify(networks)}`)

      var networkAttached = {} as any;
      var vlanSSID = [] as any;
      var nonVlanSSID = [] as any;
      if (
        !networks ||
        (networks && !Array.isArray(networks)) ||
        (networks && Array.isArray(networks) && !networks.length)
      ) {
        networkAttached.vlanNetworks = vlanSSID;
        networkAttached.nonVlanNetworks = nonVlanSSID;
        return networkAttached;
      }

      let blockedClientObj = {} as any;

      await networks.reduce(async(acc:any, networkPresent:any) => {

        await acc;
        let blockNetworkQuery = `select client.*,block.banned_date from public."BlockClient" client inner join (select * from public."BlockNetwork" where network_id = ${networkPresent.networkId}) block on block.block_client_id = client.block_client_id and client.is_active=true`

        let response = await this.networkRepository.execute(blockNetworkQuery);
        let macAddressArray = [] as any;

        response.map((client:any) => {macAddressArray.push(client.mac.replace(/.{2}/g, '$&:')?.slice(0,-1))});

        blockedClientObj[networkPresent.networkId] = macAddressArray
        return acc;
      },{})

      this.info(
        `/mergeSSIDs --user:${identityId} infraItemId:${infraItemId} Blocked Addresses: ${JSON.stringify(blockedClientObj)}`
      );

      networks.map((networkPresent: any) => {
        var tempObj = {} as any;

        let newConf = _.cloneDeep(networkPresent.configuration);
        newConf.blockClients = blockedClientObj[networkPresent.networkId]
        newConf.networkId = (networkPresent.networkId) + '';

        if (networkPresent.configuration.vlan) {

          let presentVlan = vlanSSID.find(
            (vlanObj: any) => vlanObj.vlan === networkPresent.configuration.vlan
          );

          if (presentVlan) {
            presentVlan.ssids.push(newConf);
          } else {
            tempObj.vlan = networkPresent.configuration.vlan;
            tempObj.ssids = [newConf] as any;
            vlanSSID.push(tempObj);
          }
        } else {
          nonVlanSSID.push(newConf);
        }
      });

      networkAttached.vlanNetworks = vlanSSID;
      networkAttached.nonVlanNetworks = nonVlanSSID;

      this.info(
        `/mergeSSIDs --user:${identityId} infraItemId:${infraItemId} Networks to be created : ${JSON.stringify(networkAttached)}`
      );

      return networkAttached;


    } catch (err) {
      this.error(
        `mergeSSIDs: user:${identityId} infraItemId: ${infraItemId} Error while merging infra networks :  ${Util.stringifyError(err)}`
      );
    }
  }







  clientIsolationBuilder(network:any, isolation:any){

    try {
      this.info(`clientIsolationBuilder: network: ${JSON.stringify(network)} isolation: ${JSON.stringify(isolation)}`);

      if(isolation === "AP"){
        network["isolate-clients"] = true;
        network["isolate-hosts"] = true;
        network["isolate-network"] = false;
      }else if(isolation === "NETWORK"){
        network["isolate-clients"] = true;
        network["isolate-hosts"] = false;
        network["isolate-network"] = true;
      }else if(isolation === "OFF"){
        delete network["proxy-arp"]
      }

      return network



    } catch (e) {
      this.error(
        `clientIsolationBuilder: Error while building clientIsolationBuilder :  ${Util.stringifyError(e)}`
      );
      Util.throwInternalError(e);
    }
  }

  createUniqueDomainIdentifier(){

    try {

      const charSet = "ABCDEF0123456789";
      const length = charSet.length;

      let uniqueIdentifier = "";
      for (let i = 0; i < 4; i++) {
        uniqueIdentifier += charSet.charAt(Math.floor(Math.random() * length));
      }

      this.info(`createUniqueDomainIdentifier: unique domain identifier:${uniqueIdentifier}`);
      return uniqueIdentifier;

    } catch (e) {
      this.error(
        `createUniqueDomainIdentifier: Error while building domain identifier :  ${Util.stringifyError(e)}`
      );
      Util.throwInternalError(e);
    }

  }

  createBaseNetworkObject(network: any, ssidObj: any, atf: boolean, timeZoneOffset: number) {

    try {
      this.info(`createBaseNetworkObject: network: ${JSON.stringify(network)} ssidObj : ${JSON.stringify(ssidObj)} atf: ${atf}`);

      if(network?.schedule && network?.schedule.length > 0) {
        ssidObj["ap-schedule"] = this.adjustScheduleByTimezone(network?.schedule, timeZoneOffset)
      }

      this.info(`createBaseNetworkObject: After schedule ssidObj: ${JSON.stringify(ssidObj)}`);

      if(network.blockClients.length && !(network.aaaMacAuth && network.networkTypeId == 2)){
        let blockConfig = JSON.parse(JSON.stringify(blockClientConfig));
        blockConfig["access-control-list"]["mac-address"] = network.blockClients;
        ssidObj["access-control-list"] = blockConfig["access-control-list"]
      }

      if(network?.captive && network?.captive?.enable){
        delete network.captive.enable;
        ssidObj["captive"] = network.captive;
        ssidObj["services"] = ["captive"]
      }

      if(atf){
        ssidObj["airtime-bss-weight"] = 100;
      }

      if (network.networkTypeId == 3 && network.wifiBands?.includes('6G')) {
        ssidObj.encryption.proto = 'mpsk-radius';
      }

      if(network.networkTypeId == 4){
        ssidObj.encryption.proto = enterpriseSecurityMapping[network.securityType];
      }

      if(network.networkTypeId == 1){
        ssidObj.encryption.key = network.password;
        ssidObj.encryption.proto = passPhraseSecurityMapping[network.securityType];

        if(ssidObj.encryption.proto == "sae"){

          ssidObj.encryption.ieee80211w = "required"

        }
        else if(ssidObj.encryption.proto == "psk2"){

          if(network.ieee80211w){
            ssidObj.encryption.ieee80211w = network.ieee80211w
          }else{
            ssidObj.encryption.ieee80211w = "disabled"
          }

        }else if (ssidObj.encryption.proto == "sae-mixed") {

          if(network.ieee80211w){
            ssidObj.encryption.ieee80211w = network.ieee80211w
          }else{
            ssidObj.encryption.ieee80211w = "optional"
          }

        }
      }

      if(network.ieee80211k["neighbor-reports"].enable){
        ssidObj["ieee80211k"] = network.ieee80211k;
      }

      ssidObj["enable-rrm-sticky-steer"] = network.stickySteer

      ssidObj.name = network.name;
      ssidObj["cloud-id"] = network.networkId;

      ssidObj = this.clientIsolationBuilder(ssidObj, network.clientIsolation);
      if (network.clientIsolation == 'NETWORK' && network.allowedMacs?.length > 0) {
        let macArr = [] as any;
        macArr = network.allowedMacs?.map((obj: any) => {
          const mac = obj?.mac;
          return mac?.includes(':') ? mac : mac.match(/.{2}/g)?.join(':');
        });
        ssidObj["isolate-network-allowed-list"] = [...new Set(macArr)];
      }

      if(network.networkTypeId != 2){
        if(network.roaming){
          ssidObj.roaming["domain-identifier"] = network.domainIdentifier

          if(network.networkTypeId == 3 || network.networkTypeId == 4){
            ssidObj.roaming["generate-psk"] = false;
            ssidObj.roaming["pmk-r1-push"] = true;
            ssidObj.roaming["key-aes-256"] = network.roamingOKC;
          }
        }else{
          delete ssidObj.roaming;
        }

        if(network.reKey){
          ssidObj.encryption["wpa-group-rekey"] = network.reKey;
        }
      }

      if(network.clientIdleTimeout){
        ssidObj["max-inactivity"] = network.clientIdleTimeout;
      }

      ssidObj["hidden-ssid"] = network.hidden;

      if (network.wifiBands) {
        ssidObj["wifi-bands"] = network.wifiBands;
      }

      if (network.upStream && network.downStream) {
        const rate = {
          "rate-limit": {
            "ingress-rate": network.upStream,
            "egress-rate": network.downStream,
          }
        };

        ssidObj = Object.assign(ssidObj, rate);
      }

      if(network.networkTypeId == 3 || network.networkTypeId == 4 || (network.aaaMacAuth && (network.networkTypeId == 2 || network.networkTypeId == 1))){

        if((network.aaaMacAuth && (network.networkTypeId == 2 || network.networkTypeId == 1))){
          ssidObj.radius ??= {
            authentication: {},
            accounting: {}
          }
          ssidObj.radius.authentication["mac-filter"] = true;
        }

        ssidObj.radius.authentication.host = network.radius;
        ssidObj.radius.authentication.port = network.AuthPort;
        ssidObj.radius.authentication.secret = network.secret;



        ssidObj.radius.accounting.host = network.radius;
        ssidObj.radius.accounting.port = network.AccPort;
        ssidObj.radius.accounting.secret = network.secret;


        if (network.interval) {
          ssidObj.radius.accounting.interval = network.interval
        }

        if ('nas_identifier' in network) {
          ssidObj.radius['nas-identifier'] = network.nas_identifier
        }

        if (network.enable_COA) {
          ssidObj.radius['dynamic-authorization'] = {}
          ssidObj.radius['dynamic-authorization'].host = network.COA_host;
          ssidObj.radius['dynamic-authorization'].port = network.COA_port;
          ssidObj.radius['dynamic-authorization'].secret = network.COA_secret;
        }

        if(network.radSec){
          ssidObj.radius.authentication.host = radSecStaticConfiguration.host;
          ssidObj.radius.authentication.port = radSecStaticConfiguration.authenticationPort;
          ssidObj.radius.authentication.secret = radSecStaticConfiguration.secret;
          ssidObj.radius.accounting.host = radSecStaticConfiguration.host;
          ssidObj.radius.accounting.port = radSecStaticConfiguration.accountingPort;
          ssidObj.radius.accounting.secret = radSecStaticConfiguration.secret;
        }

        delete network.radSec;
      }

      this.info(
        `/createBaseNetworkObject -- user:unknown MPSK Network SSID : ${JSON.stringify(ssidObj)}`
      );

      return ssidObj;

    } catch (e) {
      this.error(
        `createBaseNetworkObject: Error while creating createMPSKNetwork :  ${Util.stringifyError(e)}`
      );
      Util.throwInternalError(e);
    }

  }

  createOpenAAAMACAuthNetwork(network: any, atf: boolean, timeZoneOffset: number) {

    try {
      this.info(`createOpenAAAMACAuthNetwork: network: ${JSON.stringify(network)} atf: ${atf}`);

      let openAAA = JSON.parse(JSON.stringify(ssidOpenAAAObj));

      // we don't support for MAC authentication network type.
      // if(network.blockClients){
        //   let blockConfig = JSON.parse(JSON.stringify(blockClientConfig));
      //   blockConfig["access-control-list"]["mac-address"] = network.blockClients;
      //   openAAA["access-control-list"] = blockConfig["access-control-list"]
      // }

      openAAA = this.createBaseNetworkObject(network, openAAA, atf, timeZoneOffset);

      this.info(
        `/createBaseNetworkObject -- user:unknown Network SSID : ${JSON.stringify(openAAA)}`
      );

      return openAAA;

    } catch (e) {
      this.error(
        `createBaseNetworkObject: Error while creating createBaseNetworkObject :  ${Util.stringifyError(e)}`
      );
      Util.throwInternalError(e);
    }

  }


  createMPSKNetwork(network: any, atf: boolean, timeZoneOffset: number) {

    try {
      this.info(`createMPSKNetwork: network: ${JSON.stringify(network)} atf : ${atf}`);

      let MPSKWifi = JSON.parse(JSON.stringify(ssidMPSK));

      MPSKWifi = this.createBaseNetworkObject(network, MPSKWifi, atf, timeZoneOffset);

      this.info(
        `/createMPSKNetwork -- user:unknown MPSK Network SSID : ${JSON.stringify(MPSKWifi)}`
      );

      return MPSKWifi;

    } catch (e) {
      this.error(
        `createMPSKNetwork: Error while creating createMPSKNetwork :  ${Util.stringifyError(e)}`
      );
      Util.throwInternalError(e);
    }

  }

  createAAANetwork(network: any, atf: boolean, timeZoneOffset: number) {

    try {
      this.info(`createAAANetwork: network: ${JSON.stringify(network)} atf: ${atf}`);

      let enterPriseAAA = JSON.parse(JSON.stringify(ssidWPA2));

      enterPriseAAA = this.createBaseNetworkObject(network, enterPriseAAA, atf, timeZoneOffset);

      this.info(
        `/createAAANetwork -- user:unknown Enterprise Network SSID : ${JSON.stringify(enterPriseAAA)}`
      );

      return enterPriseAAA;

    } catch (e) {
      this.error(
        `createAAANetwork: Error while creating createAAANetwork :  ${Util.stringifyError(e)}`
      );
      Util.throwInternalError(e);
    }

  }

  createSecureNetwork(network: any, atf: boolean, timeZoneOffset: number) {

    try {
      this.info(`createSecureNetwork: network: ${JSON.stringify(network)} atf: ${atf}`);

      let secureWifi = JSON.parse(JSON.stringify(ssidPskObj));

      secureWifi = this.createBaseNetworkObject(network, secureWifi, atf, timeZoneOffset);

      this.info(
        `/createSecureNetwork -- user:unknown Passphrase Network SSID : ${JSON.stringify(secureWifi)}`
      );

      return secureWifi;

    } catch (e) {
      this.error(
        `createSecureNetwork: Error while creating createSecureNetwork :  ${Util.stringifyError(e)}`
      );
      Util.throwInternalError(e);
    }

  }

  createOpenNetwork(network: any, atf: boolean, timeZoneOffset: number) {

    try {
      this.info(`createOpenNetwork: network: ${JSON.stringify(network)} atf: ${atf}`);

      let openWifiName = JSON.parse(JSON.stringify(ssidOpenObj));

      openWifiName = this.createBaseNetworkObject(network, openWifiName, atf, timeZoneOffset);

      this.info(
        `/createOpenNetwork -- user:unknown Open Network SSID : ${JSON.stringify(openWifiName)}`
      );

      return openWifiName;

    } catch (e) {
      this.error(
        `createOpenNetwork: Error while creating createOpenNetwork :  ${Util.stringifyError(e)}`
      );
      Util.throwInternalError(e);
    }


  }

  createSSID(network: any, atf: boolean, timeZoneOffset: number) {

    try {
      this.info(`createSSID: network: ${JSON.stringify(network)} atf:${atf}`);

      if ((!!network) && (!!network.networkTypeId)) {
        if (network.networkTypeId == 4) {
          return this.createAAANetwork(network,atf,timeZoneOffset);
        } else if (network.networkTypeId == 3) {
          return this.createMPSKNetwork(network,atf,timeZoneOffset);
        } else if (network.networkTypeId == 1) {
          return this.createSecureNetwork(network,atf,timeZoneOffset);
        } else if(network.networkTypeId == 2 && network.aaaMacAuth){
          return this.createOpenAAAMACAuthNetwork(network,atf,timeZoneOffset);
        } else if (network.networkTypeId == 2) {
          return this.createOpenNetwork(network,atf,timeZoneOffset)
        }
      }

    } catch (e) {
      this.error(
        `createSSID: Error while creating createSSID :  ${Util.stringifyError(e)}`
      );
      Util.throwInternalError(e);
    }

  }

  createVlanSSID(network: any, atf: boolean, timeZoneOffset: number) {

    try {
      this.info(`createVlanSSID: network: ${JSON.stringify(network)} atf:${atf}`);




      let localWanInterface = JSON.parse(JSON.stringify(wanVlanObj));
      localWanInterface.ssids = [];
      localWanInterface.name = "WANv" + network.vlan.toString();
      localWanInterface.vlan = {
        "id": network.vlan,
      }

      localWanInterface.ssids = network.ssids.map((subs: any) => {

        if ((!!subs) && (!!subs.networkTypeId)) {
          if (subs.networkTypeId == 4) {
            return this.createAAANetwork(subs,atf,timeZoneOffset);
          } else if (subs.networkTypeId == 3) {
            return this.createMPSKNetwork(subs,atf,timeZoneOffset);
          } else if (subs.networkTypeId == 1) {
            return this.createSecureNetwork(subs,atf,timeZoneOffset);
          } else if (subs.networkTypeId == 2 && subs.aaaMacAuth) {
            return this.createOpenAAAMACAuthNetwork(subs,atf,timeZoneOffset);
          } else if (subs.networkTypeId == 2) {
            return this.createOpenNetwork(subs,atf,timeZoneOffset)
          }
        }
      })

      this.info(
        `/createVlanSSID -- user:unknown Vlan Interface : ${JSON.stringify(localWanInterface)}`
      );
      return localWanInterface;

    } catch (e) {
      this.error(
        `createVlanSSID: Error while creating createVlanSSID :  ${Util.stringifyError(e)}`
      );
      Util.throwInternalError(e);
    }

  }

  generateNonVlanNetworks(networks: any, atf: boolean, timeZoneOffset: number) {

    try {
      this.info(`generateNonVlanNetworks: network: ${JSON.stringify(networks)} atf: ${atf}`);

      var defaultWAN = JSON.parse(JSON.stringify(wanObj));
      defaultWAN.ssids = networks.map((net: any) => {
        return this.createSSID(net, atf, timeZoneOffset)
      });

      this.info(
        `/generateNonVlanNetworks -- user:unknown Non Vlan Interface : ${JSON.stringify(defaultWAN)}`
      );
      return defaultWAN;

    } catch (e) {
      this.error(
        `generateNonVlanNetworks: Error while creating generateNonVlanNetworks :  ${Util.stringifyError(e)}`
      );
      Util.throwInternalError(e);
    }


  }

  async createInterfaces(network: any, atf: boolean, timeZoneOffset: number) {

    try {
      this.info(`createInterfaces: network: ${JSON.stringify(network)} atf: ${atf}`);

      var networkInterface = [] as any;

      if (network.nonVlanNetworks.length) {
        networkInterface.push(this.generateNonVlanNetworks(network.nonVlanNetworks, atf, timeZoneOffset));
      }
      else {
        let defaultWAN = JSON.parse(JSON.stringify(wanObj));
        networkInterface.push(defaultWAN);
      }

      if (network.vlanNetworks.length) {

        let wanInterface = network.vlanNetworks.map((vlanNet: any) => {
          return {...this.createVlanSSID(vlanNet,atf,timeZoneOffset)};
        });

        networkInterface.push(...wanInterface);

      }

      return networkInterface;

    } catch (e) {
      this.error(
        `createInterfaces: Error while creating createInterfaces :  ${Util.stringifyError(e)}`
      );
      Util.throwInternalError(e);
    }
  }

  adjustScheduleByTimezone(schedule: any, timezoneOffsetMinutes: number) {
    try {
      this.info(`adjustScheduleByTimezone: schedule: ${JSON.stringify(schedule)} timezoneOffsetMinutes: ${timezoneOffsetMinutes}`);
      const weekdays = ["Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday"];

      const dayToIntervals = new Map(weekdays.map(day => [day, [] as any]));

      for (const {day, intervals} of schedule) {
        const baseDayIndex = weekdays.indexOf(day);

        for (const item of intervals) {
          const key = item?.action;
          const value = item?.time;

          // Convert time string to Date and adjust
          if (key && value) {
          const [hours, minutes] = value?.split(":")?.map(Number);
          const date = new Date(Date.UTC(2000, 0, 2, hours, minutes));

          date.setUTCMinutes(date.getUTCMinutes() - timezoneOffsetMinutes);

          const newTime = `${String(date.getUTCHours())?.padStart(2, '0')}:${String(date.getUTCMinutes())?.padStart(2, '0')}Z`;
          const dayOffset = date.getUTCDate() - 2;
          const newDayIndex = (baseDayIndex + dayOffset + 7) % 7;
          const newDay = weekdays[newDayIndex];

          // Push updated item to new day's intervals
            dayToIntervals.get(newDay)?.push({action: key, time: newTime});
          }
        }
      }

      this.info(`adjustScheduleByTimezone: dayToIntervals: ${JSON.stringify(dayToIntervals)}`);

      // Convert Map to array of objects
      return weekdays.map(day => ({
        day,
        intervals: dayToIntervals.get(day)
      }));
    } catch (e) {
      this.error(
        `adjustScheduleByTimezone: Error while creating adjustScheduleByTimezone : ${Util.stringifyError(e)}`
      );
      Util.throwInternalError(e);
    }
  }
}
