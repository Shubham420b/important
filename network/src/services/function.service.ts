import {BindingScope, inject, injectable} from "@loopback/core";
import {repository} from "@loopback/repository";
import PromisePool from "@supercharge/promise-pool/dist";
import {CloudEventService, SmartRetryService} from '.';
import {EntityBindings } from '../components/entity/keys';

import { EntityHandler} from '../components/entity';

import {CATEGORY_AP, servicesObj} from "../constants";
import {BaseLogger} from "../logging";
import {
  AttachedNetworkRepository,
  InfraNetworkRepository,
  InfraPasswordRepository,
  InfrastructureRepository,
  InheritRepository,
  ProfileRepository,
  VenueRepository,
} from "../repositories";
const crypto = require("crypto");

const algorithm = "aes-256-cbc";
const keyValue: any = process.env.AES_KEY || "";
const key: any = Buffer.from(keyValue, "hex");
const ivValue: any = process.env.AES_IV || "";
const iv: any = Buffer.from(ivValue, "hex");

const EMPTY_OBJECTS = ["ssh", "log", "http", "ieee8021x"]
@injectable({scope: BindingScope.TRANSIENT})
export class InfraFunctionService extends BaseLogger {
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
    @inject(EntityBindings.ENTITY_HANDLER) private entityHandler: EntityHandler,
    @inject("services.cloudevent-service") private cloudEvent: CloudEventService,
    @inject("services.smartretry-service") private smartRetry: SmartRetryService,
  ) {
    super({
      method: "infrafunction",
      identifier: "infraFunction",
      url: "URL//"
    });
  }
  async getVlanIds(networkConfiguration: any, macAddress: any) {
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

      this.info(`getVlanIds: VLANS for macAddress:${macAddress} : ${JSON.stringify(returnObj)}`);
      return returnObj
    } catch (err) {
      this.error(
        `getVlanIds: [macAddress:${macAddress}] Error while getting the vlans : ${Util.stringifyError(err)}`
      );
    }
  }

  decryptRandomPassword(text: any) {
    try {

      let encryptedText = Buffer.from(text, 'hex');
      let decipher = crypto.createDecipheriv(algorithm, key, iv);
      let decrypted = decipher.update(encryptedText);
      decrypted = Buffer.concat([decrypted, decipher.final()]);

      return decrypted.toString();

    } catch (err) {
      this.error(
        `decryptRandomPassword: Error while creating random password information :  ${Util.stringifyError(err)}`
      );
      throw err;
    }
  }

  encryptRandomPassword(randompassword: string) {
    try {

      let cipher = crypto.createCipheriv(algorithm, key, iv);
      let encryptedPassword = cipher.update(randompassword);
      encryptedPassword = Buffer.concat([encryptedPassword, cipher.final()]);
      encryptedPassword = encryptedPassword.toString('hex')

      return encryptedPassword;

    } catch (err) {
      this.error(
        `encryptRandomPassword: Error while creating random password information :  ${Util.stringifyError(err)}`
      );
      throw err;
    }
  }

  async createRandomPassword(infraItemId:any, passwordTypeId:number){
    try {

      this.info(`createRandomPassword: params: infraItemId ${infraItemId} passwordType: ${passwordTypeId}`);
      const randompassword = Util.getRandomString(10);

      let encryptedPassword = this.encryptRandomPassword(randompassword);

      let data:any = {
        infraItemId: infraItemId,
        passwordTypeId: passwordTypeId,
        password: encryptedPassword
      }

      let res = await this.infraPasswordRepository.create(data);

      this.info(`createRandomPassword: infraItemId ${infraItemId} res: ${JSON.stringify(res)}`);

      return res;

    } catch (err) {
      this.error(
        `createRandomPassword: [infraItemId:${infraItemId}] Error while creating random password information :  ${Util.stringifyError(err)}`
      );
      throw err;
    }
  }

  cloudHeaderBuilder(infraItemId: any, venueId: any, orgId: any, category: string) {

    try {

      this.info(`cloudHeaderBuilder: params: InfraItemId ${infraItemId} venueId: ${venueId} orgId: ${orgId} category: ${category}`)

      let header: cloudheader = {
        "shasta-org": orgId,
        "shasta-venue": venueId,
        "shasta-infra": infraItemId,
        "shasta-infra-category": category == CATEGORY_AP ? 1 : 2
      };

      this.info(`cloudHeaderBuilder: infraItemId: ${infraItemId} header: ${JSON.stringify(header)}`)

      return header;

    } catch (err) {
      this.error(
        `createShastaHeader: [infraItemId:${infraItemId}] Error while creating header information :  ${Util.stringifyError(err)}`
      );
      throw err;
    }
  }


  async createLLDPDescription(infraData: any, venueData: any, vlanList: any) {

    try {

      this.info(`createLLDPDescription: params: infraData ${JSON.stringify(infraData)} venueData: ${JSON.stringify(venueData)} vlanList: ${JSON.stringify(vlanList)}`)


      var lldpDesc = JSON.parse(JSON.stringify(servicesObj));
      var modelData = await global.infraTypeCache.get(infraData.infraTypeId);

      var apName = `AP - Name: ` + infraData.infraDisplayName;
      var apModel = `Model: ` + modelData.infraType;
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

      this.info(`createLLDPDescription: vlanRanges: ${JSON.stringify(vlanRanges)}`);

      var requiredVlan = `Required VLANs: ` + vlanRanges.join(', ');

      lldpDesc.lldp.describe = apName + `, ` + apModel + `, ` + venue + `, ` + requiredVlan;

      this.info(`createLLDPDescription: infraItemId: ${infraData.infraItemId} lldp : ${JSON.stringify(lldpDesc.lldp)}`)

      return lldpDesc.lldp;
    } catch (err) {
      this.error(
        `createLLDPDescription: [macAddress:${infraData.macAddress}] Error while creating LLDP information :  ${Util.stringifyError(err)}`
      );
    }
  }

  async smartRetryCallback(res: any, options: any) {

    try {

      this.info(`smartRetryCallback: response: ${JSON.stringify(res)} options: ${JSON.stringify(options)}`)
      const {infrastructure, lastUpdated, identityId} = options;

      let commandHistoryPayload:any = {
        macAddress: infrastructure.macAddress,
        infraItemId: infrastructure.infraItemId,
        completedAt: new Date().toISOString(),
        executedAt: new Date().toISOString(),
        uuid: res.uuid,
        result: res,
        status: res.success ? "COMPLETED" : "FAILED"
      };

      await this.cloudEvent.updateRecordCommand(commandHistoryPayload, identityId);

      if (res.success) {
        this.debug(`smartRetryCallback: command successfully completed`)
        this.smartRetry.removeFailedOperation(infrastructure.orgId, infrastructure, lastUpdated, identityId, "Configuration Success")
      } else if (res.error || res.error_message) {
        this.debug(`smartRetryCallback: Error: ${JSON.stringify(res)}`)

        this.smartRetry.addFailedOperation(infrastructure.orgId, infrastructure, infrastructure.operation, [], lastUpdated, identityId, "Configuration Failure")

      }


    } catch (err) {
      this.error(
        `smartRetryCallback: [macAddress:${options?.macAddress}] Error in smart callback functions :  ${Util.stringifyError(err)}`
      );
    }
  }


  async batchPushInfraConfiguration(infraItems: any, identityId: string, time: any = '') {
    try {
      infraItems.sort((a: any, b: any) => b.infraItemId - a.infraItemId);

      this.info(`batchPushInfraConfiguration: user:${identityId} infraItems: ${JSON.stringify(infraItems)}`);

      await PromisePool.withConcurrency(10)
        .for(infraItems)
        .process(async (infrastructure: any) => {
          try {

            if(infrastructure.macAddress){
              var configuration = infrastructure.configuration;

              await this.infrastructureRepository.updateById(infrastructure.infraItemId, {configuration: configuration});

              const venueData = await this.venueRepository.findOne({where: {venueId: infrastructure.venueId, isActive: true, orgId: infrastructure.orgId}});

              infrastructure.siteId = venueData?.siteId;

              let lastUpdated = time || new Date()
              const options = {
                callback: (response: any, options: any) => {
                  this.smartRetryCallback(response,{
                    infrastructure: infrastructure,
                    lastUpdated: lastUpdated,
                    identityId: identityId
                  })
                }
              }

              infrastructure.identityId = identityId;

              const res = await this.entityHandler.createConfiguration(infrastructure,options);

              if (res.error) {
                this.info(
                  `batchPushInfraConfiguration: [macAddress:${infrastructure.macAddress}] Error : ${Util.stringifyError(
                    res.error
                  )}`
                );

                const alreadyRunningError = "Device is already executing a command.";
                const errorReceived = Util.extractErrorMessage(res.error);

                this.debug(`batchPushInfraConfiguration: [macAddress:${infrastructure.macAddress}] Error Received: ${errorReceived}`)

                if(
                  typeof errorReceived === "string" &&
                  errorReceived.includes(alreadyRunningError)
                ) {
                  this.info(`batchPushInfraConfiguration: [macAddress:${infrastructure.macAddress}] Running other command: ${errorReceived}`)
                } else {
                  this.info(`batchPushInfraConfiguration: [macAddress:${infrastructure.macAddress}] Inserting into smartRetry`)
                  this.smartRetry.addFailedOperation(infrastructure.orgId, infrastructure, infrastructure.operation, [], lastUpdated, identityId, "Configuration Failure")
                }

              } else {
                this.smartRetry.removeFailedOperation(infrastructure.orgId, infrastructure, lastUpdated, identityId, "Configuration Success")
              }
            }


          } catch (e) {
            this.error(
              `batchPushInfraConfiguration:[macAddress:${infrastructure.macAddress}] Error while pushing the configuration :  ${Util.stringifyError(e)}`
            );
          }
        });

    } catch (error) {
      this.error(
        `batchPushInfraConfiguration: Error while pushing the configuration :  ${Util.stringifyError(error)}`
      );
    }
  }
}
