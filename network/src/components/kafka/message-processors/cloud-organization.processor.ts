import {BindingScope, config, inject, injectable} from "@loopback/core";
import {KafkaConsumerOptions, MessageProcessor} from "../types";
import {EachMessagePayload} from "kafkajs";
import {BaseLogger} from "../../../logging";
import {kafka} from "../decorators";
import {extractKafkaPayload} from "../utils";
import {
  AttachedNetworkRepository,
  BlockClientRepository,
  FailedOperationRepository,
  InfraNetworkRepository,
  InfraPasswordRepository,
  InfraTypeRepository,
  InfrastructureRepository,
  InheritRepository,
  NetworkRepository,
  OrganizationRepository,
  ProfileRepository,
  VenueRepository,
} from "../../../repositories";
import {repository} from "@loopback/repository";
import PromisePool from "@supercharge/promise-pool";
import {BackProcessingService, HierarchySession, OrgTypeSession, ProfileService} from "../../../services";
import {CATEGORY_AP, CATEGORY_SWITCH, defaulRFProfile, defaultAPConfig, defaultSwitchProfile} from '../../../constants';
import {SessionBindings, SessionManager} from '../../session';
// import { SessionBindings, SessionManager } from "../../session";

@injectable({scope: BindingScope.SINGLETON})
@kafka.consumerOption({
  topics: [KAFKA.TOPIC.ORG_TOPIC],
  config: {groupId: "cloud-organization"},
  fromBeginning: true,
})
export class CloudOrganizationProcessor
  extends BaseLogger
  implements MessageProcessor {
  constructor(
    @config() options: KafkaConsumerOptions,
    @repository(OrganizationRepository)
    private organizationRepository: OrganizationRepository,
    @repository(VenueRepository)
    public venueRepository: VenueRepository,
    @repository(InfrastructureRepository)
    public infrastructureRepository: InfrastructureRepository,
    @repository(ProfileRepository)
    public profileRepository: ProfileRepository,
    @repository(InfraTypeRepository)
    public InfraTypeRepository: InfraTypeRepository,
    @repository(NetworkRepository)
    public networkRepository: NetworkRepository,
    @repository(AttachedNetworkRepository)
    public attachedNetworkRepository: AttachedNetworkRepository,
    @repository(InfraNetworkRepository)
    public infraNetworkRepository: InfraNetworkRepository,
    @repository(BlockClientRepository)
    public blockClientRepository: BlockClientRepository,
    @repository(FailedOperationRepository)
    public failedOperationRepository: FailedOperationRepository,
    @repository(InheritRepository)
    public inheritRepository: InheritRepository,
    @repository(InfraPasswordRepository)
    public infraPasswordRepository: InfraPasswordRepository,
    @inject('services.org-type-session')
    private typeSession: OrgTypeSession,
    @inject("services.hierarchy")
    private hierarchySession: HierarchySession,
    @inject(SessionBindings.SESSION_MANAGER)
    private sessionManager: SessionManager,
    @inject("services.profile-service")
    private profileService: ProfileService,
    @inject("services.backprocessing-service")
    private backProcessing: BackProcessingService,

  ) {
    super({
      method: "msgproc",
      identifier: options?.config?.groupId || "Kafka",
    });
  }

  /**
   * Processes each Kafka message payload.
   *
   * @param payload - The Kafka message payload containing the message value.
   * @returns A Promise that resolves when the message processing is complete.
   */
  async process({topic, message}: EachMessagePayload): Promise<void> {
    try {
      const messageValue = message.value?.toString();
      if (messageValue) {
        let {id, category, raw_data, data} = extractKafkaPayload(
          topic,
          messageValue
        );
        this.debug(
          `process: [${id}] travel_time:${Date.now() - parseInt(message.timestamp)
          }ms, topic: ${topic}, message: ${messageValue}`
        );

        if (topic == KAFKA.TOPIC.ORG_TOPIC) {
          switch (category) {
            case KAFKA.CATEGORY.CREATE_ORG:
              this.createOrg(data, id);
              break;
            case KAFKA.CATEGORY.UPDATE_ORG:
              this.updateOrg(data, id);
              break;
            case KAFKA.CATEGORY.DELETE_ORG:
              this.deleteOrg(data, id);
              break;
            case KAFKA.CATEGORY.HARD_DELETE_ORG:
              this.hardDeleteOrg(data, id);
              break;
            case KAFKA.CATEGORY.UPDATE_OLS:
              this.updateVxLAN(data, id);
            default:
          }
        }
      }
    } catch (e) {
      this.error(`process: [topic: ${topic}] Error processing message: `, e);
    }
  }

  async createDefaultRFProfile(orgId: number, identityId: string = "unknown") {
    try {
      let data = {} as any;
      data = JSON.parse(JSON.stringify(defaulRFProfile));
      data.orgId = orgId;
      data.defaultProfile = true;
      data.applyToOrg = true;
      data.profileTypeId = 2;
      this.info(
        `createDefaultRFProfile: [${identityId}] Network Service Data [ ${"Create Default RF Profile"} ] : ${JSON.stringify(data)} for organization : ${orgId}`
      );
      const response = await this.profileRepository.create(data);
      this.info(
        `createDefaultRFProfile: [${identityId}] Network Service Response [ ${"Create Default RF Profile"} ] : ${JSON.stringify(
          response
        )} for organization : ${orgId}`
      );
    } catch (e) {
      this.error(
        `createDefaultRFProfile: [${identityId}] Network Service Error [ ${"Create Default RF Profile"} ] : ${JSON.stringify(
          e
        )} for organization : ${orgId}`
      );
    }
  }

  async createDefaultAPProfile(orgId: number, identityId: string = "unknown") {
    try {
      let data = {} as any;
      data = JSON.parse(JSON.stringify(defaultAPConfig));
      data.orgId = orgId;
      data.defaultProfile = true;
      data.applyToOrg = true;
      data.profileTypeId = 1;
      const portConfig = (await this.profileService.defaultPortConfig()).AP;

      data.profileConfiguration.apProfile.InfraModels = portConfig;
      this.info(
        `createDefaultAPProfile: [${identityId}] Network Service Data [ ${"Create Default AP Profile"} ] : ${JSON.stringify(data)} for organization : ${orgId}`
      );
      const response = await this.profileRepository.create(data);
      this.info(
        `createDefaultAPProfile: [${identityId}] Network Service Response [ ${"Create Default AP Profile"} ] : ${JSON.stringify(
          response
        )} for organization : ${orgId}`
      );
    } catch (e) {
      this.error(
        `createDefaultAPProfile: [${identityId}] Network Service Error [ ${"Create Default AP Profile"} ] : ${JSON.stringify(
          e
        )} for organization : ${orgId}`
      );
    }
  }

  async createDefaultSwitchProfile(
    orgId: number,
    identityId: string = "unknown"
  ) {
    try {
      let data = {} as any;
      data = JSON.parse(JSON.stringify(defaultSwitchProfile));
      data.orgId = orgId;
      data.defaultProfile = true;
      data.applyToOrg = true;
      data.profileTypeId = 3;
      const portConfig = (await this.profileService.defaultPortConfig()).Switch;

      data.profileConfiguration.switchProfile.switchModels = portConfig;

      data.profileConfiguration.switchProfile.services["random-password"] = {
        enable: true,
        password: Util.getRandomString(10)
      };

      this.info(
        `createDefaultSwitchProfile: [${identityId}] Network Service Data [ ${"Create Default Switch Profile"} ] : ${JSON.stringify(data)} for organization : ${orgId}`
      );
      const response = await this.profileRepository.create(data);
      this.info(
        `createDefaultSwitchProfile: [${identityId}] Network Service Response [ ${"Create Default Switch Profile"} ] : ${JSON.stringify(
          response
        )} for organization : ${orgId}`
      );
    } catch (e) {
      this.error(
        `createDefaultSwitchProfile: [${identityId}] Network Service Error [ ${"Create Default Switch Profile"} ] : ${JSON.stringify(
          e
        )} for organization : ${orgId}`
      );
    }
  }

  private async _createOrg(data: any, identityId: string = "unknown") {
    const _orgId = data['orgId']
    try {
      this.info(
        `createOrg: [${identityId}] [orgId: ${_orgId}] ${KAFKA.CATEGORY.CREATE_ORG} Kafka Topic Subscribed in Network Service Data [ ${KAFKA.CATEGORY.CREATE_ORG} ] : ${JSON.stringify(data)}`
      );
      const org = data;
      const requiredData = Util._objectWithProperties(org, [
        "orgId",
        "orgDisplayName",
        "parentOrgId",
        "orgTypeId",
      ]);
      this.info(
        `createOrg: [${identityId}] [orgId: ${_orgId}] Network Service Data [ ${KAFKA.CATEGORY.CREATE_ORG
        } ] : ${JSON.stringify(requiredData)}`
      );
      const response = await this.organizationRepository.create(requiredData);
      this.debug(
        `createOrg: [${identityId}] [orgId: ${_orgId}] Network Service Response [ ${KAFKA.CATEGORY.CREATE_ORG
        } ] : created org`
      );

      if ([CONSTANT.LEVEL_TYPE.BUSINESS.ID, CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID].includes(requiredData.orgTypeId)) {
        this.createDefaultRFProfile(requiredData.orgId, identityId);
        this.createDefaultAPProfile(requiredData.orgId, identityId);
        this.createDefaultSwitchProfile(requiredData.orgId, identityId);
      }

      if (data?.parentPath && data.parentPath?.length > 0 && requiredData.orgTypeId != CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID) {
        await this.organizationRepository.execute(`UPDATE "Organization" SET children = array_append(children, ${_orgId}) where org_id in (${data?.parentPath.join(',')})`)
      }
    } catch (e) {
      this.error(
        `createOrg: [${identityId}] [orgId: ${_orgId}] Network Service Error [ ${KAFKA.CATEGORY.CREATE_ORG
        } ] : ${JSON.stringify(e)}`
      );
    }
  }

  async createOrg(data: any, identityId: string = 'unknown') {
    try {
      data = Array.isArray(data) ? data : [data];
      if (data?.length)
        await PromisePool.withConcurrency(1)
          .for(data)
          .process(async (item: any) => {
            await this._createOrg(item, identityId)
          })
    } catch (e) {
      this.error(`createOrg: [${identityId}]:`, e);
    }
  }

  private async _updateOrg(data: any, identityId: string = "unknown") {
    const _orgId = data['orgId']
    try {
      this.info(
        `updateOrg: [${identityId}] [orgId: ${_orgId}] ${KAFKA.CATEGORY.UPDATE_ORG} Kafka Topic Subscribed in Network Service Data [ ${KAFKA.CATEGORY.UPDATE_ORG} ] : ${JSON.stringify(data)}`
      );
      const org = data;
      let requiredData = Util._objectWithoutUndefined(Util._objectWithProperties(org, ["orgDisplayName"]), ['orgDisplayName']);
      requiredData.updatedAt = new Date();
      this.info(
        `updateOrg: [${identityId}] [orgId: ${_orgId}] Network Service Data [ ${KAFKA.CATEGORY.UPDATE_ORG
        } ] : ${JSON.stringify(requiredData)}`
      );
      const id = Util._objectWithProperties(org, ["orgId"]);
      const response = await this.organizationRepository.updateById(
        id.orgId,
        requiredData
      );
      this.info(
        `updateOrg: [${identityId}] [orgId: ${_orgId}] Network Service Response [ ${KAFKA.CATEGORY.UPDATE_ORG
        } ] : ${JSON.stringify(response)}`
      );
    } catch (e) {
      this.error(
        `updateOrg: [${identityId}] [orgId: ${_orgId}] Network Service Error [ ${KAFKA.CATEGORY.UPDATE_ORG
        } ] : ${JSON.stringify(e)}`
      );
    }
  }

  async updateOrg(data: any, identityId: string = 'unknown') {
    try {
      data = Array.isArray(data) ? data : [data];
      if (data?.length)
        await PromisePool.withConcurrency(Math.min(10, data.length))
          .for(data)
          .process(async (item: any) => {
            await this._updateOrg(item, identityId)
          })
    } catch (e) {
      this.error(`updateOrg: [${identityId}] :`, e);
    }
  }

  async updateVxLAN(data: any, identityId: string = "unknown") {
    try {
      this.info(
        `updateVxLAN: [${identityId}] ${KAFKA.CATEGORY.UPDATE_OLS} Kafka Topic Subscribed in Network Service Data [ ${KAFKA.CATEGORY.UPDATE_OLS} ] : ${JSON.stringify(data)}`
      );
      const org = data;
      let requiredData = Util._objectWithProperties(org, ["vxLAN"]);
      requiredData.updatedAt = new Date();
      this.info(
        `updateVxLAN: [${identityId}] Network Service Required Data [ ${KAFKA.CATEGORY.UPDATE_ORG
        } ] : ${JSON.stringify(requiredData)}`
      );
      const id = Util._objectWithProperties(org, ["orgId"]);
      const response = await this.organizationRepository.updateById(
        id.orgId,
        requiredData
      );
      this.debug(
        `updateVxLAN: [${identityId}] Network Service Response [ ${KAFKA.CATEGORY.UPDATE_ORG
        } ] : ${JSON.stringify(response)}`
      );
    } catch (e) {
      this.error(
        `updateVxLAN: [${identityId}] Network Service Error [ ${KAFKA.CATEGORY.UPDATE_ORG
        } ] : ${JSON.stringify(e)}`
      );
    }
  }

  private async _deleteOrg(data: any, identityId: string = "unknown") {
    const _orgId = data['orgId']
    try {
      this.info(
        `deleteOrg: [${identityId}] [orgId: ${_orgId}] ${KAFKA.CATEGORY.DELETE_ORG} Kafka Topic Subscribed in Network Service Data [ ${KAFKA.CATEGORY.DELETE_ORG} ] : ${JSON.stringify(data)}`
      );

      let requiredData = Util._objectWithProperties(data, ['orgId', 'parentOrgId', 'parentPath', 'orgTypeId', "vwhVenueId", "vwhOrgId",])

      this.sessionManager.delByOrg(_orgId);
      this.hierarchySession.del(_orgId);
      this.typeSession.del(_orgId);

      const AP = await global.infraTypeCache.getInfraTypes(CATEGORY_AP);
      const SWITCH = await global.infraTypeCache.getInfraTypes(CATEGORY_SWITCH);

      this.info(
        `deleteOrg: [${identityId}] [orgId: ${_orgId}] Network Service Data [ ${KAFKA.CATEGORY.DELETE_ORG
        } ] : ${JSON.stringify(requiredData)}`
      );
      if ([CONSTANT.LEVEL_TYPE.BUSINESS.ID, CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID].includes(requiredData.orgTypeId)) {

        let apAttached = await this.infrastructureRepository.find({
          where: {
            orgId: _orgId,
            isActive: true,
            infraTypeId: { inq: AP },
          },
        });

        let switchAttached = await this.infrastructureRepository.find({
          where: {
            orgId: _orgId,
            isActive: true,
            infraTypeId: { inq: SWITCH },
          },
        });

        var infraList = await this.infrastructureRepository.find({
          where: {orgId: _orgId, isActive: true},
        });

        infraList = infraList.map((infr: any) => infr.infraItemId);

        var venueList = await this.venueRepository.find({
          where: {orgId: _orgId, isActive: true},
        });

        venueList = venueList.map((venue: any) => venue.venueId);

        var networkList = await this.networkRepository.find({
          where: {orgId: _orgId, isActive: true},
        });
        networkList = networkList.map((network: any) => network.networkId);
        if (networkList.length > 0) {
          let deleteBlockNetworkQuery = `delete from public."BlockNetwork" where network_id in(${networkList.join(
            ","
          )})`;

          let removeBlock = `with bnlist as(
            select  block_client_id, array_agg(network_id) as netids
              from "BlockNetwork" where network_id in (${networkList.join(",")})
              group by block_client_id
            )
            select *,(select count(*) from "BlockNetwork" bl where bl.block_client_id = bnlist.block_client_id and bl.network_id not in(${networkList.join(
            ","
          )})) as keep from bnlist
          `;

          let removeClients = await this.blockClientRepository.execute(
            removeBlock
          );

          this.debug(
            `deleteOrg: [${identityId}] [orgId: ${_orgId}] [${data?.orgId
            }] Remove Clients: ${JSON.stringify(removeClients)}`
          );

          removeClients.map((client: any) => {
            if (client.keep == 0) {
              this.blockClientRepository.updateById(client.block_client_id, {
                isActive: false,
              });
            }
          });

          this.blockClientRepository.execute(deleteBlockNetworkQuery);
        }
        const events = await Promise.all([
          this.organizationRepository.updateById(_orgId, {isActive: false}),
          this.venueRepository.updateAll(
            {isActive: false},
            {orgId: _orgId}
          ),
          this.profileRepository.updateAll(
            {isActive: false},
            {orgId: _orgId}
          ),
          this.networkRepository.updateAll(
            {isActive: false},
            {orgId: _orgId}
          ),
          this.failedOperationRepository.deleteAll({orgId: _orgId}),
          venueList?.length > 0 ? this.attachedNetworkRepository.deleteAll({venueId: {inq: venueList}}) : Promise.resolve(null),
          infraList?.length > 0 ? this.infraNetworkRepository.deleteAll({infraItemId: {inq: infraList}}) : Promise.resolve(null),
        ]);

        if (requiredData?.vwhOrgId && requiredData?.vwhVenueId) {

          const virtualVenue = await this.venueRepository.findOne({
            where: {
              venueId: requiredData?.vwhVenueId,
              orgId: requiredData?.vwhOrgId,
              isActive: true,
            },
          });

          await this.infrastructureRepository.updateAll(
            {orgId: requiredData?.vwhOrgId, venueId: requiredData?.vwhVenueId, enabled: true, customConfig: false},
            {orgId: _orgId, isActive: true}
          )

          if (apAttached?.length) {
            this.backProcessing.buildInfraConfig(
              apAttached,
              virtualVenue,
              identityId
            );
          }

          if (switchAttached?.length) {
            this.backProcessing.buildSwitchConfig(
              switchAttached,
              virtualVenue,
              identityId
            );
          }
        }else{
          await Promise.all([
            this.infrastructureRepository.updateAll(
              {isActive: false},
              {orgId: _orgId, isActive: true}
            ),
            infraList?.length > 0 ? this.inheritRepository.deleteAll({infraItemId: {inq: infraList}}) : Promise.resolve(null),
            this.infraPasswordRepository.updateAll({isActive: false}, {infraItemId: { inq: infraList }})
          ])
        }
      } else {
        await this.organizationRepository.updateById(_orgId, {isActive: false})
      }





      if (requiredData.orgTypeId != CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID && requiredData?.parentPath?.length > 0) {
        await this.organizationRepository.execute(`update "Organization" set children = array_remove(children, ${_orgId}) where org_id in (${requiredData?.parentPath.join(',')})`)
      }

      this.info(
        `deleteOrg: [${identityId}] [orgId: ${_orgId}] Network Service Response [ ${KAFKA.CATEGORY.DELETE_ORG
        } ]`
      );
    } catch (e) {
      this.error(
        `deleteOrg: [${identityId}] [orgId: ${_orgId}] Network Service Error [ ${KAFKA.CATEGORY.DELETE_ORG
        } ] : ${JSON.stringify(e)}`
      );
    }
  }

  async deleteOrg(data: any, identityId: string = 'unknown') {
    try {
      data = Array.isArray(data) ? data : [data];
      if (data?.length)
        await PromisePool.withConcurrency(1)
          .for(data)
          .process(async (item: any) => {
            await this._deleteOrg(item, identityId)
          })
    } catch (e) {
      this.error(`deleteOrg: [${identityId}]:`, e);
    }
  }

  private async _hardDeleteOrg(data: any, identityId: string = "unknown") {
    const _orgId = data['orgId']
    try {
      this.info(
        `hardDeleteOrg: [${identityId}] [orgId: ${_orgId}] ${KAFKA.CATEGORY.HARD_DELETE_ORG} Kafka Topic Subscribed in Network Service Data [ ${KAFKA.CATEGORY.HARD_DELETE_ORG} ] : ${JSON.stringify(data)}`
      );

      const org = data;


      const id = Util._objectWithProperties(org, ["orgId"]);
      if ([CONSTANT.LEVEL_TYPE.BUSINESS.ID, CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID].includes(data.orgTypeId)) {
        var infraList = await this.infrastructureRepository.find({
          where: {orgId: id.orgId, isActive: true},
        });

        infraList = infraList.map((infr: any) => infr.infraItemId);

        var venueList = await this.venueRepository.find({
          where: {orgId: id.orgId, isActive: true},
        });

        venueList = venueList.map((venue: any) => venue.venueId);

        var networkList = await this.networkRepository.find({
          where: {orgId: id.orgId, isActive: true},
        });
        networkList = networkList.map((network: any) => network.networkId);

        if (networkList.length > 0) {
          let deleteBlockNetworkQuery = `delete from public."BlockNetwork" where network_id in(${networkList.join(
            ","
          )})`;

          let removeBlock = `with bnlist as(
            select  block_client_id, array_agg(network_id) as netids
              from "BlockNetwork" where network_id in (${networkList.join(",")})
              group by block_client_id
            )
            select *,(select count(*) from "BlockNetwork" bl where bl.block_client_id = bnlist.block_client_id and bl.network_id not in(${networkList.join(
            ","
          )})) as keep from bnlist
          `;

          let removeClients = await this.blockClientRepository.execute(
            removeBlock
          );

          removeClients.map((client: any) => {
            try {
              if (client.keep == 0) {
                this.blockClientRepository.deleteById(client.block_client_id);
              }
            } catch (err) {
              this.error(err);
            }
          });

          const block = await this.blockClientRepository.execute(
            deleteBlockNetworkQuery
          );
        }

        if (infraList?.length) {
          const switchDelete = await this.inheritRepository.deleteAll({infraItemId: {inq: infraList}});
          const infraNets = await this.infraNetworkRepository.deleteAll({infraItemId: {inq: infraList}})

        }


        const operationDelete = await this.failedOperationRepository.deleteAll({
          orgId: id.orgId,
        });

        const profileDelete = await this.profileRepository.deleteAll({
          orgId: id.orgId,
        });
        const infraDelete = await this.infrastructureRepository.deleteAll({
          orgId: id.orgId,
        });

        if (venueList?.length) {
          const attachNetworkDelete =
            await this.attachedNetworkRepository.deleteAll({
              venueId: {inq: venueList},
            });
        }

        const networkDelete = await this.networkRepository.deleteAll({
          orgId: id.orgId,
        });
        const venueDelete = await this.venueRepository.deleteAll({
          orgId: id.orgId,
        });

        await this.infraPasswordRepository.deleteAll({infraItemId: { inq: infraList }});

      }

      const orgDelete = await this.organizationRepository.deleteById(id.orgId);
      if (data.orgTypeId != CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID && data?.parentPath?.length > 0) {
        await this.organizationRepository.execute(`update "Organization" set children = array_remove(children, ${_orgId}) where org_id in (${data?.parentPath.join(',')})`)
      }
      this.sessionManager.delByOrg(id.orgId);
      this.hierarchySession.del(id.orgId);
      this.typeSession.del(id.orgId);
      this.info(
        `hardDeleteOrg: [${identityId}] [orgId: ${_orgId}] Network Service Response [ ${KAFKA.CATEGORY.HARD_DELETE_ORG
        } ] : ${JSON.stringify(orgDelete)}`
      );
    } catch (e) {
      this.error(`hardDeleteOrg: [${identityId}] [orgId: ${_orgId}] Network Service Error [ ${KAFKA.CATEGORY.HARD_DELETE_ORG} ] :`, e);
    }
  }

  async hardDeleteOrg(data: any, identityId: string = 'unknown') {
    try {
      data = Array.isArray(data) ? data : [data];
      if (data?.length)
        await PromisePool.withConcurrency(1)
          .for(data)
          .process(async (item: any) => {
            await this._hardDeleteOrg(item, identityId)
          })
    } catch (e) {
      this.error(`hardDeleteOrg: [${identityId}]:`, e);
    }
  }
}
