/***
 *
 * Export controllers
 * @file discrepancies.controller.ts
 * @description To access discrepancies api.
 * @author Ajay Kumawat
 * @since 06 Feb 2023
 */

import {authenticate, AuthenticationBindings} from "@loopback/authentication";
import {inject} from "@loopback/core";
import {repository} from "@loopback/repository";
import {
  post,
  requestBody,
  response,
  Response,
  RestBindings,
  SchemaObject,
} from "@loopback/rest";
import PromisePool from "@supercharge/promise-pool/dist";
import _ from "lodash";
import {APIClient, APIClientBindings} from '../components';
import {
  CATEGORY_AP,
  CATEGORY_SWITCH,
  defaulRFProfile,
  defaultAPConfig,
  defaultSwitchProfile,
  goldenConfiguration,
  STATUS_DEMO,
  switchGoldenConfiguration,
} from "../constants";
import {BaseLogger} from "../logging";
import {
  infraItemIdProperty,
  infraProperty,
  organizationProperty,
  venueIdProperty,
  venueProperty,
} from "../models";
import {orgIdProperty} from "../models/rfprofile.constant";
import {
  AttachedNetworkRepository,
  BlockClientRepository,
  FailedOperationRepository,
  InfraNetworkRepository,
  InfraPasswordRepository,
  InfrastructureRepository,
  InheritRepository,
  NetworkRepository,
  OrganizationRepository,
  ProfileRepository,
  VenueRepository,
} from "../repositories";
import {
  BackProcessingService,
  HierarchySession,
  OrgTypeSession,
  ProfileService,
} from "../services";
import {buildActionPayloadKafka} from "../services/api-definition.service";
import {STATUS_MAPPING} from '../constants/string';

export class DiscrepanciesController extends BaseLogger {
  constructor(
    @repository(OrganizationRepository)
    private organizationRepository: OrganizationRepository,
    @repository(VenueRepository)
    private venueRepository: VenueRepository,
    @repository(AttachedNetworkRepository)
    public attachedNetworkRepository: AttachedNetworkRepository,
    @repository(InfrastructureRepository)
    public infrastructureRepository: InfrastructureRepository,
    @repository(ProfileRepository)
    public profileRepository: ProfileRepository,
    @repository(BlockClientRepository)
    public blockClientRepository: BlockClientRepository,
    @repository(NetworkRepository)
    public networkRepository: NetworkRepository,
    @repository(InheritRepository)
    public inheritRepository: InheritRepository,
    @repository(InfraNetworkRepository)
    public infraNetworkRepository: InfraNetworkRepository,
    @repository(InfraPasswordRepository)
        public infraPasswordRepository: InfraPasswordRepository,
    @inject("services.profile-service")
    private profileService: ProfileService,
    @inject("services.backprocessing-service")
    private backProcessing: BackProcessingService,
    @repository(FailedOperationRepository)
    public failedOperationRepository: FailedOperationRepository,
    @inject(RestBindings.Http.RESPONSE)
    protected response: Response,
    @inject("services.hierarchy")
    private hierarchySession: HierarchySession,
    @inject("services.org-type-session")
    private typeSession: OrgTypeSession,
    @inject(AuthenticationBindings.CURRENT_USER, {optional: true})
    private currentUser: IdentityContext = {} as IdentityContext,
    @inject(APIClientBindings.CLIENT) private apiClient: APIClient,
  ) {
    super({
      method: currentUser.method,
      identifier: currentUser?.identityId || "NetworkDiscrepancies",
      url: currentUser.url,
      os: currentUser.os,
      browser: currentUser.browser
    });

  }
  toArray(data: string) {
    if (!data || typeof data != "string") {
      return [];
    }
    const format = /[!@#$ %^&*()_+\-=\[\]{};':"\\/.<>\/?]/;
    if (format.test(data)) {
      this.error(`Invalid data: ${data}. data should be comma seperated`);
      return [];
    }
    var tmp_data: any = data.split(",");
    if (
      !tmp_data ||
      !Array.isArray(tmp_data) ||
      (Array.isArray(tmp_data) && !tmp_data.length)
    ) {
      this.error(`Error: No data for operation`);
      return [];
    } else {
      tmp_data = tmp_data
        .filter((item: any) => Util.isNumeric(item))
        .map((item: any) => Number(item));
      return Array.from(new Set(tmp_data));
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
        `createDefaultRFProfile: [${identityId}] Network Service Data [ ${"Create Default RF Profile"} ] : ${data} for organization : ${orgId}`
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
        `createDefaultAPProfile: [${identityId}] Network Service Data [ ${"Create Default AP Profile"} ] : ${data} for organization : ${orgId}`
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
      this.info(
        `createDefaultSwitchProfile: [${identityId}] Network Service Data [ ${"Create Default Switch Profile"} ] : ${data} for organization : ${orgId}`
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

  async createVenue(data: any, identityId: string = "unknown") {
    try {
      this.info(
        `createVenue: [${identityId}] [${data?.venueId}] : ${JSON.stringify(
          data
        )}`
      );
      let requiredData = Util._objectWithProperties(data, [
        "orgId",
        "venueName",
        "venueId",
        "venueAddress",
        "radiusLocation",
        "parentVenueId",
        "siteId",
        "timeZone"
      ]);
      requiredData.venueName = requiredData?.venueName || data["name"] || "";
      requiredData.venueAddress =
        requiredData.venueAddress || requiredData["address"] || {};

      requiredData.parentVenueId = requiredData.parentVenueId || null

      if (requiredData.venueAddress) {
        let addr = requiredData.venueAddress;
        if (addr && typeof addr == "string") {
          requiredData.venueAddress = JSON.parse(addr) || {};
        }
      }

      var createData = JSON.parse(JSON.stringify(requiredData));
      var profiles = await this.backProcessing.getParentProfiles(requiredData.parentVenueId, requiredData.orgId, identityId);
      createData = {...createData, ...profiles}

      const response = await this.venueRepository.create(createData);
      this.info(
        `createVenue: [${identityId}] [${data?.venueId
        }] response: ${JSON.stringify(response)}`
      );

      var childrenArray = [] as any;

      if (requiredData?.parentVenueId) {
        var parentId = requiredData?.parentVenueId
        while (parentId != null) {
          const parentvenueRes = await this.venueRepository.findOne({where: {venueId: parentId, isActive: true}});
          childrenArray = parentvenueRes?.children;
          childrenArray?.push(requiredData?.venueId)
          this.info(
            `createVenue: [${identityId}] Adding ${requiredData?.venueId} to children array of parent venue ${parentvenueRes?.venueId} [${KAFKA.CATEGORY.CREATE_VENUE}]}`
          );
          await this.venueRepository.execute(`update public."Venue" set children = '{${childrenArray.join()}}' where venue_id = ${parentvenueRes?.venueId} and is_active = true`);
          parentId = parentvenueRes?.parentVenueId;
        }
      }

      const AP = await global.infraTypeCache.getInfraTypes(CATEGORY_AP);
      const SWITCH = await global.infraTypeCache.getInfraTypes(CATEGORY_SWITCH);

      let apAttached = await this.infrastructureRepository.find({
        where: {
          venueId: response.venueId,
          isActive: true,
          infraTypeId: { inq: AP },
        },
      });

      let switchAttached = await this.infrastructureRepository.find({
        where: {
          venueId: response.venueId,
          isActive: true,
          infraTypeId: { inq: SWITCH },
        },
      });

      if (apAttached?.length) {
        this.backProcessing.buildInfraConfig(
          apAttached,
          response,
          identityId
        );
      }

      if (switchAttached?.length) {
        this.backProcessing.buildSwitchConfig(
          switchAttached,
          response,
          identityId
        );
      }

    } catch (e) {
      this.error(
        `createVenue: [${identityId}] [${data?.venueId
        }] error: ${Util.stringifyError(e)}`
      );
    }
  }
  async deleteVenue(data: any, identityId: string = "unknown") {
    try {
      this.info(
        `deleteVenue: [${identityId}] [${data?.venueId}] : ${JSON.stringify(
          data
        )}`
      );
      let requiredData = {} as any;
      requiredData.isActive = false;
      const AP = await global.infraTypeCache.getInfraTypes(CATEGORY_AP);
      const SWITCH = await global.infraTypeCache.getInfraTypes(CATEGORY_SWITCH);
      const id = Util._objectWithProperties(data, ["venueId"]);

      const infraFromVenue = await this.venueRepository.findOne({
        where: {venueId: id.venueId, isActive: true},
        include: [
          {
            relation: "manyInfrastructure",
            scope: {
              where: {isActive: true},
            },
          },
        ],
      });

      var infraList = [];
      if (
        infraFromVenue?.manyInfrastructure &&
        Array.isArray(infraFromVenue?.manyInfrastructure)
      ) {
        infraList = infraFromVenue?.manyInfrastructure.map(
          (infra: any) => infra.infraItemId
        );
      }

      const failedOps = await this.failedOperationRepository.deleteAll({
        infraItemId: {inq: infraList},
      });

      if (infraList.length > 0) {

        const orgRes = await this.organizationRepository.findById(infraFromVenue?.orgId)

        if (orgRes?.orgTypeId == CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID || (data.vwhVenueId == undefined && data.vwhOrgId == undefined)) {

          await this.infrastructureRepository.updateAll({isActive: false}, {venueId: id.venueId, isActive: true});

          this.debug(`deleteVenue: [${identityId}] [venueId:${id.venueId}] soft deleted infra`);

        } else {
          if (data.vwhVenueId != undefined && data.vwhOrgId != undefined) {

            const virtualVenue = await this.venueRepository.findOne({
              where: {
                venueId: data.vwhVenueId,
                orgId: data?.vwhOrgId,
                isActive: true,
              },
            });

            let apAttached = await this.infrastructureRepository.find({
              where: {
                venueId: id.venueId,
                isActive: true,
                infraTypeId: {inq: AP},
                status: {nin: [STATUS_DEMO]},
                enabled: true
              },
            });

            let switchAttached = await this.infrastructureRepository.find({
              where: {
                venueId: id.venueId,
                isActive: true,
                infraTypeId: {inq: SWITCH},
                status: {nin: [STATUS_DEMO]},
                enabled: true
              },
            });

            this.backProcessing.buildInfraConfig(
              apAttached,
              virtualVenue,
              identityId
            );

            this.backProcessing.buildSwitchConfig(
              switchAttached,
              virtualVenue,
              identityId
            );

            await this.infrastructureRepository.updateAll(
              {venueId: virtualVenue?.venueId, orgId: virtualVenue?.orgId},
              {venueId: id.venueId, isActive: true}
            );

          }
        }
      }

      this.infraPasswordRepository.updateAll({isActive: false}, {infraItemId: { inq: infraList }})

      const response = await this.venueRepository.updateById(
        id.venueId,
        requiredData
      );
      const attachNet = await this.attachedNetworkRepository.find({
        where: {venueId: id.venueId},
      });

      attachNet.map((net: any) => {
        this.attachedNetworkRepository.deleteById(net.id);
      });

      this.info(
        `deleteVenue: [${identityId}] [${data?.venueId
        }] response: ${JSON.stringify(response)}`
      );

      var childrenArray = [] as any;

      if (infraFromVenue?.parentVenueId) {
        var parentId = infraFromVenue?.parentVenueId;

        while (parentId != null) {
          const parentvenueRes: any = await this.venueRepository.findOne({where: {venueId: parentId, isActive: true}});
          childrenArray = parentvenueRes?.children;
          var children = false;
          if (childrenArray?.length > 0 && childrenArray?.includes(id.venueId)) {
            this.info(`Removing ${id.venueId} from parent venue ${parentvenueRes?.venueId}`);
            for (let i = 0; i < childrenArray?.length; i++) {
              if (childrenArray[i] == id.venueId) {
                childrenArray?.splice(i, 1);
                children = true
              }
            }
          }

          if (children == true) {
            if (childrenArray?.length > 0) {
              await this.venueRepository.execute(`update public."Venue" set children = '{${childrenArray?.join()}}' where venue_id = ${parentvenueRes?.venueId} and is_active = true`);
            } else if (childrenArray?.length == 0) {
              await this.venueRepository.execute(`update public."Venue" set children = '{}' where venue_id = ${parentvenueRes?.venueId} and is_active = true`);
            }
          }
          parentId = parentvenueRes?.parentVenueId;

        }
      }

    } catch (e) {
      this.error(
        `deleteVenue: [${identityId}] [${data?.venueId
        }] error: ${Util.stringifyError(e)}`
      );
    }
  }

  async updateVenue(data: any, identityId: string = "unknown") {
    try {
      this.info(
        `updateVenue: [${identityId}] [${data?.venueId}] : ${JSON.stringify(
          data
        )}`
      );

      let requiredData = Util._objectWithProperties(data, [
        "orgId",
        "venueName",
        "venueId",
        "venueAddress",
        "radiusLocation",
        "timeZone"
      ]);

      requiredData.venueName =
        requiredData?.venueName || data["name"] || undefined;
      requiredData.venueAddress =
        requiredData.venueAddress || requiredData["address"] || undefined;

      if (requiredData.venueAddress) {
        let addr = requiredData.venueAddress;
        if (addr && typeof addr == "string") {
          requiredData.venueAddress = JSON.parse(addr) || undefined;
        }
      }
      requiredData.isActive = true;
      requiredData = Util._objectWithoutUndefined(requiredData, [
        "orgId",
        "venueName",
        "venueId",
        "isActive",
        "radiusLocation",
        "timeZone"
      ]);

      const id = Util._objectWithProperties(data, ["venueId"]);

      const prevData = await this.venueRepository.findOne({where: {venueId: id.venueId, isActive: true}});

      const response = await this.venueRepository.updateById(
        id.venueId,
        requiredData
      );

      this.info(
        `updateVenue: [${identityId}] [${data?.venueId
        }] response: ${JSON.stringify(response)}`
      );

      const afterData = await this.venueRepository.findOne({where: {venueId: id.venueId, isActive: true}});

      if (!_.isEqual(prevData?.venueAddress, afterData?.venueAddress)) {

        const AP = await global.infraTypeCache.getInfraTypes(CATEGORY_AP);
        const infras = await this.infrastructureRepository.find({where: {venueId: id.venueId, isActive: true, status: {nin: [STATUS_DEMO]}, enabled: true, customConfig: false, infraTypeId: {inq: AP}}});

        this.backProcessing.buildInfraConfig(
          infras,
          afterData,
          identityId,
        );
      }

    } catch (e) {
      this.error(
        `updateVenue: [${identityId}] [${data?.venueId
        }] error: ${Util.stringifyError(e)}`
      );
    }
  }

  async createOrg(data: any, identityId: string = "unknown") {
    try {
      this.info(
        `createOrg: [${identityId}] [${data?.orgId
        }] Network Service Data: ${JSON.stringify(data)}`
      );
      let requiredData = Util._objectWithProperties(data, [
        "orgId",
        "orgDisplayName",
        "orgTypeId",
        "parentOrgId",
        "vxLAN"
      ]);
      requiredData.orgDisplayName =
        requiredData?.orgDisplayName || data["displayName"] || "";

      this.info(
        `createOrg: [${identityId}] [${data?.orgId
        }] Network Service Data: ${JSON.stringify(requiredData)}`
      );
      const response = await this.organizationRepository.create(requiredData);
      this.info(
        `createOrg: [${identityId}] [${data?.orgId
        }] Network Service Response: ${JSON.stringify(response)}`
      );

      if ([CONSTANT.LEVEL_TYPE.BUSINESS.ID, CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID].includes(requiredData.orgTypeId)) {
        this.createDefaultRFProfile(requiredData.orgId, identityId);
        this.createDefaultAPProfile(requiredData.orgId, identityId);
        this.createDefaultSwitchProfile(requiredData.orgId, identityId);
      }

      const parentPathUpdateQuery = Util.buildParentPath(requiredData.orgId);

      let parentPath = await this.organizationRepository.execute(parentPathUpdateQuery)
      parentPath = parentPath[0].parent_path || [];

      if (parentPath && parentPath?.length > 0 && requiredData.orgTypeId != CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID) {
        await this.organizationRepository.execute(`UPDATE "Organization" SET children = array_append(children, ${requiredData.orgId}) where org_id in (${parentPath.join(',')})`)
        this.debug(`createOrg: [${identityId}] [${data?.orgId}] updated parent org children`)
      }
    } catch (e) {
      this.error(
        `createOrg: [${identityId}] [${data?.orgId
        }] Network Service Error: ${Util.stringifyError(e)}`
      );
    }
  }
  async deleteOrg(data: any, identityId: string = "unknown") {
    try {
      this.info(
        `deleteOrg: [${identityId}] [${data?.orgId
        }]  Network Service Data: ${JSON.stringify(data)}`
      );

      let requiredData = {} as any;
      requiredData.isActive = false;
      const id = Util._objectWithProperties(data, ["orgId"]);
      this.info(
        `deleteOrg: [${identityId}] [${data?.orgId
        }] Network Service Data: ${JSON.stringify(requiredData)}`
      );

      const AP = await global.infraTypeCache.getInfraTypes(CATEGORY_AP);
      const SWITCH = await global.infraTypeCache.getInfraTypes(CATEGORY_SWITCH);

      const orgData: any = await this.organizationRepository.findOne({where: {orgId: id.orgId, isActive: true}});

      if (orgData && [CONSTANT.LEVEL_TYPE.BUSINESS.ID, CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID].includes(orgData.orgTypeId)) {

        let apAttached = await this.infrastructureRepository.find({
          where: {
            orgId: id.orgId,
            isActive: true,
            infraTypeId: { inq: AP },
          },
        });

        let switchAttached = await this.infrastructureRepository.find({
          where: {
            orgId: id.orgId,
            isActive: true,
            infraTypeId: { inq: SWITCH },
          },
        });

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
            if (client.keep == 0) {
              this.blockClientRepository.updateById(client.block_client_id, {
                isActive: false,
              });
            }
          });

          this.blockClientRepository.execute(deleteBlockNetworkQuery);
        }

        const events = await Promise.all([
          this.organizationRepository.updateById(id.orgId, requiredData),
          this.venueRepository.updateAll(
            {isActive: false},
            {orgId: id.orgId}
          ),
          this.profileRepository.updateAll(
            {isActive: false},
            {orgId: id.orgId}
          ),
          this.networkRepository.updateAll(
            {isActive: false},
            {orgId: id.orgId}
          ),
          this.failedOperationRepository.deleteAll({orgId: id.orgId}),
          venueList?.length > 0 ? this.attachedNetworkRepository.deleteAll({venueId: {inq: venueList}}) : Promise.resolve(null),
          infraList?.length > 0 ? this.infraNetworkRepository.deleteAll({infraItemId: {inq: infraList}}) : Promise.resolve(null),
        ]);

        if (data?.vwhOrgId && data?.vwhVenueId) {

          const virtualVenue = await this.venueRepository.findOne({
            where: {
              venueId: data?.vwhVenueId,
              orgId: data?.vwhOrgId,
              isActive: true,
            },
          });

          await this.infrastructureRepository.updateAll(
            {orgId: data?.vwhOrgId, venueId: data?.vwhVenueId, enabled: true, customConfig: false},
            {orgId: id.orgId, isActive: true}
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
              {orgId: id.orgId}
            ),
            infraList?.length > 0 ? this.inheritRepository.deleteAll({infraItemId: {inq: infraList}}) : Promise.resolve(null),
            this.infraPasswordRepository.updateAll({isActive: false}, {infraItemId: { inq: infraList }})
          ])
        }
      } else {
        await this.organizationRepository.updateById(id.orgId, requiredData);
      }

      const parentPathUpdateQuery = Util.buildParentPath(id.orgId);

      let parentPath = await this.organizationRepository.execute(parentPathUpdateQuery)
      parentPath = parentPath[0].parent_path || [];

      if (orgData?.parentOrgId && orgData?.orgTypeId != CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID && parentPath?.length > 0) {
        await this.organizationRepository.execute(`update "Organization" set children = array_remove(children, ${id.orgId}) where org_id in (${parentPath.join(',')})`)
      }

      this.hierarchySession.del(id.orgId);
      this.typeSession.del(id.orgId);
      this.info(
        `deleteOrg: [${identityId}] [${data?.orgId
        }] Network Service Response: ${JSON.stringify(response)}`
      );
    } catch (e) {
      this.error(
        `deleteOrg: [${identityId}] [${data?.orgId
        }] Network Service Error: ${Util.stringifyError(e)}`
      );
    }
  }
  async updateOrg(data: any, identityId: string = "unknown") {
    try {
      this.info(
        `updateOrg: [${identityId}] [${data?.orgId
        }]  Network Service Data: ${JSON.stringify(data)}`
      );
      let requiredData = Util._objectWithProperties(data, [
        "orgId",
        "orgDisplayName",
        "vxLAN"
      ]);
      requiredData.orgDisplayName =
        requiredData?.orgDisplayName || data["displayName"] || undefined;

      requiredData.isActive = true;
      requiredData = Util._objectWithoutUndefined(requiredData, [
        "orgId",
        "orgDisplayName",
        "isActive",
        "vxLAN"
      ]);

      const id = Util._objectWithProperties(data, ["orgId"]);
      this.info(
        `updateOrg: [${identityId}] [${data?.orgId
        }] Network Service Data: ${JSON.stringify(requiredData)}`
      );

      const response = await this.organizationRepository.updateById(
        id.orgId,
        requiredData
      );

      this.info(
        `updateOrg: [${identityId}] [${data?.orgId
        }] Network Service Response: ${JSON.stringify(response)}`
      );
    } catch (e) {
      this.error(
        `updateOrg: [${identityId}] [${data?.orgId
        }] Network Service Error: ${Util.stringifyError(e)}`
      );
    }
  }

  async createInfra(data: any, identityId: string = "discrepancies") {
    try {
      this.info(
        `createInfrastructure: [${identityId}] [${data?.infraItemId
        }] Data: ${JSON.stringify(data)}`
      );

      const requiredData = Util._objectWithProperties(data, [
        "infraItemId",
        "infraDisplayName",
        "venueId",
        "macAddress",
        "orgId",
        "infraTypeId",
        "infraCategory",
        "status"
      ]);

      requiredData.status = STATUS_MAPPING[requiredData.status] || requiredData.status;

      const category = await global.infraTypeCache.getCategory(
        requiredData.infraTypeId
      );

      let createData = {
        infraItemId: requiredData.infraItemId,
        infraDisplayName: requiredData.infraDisplayName,
        venueId: requiredData.venueId,
        macAddress: requiredData.macAddress,
        orgId: requiredData.orgId,
        infraTypeId: requiredData.infraTypeId,
        infraCategory: requiredData.infraCategory,
        configuration:
          category == CATEGORY_AP
            ? goldenConfiguration
            : switchGoldenConfiguration,
      };
      this.info(
        `createInfrastructure: [${identityId}] [${data?.infraItemId
        }] Required Data: ${JSON.stringify(createData)}`
      );

      const response = await this.infrastructureRepository.create(createData);

      await this.backProcessing.inheritDataCreator(requiredData, category == CATEGORY_AP ? 1 : 2, identityId);

      this.info(
        `createInfrastructure: [${identityId}] [${data?.infraItemId
        }] Response: ${JSON.stringify(response)}`
      );

      let injectData: any = "";
      let payloadLog: any = buildActionPayloadKafka("/infrastructure", "POST");
      if (payloadLog)
        injectData = {
          identifier: `user:discrepancies`,
          orgId: response?.orgId,
          tag: payloadLog?.tag,
          action: payloadLog?.action,
          name: payloadLog?.name,
          description: payloadLog?.description,
          code: payloadLog?.code,
        };

      const ven = await this.venueRepository.findOne({
        where: {
          venueId: requiredData.venueId,
          isActive: true,
          orgId: requiredData.orgId,
        },
      });

      if (category == CATEGORY_AP) {

        this.backProcessing.buildInfraConfig(
          [response],
          ven,
          identityId
        );
      } else if (category == CATEGORY_SWITCH) {

        this.backProcessing.buildSwitchConfig(
          [response],
          ven,
          identityId
        );
      }
    } catch (e) {
      this.error(
        `createInfrastructure: [${identityId}] [${data?.infraItemId
        }] error: ${Util.stringifyError(e)}`
      );
    }
  }
  async deleteInfra(data: any, identityId: string = "discrepancies") {
    try {
      this.info(
        `deleteInfrastructure: [${identityId}] [${data?.infraItemId
        }]: ${JSON.stringify(data)}`
      );
      let requiredData = {} as any;
      requiredData.isActive = false;
      const id = Util._objectWithProperties(data, ["infraItemId"]);

      const response = await this.infrastructureRepository.updateById(
        id.infraItemId,
        requiredData
      );

      this.infraPasswordRepository.updateAll({isActive: false}, {infraItemId:  id.infraItemId})

      const failedOps = await this.failedOperationRepository.deleteAll({
        infraItemId: id.infraItemId,
      });

      const infrnet = await this.infraNetworkRepository.deleteAll({infraItemId: id.infraItemId})

      this.info(
        `deleteInfrastructure: [${identityId}] [${data?.infraItemId
        }] Response: ${JSON.stringify(response)}`
      );
    } catch (e) {
      this.error(
        `deleteInfrastructure: [${identityId}] [${data?.infraItemId
        }] error: ${Util.stringifyError(e)}`
      );
    }
  }
  async updateInfra(data: any, identityId: string = "unknown") {
    try {
      this.info(
        `updateInfra: [${identityId}] [${data?.infraItemId}]: ${JSON.stringify(
          data
        )}`
      );
      let requiredData = Util._objectWithProperties(data, [
        "infraItemId",
        "infraDisplayName",
        "venueId",
        "macAddress",
        "orgId",
        "infraTypeId",
        "enabled",
        "status"
      ]);

      requiredData.isActive = true;
      const id = Util._objectWithProperties(data, ["infraItemId"]);
      requiredData.status = STATUS_MAPPING[requiredData.status] || requiredData.status;
      requiredData = Util._objectWithoutUndefined(requiredData, [
        "infraItemId",
        "infraDisplayName",
        "macAddress",
        "venueId",
        "orgId",
        "infraTypeId",
        "isActive",
        "enabled",
        "status"
      ]);

      const response = await this.infrastructureRepository.updateById(
        id.infraItemId,
        requiredData
      );

      const updatedData = await this.infrastructureRepository.findOne({
        where: {infraItemId: id.infraItemId, isActive: true},
      });

      const category = await global.infraTypeCache.getCategory(
        updatedData?.infraTypeId
      );

      const failedOps = await this.failedOperationRepository.deleteAll({
        infraItemId: id.infraItemId,
      });

      const ven = await this.venueRepository.findOne({
        where: {
          venueId: updatedData?.venueId,
          isActive: true,
          orgId: updatedData?.orgId,
        },
      });

      this.info(
        `updateInfra: [${identityId}] Venue Data [ ${updatedData?.macAddress
        } ] : ${JSON.stringify(ven)}`
      );

      let injectData: any = "";
      let payloadLog: any = buildActionPayloadKafka(
        "/infrastructure/{id}",
        "PUT"
      );
      if (payloadLog)
        injectData = {
          identifier: `user:discrepancies`,
          orgId: updatedData?.orgId,
          tag: payloadLog?.tag,
          name: payloadLog?.name,
          action: payloadLog?.action,
          description: payloadLog?.description,
          code: payloadLog?.code,
        };

      if (category == CATEGORY_AP && updatedData?.enabled) {
        this.backProcessing.buildInfraConfig(
          [updatedData],
          ven,
          identityId
        );
      } else if (category == CATEGORY_SWITCH && updatedData?.enabled) {
        this.backProcessing.buildSwitchConfig(
          [response],
          ven,
          identityId
        );
      }

      this.info(
        `updateInfra: [${identityId}] [${data?.infraItemId
        }] Response: ${JSON.stringify(response)}`
      );
    } catch (e) {
      this.error(
        `updateInfra: [${identityId}] [${data?.infraItemId
        }] error: ${Util.stringifyError(e)}`
      );
    }
  }
  @authenticate({
    strategy: "custom-auth",
    options: {scopes: ["discrepancies"]},
  })
  @post("/networkDiscrepancies")
  @response(201, {
    description: "Network Discrepancies Response",
    content: {
      "application/json": {
        schema: {
          title: "NetoworkDiscrepanciesResponse",
          description: "Network Discrepancies Response",
          type: "object",
          additionalProperties: false,
          properties: {
            org: {
              type: "object",
              properties: {
                added: {
                  type: "array",
                  items: {
                    type: "object",
                    properties: Util._objectWithProperties(
                      organizationProperty,
                      ["orgId", "orgDisplayName", "parentOrgId"]
                    ) as SchemaObject,
                  },
                },
                removed: {
                  type: "array",
                  items: orgIdProperty as SchemaObject,
                },
                changed: {
                  type: "array",
                  items: {
                    type: "object",
                    required: ["orgId"],
                    properties: Util._objectWithProperties(
                      organizationProperty,
                      ["orgId", "isActive"]
                    ) as SchemaObject,
                  },
                },
              },
            },

            venue: {
              type: "object",
              additionalProperties: false,
              properties: {
                added: {
                  type: "array",
                  items: {
                    type: "object",
                    properties: Util._objectWithProperties(venueProperty, [
                      "orgId",
                      "venueName",
                      "venueId",
                      "parentVenueId"
                    ]) as SchemaObject,
                  },
                },
                removed: {
                  type: "array",
                  items: venueIdProperty as SchemaObject,
                },
              },
            },
            infra: {
              type: "object",
              additionalProperties: false,
              properties: {
                added: {
                  type: "array",
                  items: {
                    type: "object",
                    properties: Util._objectWithProperties(infraProperty, [
                      "infraItemId",
                      "infraDisplayName",
                      "venueId",
                      "macAddress",
                      "orgId",
                      "infraTypeId",
                      "status"
                    ]) as SchemaObject,
                  },
                },
                removed: {
                  type: "array",
                  items: infraItemIdProperty as SchemaObject,
                },
              },
            },
          },
        },
      },
    },
  })
  async create(
    @requestBody({
      content: {
        "application/json": {
          schema: {
            title: "VenueDiscrepanciesRequest",
            type: "object",
            additionalProperties: false,
            properties: {
              org: {
                type: "object",
                additionalProperties: false,
                properties: {
                  added: {
                    type: "array",
                    items: {
                      type: "object",
                      additionalProperties: true,
                      required: [
                        "orgId",
                        "orgDisplayName",
                        "orgTypeId",
                        "vxLAN",
                      ],
                      properties: Util._objectWithProperties(
                        organizationProperty,
                        ["orgId", "orgDisplayName", "orgTypeId", "vxLAN"]
                      ) as SchemaObject,
                    },
                  },
                  removed: {
                    type: "array",
                    items: orgIdProperty as SchemaObject,
                  },
                  changed: {
                    type: "array",
                    items: {
                      type: "object",
                      additionalProperties: true,
                      required: ["orgId"],
                      properties: Util._objectWithProperties(
                        organizationProperty,
                        ["orgId", "orgDisplayName", "isActive", "vxLAN"]
                      ) as SchemaObject,
                    },
                  },
                },
              },
              venue: {
                type: "object",
                additionalProperties: false,
                properties: {
                  added: {
                    type: "array",
                    items: {
                      type: "object",
                      additionalProperties: true,
                      required: [
                        "venueId",
                        "orgId",
                        "venueName",
                        "venueAddress",
                        "radiusLocation",
                        "parentVenueId",
                        "siteId",
                        "timeZone"
                      ],
                      properties: Util._objectWithProperties(venueProperty, [
                        "orgId",
                        "venueName",
                        "venueId",
                        "venueAddress",
                        "radiusLocation",
                        "parentVenueId",
                        "siteId",
                        "timeZone"
                      ]) as SchemaObject,
                    },
                  },
                  removed: {
                    type: "array",
                    items: venueIdProperty as SchemaObject,
                  },
                  changed: {
                    type: "array",
                    items: {
                      type: "object",
                      additionalProperties: true,
                      required: ["venueId"],
                      properties: Util._objectWithProperties(venueProperty, [
                        "venueId",
                        "venueName",
                        "radiusLocation",
                        "isActive",
                        "timeZone"
                      ]) as SchemaObject,
                    },
                  },
                },
              },
              infra: {
                type: "object",
                additionalProperties: false,
                properties: {
                  added: {
                    type: "array",
                    items: {
                      type: "object",
                      additionalProperties: true,
                      required: [
                        "infraItemId",
                        "orgId",
                        "macAddress",
                        "venueId",
                        "infraCategory",
                        "status"
                      ],
                      properties: Util._objectWithProperties(infraProperty, [
                        "infraItemId",
                        "infraDisplayName",
                        "venueId",
                        "macAddress",
                        "orgId",
                        "infraTypeId",
                        "infraCategory",
                        "status"
                      ]) as SchemaObject,
                    },
                  },
                  removed: {
                    type: "array",
                    items: infraItemIdProperty as SchemaObject,
                  },
                  changed: {
                    type: "array",
                    items: {
                      type: "object",
                      additionalProperties: true,
                      required: ["infraItemId"],
                      properties: Util._objectWithProperties(infraProperty, [
                        "infraItemId",
                        "isActive",
                        "status"
                      ]) as SchemaObject,
                    },
                  },
                },
              },
            },
          },
        },
      },
    })
    data: any
  ): Promise<any | undefined> {
    try {
      this.info(`recevied data: ${JSON.stringify(data)}`);
      if (!data || !Object.keys(data).length) {
        this.error(`Error: No body sent`);
        Util.throwCustomError(
          400,
          ErrorMessage.EMPTY_BODY,
          ErrorCode.EMPTY_BODY
        );
      }
      var addOrgData: any[] = [];
      var removeOrgData: any[] = [];
      var changeOrgData: any[] = [];
      if (
        !data?.org?.added ||
        !Array.isArray(data?.org?.added) ||
        (Array.isArray(data?.org?.added) && !data?.org?.added.length)
      ) {
        this.error(`Error: No data for add operation`);
      } else {
        addOrgData = data?.org?.added;
        var nMap = new Map();
        addOrgData.map((item: any) => {
          nMap.set(item.orgId, item);
        });
        addOrgData = [...nMap.values()];
      }
      if (
        !data?.org?.removed ||
        !Array.isArray(data?.org?.removed) ||
        (Array.isArray(data?.org?.removed) && !data?.org?.removed.length)
      ) {
        this.error(`Error: No data for remove operation`);
      } else {
        removeOrgData = Array.from(new Set(data?.org?.removed));
      }
      if (
        !data?.org?.changed ||
        !Array.isArray(data?.org?.changed) ||
        (Array.isArray(data?.org?.changed) && !data?.org?.changed.length)
      ) {
        this.error(`Error: No data for change operation`);
      } else {
        changeOrgData = data?.org?.changed;
        var nMap = new Map();
        changeOrgData.map((item: any) => {
          nMap.set(item.orgId, item);
        });
        changeOrgData = [...nMap.values()];
      }
      var addVenueData: any[] = [];
      var removeVenueData: any[] = [];
      var changeVenueData: any[] = [];

      if (
        !data?.venue?.added ||
        !Array.isArray(data?.venue?.added) ||
        (Array.isArray(data?.venue?.added) && !data?.venue?.added.length)
      ) {
        this.error(`Error: No data for add operation`);
      } else {
        addVenueData = data?.venue?.added;
        var nMap = new Map();
        addVenueData.map((item: any) => {
          nMap.set(item.venueId, item);
        });
        addVenueData = [...nMap.values()];
      }
      if (
        !data?.venue?.removed ||
        !Array.isArray(data?.venue?.removed) ||
        (Array.isArray(data?.venue?.removed) && !data?.venue?.removed.length)
      ) {
        this.error(`Error: No data for remove operation`);
      } else {
        removeVenueData = Array.from(new Set(data?.venue?.removed));
      }
      if (
        !data?.venue?.changed ||
        !Array.isArray(data?.venue?.changed) ||
        (Array.isArray(data?.venue?.changed) && !data?.venue?.changed.length)
      ) {
        this.error(`Error: No data for change operation`);
      } else {
        changeVenueData = data?.venue?.changed;
        var nMap = new Map();
        changeVenueData.map((item: any) => {
          nMap.set(item.venueId, item);
        });
        changeVenueData = [...nMap.values()];
      }

      var addInfraData: any[] = [];
      var removeInfraData: any[] = [];
      var changeInfraData: any[] = [];
      if (
        !data?.infra?.added ||
        !Array.isArray(data?.infra?.added) ||
        (Array.isArray(data?.infra?.added) && !data?.infra?.added.length)
      ) {
        this.error(`Error: No data for add operation`);
      } else {
        addInfraData = data?.infra?.added;
        var nMap = new Map();
        addInfraData.map((item: any) => {
          nMap.set(item.infraItemId, item);
        });
        addInfraData = [...nMap.values()];
      }
      if (
        !data?.infra?.removed ||
        !Array.isArray(data?.infra?.removed) ||
        (Array.isArray(data?.infra?.removed) && !data?.infra?.removed.length)
      ) {
        this.error(`Error: No data for remove operation`);
      } else {
        removeInfraData = Array.from(new Set(data?.infra?.removed));
      }
      if (
        !data?.infra?.changed ||
        !Array.isArray(data?.infra?.changed) ||
        (Array.isArray(data?.infra?.changed) && !data?.infra?.changed.length)
      ) {
        this.error(`Error: No data for change operation`);
      } else {
        changeInfraData = data?.infra?.changed;
        var nMap = new Map();
        changeInfraData.map((item: any) => {
          nMap.set(item.infraItemId, item);
        });
        changeInfraData = [...nMap.values()];
      }
      const addOrgIds = Array.from(
        new Set([
          ...addOrgData.map((item: any) => item?.orgId),
          ...changeOrgData.map((item: any) => item?.orgId),
        ])
      );
      const addVenueIds = Array.from(
        new Set([
          ...addVenueData.map((item: any) => item?.venueId),
          ...changeVenueData.map((item: any) => item?.venueId),
        ])
      );
      const addInfraIds = Array.from(
        new Set([
          ...addInfraData.map((item: any) => item?.infraItemId),
          ...changeInfraData.map((item: any) => item?.infraItemId),
        ])
      );

      const parallelTask = await Promise.all([
        this.apiClient.interMicroServiceCall(
          {
            method: "GET",
            url: `${process.env.ORG_URL}/orgDiscrepancies?add=${addOrgIds.join()}&remove=${removeOrgData.join()}`,
          }
        ),
        this.apiClient.interMicroServiceCall(
          {
            method: "GET",
            url: `${process.env.ORG_URL}/venueDiscrepancies?add=${addVenueIds.join()}&remove=${removeVenueData.join()}`,
          }
        ),
        this.apiClient.interMicroServiceCall(
          {
            method: "GET",
            url: `${process.env.INFRA_URL}/infraDiscrepancies?add=${addInfraIds.join()}&remove=${removeInfraData.join()}`,
          }
        ),
      ]);
      const res = parallelTask[0];
      const resVenue = parallelTask[1];
      const resInfra = parallelTask[2];
      if (res.error) {
        this.error(
          `networkDiscrepancies: Org Error: ${Util.stringifyError(res.error)}`
        );
      } else {
        this.info(
          `networkDiscrepancies: for Org response: ${JSON.stringify(res.data)}`
        );
        removeOrgData = res.data?.remove || [];
        addOrgData = addOrgData.filter((item: any) =>
          res.data?.add.includes(item?.orgId)
        );
        if (Array.isArray(addOrgData) && addOrgData.length) {
          PromisePool.withConcurrency(Math.min(40, addOrgData.length))
            .for(addOrgData)
            .process(async (orgData: any) => {
              try {
                await this.createOrg(orgData);
              } catch (e) {
                this.error(`Error: ${e}`);
              }
            });
        }
        if (Array.isArray(removeOrgData) && removeOrgData.length) {
          PromisePool.withConcurrency(Math.min(40, removeOrgData.length))
            .for(removeOrgData)
            .process(async (orgData: any) => {
              try {
                await this.deleteOrg({orgId: orgData});
              } catch (e) {
                this.error(`Error: ${e}`);
              }
            });
        }
        changeOrgData = changeOrgData.filter((item: any) =>
          res.data?.add.includes(item?.orgId)
        );
        if (Array.isArray(changeOrgData) && changeOrgData.length) {
          PromisePool.withConcurrency(Math.min(40, changeOrgData.length))
            .for(changeOrgData)
            .process(async (orgData: any) => {
              try {
                await this.updateOrg(orgData);
              } catch (e) {
                this.error(`Error: ${e}`);
              }
            });
        }
      }
      if (resVenue.error) {
        this.error(
          `networkDiscrepancies: Venue Error: ${Util.stringifyError(
            resVenue.error
          )}`
        );
      } else {
        this.info(
          `networkDiscrepancies: for Venue response: ${JSON.stringify(
            resVenue.data
          )}`
        );
        removeVenueData = resVenue.data?.remove || [];
        var removeVenueVWH = resVenue.data?.removeVenueVWH || {}
        addVenueData = addVenueData.filter((item: any) =>
          resVenue.data?.add.includes(item?.venueId)
        );
        if (Array.isArray(addVenueData) && addVenueData.length) {
          PromisePool.withConcurrency(Math.min(40, addVenueData.length))
            .for(addVenueData)
            .process(async (venueData: any) => {
              try {
                await this.createVenue(venueData);
              } catch (e) {
                this.error(`Error: ${e}`);
              }
            });
        }
        if (Array.isArray(removeVenueData) && removeVenueData.length) {
          PromisePool.withConcurrency(Math.min(40, removeVenueData.length))
            .for(removeVenueData)
            .process(async (venueData: any) => {
              try {
                let payload = {} as any;
                if (removeVenueVWH[venueData] != undefined) {
                  payload = {
                    "venueId": venueData,
                    "vwhVenueId": removeVenueVWH[venueData]['vwhVenueId'],
                    "vwhOrgId": removeVenueVWH[venueData]['vwhOrgId']
                  }
                } else {
                  payload = {"venueId": venueData}
                }

                await this.deleteVenue(payload)
              } catch (e) {
                this.error(`Error: ${e}`);
              }
            });
        }
        changeVenueData = changeVenueData.filter((item: any) =>
          resVenue.data?.add.includes(item?.venueId)
        );
        if (Array.isArray(changeVenueData) && changeVenueData.length) {
          PromisePool.withConcurrency(Math.min(40, changeVenueData.length))
            .for(changeVenueData)
            .process(async (venueData: any) => {
              try {
                await this.updateVenue(venueData);
              } catch (e) {
                this.error(`Error: ${e}`);
              }
            });
        }
      }

      if (resInfra.error) {
        this.error(
          `networkDiscrepancies: Infra Error: ${Util.stringifyError(
            resInfra.error
          )}`
        );
      } else {
        this.info(
          `networkDiscrepancies: for Infra response: ${JSON.stringify(
            resInfra.data
          )}`
        );
        removeInfraData = resInfra.data?.remove || [];
        addInfraData = addInfraData.filter((item: any) =>
          resInfra.data?.add.includes(item?.infraItemId)
        );
        if (Array.isArray(addInfraData) && addInfraData.length) {
          PromisePool.withConcurrency(Math.min(40, addInfraData.length))
            .for(addInfraData)
            .process(async (infraData: any) => {
              try {
                await this.createInfra(infraData);
              } catch (e) {
                this.error(`Error: ${e}`);
              }
            });
        }
        if (Array.isArray(removeInfraData) && removeInfraData.length) {
          PromisePool.withConcurrency(Math.min(40, removeInfraData.length))
            .for(removeInfraData)
            .process(async (infraData: any) => {
              try {
                await this.deleteInfra({infraItemId: infraData});
              } catch (e) {
                this.error(`Error: ${e}`);
              }
            });
        }
        changeInfraData = changeInfraData.filter((item: any) =>
          resInfra.data?.add.includes(item?.infraItemId)
        );
        if (Array.isArray(changeInfraData) && changeInfraData.length) {
          PromisePool.withConcurrency(Math.min(40, changeInfraData.length))
            .for(changeInfraData)
            .process(async (infraData: any) => {
              try {
                await this.updateInfra(infraData);
              } catch (e) {
                this.error(`Error: ${e}`);
              }
            });
        }
      }
      if (res.error || resVenue.error || resInfra.error) {
        if (res.error) {
          throw Util.getOrgError(res.error);
        }
        if (resVenue.error) {
          throw Util.getVenueError(resVenue.error);
        }
        if (resInfra.error) {
          throw Util.getInfraError(resInfra.error);
        }
      }
      return {
        org: {
          added: addOrgData,
          removed: removeOrgData,
          changed: changeOrgData,
        },
        venue: {
          added: addVenueData,
          removed: removeVenueData,
          changed: changeVenueData,
        },
        infra: {
          added: addInfraData,
          removed: removeInfraData,
          changed: changeInfraData,
        },
      };
    } catch (e) {
      this.error(`Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }
}
