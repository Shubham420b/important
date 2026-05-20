import {authenticate, AuthenticationBindings} from "@loopback/authentication";
import {inject} from "@loopback/core";
import {repository} from "@loopback/repository";
import {
  del,
  get,
  getModelSchemaRef,
  HttpErrors,
  oas,
  param,
  patch,
  post,
  put,
  requestBody,
  response,
  Response,
  RestBindings,
  SchemaObject,
  tags
} from "@loopback/rest";
import {PromisePool} from '@supercharge/promise-pool/dist/promise-pool';
import _, {isEqual} from "lodash";
import {CATEGORY_AP, OPERATION_NETWORK, orgVenueStructure, STATUS_DEMO} from "../constants";
import {NUMBER_OF_SSID} from '../global';
import {BaseLogger} from '../logging';
import {
  bandTypeQueryProperty,
  childrenQueryProperty,
  configurationPatchProperty,
  infraItemIdPathProperty,
  limitProperty,
  Network,
  networkIdPathProperty,
  networkProperty,
  networkTypeQueryProperty,
  networkVenueColumnProperty,
  offsetProperty, orderByProperty,
  orderProperty,
  orgIdQueryProperty,
  searchNetworkProperty,
  venueIdFilter,
  venueIdPathProperty
} from "../models";
import {
  AttachedNetworkRepository,
  InfraNetworkRepository,
  InfrastructureRepository,
  NetworkRepository,
  NetworkTypeRepository,
  ProfileRepository,
  VenueRepository
} from "../repositories";
import {CloudEventService, InfraProcessingService, NetworkService, OrgUtility} from "../services";
import {NetworkFlatGrid} from '../services/datagrid/network/network-flat';
import {APIClientBindings, APIClientReq} from '../components';
import path, {format} from 'path';
var excel = require("excel4node");
const fs = require("fs");

export class NetworkController extends BaseLogger {
  constructor(
    @repository(InfrastructureRepository)
    public infrastructureRepository: InfrastructureRepository,
    @repository(VenueRepository)
    public venueRepository: VenueRepository,
    @repository(NetworkRepository)
    public networkRepository: NetworkRepository,
    @repository(NetworkTypeRepository)
    public networkTypeRepository: NetworkTypeRepository,
    @repository(AttachedNetworkRepository)
    public attachedNetworkRepository: AttachedNetworkRepository,
    @repository(InfraNetworkRepository)
    public infraNetworkRepository: InfraNetworkRepository,
    @repository(ProfileRepository)
    public profileRepository: ProfileRepository,
    @inject("services.network-service") private networkService: NetworkService,
    @inject("services.infraprocessing-service") private infraProcessing: InfraProcessingService,
    @inject("services.cloudevent-service") private cloudEvent: CloudEventService,
    @inject("services.org-service") private orgUtil: OrgUtility,
    @inject("services.network-flat-grid") private networkFlatGrid: NetworkFlatGrid,
    @inject(APIClientBindings.CLIENT_REQ) private apiClient: APIClientReq,
    @inject(RestBindings.Http.RESPONSE) protected response: Response,
    @inject(AuthenticationBindings.CURRENT_USER, {optional: true}) private currentUser: IdentityContext = {} as IdentityContext,
  ) {
    super({
      method: currentUser.method,
      identifier: `${currentUser?.tokenType} user:${currentUser?.identityId || 'unknown'}`,
      url: currentUser.url,
      os: currentUser.os,
      browser: currentUser.browser
    })
  }


  async updateNetworkProcess(id: any, network: any, oldConfig: any, identId: any) {
    try {
      var allowVen = await this.getVerifiedVenues(network.orgId, this.currentUser.permissionId, this.currentUser.allVenues);

      var remVenAttach = network.venueId.filter((ven: any) => !allowVen.includes(ven));

      var remVenDetach = network.venueIdDelete.filter((ven: any) => !allowVen.includes(ven));

      if (network.networkTypeId == 3 || network.networkTypeId == 4) {
        network.configuration.roamingOKC = oldConfig?.roamingOKC ? oldConfig.roamingOKC : this.networkService.generateRoamingOKC(identId);
      }

      if (remVenAttach.length > 0 || remVenDetach.length > 0) {
        this.response.status(403);
        Util.throwCustomError(
          403,
          ErrorMessage.NETWORK_PERMISSION,
          ErrorCode.NETWORK_PERMISSION
        );
      }

      if ((!network.configuration?.domainIdentifier) || network.configuration?.domainIdentifier == "") {
        if ((!oldConfig?.domainIdentifier) || oldConfig?.domainIdentifier == "") {
          network.configuration.domainIdentifier = this.networkService.createUniqueDomainIdentifier();
        } else {
          network.configuration.domainIdentifier = oldConfig.domainIdentifier;
        }
      }

      let requestConfiguration = JSON.parse(JSON.stringify(network.configuration));
      let dbConfiguration = JSON.parse(JSON.stringify(oldConfig));

      delete requestConfiguration.description;
      delete dbConfiguration.description;

      if (isEqual(dbConfiguration, requestConfiguration)) {

        if (network.venueId.length > 0) {
          let alreadyAttachedVenues: any = await this.attachedNetworkRepository.find({where: {networkId: id}});
          alreadyAttachedVenues = alreadyAttachedVenues.map((venue: any) => venue.venueId);

          network.venueId = network.venueId.filter((id: any) => !alreadyAttachedVenues.includes(id));

        }

        if (network.infrastructures.length > 0) {
          let alreadyAttachedInfras: any = await this.infraNetworkRepository.find({where: {networkId: id}});
          alreadyAttachedInfras = alreadyAttachedInfras.map((infra: any) => infra.infraItemId);

          network.infrastructures = network.infrastructures.filter((id: any) => !alreadyAttachedInfras.includes(id));

        }

      }

      if (!this.currentUser.isShastaAdmin) {

        delete dbConfiguration.ieee80211k["neighbor-reports"].enable
        delete requestConfiguration.ieee80211k["neighbor-reports"].enable
        if (!isEqual(dbConfiguration.ieee80211k, requestConfiguration.ieee80211k)) {
          this.response.status(403);
          Util.throwCustomError(
            403,
            ErrorMessage.INSUFFICIENT_SCOPE,
            ErrorCode.INSUFFICIENT_SCOPE
          );
        }

      }

      var notValidVenues: string[] = [];
      var notValidInfrastructures: string[] = [];
      var createVenue: number[] = [];
      var createInfra: number[] = [];
      var updateInfra: number[] = [];
      var updateVenue: number[] = [];
      var permissionVenue: string[] = [];
      var permissionInfra: string[] = [];

      let result: any = await Promise.all([
        this.updateVenuewithNetwork(
          network.venueId,
          network.orgId,
          id,
          network.networkName
        ),
        this.updateInfrawithNetwork(
          network.infrastructures,
          network.orgId,
          id,
          network.networkName
        ),
        this.validateDeleteVenue(network.venueIdDelete, id, identId)
      ]);


      network.venueIdDelete = result[2];

      if (result[0]) {

        if (result[0].venues && result[0].venues.length) {
          result[0].venues.map((item: any) => {

            try {

              if (!network.venueIdDelete.includes(item.venue_id)) {
                this.orgUtil.verifyVenueLevel({venueId: item.venue_id, sessionId: network.orgId})
                let netCount = item.net ? item.net : 0;

                if (item.updateNet != undefined) {
                  updateVenue.push(item.venue_id);
                }

                if (netCount + 1 > NUMBER_OF_SSID) {
                  notValidVenues.push(item.name);
                }

                if (netCount + 1 <= NUMBER_OF_SSID && !item.updateNet) {
                  createVenue.push(item.venue_id);
                }
              }


            } catch (error) {
              permissionVenue.push(item.name);
              this.error(`invalid operation performed on ${item.venue_id}:${JSON.stringify(error)}`)
            }

          })
        }

        if (result[0].infrastructures && result[0].infrastructures.length) {
          result[0].infrastructures.map((item: any) => {
            try {

              if (!network.venueIdDelete.includes(item.venueId)) {

                this.orgUtil.verifyVenueLevel({venueId: item.venueId, sessionId: network.orgId})
                let netCount = item.net ? item.net : 0;

                if (netCount + 1 > NUMBER_OF_SSID && !updateVenue.includes(item.venueId)) {
                  notValidInfrastructures.push(item.infraDisplayName);
                }
                network.infrastructureIdDelete.push(item.infraItemId);
              }
            } catch (error) {
              permissionInfra.push(item.infraDisplayName);
              this.error(`invalid operation performed on ${item.infraItemId}:${JSON.stringify(error)}`)
            }

          })
        }
      }

      if (result[1]) {

        if (result[1] && result[1].length) {
          result[1].map((item: any) => {
            try {

              if (!(createVenue.includes(item.venue_id) || updateVenue.includes(item.venue_id) || network.infrastructureIdDelete.includes(item.infra_item_id))) {
                this.orgUtil.verifyVenueLevel({venueId: item.venue_id, sessionId: network.orgId})

                let netCount = item.net ? item.net : 0;

                if (network.venueIdDelete.includes(item.venue_id)) {
                  netCount = netCount - 1;
                }

                if (netCount + 1 > NUMBER_OF_SSID) {
                  notValidInfrastructures.push(item.infra_display_name);
                }

                if (item.updateNet != undefined) {
                  updateInfra.push(item.infra_item_id);
                }

                if (netCount + 1 <= NUMBER_OF_SSID && !item.updateNet) {
                  createInfra.push(item.infra_item_id);
                }

              }

            } catch (error) {
              permissionInfra.push(item.infra_display_name);
              this.error(`invalid operation performed on ${item.infra_item_id}:${JSON.stringify(error)}`)
            }

          })
        }

      }

      network.infrastructureIdDelete = await this.validateDeleteInfra(network.infrastructureIdDelete, id, identId);

      this.debug(
        `createVenue: ${JSON.stringify(
          createVenue
        )}`
      );
      this.debug(
        `updateVenue: ${JSON.stringify(
          updateVenue
        )}`
      );

      this.debug(
        `createInfra: ${JSON.stringify(
          createInfra
        )}`
      );
      this.debug(
        `updateInfra: ${JSON.stringify(
          updateInfra
        )}`
      );

      this.debug(
        `notValidVenues: ${JSON.stringify(
          notValidVenues
        )}`
      );

      this.debug(
        `notValidInfrastructures: ${JSON.stringify(
          notValidInfrastructures
        )}`
      );


      this.debug(
        `venueIdDelete: ${JSON.stringify(
          network.venueIdDelete
        )}`
      );

      this.debug(
        `infrastructureIdDelete: ${JSON.stringify(
          network.infrastructureIdDelete
        )}`
      );

      if (notValidVenues.length > 0) {
        this.response.status(405);
        Util.throwCustomError(
          405,
          ErrorMessage.MAXIMUM_NUMBER_OF_SSID + (notValidVenues),
          ErrorCode.MAXIMUM_NUMBER_OF_SSID
        );
      }

      if (notValidInfrastructures.length > 0) {
        this.response.status(405);
        Util.throwCustomError(
          405,
          ErrorMessage.MAXIMUM_NETWORK_ATTACHED_AP + (notValidInfrastructures),
          ErrorCode.MAXIMUM_NETWORK_ATTACHED_AP
        );
      }


      let networkObj = {
        networkName: network.networkName,
        configuration: network.configuration,
        networkTypeId: network.networkTypeId,
        orgId: network.orgId,
        description: network.configuration.description,
        updatedAt: new Date(),
      };

      const net = await this.networkRepository.updateById(
        id,
        networkObj as any
      );
      this.debug(
        `NetworkRepo updateById() net: ${JSON.stringify(
          net
        )}`
      );

      await this.networkService.unassignSameNetwork(createVenue, network.orgId, network.networkName, id, createInfra, identId);


      this.infraProcessing.createNetworkProcess(createInfra, createVenue, id, identId);
      this.infraProcessing.updateNetworkProcess(updateInfra, updateVenue, identId);
      this.infraProcessing.deleteNetworkProcess(network.infrastructureIdDelete, network.venueIdDelete, id, identId);


      var venueEvent = [...createVenue, ...updateVenue, ...network.venueIdDelete]

      if (venueEvent.length > 0) {
        const orgVenueEvent: orgVenueStructure[] = [{
          orgId: network.orgId,
          venues: venueEvent
        }]
        this.cloudEvent.createVenueEvent(orgVenueEvent, OPERATION_NETWORK, identId);
      }


      this.response.status(200);
      var updatedNetworkData = await this.networkRepository.findOne({
        where: {networkId: id, isActive: true},
      });
      this.debug(
        `NetworkRepo updatedNetworkData: ${JSON.stringify(
          updatedNetworkData
        )}`
      );
      let res = JSON.parse(JSON.stringify(updatedNetworkData));

      res.permissionVenue = permissionVenue;
      res.permissionInfra = permissionInfra;
      this.debug(
        `Res: ${JSON.stringify(
          res
        )}`
      );
      const data = Util._objectWithoutProperties(res, [
        "updatedAt",
        "createdAt",
        "isActive",
      ]);
      this.info(
        `Returning data: ${JSON.stringify(
          data
        )}`
      );
      return data;
    } catch (err) {
      this.error(
        `updateNetworkProcess Error: ${Util.stringifyError(err)}`
      );
      Util.throwInternalError(err);
    }
  }

  async combineVenuewithNetwork(venues: any, orgId: number, networkName: string) {
    try {
      if (
        !venues ||
        (venues && Array.isArray(venues) && !venues.length) ||
        !orgId
      ) {
        return null;
      }

      venues = Array.from(new Set(venues));
      const AP = await global.infraTypeCache.getInfraTypes(CATEGORY_AP);

      const result = await Promise.all([
        this.venueRepository.execute(
          Util.applyQueryOnArray(
            "Venue",
            `venue_id IN(${venues
              .map((value: any) => `${value}`)
              .join()}) and org_id = ${orgId} and is_active = true`,
            ["venue_id", "name"]
          )
        ),
        this.attachedNetworkRepository.execute(
          `select venueid as venue_id, count(venueid)::integer from public."Network" network
          inner join (select networkid,venueid from public."AttachedNetwork" where venueid in (${venues.join()})) net
          on network.network_id = net.networkid where network.network_name != $1
          and network.is_active = true and network.org_id = $2 group by venue_id`,
          [networkName, orgId]
        ),
        this.infrastructureRepository.find({
          where: {
            venueId: {inq: venues},
            isActive: true,
            orgId: orgId,
            infraTypeId: {inq: AP}
          }
        })
      ]);
      let venueList = result[0];
      let attachedNetworkList = result[1];
      let infraList = result[2];

      let attachedInfraNetworkList = [] as any;

      if (infraList.length) {
        attachedInfraNetworkList = await this.infrastructureRepository.execute(
          Util.applyQueryOnArray(
            "InfraNetwork",
            `infra_item_id IN(${infraList
              .map((value: any) => `${value.infraItemId}`)
              .join()}) group by infra_item_id`,
            ["infra_item_id", "count(infra_item_id)::integer"]
          )
        )
      }


      let venueNetListSet = attachedNetworkList.reduce(
        (acc: any, item: any) => {
          acc.set(item.venue_id, item.count);
          return acc;
        },
        new Map()
      );
      let venueListSet = venueList.reduce((acc: any, item: any) => {
        if (venueNetListSet.has(item.venue_id)) {
          item.net = venueNetListSet.get(item.venue_id);
        } else {
          item.net = 0;
        }
        acc.set(item.venue_id, item);
        return acc;
      }, new Map());

      let infraNetListSet = attachedInfraNetworkList.reduce((acc: any, item: any) => {
        acc.set(item.infra_item_id, item.count);
        return acc;
      }, new Map())

      let infraListSet = infraList.reduce((acc: any, item: any) => {

        let venueCount = venueNetListSet.get(item.venueId) ? venueNetListSet.get(item.venueId) : 0;

        if (infraNetListSet.has(item.infraItemId)) {
          item.net = (infraNetListSet.get(item.infraItemId) + venueCount);
        } else {
          item.net = venueCount;
        }
        acc.set(item.infraItemId, item);
        return acc;

      }, new Map());

      if (venues.length != venueList.length) {
        const notFoundVenue = venues.reduce((acc: any, item: any) => {
          if (venueListSet.has(item) == false) {
            acc.push(item);
          }
          return acc;
        }, []);
        Util.throwCustomError(
          404,
          `${notFoundVenue.join()} : ${ErrorMessage.VENUE_NOT_FOUND}`,
          ErrorCode.VENUE_NOT_FOUND
        );
      } else {
        return {
          venues: Array.from(venueListSet.values()),
          infrastructures: Array.from(infraListSet.values())
        };
      }
    } catch (e) {
      throw e;
      return null;
    }
  }

  async updateVenuewithNetwork(venues: any, orgId: number, networkId: number, networkName: string) {
    try {
      if (
        !venues ||
        (venues && Array.isArray(venues) && !venues.length) ||
        !orgId
      ) {
        return null;
      }

      venues = Array.from(new Set(venues));
      const AP = await global.infraTypeCache.getInfraTypes(CATEGORY_AP);

      const result = await Promise.all([
        this.venueRepository.execute(
          Util.applyQueryOnArray(
            "Venue",
            `venue_id IN(${venues
              .map((value: any) => `${value}`)
              .join()}) and org_id = ${orgId} and is_active = true`,
            ["venue_id", "name"]
          )
        ),
        this.attachedNetworkRepository.execute(
          Util.applyQueryOnArray(
            "AttachedNetwork",
            `venueid IN(${venues
              .map((value: any) => `${value}`)
              .join()}) and networkid = ${networkId}`,
            ["venueid as venue_id"]
          )
        ),
        this.infrastructureRepository.find({
          where: {
            venueId: {inq: venues},
            isActive: true,
            orgId: orgId,
            infraTypeId: {inq: AP}
          }
        }),
        this.attachedNetworkRepository.execute(
          Util.applyQueryOnArray(
            "AttachedNetwork",
            `venueid IN(${venues
              .map((value: any) => `${value}`)
              .join()}) group by venue_id`,
            ["venueid as venue_id", "count(venueid)::integer"]
          )
        )
      ]);

      let venueList = result[0];
      let attachedNetworkList = result[1];
      let infraList = result[2];

      let attachedInfraNetworkList = [] as any;

      if (infraList.length) {
        attachedInfraNetworkList = await this.infrastructureRepository.execute(
          Util.applyQueryOnArray(
            "InfraNetwork",
            `infra_item_id IN(${infraList
              .map((value: any) => `${value.infraItemId}`)
              .join()}) and network_id != ${networkId} group by infra_item_id`,
            ["infra_item_id", "count(infra_item_id)::integer"]
          )
        )
      }

      let infraNetListSet = attachedInfraNetworkList.reduce((acc: any, item: any) => {
        acc.set(item.infra_item_id, item.count);
        return acc;
      }, new Map())

      let updateVenueListSet = attachedNetworkList.reduce(
        (acc: any, item: any) => {
          acc.set(item.venue_id, item.venue_id);
          return acc;
        },
        new Map()
      );

      let venueNetListSet = result[3].reduce(
        (acc: any, item: any) => {
          acc.set(item.venue_id, item.count);
          return acc;
        },
        new Map()
      );

      let venueListSet = venueList.reduce((acc: any, item: any) => {
        if (updateVenueListSet.has(item.venue_id)) {
          item.updateNet = true;
        }
        acc.set(item.venue_id, item);
        return acc;
      }, new Map());

      if (venues.length != venueList.length) {
        const notFoundVenue = venues.reduce((acc: any, item: any) => {
          if (venueListSet.has(item) == false) {
            acc.push(item);
          }
          return acc;
        }, []);
        Util.throwCustomError(
          404,
          `${notFoundVenue.join()} : ${ErrorMessage.VENUE_NOT_FOUND}`,
          ErrorCode.VENUE_NOT_FOUND
        );
      } else {
        let createNetworkList = venues.filter((item: any) => {
          return !updateVenueListSet.has(item);
        });

        if (!createNetworkList.length) {

          let infraListSet = infraList.reduce((acc: any, item: any) => {

            let venueCount = venueNetListSet.get(item.venueId) ? venueNetListSet.get(item.venueId) : 0;

            if (infraNetListSet.has(item.infraItemId)) {
              item.net = (infraNetListSet.get(item.infraItemId) + venueCount);
            } else {
              item.net = venueCount;
            }
            acc.set(item.infraItemId, item);
            return acc;

          }, new Map());

          return {
            venues: Array.from(venueListSet.values()),
            infrastructures: Array.from(infraListSet.values()),
          };
        }

        let attachedNoNetworkList =
        await this.attachedNetworkRepository.execute(
          `select venueid as venue_id, count(venueid)::integer from public."Network" network
            inner join (select networkid,venueid from public."AttachedNetwork" where venueid in (${createNetworkList.join()})) net
            on network.network_id = net.networkid where network.network_name != $1
            and network.is_active = true and network.org_id = $2 group by venue_id`,
            [networkName, orgId]
        );
        let attachedNoNetworkListSet = attachedNoNetworkList.reduce(
          (acc: any, item: any) => {
            acc.set(item.venue_id, item.count);
            return acc;
          },
          new Map()
        );

        let finalvenues = Array.from(venueListSet.values()).map((item: any) => {
          if (attachedNoNetworkListSet.has(item.venue_id)) {
            item.net = attachedNoNetworkListSet.get(item.venue_id);
          } else {
            item.net = 0;
          }
          return item;
        })

        let infraListSet = infraList.reduce((acc: any, item: any) => {

          let venueCount = 0;

          if (createNetworkList.includes(item.venueId)) {
            venueCount = attachedNoNetworkListSet.get(item.venueId) ? attachedNoNetworkListSet.get(item.venueId) : 0;
          } else {
            venueCount = venueNetListSet.get(item.venueId) ? venueNetListSet.get(item.venueId) : 0;
          }

          if (infraNetListSet.has(item.infraItemId)) {
            item.net = (infraNetListSet.get(item.infraItemId) + venueCount);
          } else {
            item.net = venueCount;
          }
          acc.set(item.infraItemId, item);
          return acc;

        }, new Map());


        return {
          venues: finalvenues,
          infrastructures: Array.from(infraListSet.values())
        };
      }
    } catch (e) {
      throw e;
      return null;
    }
  }

  async combineInfrawithNetwork(infrastructures: any, orgId: number, networkName: string) {
    try {
      if (
        !infrastructures ||
        (infrastructures && Array.isArray(infrastructures) && !infrastructures.length) ||
        !orgId
      ) {
        return null;
      }
      const AP = await global.infraTypeCache.getInfraTypes(CATEGORY_AP);
      infrastructures = Array.from(new Set(infrastructures));

      const result = await Promise.all([
        this.infrastructureRepository.execute(
          Util.applyQueryOnArray(
            "Infrastructure",
            `infra_item_id IN(${infrastructures
              .map((value: any) => `${value}`)
              .join()}) and org_id = ${orgId} and is_active = true and infra_type_id in (${AP.join()})`,
            ["infra_item_id", "infra_display_name", "venue_id"]
          )
        ),
        this.infrastructureRepository.execute(
          `select infra_item_id, count(infra_item_id)::integer from public."Network" network inner join
          (select network_id,infra_item_id from public."InfraNetwork" where infra_item_id in (${infrastructures.join()})) net
          on network.network_id = net.network_id where network.network_name != $1 and
          network.is_active = true and network.org_id = $2 group by infra_item_id`,
          [networkName, orgId]
        ),
      ]);
      let infraList = result[0];
      let attachedNetworkList = result[1];

      let venueList = result[0].map((infra: any) => infra.venue_id);

      let venueAttachedNetworkList = await this.venueRepository.execute(
        Util.applyQueryOnArray(
          "AttachedNetwork",
          `venueid IN(${venueList
            .map((value: any) => `${value}`)
            .join()}) group by venue_id`,
          ["venueid as venue_id", "count(venueid)::integer"]
        )
      )

      let infraNetListSet = attachedNetworkList.reduce(
        (acc: any, item: any) => {
          acc.set(item.infra_item_id, item.count);
          return acc;
        },
        new Map()
      );

      let venueNetListSet = venueAttachedNetworkList.reduce(
        (acc: any, item: any) => {
          acc.set(item.venue_id, item.count);
          return acc;
        },
        new Map()
      );

      let infraListSet = infraList.reduce((acc: any, item: any) => {

        let venueCount = venueNetListSet.get(item.venue_id) ? venueNetListSet.get(item.venue_id) : 0;

        if (infraNetListSet.has(item.infra_item_id)) {
          item.net = infraNetListSet.get(item.infra_item_id) + venueCount;
        } else {
          item.net = venueCount;
        }
        acc.set(item.infra_item_id, item);
        return acc;
      }, new Map());

      if (infrastructures.length != infraList.length) {
        const notFoundInfra = infrastructures.reduce((acc: any, item: any) => {
          if (infraListSet.has(item) == false) {
            acc.push(item);
          }
          return acc;
        }, []);
        Util.throwCustomError(
          404,
          `${notFoundInfra.join()} : ${ErrorMessage.INFRASTRUCTURE_NOT_FOUND}`,
          ErrorCode.INFRASTRUCTURE_NOT_FOUND
        );
      } else {
        return Array.from(infraListSet.values());
      }
    } catch (e) {
      throw e;
      return null;
    }
  }

  async updateInfrawithNetwork(infrastructures: any, orgId: number, networkId: number, networkName: string) {
    try {
      if (
        !infrastructures ||
        (infrastructures && Array.isArray(infrastructures) && !infrastructures.length) ||
        !orgId
      ) {
        return null;
      }

      infrastructures = Array.from(new Set(infrastructures));
      const AP = await global.infraTypeCache.getInfraTypes(CATEGORY_AP);

      const result = await Promise.all([
        this.infrastructureRepository.execute(
          Util.applyQueryOnArray(
            "Infrastructure",
            `infra_item_id IN(${infrastructures
              .map((value: any) => `${value}`)
              .join()}) and org_id = ${orgId} and is_active = true and infra_type_id in (${AP.join()})`,
            ["infra_item_id", "infra_display_name", "venue_id"]
          )
        ),
        this.infrastructureRepository.execute(
          Util.applyQueryOnArray(
            "InfraNetwork",
            `infra_item_id IN(${infrastructures
              .map((value: any) => `${value}`)
              .join()}) and network_id = ${networkId}`,
            ["infra_item_id"]
          )
        ),
        this.infrastructureRepository.execute(
          Util.applyQueryOnArray(
            "InfraNetwork",
            `infra_item_id IN(${infrastructures
              .map((value: any) => `${value}`)
              .join()}) group by infra_item_id`,
            ["infra_item_id", "count(infra_item_id)::integer"]
          )
        )
      ]);

      let infraList = result[0];
      let venueList = [] as any;
      let attachedNetworkList = result[1];

      result[0].map((infra: any) => {
        venueList.push(infra.venue_id);
      })

      let venueNetList = await this.attachedNetworkRepository.execute(
        Util.applyQueryOnArray(
          "AttachedNetwork",
          `venueid IN(${venueList
            .map((value: any) => `${value}`)
            .join()}) group by venue_id`,
          ["venueid as venue_id", "count(venueid)::integer"]
        )
      )

      let allInfraNetList = result[2].reduce((acc: any, item: any) => {
        acc.set(item.infra_item_id, item.count);
        return acc;
      }, new Map());

      let venueListSet = venueNetList.reduce((acc: any, item: any) => {
        acc.set(item.venue_id, item.count);
        return acc;
      }, new Map());

      let updateInfraListSet = attachedNetworkList.reduce(
        (acc: any, item: any) => {
          acc.set(item.infra_item_id, item.infra_item_id);
          return acc;
        },
        new Map()
      );
      var infraListSet = infraList.reduce((acc: any, item: any) => {
        if (updateInfraListSet.has(item.infra_item_id)) {
          item.updateNet = true;
        }
        acc.set(item.infra_item_id, item);
        return acc;
      }, new Map());

      if (infrastructures.length != infraList.length) {
        const notFoundInfra = infrastructures.reduce((acc: any, item: any) => {
          if (infraListSet.has(item) == false) {
            acc.push(item);
          }
          return acc;
        }, []);
        Util.throwCustomError(
          404,
          `${notFoundInfra.join()} : ${ErrorMessage.INFRASTRUCTURE_NOT_FOUND}`,
          ErrorCode.INFRASTRUCTURE_NOT_FOUND
        );
      } else {
        let createNetworkList = infrastructures.filter((item: any) => {
          return !updateInfraListSet.has(item);
        });

        if (!createNetworkList.length) {
          return Array.from(infraListSet.values());
        }

        let attachedNoNetworkList =
          await this.infrastructureRepository.execute(
            `select infra_item_id, count(infra_item_id)::integer from public."Network" network inner join
            (select network_id,infra_item_id from public."InfraNetwork" where infra_item_id in (${createNetworkList.join()})) net
            on network.network_id = net.network_id where network.network_name != $1 and
            network.is_active = true and network.org_id = $2 group by infra_item_id`,
            [networkName, orgId]
          );
        let attachedNoNetworkListSet = attachedNoNetworkList.reduce(
          (acc: any, item: any) => {
            acc.set(item.infra_item_id, item.count);
            return acc;
          },
          new Map()
        );

        let finalInfraList = infraList.reduce((acc: any, item: any) => {

          let venueCount = venueListSet.get(item.venue_id) ? venueListSet.get(item.venue_id) : 0;

          if (attachedNoNetworkListSet.has(item.infra_item_id)) {
            item.net = attachedNoNetworkListSet.get(item.infra_item_id) + venueCount;
          } else {
            item.net = (allInfraNetList.get(item.infra_item_id) ? allInfraNetList.get(item.infra_item_id) : 0) + venueCount;
          }


          acc.set(item.infra_item_id, item);
          return acc;

        }, new Map());


        return Array.from(finalInfraList.values());
      }
    } catch (e) {
      throw e;
      return null;
    }
  }

  async validateDeleteVenue(venues: any, networkId: number, identityId: any) {
    try {

      this.info(`validateDeleteVenue: user:${identityId} venues ${JSON.stringify(venues)} networkId: ${networkId}`)

      if (!venues || (Array.isArray(venues) && !venues.length)) {
        return [];
      }

      const nets = await this.attachedNetworkRepository.find({where: {venueId: {inq: venues}, networkId: networkId}});

      this.info(`validateDeleteVenue: user:${identityId} attached venues: ${JSON.stringify(nets)}`)

      venues = nets.map((network: any) => network.venueId);

      return venues;

    } catch (err) {
      this.error(
        `validateDeleteVenue: user:${identityId} Error while validating venues for network ${networkId} :  ${Util.stringifyError(err)}`
      );
    }
  }

  async validateDeleteInfra(infrastructures: any, networkId: number, identityId: any) {
    try {

      this.info(`validateDeleteInfra: user:${identityId} infrastructures ${JSON.stringify(infrastructures)} networkId: ${networkId}`)

      if (!infrastructures || (Array.isArray(infrastructures) && !infrastructures.length)) {
        return [];
      }

      const nets = await this.infraNetworkRepository.find({where: {infraItemId: {inq: infrastructures}, networkId: networkId}});

      this.info(`validateDeleteInfra: user:${identityId} attached infras: ${JSON.stringify(nets)}`)

      infrastructures = nets.map((network: any) => network.infraItemId);

      return infrastructures;

    } catch (err) {
      this.error(
        `validateDeleteInfra: user:${identityId} Error while validating infras for network ${networkId} :  ${Util.stringifyError(err)}`
      );
    }
  }

  @post("/network")
  @tags("APIs")
  @authenticate({strategy: "auth0-jwt", options: {scopes: [PERMISSION.NETWORK.MANAGE], checkForVenue: true}})
  @response(201, {
    description: "Network model instance",
    content: {
      "application/json": {
        schema: {
          title: "NetworkResponse",
          description: "Network Response",
          type: "object",
          additionalProperties: false,
          properties: {
            ...Util._objectWithoutProperties(networkProperty, [
              "venueId",
              "venueIdDelete",
              "venueCount",
              "infrastructureCount",
              "infrastructures",
              "infrastructureIdDelete"
            ]),
            notValidVenues: {
              type: "array",
              items: {
                type: "string",
              },
            },
          },
        },
      },
    },
  })
  async create(
    @requestBody({
      description: "Creating a Network",
      content: {
        "application/json": {
          schema: {
            title: "NetworkResponse",
            description: "Network Response",
            type: "object",
            additionalProperties: false,
            required: [
              "networkName",
              "networkTypeId",
              "configuration",
              "venueId",
              "infrastructures",
              "orgId"
            ],
            properties: Util._objectWithProperties(networkProperty, [
              "networkName",
              "networkTypeId",
              "configuration",
              "venueId",
              "infrastructures",
              "orgId",
            ]) as SchemaObject,
          },
        },
      },
    })
    network: any
  ): Promise<Network | undefined> {

    const identId = this.currentUser?.identityId;
    try {
      this.info(
        `Request Body network: ${JSON.stringify(
          network
        )}`
      );

      await this.networkService.validateNetworkRequest(network, identId);

      const validateOrg = await this.orgUtil.verifyParent(network.orgId, true);
      this.debug(
        `ValidateOrg result: ${validateOrg}`
      );
      if (!validateOrg) {
        this.error(
          `Error: ${ErrorMessage.INVALID_ORGANIZATION
          }`
        );
        this.response.status(403);
        Util.throwCustomError(
          403,
          ErrorMessage.INVALID_ORGANIZATION,
          ErrorCode.INVALID_ORGANIZATION
        );
      }

      var notValidVenues: string[] = [];
      var validVenues: number[] = [];
      var notValidInfrastructure: string[] = [];
      var validInfrastructures: number[] = [];
      var permissionInfra: string[] = [];
      var permissionVenue: string[] = [];

      let result = await Promise.all([
        this.combineVenuewithNetwork(
          network.venueId,
          network.orgId,
          network.networkName
        ),
        this.combineInfrawithNetwork(network.infrastructures, network.orgId, network.networkName)
      ])


      if (result[0]) {

        if (result[0].venues && result[0].venues.length) {
          result[0].venues.map((item: any) => {
            try {

              this.orgUtil.verifyVenueLevel({venueId: item.venue_id, sessionId: network.orgId})
              let netCount = item.net ? item.net : 0;

              if (netCount + 1 > NUMBER_OF_SSID) {
                notValidVenues.push(item.name);
              } else {
                validVenues.push(item.venue_id);
              }
            } catch (error) {
              permissionVenue.push(item.name);
              this.error(`invalid operation performed on ${item.venue_id}:${JSON.stringify(error)}`)
            }

          })
        }


        if (result[0].infrastructures && result[0].infrastructures.length) {
          result[0].infrastructures.map((item: any) => {
            try {

              this.orgUtil.verifyVenueLevel({venueId: item.venueId, sessionId: network.orgId})
              let netCount = item.net ? item.net : 0;

              if (netCount + 1 > NUMBER_OF_SSID) {
                notValidInfrastructure.push(item.infraDisplayName);
              }
            } catch (error) {
              permissionInfra.push(item.infraDisplayName);
              this.error(`invalid operation performed on ${item.infraItemId}:${JSON.stringify(error)}`)
            }

          })
        }

      }

      if (result[1]) {

        if (result[1] && result[1].length) {
          result[1].map((item: any) => {
            try {

              if (!validVenues.includes(item.venue_id)) {
                this.orgUtil.verifyVenueLevel({venueId: item.venue_id, sessionId: network.orgId})
                let netCount = item.net ? item.net : 0;

                if (netCount + 1 > NUMBER_OF_SSID) {
                  notValidInfrastructure.push(item.infra_display_name);
                } else {
                  validInfrastructures.push(item.infra_item_id);
                }
              }

            } catch (error) {
              permissionInfra.push(item.infra_display_name);
              this.error(`invalid operation performed on ${item.infra_item_id}:${JSON.stringify(error)}`)
            }

          })
        }

      }

      this.debug(
        `validVenues: ${JSON.stringify(
          validVenues
        )}`
      );
      this.debug(
        `validInfrastructures: ${JSON.stringify(
          validInfrastructures
        )}`
      );
      this.debug(
        `notValidVenues: ${JSON.stringify(
          notValidVenues
        )}`
      );
      this.debug(
        `permissionVenue: ${JSON.stringify(
          permissionVenue
        )}`
      );

      this.debug(
        `notValidInfrastructure: ${JSON.stringify(
          notValidInfrastructure
        )}`
      );
      this.debug(
        `permissionInfra: ${JSON.stringify(
          permissionInfra
        )}`
      );

      if (notValidVenues.length > 0) {
        this.response.status(405);
        Util.throwCustomError(
          405,
          ErrorMessage.MAXIMUM_NUMBER_OF_SSID + (notValidVenues),
          ErrorCode.MAXIMUM_NUMBER_OF_SSID
        );
      }

      if (notValidInfrastructure.length > 0) {
        this.response.status(405);
        Util.throwCustomError(
          405,
          ErrorMessage.MAXIMUM_NETWORK_ATTACHED_AP + (notValidInfrastructure),
          ErrorCode.MAXIMUM_NETWORK_ATTACHED_AP
        );
      }

      if ((!network.configuration?.domainIdentifier) || network.configuration?.domainIdentifier == "") {
        network.configuration.domainIdentifier = this.networkService.createUniqueDomainIdentifier();
      }

      if (network.networkTypeId == 3 || network.networkTypeId == 4) {
        network.configuration.roamingOKC = this.networkService.generateRoamingOKC(identId);
      }

      let networkObj = {
        networkName: network.networkName,
        configuration: network.configuration,
        networkTypeId: network.networkTypeId,
        orgId: network.orgId,
        description: network.configuration.description,
      };

      var response = await this.networkRepository.create(networkObj);
      this.debug(
        `NetworkRepo create() response: ${JSON.stringify(
          response
        )}`
      );
      const netId = response.networkId;


      await this.networkService.unassignSameNetwork(validVenues, network.orgId, network.networkName, response.networkId, validInfrastructures, identId);

      this.infraProcessing.createNetworkProcess(validInfrastructures, validVenues, netId, identId);

      if (validVenues.length > 0) {
        const orgVenueEvent: orgVenueStructure[] = [{
          orgId: network.orgId,
          venues: validVenues
        }]
        this.cloudEvent.createVenueEvent(orgVenueEvent, OPERATION_NETWORK, identId);
      }

      this.response.status(201);
      var finalResponse = JSON.parse(JSON.stringify(response));
      finalResponse.permissionInfra = permissionInfra;
      finalResponse.permissionVenue = permissionVenue;
      this.debug(
        `finalResponse: ${JSON.stringify(
          finalResponse
        )}`
      );
      const retObj = Util._objectWithoutProperties(finalResponse, [
        "updatedAt",
        "createdAt",
        "isActive",
      ]);
      this.info(
        `Returning object: ${JSON.stringify(
          retObj
        )}`
      );
      return retObj;
    } catch (e) {
      this.error(
        `Error: ${Util.stringifyError(e)}`
      );
      Util.throwInternalError(e);
    }
  }


  @get("/network/{id}")
  @tags("APIs")
  @authenticate({strategy: "auth0-jwt", options: {scopes: [PERMISSION.NETWORK.VIEW], checkForVenue: true}})
  @response(200, {
    description: "Network model instance",
    content: {
      "application/json": {
        schema: getModelSchemaRef(Network, {includeRelations: true}),
      },
    },
  })
  async findById(
    @param(networkIdPathProperty) id: number,
    @param(orgIdQueryProperty) orgId: number
  ): Promise<Network | null | undefined> {
    const identId = this.currentUser?.identityId;

    try {
      this.info(
        `Params=> id: ${id} orgId: ${orgId}`
      );
      var response = await this.networkRepository.findOne({
        where: {networkId: id, isActive: true, orgId: orgId},
        include: [{relation: "hasVenues"}, {relation: "hasInfrastructures"}],
      });
      this.debug(
        `NetworkId ${id} db response: ${JSON.stringify(
          response
        )}`
      );

      if (!response) {
        this.error(
          `InfraItemId: ${id} Error: No network ${id} found`
        );
        this.response.status(404);
        Util.throwCustomError(
          404,
          ErrorMessage.NETWORK_NOT_FOUND,
          ErrorCode.NETWORK_NOT_FOUND
        );
      } else {
        const validateOrg = await this.orgUtil.verifyParent(orgId);
        this.debug(
          `ValidateOrg result: ${validateOrg}`
        );
        if (!validateOrg) {
          this.error(
            `Error: ${ErrorMessage.INVALID_ORGANIZATION
            }`
          );
          this.response.status(403);
          Util.throwCustomError(
            403,
            ErrorMessage.INVALID_ORGANIZATION,
            ErrorCode.INVALID_ORGANIZATION
          );
        }

        if (this.currentUser.permissionId == response.orgId && response.hasVenues) {
          var allowedVenues = [] as any;
          response.hasVenues.map((venue: any) => {
            try {
              this.orgUtil.verifyVenueLevel({venueId: venue.venueId, sessionId: orgId});
              allowedVenues.push(venue);
            } catch (error) {
              this.error(
                `Venue Permission : ${JSON.stringify(
                  venue
                )}`
              );
            }
          })

          response.hasVenues = allowedVenues;

        }

        if (this.currentUser.permissionId == response.orgId && response.hasInfrastructures) {
          var allowedInfras = [] as any;
          response.hasInfrastructures.map((infra: any) => {
            try {
              this.orgUtil.verifyVenueLevel({venueId: infra.venueId, sessionId: orgId});
              allowedInfras.push(infra);
            } catch (error) {
              this.error(
                `Infra Permission : ${JSON.stringify(infra)}`
              );
            }
          })

          response.hasInfrastructures = allowedInfras;

        }

        this.info(
          `Returning response: ${JSON.stringify(
            response
          )}`
        );
        return response;
      }
    } catch (e) {
      this.error(
        `Error: ${Util.stringifyError(
          e
        )}`
      );
      Util.throwInternalError(e);
    }
  }

  @patch("/network/{id}")
  @tags("APIs")
  @authenticate({strategy: "auth0-jwt", options: {scopes: [PERMISSION.NETWORK.MANAGE], checkForVenue: true}})
  @response(200, {
    description: "Network model instance",
    content: {
      "application/json": {
        schema: {
          title: "NetworkResponse",
          description: "Network Response",
          type: "object",
          additionalProperties: false,
          properties: {
            ...Util._objectWithoutProperties(networkProperty, [
              "venueId",
              "venueIdDelete",
              "infrastructures",
              "infrastructureIdDelete",
              "venueCount",
              "infrastructureCount",
            ]),
            notValidVenues: {
              type: "array",
              items: {
                type: "string",
              },
            },
          },
        },
      },
    },
  })
  async updateById(
    @param(networkIdPathProperty) id: number,
    @requestBody({
      description: "Updating a Network",
      content: {
        "application/json": {
          schema: {
            title: "NetworkResponse",
            description: "Network Response",
            type: "object",
            additionalProperties: false,
            properties: {
              ...Util._objectWithProperties(networkProperty, [
                "networkName",
                "description",
                "venueId",
                "venueIdDelete",
                "infrastructures",
                "infrastructureIdDelete"
              ]), configuration: configurationPatchProperty
            } as SchemaObject,
          },
        },
      },
    })
    network: any
  ) {
    const identId = this.currentUser?.identityId;

    try {
      this.info(
        `Request Body network: ${JSON.stringify(
          network
        )}`
      );

      const netObj: any = await this.networkRepository.findOne({
        where: {networkId: id, isActive: true},
        include: [{relation: "hasVenues"}],
      });
      this.debug(
        `netObj: ${JSON.stringify(
          netObj
        )}`
      );
      if (!netObj) {
        this.error(
          `Error: ${ErrorMessage.NETWORK_NOT_FOUND
          }`
        );
        this.response.status(404);
        Util.throwCustomError(
          404,
          ErrorMessage.NETWORK_NOT_FOUND,
          ErrorCode.NETWORK_NOT_FOUND
        );
      } else {

        const validateOrg = await this.orgUtil.verifyParent(netObj.orgId, true);
        this.debug(
          `ValidateOrg result: ${validateOrg}`
        );
        if (!validateOrg) {
          this.error(
            `Error: ${ErrorMessage.INVALID_ORGANIZATION
            }`
          );
          this.response.status(403);
          Util.throwCustomError(
            403,
            ErrorMessage.INVALID_ORGANIZATION,
            ErrorCode.INVALID_ORGANIZATION
          );
        }

        if (network.networkName) {
          if (network.configuration) {
            network.configuration.name = network.networkName;
          } else {
            network = {...network, "configuration": {"name": network.networkName}};
          }
        } else if (network?.configuration?.name) {
          network.networkName = network.configuration.name;
        }


        if (!network.hasOwnProperty("description")) {
          network.description = netObj.description;
        }

        if (!network.hasOwnProperty("configuration")) {
          network.configuration = netObj.configuration;
        }

        network.configuration.description = network.description;

        // remove allowedMacs if client isolation mode is changed
        if (network.configuration.clientIsolation != undefined && network.configuration.allowedMacs == undefined && (network.configuration.clientIsolation == 'AP' || network.configuration.clientIsolation == 'OFF')) {
          let allowedMacs: any = netObj.configuration.allowedMacs;
          if (allowedMacs != undefined && allowedMacs?.length > 0) {
            let newConfig: any = netObj.configuration;
            delete newConfig.allowedMacs;
            await this.networkRepository.updateById(id, {configuration: newConfig});
            netObj.configuration = newConfig;
          }
        }

        var cloneConfiguration = _.cloneDeep(netObj.configuration);

        var newConfiguration = await this.infraProcessing.mergeDeep(cloneConfiguration, network.configuration, identId);

        var networkObj: any = {
          networkName: newConfiguration.name,
          description: network.description,
          networkTypeId: netObj.networkTypeId,
          configuration: newConfiguration,
          orgId: netObj.orgId,
        }

        await this.networkService.validateNetworkRequest(networkObj, identId);

        this.info(
          `venueId: ${JSON.stringify(network.venueId)} pass in request`
        );

        if (!network.hasOwnProperty("venueId") || (network?.venueId && network?.venueId.length == 0)) {


          let alreadyAttachedVenues: any = await this.attachedNetworkRepository.find({where: {networkId: id}});
          alreadyAttachedVenues = alreadyAttachedVenues.map((venue: any) => venue.venueId);

          networkObj.venueId = network?.venueId ? network.venueId : alreadyAttachedVenues;

        } else {
          networkObj.venueId = network.venueId;
        }

        this.info(
          `infrastructures: ${JSON.stringify(network.infrastructures)} pass in request`
        );

        if (!network.hasOwnProperty("infrastructures") || (network?.infrastructures && network?.infrastructures.length == 0)) {

          let alreadyAttachedInfras: any = await this.infraNetworkRepository.find({where: {networkId: id}});
          alreadyAttachedInfras = alreadyAttachedInfras.map((infra: any) => infra.infraItemId);

          networkObj.infrastructures = network?.infrastructures ? network.infrastructures : alreadyAttachedInfras;
        } else {
          networkObj.infrastructures = network.infrastructures
        }


        networkObj.infrastructureIdDelete = network?.infrastructureIdDelete ? network.infrastructureIdDelete : [];
        networkObj.venueIdDelete = network?.venueIdDelete ? network.venueIdDelete : [];

        // check added to fix the case where network is applied for whole venue
        if (networkObj.infrastructureIdDelete?.length > 0) {
          let infrasToBeDeleted = networkObj.infrastructureIdDelete;
          for (let i = 0; i < infrasToBeDeleted?.length; i++) {
            let infraNetwork = await this.infraNetworkRepository.find({where: {networkId: id, infraItemId: infrasToBeDeleted[i]}})
            if (infraNetwork?.length == 0) {
              let infraVenue = await this.infrastructureRepository.execute(`select array_agg(infra_item_id) as infras, min(venue_id) as venue from "Infrastructure" where is_active = true and infra_item_id != ${infrasToBeDeleted[i]} and venue_id in (select venue_id from "Infrastructure" where is_active = true and infra_item_id = ${infrasToBeDeleted[i]})`);
              if (infraVenue[0]?.venue) {networkObj.venueIdDelete.push(infraVenue[0].venue);}
              if (infraVenue[0]?.infras) {networkObj.infrastructures = [...networkObj.infrastructures, ...infraVenue[0].infras]}
            }
          }
        }

        this.info(
          `new Network obj: ${JSON.stringify(networkObj)} for update network`
        );

        var response = await this.updateNetworkProcess(id, networkObj, netObj.configuration, identId);

        return response;
      }

    } catch (e) {
      this.error(
        `Error: ${Util.stringifyError(e)}`
      );
      Util.throwInternalError(e);
    }
  }

  @put("/network/{id}")
  @tags("APIs")
  @authenticate({strategy: "auth0-jwt", options: {scopes: [PERMISSION.NETWORK.MANAGE], checkForVenue: true}})
  @response(200, {
    description: "Network model instance",
    content: {
      "application/json": {
        schema: {
          title: "NetworkResponse",
          description: "Network Response",
          type: "object",
          additionalProperties: false,
          properties: {
            ...Util._objectWithoutProperties(networkProperty, [
              "venueId",
              "venueIdDelete",
              "infrastructures",
              "infrastructureIdDelete",
              "venueCount",
              "infrastructureCount",
            ]),
            notValidVenues: {
              type: "array",
              items: {
                type: "string",
              },
            },
          },
        },
      },
    },
  })
  async replaceById(
    @param(networkIdPathProperty) id: number,
    @requestBody({
      description: "Updating a Network",
      content: {
        "application/json": {
          schema: {
            title: "NetworkResponse",
            description: "Network Response",
            type: "object",
            additionalProperties: false,
            required: [
              "networkName",
              "networkTypeId",
              "configuration",
              "venueId",
              "orgId",
              "venueIdDelete",
              "infrastructures",
              "infrastructureIdDelete"
            ],
            properties: Util._objectWithProperties(networkProperty, [
              "networkName",
              "networkTypeId",
              "configuration",
              "venueId",
              "orgId",
              "venueIdDelete",
              "infrastructures",
              "infrastructureIdDelete"
            ]) as SchemaObject,
          },
        },
      },
    })
    network: any
  ) {
    const identId = this.currentUser?.identityId;

    try {
      this.info(
        `Request Body network: ${JSON.stringify(
          network
        )}`
      );

      await this.networkService.validateNetworkRequest(network, identId);

      const netObj = await this.networkRepository.findOne({
        where: {networkId: id, isActive: true, orgId: network.orgId},
        include: [{relation: "hasVenues"}],
      });
      this.debug(
        `netObj: ${JSON.stringify(
          netObj
        )}`
      );
      if (!netObj) {
        this.error(
          `Error: ${ErrorMessage.NETWORK_NOT_FOUND
          }`
        );
        this.response.status(404);
        Util.throwCustomError(
          404,
          ErrorMessage.NETWORK_NOT_FOUND,
          ErrorCode.NETWORK_NOT_FOUND
        );
      } else if (netObj.networkTypeId != network.networkTypeId) {
        this.error(
          `Error: ${ErrorMessage.NETWORK_TYPE_CANNOT_CHANGE
          }`
        );

        this.response.status(403);

        Util.throwCustomError(
          403,

          ErrorMessage.NETWORK_TYPE_CANNOT_CHANGE,

          ErrorCode.NETWORK_TYPE_CANNOT_CHANGE
        );
      }
      const validateOrg = await this.orgUtil.verifyParent(network.orgId, true);
      this.debug(
        `ValidateOrg result: ${validateOrg}`
      );
      if (!validateOrg) {
        this.error(
          `Error: ${ErrorMessage.INVALID_ORGANIZATION
          }`
        );
        this.response.status(403);
        Util.throwCustomError(
          403,
          ErrorMessage.INVALID_ORGANIZATION,
          ErrorCode.INVALID_ORGANIZATION
        );
      }

      var response = await this.updateNetworkProcess(id, network, netObj?.configuration, identId);

      return response;
    } catch (e) {
      this.error(
        `Error: ${Util.stringifyError(e)}`
      );
      Util.throwInternalError(e);
    }
  }

  @del("/network/{id}")
  @tags("APIs")
  @authenticate({strategy: "auth0-jwt", options: {scopes: [PERMISSION.NETWORK.MANAGE], checkForVenue: true}})
  @response(204, {
    description: "Network DELETE success",
  })
  async deleteById(@param(networkIdPathProperty) id: number): Promise<void> {
    const identId = this.currentUser?.identityId;

    try {
      this.info(
        `Params => network id: ${id}`
      );
      var net: any = await this.networkRepository.findOne({
        where: {networkId: id, isActive: true},
      });
      this.debug(
        `NetworkRepo findOne net: ${JSON.stringify(
          net
        )}`
      );
      if (!net) {
        this.error(
          `infraItemId: ${id} Error: ${ErrorMessage.NETWORK_NOT_FOUND
          }`
        );
        this.response.status(404);
        Util.throwCustomError(
          404,
          ErrorMessage.NETWORK_NOT_FOUND,
          ErrorCode.NETWORK_NOT_FOUND
        );
      }

      const validateOrg = await this.orgUtil.verifyParent(
        net?.orgId ? net.orgId : -1, true
      );
      this.debug(
        `ValidateOrg result: ${validateOrg}`
      );
      if (!validateOrg) {
        this.error(
          `Error: ${ErrorMessage.INVALID_ORGANIZATION
          }`
        );
        this.response.status(403);
        Util.throwCustomError(
          403,
          ErrorMessage.INVALID_ORGANIZATION,
          ErrorCode.INVALID_ORGANIZATION
        );
      }


      var venuesAttached: any = await this.attachedNetworkRepository.find({where: {networkId: id}});
      venuesAttached = venuesAttached.map((venue: any) => {
        try {
          this.orgUtil.verifyVenueLevel({venueId: venue.venueId, sessionId: net.orgId});
          return venue.venueId
        } catch (error) {
          this.response.status(403);
          Util.throwCustomError(
            403,
            ErrorMessage.NETWORK_PERMISSION,
            ErrorCode.NETWORK_PERMISSION
          );
        }
      });

      this.debug(
        `Attached Venue: ${JSON.stringify(venuesAttached)}`
      );

      var infrasAttached: any = await this.infraNetworkRepository.find({where: {networkId: id}});
      infrasAttached = infrasAttached.map((infra: any) => infra.infraItemId);

      this.debug(
        `Attached Infras: ${JSON.stringify(infrasAttached)}`
      );

      await this.networkRepository.updateById(id, {isActive: false});

      if (venuesAttached.length > 0) {
        const orgVenueEvent: orgVenueStructure[] = [{
          orgId: net.orgId,
          venues: venuesAttached
        }]
        this.cloudEvent.createVenueEvent(orgVenueEvent, OPERATION_NETWORK, identId);
      }
      this.debug(
        `networkService deleteNetworkFromVenue Success!!`
      );
      this.info(
        `network ${id} updated isActive: false success!!`
      );

      this.infraProcessing.deleteNetworkProcess(infrasAttached, venuesAttached, id, identId);
    } catch (e) {
      this.error(
        `Error: ${Util.stringifyError(
          e
        )}`
      );
      Util.throwInternalError(e);
    }
  }

  @get("/network/venue/{venueId}")
  @tags("APIs")
  @authenticate({strategy: "auth0-jwt", options: {scopes: [PERMISSION.NETWORK.VIEW], checkForVenue: true}})
  @response(200, {
    description: "Array of Network model instances",
    content: {
      "application/json": {
        schema: {
          type: "array",
          items: {
            type: "object",
            properties: {
              ...Util._objectWithoutProperties(networkProperty, [
                "venueId",
                "venueIdDelete",
                "configuration",
                "venueCount",
                "infrastructureCount",
              ]),
              configuration: {type: "object"},
              venueCount: {type: "integer"},
              infraCount: {type: "integer"}
            },
          },
        },
      },
    },
  })
  async findNetworkByVenue(
    @param(venueIdPathProperty) id: number,
    @param(venueIdFilter) venueIds: string,
    @param(offsetProperty) offset: number,
    @param(limitProperty) limit: number,
    @param(searchNetworkProperty) search: string,
    @param(orderProperty) order: string,
    @param(orderByProperty) orderBy: string,
    @param(childrenQueryProperty) children: boolean,
    @param(networkTypeQueryProperty) networkType: string,
    @param(bandTypeQueryProperty) bandType: string,
    @param(networkVenueColumnProperty) columns: string,

  ): Promise<any> {
    const identId = this.currentUser?.identityId;

    try {
      this.info(
        `Params => venue id: ${id}`
      );
      search = search ? search.trim().toLowerCase() : search

      columns = columns ?? 'Type, Bands, Venue, Infrastructure';
      columns = Util.toArray(columns ? columns?.trim() : '', false);

      order = orderProperty.schema.enum.includes(order) ? order : orderProperty.schema.default
      orderBy = orderByProperty.schema.enum.includes(orderBy) ? orderBy : orderByProperty.schema.default
      children = children ? children : false;

      offset = offset ? offset : offsetProperty.schema.default;
      limit = limit ? limit : limitProperty.schema.default;

      const ven = await this.venueRepository.findOne({
        where: {venueId: id, isActive: true},
      });

      if (!ven) {
        this.error(
          `Error: venue ${id} : ${ErrorMessage.VENUE_NOT_FOUND
          }`
        );
        this.response.status(404);
        Util.throwCustomError(
          404,
          `${ErrorMessage.VENUE_NOT_FOUND}`,
          ErrorCode.VENUE_NOT_FOUND
        );
      }

      const validateOrg = await this.orgUtil.verifyParent(
        ven?.orgId ? ven.orgId : -1
      );
      this.orgUtil.verifyVenueLevel({venueId: id, sessionId: ven?.orgId});
      this.debug(
        `ValidateOrg result: ${validateOrg}`
      );
      if (!validateOrg) {
        this.error(
          `Error: ${ErrorMessage.INVALID_ORGANIZATION
          }`
        );
        this.response.status(403);
        Util.throwCustomError(
          403,
          ErrorMessage.INVALID_ORGANIZATION,
          ErrorCode.INVALID_ORGANIZATION
        );
      }

      var {venuelist, proceed} = this.getVenueList({venueId: id, children: ven?.children!, venueIds: venueIds, includeChildren: children})

      if (!proceed) {
        return [];
      }

      return this.networkFlatGrid.getVenueNetworks({orgId: ven?.orgId, venueId: id, venuelist, search, offset, limit, order, orderBy, networkType, bandType, columns})

    } catch (e) {
      this.error(
        `Error: ${Util.stringifyError(
          e
        )}`
      );
      Util.throwInternalError(e);
    }
  }

  @get("/network/infrastructure/{id}")
  @tags("APIs")
  @authenticate({strategy: "auth0-jwt", options: {scopes: [PERMISSION.NETWORK.VIEW], checkForVenue: true}})
  @response(200, {
    description: "Array of Network model instances",
    content: {
      "application/json": {
        schema: {
          type: "array",
          items: {
            type: "object",
            properties: Util._objectWithoutProperties(networkProperty, [
              "venueId",
              "venueIdDelete",
              "configuration",
              "venueCount",
              "infrastructureCount",
            ]),
          },
        },
      },
    },
  })
  async findNetworkByInfra(
    @param(infraItemIdPathProperty) id: number
  ): Promise<any> {
    const identId = this.currentUser?.identityId;

    try {
      this.info(
        `Params => infrastructure id: ${id}`
      );
      const AP = await global.infraTypeCache.getInfraTypes(CATEGORY_AP);
      const infra = await this.infrastructureRepository.findOne({
        where: {infraItemId: id, isActive: true, infraTypeId: {inq: AP}},
      });
      this.debug(
        `Infrastructure details infra: ${JSON.stringify(
          infra
        )} `
      );
      if (!infra) {
        this.error(
          `Error: infrastrucutre ${id} : ${ErrorMessage.INFRASTRUCTURE_NOT_FOUND
          }`
        );
        this.response.status(404);
        Util.throwCustomError(
          404,
          `${id} : ${ErrorMessage.INFRASTRUCTURE_NOT_FOUND}`,
          ErrorCode.INFRASTRUCTURE_NOT_FOUND
        );
      }

      const validateOrg = await this.orgUtil.verifyParent(
        infra?.orgId ? infra.orgId : -1
      );
      this.orgUtil.verifyVenueLevel({venueId: infra?.venueId, sessionId: infra?.orgId});
      this.debug(
        `ValidateOrg result: ${validateOrg}`
      );
      if (!validateOrg) {
        this.error(
          `Error: ${ErrorMessage.INVALID_ORGANIZATION
          }`
        );
        this.response.status(403);
        Util.throwCustomError(
          403,
          ErrorMessage.INVALID_ORGANIZATION,
          ErrorCode.INVALID_ORGANIZATION
        );
      }

      const events: any = await Promise.all([
        this.profileRepository.findOne({where: {profileId: infra?.rfProfileId, isActive: true}}),
        this.attachedNetworkRepository.find({where: {venueId: infra?.venueId}}),
        this.infraNetworkRepository.find({where: {infraItemId: id}}),
        this.profileRepository.findOne({where: {profileId: infra?.apProfileId, isActive: true}}),
      ])

      this.debug(
        `rfProfile: ${JSON.stringify(
          events[0]
        )}`
      );

      var blockedRadios = [] as any;
      var attachedNetworks = [...events[1], ...events[2]] as any;
      var profileRadSec = events[3]?.profileConfiguration.apProfile.services["radius-proxy"]?.enable ? events[3]?.profileConfiguration.apProfile.services["radius-proxy"]?.enable : false;

      events[0]?.profileConfiguration.rfProfile.radios.map((radio: any) => {
        if (!radio.enable) {
          blockedRadios.push(radio.band);
        }
      })

      this.debug(
        `AttachedNetwork: ${JSON.stringify(
          attachedNetworks
        )}`
      );

      const response = await Promise.all(
        attachedNetworks.map(async (network: { networkId: number }) => {
          const net = await this.networkRepository.findOne({
            where: { networkId: network.networkId, isActive: true },
          });

          if (!net) return null;

          const config = net.configuration as { radSec?: boolean; wifiBands?: any };
          const networkRadSec = config?.radSec ?? false;

          return {
            ...net,
            wifiBands: config?.wifiBands,
            blockedBands: blockedRadios,
            radSecWarning: networkRadSec && !profileRadSec,
            apProfileId: events[3].profileId,
            apProfileName: events[3].profileName
          };
        })
      ).then(results => results.filter(Boolean));

      this.debug(
        `Response[]: ${JSON.stringify(
          response
        )}`
      );

      const data = response.sort((a: any, b: any) => a.networkId - b.networkId);
      this.info(
        `Returning network in venue ${id}: ${JSON.stringify(
          data
        )}`
      );
      return data;
    } catch (e) {
      this.error(
        `Error: ${Util.stringifyError(
          e
        )}`
      );
      Util.throwInternalError(e);
    }
  }

  @post("/network/{id}/venue/{venueId}")
  @tags("APIs")
  @authenticate({strategy: "auth0-jwt", options: {scopes: [PERMISSION.NETWORK.MANAGE], checkForVenue: true}})
  @response(200, {
    description: "Network attached to Venue",
    content: {
      "application/json": {
        schema: {
          type: "array",
          items: {
            type: "object",
            properties: Util._objectWithoutProperties(networkProperty, [
              "venueId",
              "venueIdDelete",
              "venueCount",
            ]),
          },
        },
      },
    },
  })
  async attachNetworkToVenue(
    @param(venueIdPathProperty) venueId: number,
    @param(networkIdPathProperty) id: number
  ): Promise<any> {

    var identId = this.currentUser?.identityId;
    try {

      const AP = await global.infraTypeCache.getInfraTypes(CATEGORY_AP);

      var validData = await Promise.all([
        this.venueRepository.findOne({
          where: {venueId: venueId, isActive: true},
        }),
        this.networkRepository.findOne({
          where: {networkId: id, isActive: true},
        }),
        this.infrastructureRepository.find({
          where: {venueId: venueId, isActive: true, infraTypeId: {inq: AP}, status: {nin: [STATUS_DEMO]}}
        }),
        this.infraNetworkRepository.find({
          where: {networId: id}
        })
      ]);

      if (!validData[0]) {
        this.error(`VenueId : ${venueId} : ${ErrorMessage.VENUE_NOT_FOUND}`);
        this.response.status(404);
        Util.throwCustomError(
          404,
          `${venueId} : ${ErrorMessage.VENUE_NOT_FOUND}`,
          ErrorCode.VENUE_NOT_FOUND
        );
      }

      if (!validData[1]) {
        this.error(`Networ Id ${id} : ${ErrorMessage.NETWORK_NOT_FOUND}`);
        this.response.status(404);
        Util.throwCustomError(
          404,
          `${id} : ${ErrorMessage.NETWORK_NOT_FOUND}`,
          ErrorCode.NETWORK_NOT_FOUND
        );
      }

      if (validData[0]?.orgId != validData[1]?.orgId) {
        this.error(
          `${validData[0]?.venueName} venue and ${validData[1]?.networkName} network doesn't have the same organization`
        );
        this.response.status(403);
        Util.throwCustomError(
          403,
          ErrorMessage.INVALID_ORGANIZATION,
          ErrorCode.INVALID_ORGANIZATION
        );
      }

      const validateOrg = await this.orgUtil.verifyParent(
        validData[0]?.orgId ? validData[0].orgId : -1, true
      );
      this.orgUtil.verifyVenueLevel({venueId: venueId, sessionId: validData[0]?.orgId});

      if (!validateOrg) {
        this.error(`Org Validate : ${ErrorMessage.INVALID_ORGANIZATION}`);
        this.response.status(403);
        Util.throwCustomError(
          403,
          ErrorMessage.INVALID_ORGANIZATION,
          ErrorCode.INVALID_ORGANIZATION
        );
      }

      let attachedNetwork = await this.attachedNetworkRepository.find({
        where: {venueId: venueId},
        fields: {id: false},
      });

      if (
        Array.isArray(attachedNetwork) &&
        attachedNetwork.length &&
        attachedNetwork.filter((item: any) => item.networkId == id).length
      ) {
        this.error(`Venue ${venueId} already attached to network`);
        this.response.status(403);
        Util.throwCustomError(
          409,
          ErrorMessage.VENUE_ATTACH_NETWORK,
          ErrorCode.VENUE_ATTACH_NETWORK
        );
      }

      await this.networkService.unassignSameNetwork([venueId], validData[1]?.orgId, validData[1]?.networkName, id, [], identId);

      if (attachedNetwork.length + 1 > NUMBER_OF_SSID) {
        this.response.status(405);
        Util.throwCustomError(
          405,
          ErrorMessage.MAXIMUM_NUMBER_OF_SSID + validData[0]?.venueName,
          ErrorCode.MAXIMUM_NUMBER_OF_SSID
        );
      }

      this.infraProcessing.createNetworkProcess([], [venueId], id, identId);

      var finalResponse: any = validData[1];
      finalResponse.infraCount = validData[2]?.length ? validData[2].length : 0;
      finalResponse.infraNetworkCount = validData[3]?.length ? validData[3].length : 0;
      this.response.status(201);
      return Util._objectWithoutProperties(finalResponse, [
        "updatedAt",
        "createdAt",
        "isActive",
      ]);
    } catch (e) {
      this.error(
        `Error: ${Util.stringifyError(
          e
        )}`
      );
      Util.throwInternalError(e);
    }
  }

  @put("/network/venue/{venueId}")
  @tags("APIs")
  @authenticate({strategy: "auth0-jwt", options: {scopes: [PERMISSION.NETWORK.MANAGE], checkForVenue: true}})
  @response(204, {
    description: "Assign or Remove Networks from Venue",
  })
  async assignRemoveNetworks(
    @param(venueIdPathProperty) venueId: number,
    @requestBody({
      description: "Assign or Remove Networks from Venue",
      content: {
        "application/json": {
          schema: {
            title: "UpdateVenueNetworks",
            description: "UpdateVenueNetworks",
            type: "object",
            additionalProperties: false,
            required: [
              "networks", "orgId"
            ],
            properties: {
              networks: {type: "array", items: {type: "number"}},
              orgId: {type: "number"}
            } as SchemaObject,
          },
        },
      },
    })
    network: any
  ): Promise<any> {

    var identId = this.currentUser?.identityId;
    try {

      this.info(
        `Params => venueId: ${venueId} networks: ${JSON.stringify(network)}`
      );

      const venueData = await this.venueRepository.findOne({where: {venueId: venueId, isActive: true, orgId: network.orgId}});

      if (!venueData) {
        this.error(`Venue Id ${venueId} : ${ErrorMessage.VENUE_NOT_FOUND}`);
        this.response.status(404);
        Util.throwCustomError(
          404,
          `${venueId} : ${ErrorMessage.VENUE_NOT_FOUND}`,
          ErrorCode.VENUE_NOT_FOUND
        );
      }

      var validAddNetworks = [] as any;
      var invalidNetworks = [] as any;

      await Promise.all(network.networks.map(async (netId: any) => {
        var networkData = await this.networkRepository.findOne({where: {networkId: netId, orgId: network.orgId, isActive: true}});

        if (networkData) {
          validAddNetworks.push(netId);
        } else {
          invalidNetworks.push(netId);
        }

      }))

      if (invalidNetworks.length > 0) {
        this.error(`Networks: ${ErrorMessage.NETWORK_NOT_FOUND} Ids: ${JSON.stringify(invalidNetworks)}`);
        this.response.status(404);
        Util.throwCustomError(
          404,
          `${JSON.stringify(invalidNetworks)} : ${ErrorMessage.NETWORK_NOT_FOUND}`,
          ErrorCode.NETWORK_NOT_FOUND
        );
      }

      if (validAddNetworks.length > NUMBER_OF_SSID) {
        this.response.status(405);
        Util.throwCustomError(
          405,
          ErrorMessage.MAXIMUM_NUMBER_OF_SSID + venueData?.venueName,
          ErrorCode.MAXIMUM_NUMBER_OF_SSID
        );
      }


      const validateOrg = await this.orgUtil.verifyParent(
        network.orgId, true
      );

      this.orgUtil.verifyVenueLevel({venueId: venueId, sessionId: network.orgId});

      if (!validateOrg) {
        this.error(`Validate Org : ${ErrorMessage.INVALID_ORGANIZATION}`);
        this.response.status(403);
        Util.throwCustomError(
          403,
          ErrorMessage.INVALID_ORGANIZATION,
          ErrorCode.INVALID_ORGANIZATION
        );
      }

      var alreadyPresentNetworks = await this.attachedNetworkRepository.find({where: {venueId: venueId}});
      alreadyPresentNetworks = alreadyPresentNetworks.map((net: any) => net.networkId);

      var networksToBeRemoved = alreadyPresentNetworks.filter((network: any) => !validAddNetworks.includes(network));

      this.info(`Networks delete on venueId : ${venueId} are ${JSON.stringify(networksToBeRemoved)}`)

      var networksToBeCreated = validAddNetworks.filter((network: any) => !alreadyPresentNetworks.includes(network));

      this.info(`Networks create on venueId : ${venueId} are ${JSON.stringify(networksToBeCreated)}`)

      if (networksToBeRemoved.length > 0) {
        var removeNetworks = await this.attachedNetworkRepository.execute(`DELETE FROM public."AttachedNetwork" WHERE venueid = ${venueId} and networkid in (${networksToBeRemoved.join()})`);
        this.info(`Networks delete on venueId : ${venueId} are ${JSON.stringify(networksToBeRemoved)}`)
      }

      if (networksToBeCreated.length > 0) {
        let createQuery = `insert into public."AttachedNetwork"(networkid,venueid)
        values ${networksToBeCreated.map((id: any) => `(${id},${venueId})`).join()};`

        var createNetworks = await this.attachedNetworkRepository.execute(createQuery);

        this.info(`networks create response with venueId : ${venueId} is ${JSON.stringify(createNetworks)}`)

        this.info(`networks created with venueId : ${venueId} are ${JSON.stringify(networksToBeCreated)}`)
      }

      this.info(`Remaning networks attached with venueId : ${venueId} are ${JSON.stringify(validAddNetworks)}`)

      this.infraProcessing.updateNetworkProcess([], [venueId], identId);

      return;
    } catch (e) {
      this.error(
        `Error: ${Util.stringifyError(
          e
        )}`
      );
      Util.throwInternalError(e);
    }
  }

  @del("/network/{id}/venue/{venueId}")
  @tags("APIs")
  @authenticate({strategy: "auth0-jwt", options: {scopes: [PERMISSION.NETWORK.MANAGE], checkForVenue: true}})
  @response(204, {
    description: "Delete Network from Venue",
  })
  async removeNetworkToVenue(
    @param(venueIdPathProperty) venueId: number,
    @param(networkIdPathProperty) id: number
  ): Promise<any> {

    var identId = this.currentUser?.identityId;
    try {

      const validData = await Promise.all([
        this.venueRepository.findOne({
          where: {venueId: venueId, isActive: true},
        }),
        this.networkRepository.findOne({
          where: {networkId: id, isActive: true},
        }),
      ]);

      if (!validData[0]) {
        this.error(`Venue Id ${venueId} : ${ErrorMessage.VENUE_NOT_FOUND}`);
        this.response.status(404);
        Util.throwCustomError(
          404,
          `${venueId} : ${ErrorMessage.VENUE_NOT_FOUND}`,
          ErrorCode.VENUE_NOT_FOUND
        );
      }

      if (!validData[1]) {
        this.error(`Network Id ${id} : ${ErrorMessage.NETWORK_NOT_FOUND}`);
        this.response.status(404);
        Util.throwCustomError(
          404,
          `${id} : ${ErrorMessage.NETWORK_NOT_FOUND}`,
          ErrorCode.NETWORK_NOT_FOUND
        );
      }

      if (validData[0]?.orgId != validData[1]?.orgId) {
        this.error(
          `${validData[0]?.venueName} venue and ${validData[1]?.networkName} network doesn't have the same organization`
        );
        this.response.status(403);
        Util.throwCustomError(
          403,
          ErrorMessage.INVALID_ORGANIZATION,
          ErrorCode.INVALID_ORGANIZATION
        );
      }

      const validateOrg = await this.orgUtil.verifyParent(
        validData[0]?.orgId ? validData[0].orgId : -1, true
      );

      this.orgUtil.verifyVenueLevel({venueId: venueId, sessionId: validData[0]?.orgId});

      if (!validateOrg) {
        this.error(`Validate Org : ${ErrorMessage.INVALID_ORGANIZATION}`);
        this.response.status(403);
        Util.throwCustomError(
          403,
          ErrorMessage.INVALID_ORGANIZATION,
          ErrorCode.INVALID_ORGANIZATION
        );
      }

      var attachedNetwork = await this.networkRepository.execute(
        `select array_agg(networkid) as attachednetwork
				FROM public."AttachedNetwork" WHERE venueid = ${venueId}`
      )

      attachedNetwork = attachedNetwork[0].attachednetwork;
      if (
        !attachedNetwork ||
        (Array.isArray(attachedNetwork) && !attachedNetwork.includes(id))
      ) {
        this.error(`Venue ${venueId} already removed from network`);
        this.response.status(409);
        Util.throwCustomError(
          409,
          ErrorMessage.VENUE_REMOVE_NETWORK,
          ErrorCode.VENUE_REMOVE_NETWORK
        );
      }

      this.infraProcessing.deleteNetworkProcess([], [venueId], id, identId);

      return;
    } catch (e) {
      this.error(
        `Error: ${Util.stringifyError(
          e
        )}`
      );
      Util.throwInternalError(e);
    }
  }

  async getVerifiedVenues(orgId: number, permissionId: number, allVenues: any) {
    try {
      var venueList = [] as any;
      var venueQuery = `select array_agg(distinct venue_id) as venues from "Venue" where is_active = true and org_id = ${orgId}`

      if (permissionId == orgId) {
        if (allVenues) {
          let venuesQuery: any = await this.venueRepository.execute(venueQuery)
          venueList = venuesQuery[0]?.venues;
        } else {
          venueList = this.orgUtil.allowedVenues(orgId);
        }
      } else {
        let venuesQuery: any = await this.venueRepository.execute(venueQuery)
        venueList = venuesQuery[0]?.venues;
        return venueList;
      }

      if (venueList?.length > 0) {
        const {results, errors} = await PromisePool.withConcurrency(Math.min(10, venueList?.length))
          .for(venueList)
          .process(async (venueid: any) => {
            try {
              this.orgUtil.verifyVenueLevel({venueId: venueid, sessionId: orgId});
            } catch {
              this.error(`getVerifiedVenues: orgId: ${orgId} Venue ${venueid} doesnot have infra permission`);
              var index = venueList.indexOf(venueid);
              if (index !== -1) {
                venueList.splice(index, 1);
              }
            }
          })
      }

      return venueList;

    } catch (error) {
      this.error(`getVerifiedVenues: orgId: ${orgId} Error: ${Util.stringifyError(error)}`);
    }
  }

  private getVenueList(params: {venueId: number, children: number[], venueIds: string, includeChildren: boolean}): {venuelist: number[], proceed: boolean} {
    const {venueId, children, venueIds, includeChildren} = params;

    let venuelist = Util.toArray(venueIds);

    const _children = includeChildren ? [venueId, ...children] : [venueId];

    if (!venuelist?.length) {
      if (includeChildren) {
        return {venuelist: _children, proceed: true};
      }
      return {venuelist: _children, proceed: true};
    }

    const venue_set: Set<number> = new Set(_children);
    venuelist = Array.from(new Set(venuelist.filter((it: number) => venue_set.has(it))));
    return {venuelist, proceed: venuelist?.length > 0}
  }


}


