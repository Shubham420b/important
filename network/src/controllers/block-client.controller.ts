import {authenticate, AuthenticationBindings} from "@loopback/authentication";
import {inject} from "@loopback/core";
import {Count, repository} from "@loopback/repository";
import {
  get,
  param,
  post,
  put,
  requestBody,
  Response,
  response,
  RestBindings,
  SchemaObject,
  tags
} from "@loopback/rest";
import {BaseLogger} from "../logging";
import {
  BlockClient,
  blockClientIdPathProperty,
  blockClientProperty,
  clientTypeQueryProperty,
  limitProperty,
  networkIdPathClientProperty,
  offsetProperty,
  orderByBlockClientProperty,
  orderProperty,
  orgIdQueryProperty,
  searchBlockClientProperty,
} from "../models";
import {BlockClientRepository, NetworkRepository} from "../repositories";
import {CloudEventService, InfraProcessingService, OrgUtility} from "../services";

export class BlockClientController extends BaseLogger {
  constructor(
    @repository(BlockClientRepository)
    protected blockClientRepository: BlockClientRepository,
    @repository(NetworkRepository)
    protected networkRepository: NetworkRepository,
    @inject("services.org-service") private orgUtil: OrgUtility,
    @inject("services.infraprocessing-service") private infraProcessing: InfraProcessingService,
    @inject("services.cloudevent-service") private cloudEvent: CloudEventService,
    @inject(RestBindings.Http.RESPONSE) protected response: Response,
    @inject(AuthenticationBindings.CURRENT_USER, { optional: true })
    private currentUser: IdentityContext = {} as IdentityContext
  ) {
    super({
      method: currentUser.method,
      identifier: `${currentUser?.tokenType} user:${currentUser?.identityId || "unknown"}`,
      url: currentUser.url,
      os: currentUser.os,
      browser: currentUser.browser
    });
  }

  @post("/blockClients/verify")
  @tags("APIs")
  @authenticate({
    strategy: "auth0-jwt",
    options: { scopes: [PERMISSION.DEVICE.VIEW] },
  })
  @response(201, {
    description: "Block Client",
    content: {
      "application/json": {
        schema: {
          title: "Block Client Response",
          description: "Block Client Response",
          type: "array",
          items: {
            type: "object",
            properties: {
              ...Util._objectWithProperties(blockClientProperty, [
                "networkId",
                "blockClientId",
                "mac",
              ]),
              banned: { type: "boolean" },
            },
          },
        },
      },
    },
  })
  async verifyBlockClients(
    @requestBody({
      description: "Verify a Client",
      content: {
        "application/json": {
          schema: {
            title: "VerifyClient",
            description: "VerifyClient",
            type: "object",
            additionalProperties: false,
            required: ["clients", "orgId"],
            properties: {
              orgId: { type: "integer", minimum: 1 },
              clients: {
                type: "array",
                minItems: 1,
                items: {
                  type: "object",
                  additionalProperties: false,
                  required: ["mac", "networkId"],
                  properties: {
                    ...Util._objectWithProperties(blockClientProperty, [
                      "mac",
                    ]),
                    networkId: { type: "integer", nullable: true },
                  },
                },
              },
            },
          },
        },
      },
    })
    verify: any
  ): Promise<any> {
    try {
      const identId = this.currentUser?.identityId;

      this.info(`Params => verify: ${JSON.stringify(verify)}`);

      if (!verify) {
        this.error(`Error: No body sent by user ${identId}`);
        this.response.status(400);
        Util.throwCustomError(
          400,
          ErrorMessage.EMPTY_BODY,
          ErrorCode.EMPTY_BODY
        );
      }

      var response = [] as any;

      await Promise.all(
        verify.clients.map(async (client: any) => {
          let obj: any = {
            mac: client.mac,
            networkId: client.networkId,
            banned: false,
            blockClientId: 0,
          };

          let res = await this.blockClientRepository.findOne({
            where: { mac: client.mac, isActive: true },
          });

          if (res) {
            if (client.networkId) {
              let net = await this.networkRepository.findOne({
                where: {
                  networkId: client.networkId,
                  orgId: verify.orgId,
                  isActive: true,
                },
              });

              if (net) {
                let query = `select * from public."BlockNetwork" where network_id = ${net.networkId} and block_client_id = ${res.blockClientId}`;
                let block = await this.blockClientRepository.execute(query);

                if (block.length > 0) {
                  obj.banned = true;
                }
              }
            }

            obj.blockClientId = res.blockClientId;
          }

          response.push(obj);
        })
      );

      return response;
    } catch (e) {
      this.error(`Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }

  @get("/blockClients")
  @tags("APIs")
  @authenticate({
    strategy: "auth0-jwt",
    options: { scopes: [PERMISSION.NETWORK.MANAGE], checkForVenue: true },
  })
  @response(201, {
    description: "BlockClientResponses",
    content: {
      "application/json": {
        schema: {
          title: "BlockClientResponses",
          description: "BlockClientResponses",
          type: "array",
          items: {
            type: "object",
            properties: Util._objectWithProperties(blockClientProperty, [
              "networkId",
              "networkName",
              "blockClientId",
              "clientName",
              "mac",
              "lastAccess",
              "clientType",
            ]),
          },
        },
      },
    },
  })
  async fetchBlockClients(
    @param(orgIdQueryProperty) orgId: number,
    @param(offsetProperty) offset: number,
    @param(limitProperty) limit: number,
    @param(searchBlockClientProperty) search: string,
    @param(orderByBlockClientProperty) orderBy: string,
    @param(orderProperty) order: string,
    @param(clientTypeQueryProperty) clientType: string
  ): Promise<BlockClient[] | any> {
    try {
      const identId = this.currentUser?.identityId;

      this.info(
        `Params => orgId: ${orgId} offset: ${offset} limit: ${limit} search: ${search}`
      );
      search = search ? search.trim().toLowerCase() : search;
      order = orderProperty.schema.enum.includes(order)
        ? order
        : orderProperty.schema.default;
      offset = offset ? offset : offsetProperty.schema.default;
      limit = limit ? limit : limitProperty.schema.default;
      orderBy = orderByBlockClientProperty.schema.enum.includes(orderBy)
        ? orderBy
        : orderByBlockClientProperty.schema.default;

      const validateOrg = await this.orgUtil.verifyParent(orgId);
      this.debug(`ValidateOrg result: ${validateOrg}`);

      if (!validateOrg) {
        this.error(`Error: ${ErrorMessage.INVALID_ORGANIZATION}`);
        this.response.status(403);
        Util.throwCustomError(
          403,
          ErrorMessage.INVALID_ORGANIZATION,
          ErrorCode.INVALID_ORGANIZATION
        );
      }

      var _search = "";

      if (clientType) {
        _search = `and client_type = '${clientType}'`;
      }

      if (search) {
        _search = `${_search} and ("networkName" ilike '%${search}%' or client.client_name ilike '%${search}%' or client.mac ilike '%${search}%')`;
      }

      var selectQuery = `select

        client.block_client_id as "blockClientId",
        client.client_name as "clientName",
        client.mac,
        client.client_type as "clientType",
        org.org_id as "orgId",
        org.display_name as "orgName",
        "lastAccess",
        "networkId",
        "networkName",
        "bannedDate"
        from public."BlockClient" client inner join
        (select network.network_id as "networkId",network.network_name as "networkName",block.* from public."Network" network inner join
        (select block_client_id, network_id, banned_date as "bannedDate", last_access as "lastAccess" from public."BlockNetwork")
        block on block.network_id = network.network_id and network.is_active=true and network.org_id = ${orgId})
        networkdata on networkdata.block_client_id = client.block_client_id and client.is_active = true
        JOIN
        public."Organization" org on org.org_id = ${orgId} and org.is_active = true
        ${_search} order by "${orderBy}" ${order}
        limit ${limit} offset ${offset}
        `;

      var response = await this.blockClientRepository.execute(selectQuery);

      return response;
    } catch (e) {
      this.error(`Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }

  @get("/blockClients/{id}")
  @tags("APIs")
  @authenticate({
    strategy: "auth0-jwt",
    options: { scopes: [PERMISSION.NETWORK.MANAGE], checkForVenue: true },
  })
  @response(201, {
    description: "BlockClient",
    content: {
      "application/json": {
        schema: {
          title: "BlockClientResponse",
          description: "BlockClientResponse",
          type: "object",
          properties: Util._objectWithProperties(blockClientProperty, [
            "blockClientId",
            "clientName",
            "mac",
            "clientType",
          ]),
        },
      },
    },
  })
  async getBlockClient(
    @param(blockClientIdPathProperty) id: number,
    @param(orgIdQueryProperty) orgId: number
  ): Promise<BlockClient[] | any> {
    try {
      const identId = this.currentUser?.identityId;

      this.info(`Params => id: ${id} orgId: ${orgId}`);

      var blockClientData: any = await this.blockClientRepository.findOne({
        where: { blockClientId: id, isActive: true },
      });

      if (!blockClientData) {
        this.error(`Error: No Block Client found for this id ${id}`);
        this.response.status(404);
        Util.throwCustomError(
          400,
          ErrorMessage.BLOCK_CLIENT_NOT_FOUND,
          ErrorCode.BLOCK_CLIENT_NOT_FOUND
        );
      }

      const validateOrg = await this.orgUtil.verifyParent(orgId);
      this.debug(`ValidateOrg result: ${validateOrg}`);

      if (!validateOrg) {
        this.error(`Error: ${ErrorMessage.INVALID_ORGANIZATION}`);
        this.response.status(403);
        Util.throwCustomError(
          403,
          ErrorMessage.INVALID_ORGANIZATION,
          ErrorCode.INVALID_ORGANIZATION
        );
      }

      let selectQuery = `select network.network_id as "networkId",network.network_name as "networkName",client.banned_date as "bannedDate", client.last_access as "lastAccess" from public."Network" network inner join (select * from public."BlockNetwork" where block_client_id=${id}) client on client.network_id = network.network_id and network.is_active=true and network.org_id=${orgId}`;

      let response = await this.blockClientRepository.execute(selectQuery);

      blockClientData.networks = response;

      return blockClientData;
    } catch (e) {
      this.error(`Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }

  @get("/blockClients/count")
  @tags("APIs")
  @authenticate({
    strategy: "auth0-jwt",
    options: { scopes: [PERMISSION.PROFILE.VIEW], checkForVenue: true },
  })
  @response(200, {
    description: "Count of Banned Clients",
    content: {
      "application/json": {
        schema: {
          type: "object",
          properties: {
            bannedCount: { type: "integer" },
          },
        },
      },
    },
  })
  async profileCount(
    @param(orgIdQueryProperty) orgId: number,
    @param(clientTypeQueryProperty) clientType: string,
    @param(searchBlockClientProperty) search: string
  ): Promise<any> {
    const identId = this.currentUser?.identityId;

    try {
      this.info(
        `Params => orgId: ${orgId} search: ${search} clientType: ${clientType}`
      );
      const validateOrg = await this.orgUtil.verifyParent(orgId);
      search = search ? search.trim().toLowerCase() : search;

      this.debug(`ValidateOrg result: ${validateOrg}`);

      if (!validateOrg) {
        this.error(`Error: ${ErrorMessage.INVALID_ORGANIZATION}`);
        this.response.status(403);
        Util.throwCustomError(
          403,
          ErrorMessage.INVALID_ORGANIZATION,
          ErrorCode.INVALID_ORGANIZATION
        );
      }

      var _search = "";

      if (clientType) {
        _search = `and client_type = '${clientType}'`;
      }

      if (search) {
        _search = `${_search} and ("networkName" ilike '%${search}%' or client.client_name ilike '%${search}%' or client.mac ilike '%${search}%')`;
      }

      let countQuery = `select
      count(client.block_client_id) as "bannedCount"
      from public."BlockClient" client inner join
      (select network.network_id as "networkId",network.network_name as "networkName",block.* from public."Network" network inner join
      (select block_client_id, network_id, banned_date as "bannedDate", last_access as "lastAccess" from public."BlockNetwork")
      block on block.network_id = network.network_id and network.is_active=true and network.org_id = ${orgId})
      networkdata on networkdata.block_client_id = client.block_client_id and client.is_active = true ${_search}`;

      const response = await this.blockClientRepository.execute(countQuery);

      return response[0];
    } catch (e) {
      this.error(`Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }

  @get("/blockClients/network/{networkId}")
  @tags("APIs")
  @authenticate({
    strategy: "auth0-jwt",
    options: { scopes: [PERMISSION.NETWORK.MANAGE], checkForVenue: true },
  })
  @response(201, {
    description: "GetBlockClientResponse",
    content: {
      "application/json": {
        schema: {
          title: "GetBlockClientResponse",
          description: "GetBlockClientResponse",
          type: "array",
          items: {
            type: "object",
            properties: Util._objectWithProperties(blockClientProperty, [
              "networkId",
              "networkName",
              "blockClientId",
              "clientName",
              "mac",
              "lastAccess",
              "clientType",
            ]),
          },
        },
      },
    },
  })
  async fetchBlockClientsForNetwork(
    @param(networkIdPathClientProperty) networkId: number,
    @param(offsetProperty) offset: number,
    @param(limitProperty) limit: number,
    @param(searchBlockClientProperty) search: string,
    @param(orderByBlockClientProperty) orderBy: string,
    @param(orderProperty) order: string,
    @param(clientTypeQueryProperty) clientType: string
  ): Promise<BlockClient[] | any> {
    try {
      const identId = this.currentUser?.identityId;

      this.info(
        `Params => networkId: ${networkId} offset: ${offset} limit: ${limit} search: ${search}`
      );
      search = search ? search.trim().toLowerCase() : search;
      order = orderProperty.schema.enum.includes(order)
        ? order
        : orderProperty.schema.default;
      offset = offset ? offset : offsetProperty.schema.default;
      limit = limit ? limit : limitProperty.schema.default;
      orderBy = orderByBlockClientProperty.schema.enum.includes(orderBy)
        ? orderBy
        : orderByBlockClientProperty.schema.default;

      const networkData = await this.networkRepository.findOne({
        where: { networkId: networkId, isActive: true },
      });

      if (!networkData) {
        this.error(`Error: No Network found of id ${networkId}`);
        this.response.status(404);
        Util.throwCustomError(
          400,
          ErrorMessage.NETWORK_NOT_FOUND,
          ErrorCode.NETWORK_NOT_FOUND
        );
      }

      const validateOrg = await this.orgUtil.verifyParent(networkData?.orgId!);
      this.debug(`ValidateOrg result: ${validateOrg}`);

      if (!validateOrg) {
        this.error(`Error: ${ErrorMessage.INVALID_ORGANIZATION}`);
        this.response.status(403);
        Util.throwCustomError(
          403,
          ErrorMessage.INVALID_ORGANIZATION,
          ErrorCode.INVALID_ORGANIZATION
        );
      }

      var _search = "";

      if (clientType) {
        _search = `and client_type = '${clientType}'`;
      }

      if (search) {
        _search = `${_search} and (client.client_name ilike '%${search}%' or client.mac ilike '%${search}%')`;
      }

      let blockNetworkQuery = `select
      client.block_client_id as "blockClientId",
      client.client_name as "clientName",
      client.mac,
      client.client_type as "clientType",
      block.last_access as "lastAccess",
      block.banned_date as "bannedDate"
      from public."BlockClient" client inner join
      (select * from public."BlockNetwork" where network_id = ${networkId})
      block on block.block_client_id = client.block_client_id and client.is_active=true ${_search} order by "${orderBy}" ${order}
      limit ${limit} offset ${offset}`;

      let response = await this.blockClientRepository.execute(
        blockNetworkQuery
      );

      return response;
    } catch (e) {
      this.error(`Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }

  @post("/blockClients")
  @tags("APIs")
  @authenticate({
    strategy: "auth0-jwt",
    options: { scopes: [PERMISSION.NETWORK.MANAGE], checkForVenue: true },
  })
  @response(201, {
    description: "BlockClient",
    content: {
      "application/json": {
        schema: {
          title: "BlockClient",
          description: "BlockClient",
          type: "object",
          additionalProperties: false,
          properties: Util._objectWithProperties(blockClientProperty, [
            "blockClientId",
            "clientName",
            "mac",
            "clientType",
          ]),
        },
      },
    },
  })
  async blockClients(
    @requestBody({
      description: "BlockClient",
      content: {
        "application/json": {
          schema: {
            title: "BlockClient",
            description: "BlockClient",
            type: "object",
            additionalProperties: false,
            required: [
              "networkName",
              "venueId",
              "clientName",
              "mac",
              "lastAccess",
              "clientType",
            ],
            properties: Util._objectWithProperties(blockClientProperty, [
              "networkName",
              "networkId",
              "venueId",
              "clientName",
              "mac",
              "lastAccess",
              "clientType",
            ]) as SchemaObject,
          },
        },
      },
    })
    client: any
  ): Promise<any> {
    try {
      const identId = this.currentUser?.identityId;

      this.info(`Request Body network: ${JSON.stringify(client)}`);

      if (!client) {
        this.error(`Error: No body sent by user ${identId}`);
        this.response.status(400);
        Util.throwCustomError(
          400,
          ErrorMessage.EMPTY_BODY,
          ErrorCode.EMPTY_BODY
        );
      }

      let networkData: any;

      if (client.hasOwnProperty("networkId")) {
        networkData = await this.networkRepository.findOne({
          where: { networkId: client.networkId, isActive: true },
        });
      } else {
        let selectQuery = `select network_name as "networkName",network_id as "networkId" ,org_id as "orgId" from public."Network" network inner join (select networkid from public."AttachedNetwork" where venueid = ${client.venueId}) net on network.network_id = net.networkid where network.network_name = '${client.networkName}' and network.is_active = true`;
        networkData = await this.blockClientRepository.execute(selectQuery);

        if (networkData.length) {
          networkData = networkData[0];
        }
      }

      this.info(`Network: ${JSON.stringify(networkData)}`);

      if (!networkData) {
        this.error(
          `Error: No Network found by name ${client.networkName} for the given venue`
        );
        this.response.status(404);
        Util.throwCustomError(
          400,
          ErrorMessage.NETWORK_NOT_FOUND,
          ErrorCode.NETWORK_NOT_FOUND
        );
      }

      const validateOrg = await this.orgUtil.verifyParent(networkData.orgId, true);
      this.debug(`ValidateOrg result: ${validateOrg}`);

      if (!validateOrg) {
        this.error(`Error: ${ErrorMessage.INVALID_ORGANIZATION}`);
        this.response.status(403);
        Util.throwCustomError(
          403,
          ErrorMessage.INVALID_ORGANIZATION,
          ErrorCode.INVALID_ORGANIZATION
        );
      }

      var blockClientResponse = await this.blockClientHelper(
        client,
        networkData,
        identId
      );

      var attachedVenues = await this.networkRepository.execute(
        `select * from public."AttachedNetwork" where networkid = ${networkData.networkId}`
      );

      let venuesUpdated: number[] = attachedVenues.map(
        (net: any) => net.venueid
      );

      var attachedInfras = await this.networkRepository.execute(
        `select * from public."InfraNetwork" where network_id = ${networkData.networkId}`
      );

      let infrasUpdated: number[] = attachedInfras.map(
        (net: any) => net.infra_item_id
      );



      this.infraProcessing.updateNetworkProcess(infrasUpdated,venuesUpdated, identId);

      return blockClientResponse;

      // update the configuration of the network
    } catch (e) {
      this.error(`Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }

  @post("/blockClients/network/{networkId}")
  @tags("APIs")
  @authenticate({
    strategy: "auth0-jwt",
    options: { scopes: [PERMISSION.NETWORK.MANAGE], checkForVenue: true },
  })
  @response(201, {
    description: "BlockClient",
    content: {
      "application/json": {
        schema: {
          title: "BlockClientResponse",
          description: "BlockClientResponse",
          type: "object",
          additionalProperties: false,
          properties: Util._objectWithProperties(blockClientProperty, [
            "blockClientId",
            "clientName",
            "mac",
            "clientType",
          ]),
        },
      },
    },
  })
  async blockClientForNetwork(
    @param(networkIdPathClientProperty) networkId: number,
    @requestBody({
      description: "Blocking a Client",
      content: {
        "application/json": {
          schema: {
            title: "BlockClient",
            description: "BlockClient",
            type: "object",
            additionalProperties: false,
            required: ["mac", "clientType"],
            properties: Util._objectWithProperties(blockClientProperty, [
              "mac",
              "clientType",
            ]) as SchemaObject,
          },
        },
      },
    })
    client: any
  ): Promise<any> {
    try {
      const identId = this.currentUser?.identityId;

      this.info(
        `Request Body network: ${JSON.stringify(
          client
        )} and networkId: ${networkId}`
      );

      if (!client) {
        this.error(`Error: No body sent by user ${identId}`);
        this.response.status(400);
        Util.throwCustomError(
          400,
          ErrorMessage.EMPTY_BODY,
          ErrorCode.EMPTY_BODY
        );
      }

      var networkData: any = await this.networkRepository.findOne({
        where: { networkId: networkId, isActive: true },
      });

      this.info(`Network: ${JSON.stringify(networkData)}`);

      if (!networkData) {
        this.error(`Error: No Network found by id ${networkId}`);
        this.response.status(404);
        Util.throwCustomError(
          400,
          ErrorMessage.NETWORK_NOT_FOUND,
          ErrorCode.NETWORK_NOT_FOUND
        );
      }

      const validateOrg = await this.orgUtil.verifyParent(networkData?.orgId!, true);
      this.debug(`ValidateOrg result: ${validateOrg}`);

      if (!validateOrg) {
        this.error(`Error: ${ErrorMessage.INVALID_ORGANIZATION}`);
        this.response.status(403);
        Util.throwCustomError(
          403,
          ErrorMessage.INVALID_ORGANIZATION,
          ErrorCode.INVALID_ORGANIZATION
        );
      }

      var clientData = await this.orgUtil.getClientDetails(
        client.mac,
        networkData?.orgId!
      );

      var clientReform = {
        networkName: networkData.networkName,
        clientName:
          clientData.data.vendor == "" || clientData.data.vendor == null
            ? "-"
            : clientData.data.vendor,
        mac: client.mac,
        lastAccess: clientData.data.last_reported_time,
        clientType: client.clientType,
      };
      networkData.networkId = networkId;

      var blockClientResponse = await this.blockClientHelper(
        clientReform,
        networkData,
        identId
      );

      var attachedVenues = await this.networkRepository.execute(
        `select * from public."AttachedNetwork" where networkid = ${networkId}`
      );

      let venuesUpdated: number[] = attachedVenues.map(
        (net: any) => net.venueid
      );

      var attachedInfras = await this.networkRepository.execute(
        `select * from public."InfraNetwork" where network_id = ${networkId}`
      );

      let infrasUpdated: number[] = attachedInfras.map(
        (net: any) => net.infra_item_id
      );

      this.infraProcessing.updateNetworkProcess(infrasUpdated,venuesUpdated, identId);

      return blockClientResponse;

      // update the configuration of the network
    } catch (e) {
      this.error(`Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }

  @put("/blockClients/{id}/removenetwork")
  @tags("APIs")
  @authenticate({
    strategy: "auth0-jwt",
    options: { scopes: [PERMISSION.NETWORK.MANAGE], checkForVenue: true },
  })
  @response(204, {
    description: "Block Client DELETE success",
  })
  async delete(
    @param(blockClientIdPathProperty) id: number,
    @requestBody({
      description: "Blocking a Client",
      content: {
        "application/json": {
          schema: {
            title: "BlockClient",
            description: "BlockClient",
            type: "object",
            additionalProperties: false,
            required: ["networks", "orgId"],
            properties: {
              networks: {
                type: "array",
                minItems: 1,
                items: { type: "number" },
              },
              orgId: { type: "number" },
            } as SchemaObject,
          },
        },
      },
    })
    client: any
  ): Promise<Count | undefined> {
    try {
      const identId = this.currentUser?.identityId;

      this.info(
        `Request Block Client Id:${id} network: ${JSON.stringify(client)}`
      );

      let selectQuery = `select * from public."Network" network inner join (select * from public."BlockNetwork" where block_client_id = ${id} and network_id in (${client.networks.join()}) ) block on block.network_id = network.network_id and network.is_active=true and network.org_id = ${
        client.orgId
      }`;

      const events = await Promise.all([
        this.blockClientRepository.findOne({
          where: { blockClientId: id, isActive: true },
        }),
        this.networkRepository.execute(selectQuery),
      ]);

      if (!events[0]) {
        this.error(`Error: No Block Client found for this id ${id}`);
        this.response.status(404);
        Util.throwCustomError(
          400,
          ErrorMessage.BLOCK_CLIENT_NOT_FOUND,
          ErrorCode.BLOCK_CLIENT_NOT_FOUND
        );
      }

      if (!events[1].length) {
        this.error(
          `Error: No Network found for this id ${JSON.stringify(
            client.networks
          )}`
        );
        this.response.status(404);
        Util.throwCustomError(
          400,
          ErrorMessage.NETWORK_NOT_FOUND,
          ErrorCode.NETWORK_NOT_FOUND
        );
      }

      const validateOrg = await this.orgUtil.verifyParent(client.orgId, true);
      this.debug(`ValidateOrg result: ${validateOrg}`);

      if (!validateOrg) {
        this.error(`Error: ${ErrorMessage.INVALID_ORGANIZATION}`);
        this.response.status(403);
        Util.throwCustomError(
          403,
          ErrorMessage.INVALID_ORGANIZATION,
          ErrorCode.INVALID_ORGANIZATION
        );
      }

      let updatedNetworks = events[1].map((net: any) => net.network_id);

      let deleteBlockNetwork = `delete from public."BlockNetwork" where network_id in(${updatedNetworks.join(
        ","
      )}) and block_client_id = ${id}`;
      let selectBlockNetwork = `select * from public."BlockNetwork" where block_client_id = ${id} and network_id not in (${updatedNetworks.join(
        ","
      )})`;

      const responses = await Promise.all([
        this.blockClientRepository.execute(deleteBlockNetwork),
        this.blockClientRepository.execute(selectBlockNetwork),
      ]);

      events[1].map((net:any) => {
        let eventData = {
          mac: events[0]?.mac,
          networkName: net.network_name,
          orgId: net.org_id,
          networkId: net.network_id,
        }

        this.cloudEvent.removebannedClientEvent(eventData, identId);
      })

      if (responses[1].length == 0) {
        await this.blockClientRepository.updateById(id, { isActive: false });
      }

      var attachedVenues = await this.networkRepository.execute(
        `select * from public."AttachedNetwork" where networkid in (${updatedNetworks.join()})`
      );

      let venuesUpdated: number[] = attachedVenues.map(
        (net: any) => net.venueid
      );

      var attachedInfras = await this.networkRepository.execute(
        `select * from public."InfraNetwork" where network_id in (${updatedNetworks.join()})`
      );

      let infrasUpdated: number[] = attachedInfras.map(
        (net: any) => net.infra_item_id
      );

      this.debug(`Venues to updated : ${JSON.stringify(venuesUpdated)}`);
      this.debug(`Infras to updated : ${JSON.stringify(infrasUpdated)}`);

      this.infraProcessing.updateNetworkProcess(infrasUpdated,venuesUpdated, identId);

      this.response.status(204);
      return;
    } catch (e) {
      this.error(`Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }

  async blockClientHelper(client: any, network: any, identId: string) {
    try {
      var alreadyBlock = await this.blockClientRepository.findOne({
        where: { mac: client.mac, isActive: true },
      });

      if (alreadyBlock) {
        let insertBlockNetworkQuery = `INSERT INTO public."BlockNetwork"(network_id, block_client_id, banned_date, last_access) VALUES (${
          network.networkId
        }, ${alreadyBlock.blockClientId}, '${new Date().toISOString()}', '${
          client.lastAccess ? client.lastAccess : null
        }');`;
        let selectQuery = `select block_client_id as "blockClientId", banned_date as "bannedDate", network_id as "networkId"  from public."BlockNetwork" where block_client_id = ${alreadyBlock.blockClientId} and network_id = ${network.networkId}`;
        const networkBlockData = await this.blockClientRepository.execute(
          selectQuery
        );

        if (networkBlockData.length) {
          this.error(
            `Error: Client is already blocked on this network ${network.networkId}`
          );
          this.response.status(403);
          Util.throwCustomError(
            400,
            ErrorMessage.CLIENT_ALREADY_BLOCKED,
            ErrorCode.CLIENT_ALREADY_BLOCKED
          );
        }
      } else {
        let createData = {
          clientName: client.clientName,
          mac: client.mac,
          clientType: client.clientType,
        };

        this.info(`block create data : ${JSON.stringify(createData)}`);

        alreadyBlock = await this.blockClientRepository.create(createData);
      }

      var insertBlockNetworkQuery = "";

      if (client.lastAccess) {
        insertBlockNetworkQuery = `INSERT INTO public."BlockNetwork"(network_id, block_client_id, banned_date, last_access) VALUES (${
          network.networkId
        }, ${alreadyBlock.blockClientId}, '${new Date().toISOString()}', '${
          client.lastAccess
        }');`;
      } else {
        insertBlockNetworkQuery = `INSERT INTO public."BlockNetwork"(network_id, block_client_id, banned_date) VALUES (${
          network.networkId
        }, ${alreadyBlock.blockClientId}, '${new Date().toISOString()}');`;
      }

      this.info(
        `network block create data : ${JSON.stringify(insertBlockNetworkQuery)}`
      );

      const attachBlockResponse = await this.blockClientRepository.execute(
        insertBlockNetworkQuery
      );

      let eventData = {
        mac: client.mac,
        networkName: network.networkName,
        orgId: network.orgId,
        networkId: network.networkId,
      }

      this.cloudEvent.bannedClientEvent(eventData, identId);

      this.info(
        `network block create response : ${JSON.stringify(attachBlockResponse)}`
      );

      return alreadyBlock;
    } catch (e) {
      this.error(`Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }
}
