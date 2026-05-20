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
import {BlockClientRepository} from '../repositories/block-client.repository';
import {NetworkRepository} from '../repositories/network.repository';
import {OrgUtility} from '../services/validateorg.service';
import {BlockClient, blockClientIdPathProperty, blockClientProperty, clientTypeQueryProperty, networkIdPathClientProperty, orderByBlockClientProperty, searchBlockClientProperty} from '../models/block-client';
import {limitProperty, offsetProperty, orderProperty, orgIdQueryProperty, venueIdQueryProperty} from '../models';
import {APIClientBindings, APIClientReq} from '../components/api-client';
import {UtilBindings, InfraProcessUtil, CloudEventUtil} from '../components/util';
import {VenueRepository} from '../repositories/venue.repository';

export class BlockClientController extends BaseLogger {
  constructor(
    @repository(BlockClientRepository)
    protected blockClientRepository: BlockClientRepository,
    @repository(NetworkRepository)
    protected networkRepository: NetworkRepository,
    @repository(VenueRepository)
    public venueRepository: VenueRepository,
    @inject("services.org-service") private orgUtil: OrgUtility,
    @inject(UtilBindings.INFRA_PROCESS_UTIL) private infraProcessUtil: InfraProcessUtil,
    @inject(UtilBindings.CLOUD_EVENT_UTIL) private cloudEventUtil: CloudEventUtil,
    @inject(RestBindings.Http.RESPONSE) protected response: Response,
    @inject(APIClientBindings.CLIENT_REQ) private apiClient: APIClientReq,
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

  @post("/v1/blockClients/verify", {
    responses: {
      '201': {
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
      },
    },
    summary: "Verify if clients are banned on networks",
    description: `Checks whether specified client MAC addresses are banned on their associated networks within an organization.

**Key Validations:**
- Client MAC address format validation
- Network existence and active status validation
- Network belongs to the specified organization

**Required Fields:** \`orgId\`, \`clients\` array with \`mac\` and \`networkId\`

**Response:**
- Returns array with \`mac\`, \`networkId\`, \`banned\` (boolean), and \`blockClientId\` for each client
- \`banned\` is true if client is blocked on the network, false otherwise`,
  })
  @tags("APIs")
  @authenticate({
    strategy: "auth0-jwt",
    options: { scopes: [PERMISSION.DEVICE.VIEW] },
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
                let query = `select * from public."BlockNetwork" where network_id = $1 and block_client_id = $2`;
                let block = await this.blockClientRepository.execute(query, [net.networkId, res.blockClientId]);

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

  @get("/v1/blockClients", {
    responses: {
      '201': {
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
      },
    },
    summary: "Retrieve blocked clients for organization or venue",
    description: `Fetches paginated list of blocked clients filtered by organization or venue with search and sorting capabilities.

**Query Parameters:**
- \`orgId\` or \`venueId\` (one required): Scope for fetching blocked clients
- \`offset\`, \`limit\`: Pagination controls
- \`search\`: Filter by network name, client name, or MAC address
- \`orderBy\`: Sort field (default varies)
- \`order\`: Sort direction (asc/desc)
- \`clientType\`: Filter by client type

**Key Validations:**
- Organization access validation for the user
- Venue existence and active status validation

**Response:**
- Array of blocked clients with network details, MAC address, client type, last access time, and ban date

**Error Responses:**
- 403: Invalid organization access
- 404: Venue not found`,
  })
  @tags("APIs")
  @authenticate({
    strategy: "auth0-jwt",
    options: { scopes: [PERMISSION.NETWORK.MANAGE], checkForVenue: true },
  })
  async fetchBlockClients(
    @param(offsetProperty) offset: number,
    @param(limitProperty) limit: number,
    @param(searchBlockClientProperty) search: string,
    @param(orderByBlockClientProperty) orderBy: string,
    @param(orderProperty) order: string,
    @param(clientTypeQueryProperty) clientType: string,
    @param({
      name: "venueId",
      in: "query",
      schema: { type: "number" },
    })
    venueId?: number,
    @param({
      name: "orgId",
      in: "query",
      schema: { type: "number" },
    })
    orgId?: number,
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

      var _search = "";

      if (clientType) {
        _search = `and client_type = '${Util.escapeSqlString(clientType)}'`;
      }

      if (search) {
        const escapedSearch = Util.escapeSqlLike(search);
        _search = `${_search} and ("networkName" ilike '%${escapedSearch}%' or client.client_name ilike '%${escapedSearch}%' or client.mac ilike '%${escapedSearch}%')`;
      }

      if(orgId){
        const validateOrg = await this.orgUtil.verifyParent(orgId);
        this.debug(`ValidateOrg result: ${validateOrg}`);

        if (!validateOrg) {
          this.error(`Error: ${ErrorMessage.INVALID_ORGANIZATION}`);
          Util.throwCustomError(
            403,
            ErrorMessage.INVALID_ORGANIZATION,
            ErrorCode.INVALID_ORGANIZATION
          );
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
        block on block.network_id = network.network_id and network.is_active=true and network.org_id = $1)
        networkdata on networkdata.block_client_id = client.block_client_id and client.is_active = true
        JOIN
        public."Organization" org on org.org_id = $1 and org.is_active = true
        ${_search} order by "${orderBy}" ${order}
        limit $2 offset $3
        `;

       return await this.blockClientRepository.execute(selectQuery, [orgId, limit, offset]);
      }
      if(venueId){

        const venueDetails = await this.venueRepository.findOne({
          where: { venueId: venueId, isActive: true },
          fields: { isActive: false, tipVenueId: false },
      });
      if (!venueDetails) {
          this.debug(`No venue Found with venue id: ${venueId}`);
          Util.throwCustomError(
              404,
              ErrorMessage.VENUE_NOT_FOUND,
              ErrorCode.VENUE_NOT_FOUND
          )
      }
        const venueQuery = `
        SELECT
          client.block_client_id AS "blockClientId",
          client.client_name AS "clientName",
          client.mac AS "mac",
          client.client_type AS "clientType",
          bn.last_access AS "lastAccess",
          bn.banned_date AS "bannedDate",
          n.network_id AS "networkId",
          n.network_name AS "networkName",
          v.venue_id AS "venueId",
          v.name AS "venueName"
        FROM public."BlockClient" client
        JOIN public."BlockNetwork" bn
          ON client.block_client_id = bn.block_client_id
          AND client.is_active = true
        JOIN public."Network" n
          ON n.network_id = bn.network_id
          AND n.is_active = true
        JOIN public."AttachedNetwork" an
          ON an.networkId = n.network_id
        JOIN public."Venue" v
          ON v.venue_id = an.venueId AND v.is_active = true
        WHERE v.venue_id = $1
        ${_search}
        ORDER BY "${orderBy}" ${order}
        LIMIT $2 OFFSET $3;
      `;

      return await this.blockClientRepository.execute(venueQuery, [venueId, limit, offset]);
      }
    } catch (e) {
      this.error(`Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }

  @get("/v1/blockClients/{id}", {
    responses: {
      '201': {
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
      },
    },
    summary: "Get blocked client details by ID",
    description: `Retrieves detailed information about a specific blocked client including all networks where it is banned.

**Path Parameters:**
- \`id\`: The block client ID

**Query Parameters:**
- \`orgId\` (required): Organization ID for validation

**Key Validations:**
- Block client must exist and be active
- User must have organizational access

**Response:**
- Block client details with \`networks\` array containing network ID, name, banned date, and last access time for each network

**Error Responses:**
- 400: Block client not found
- 403: Invalid organization access`,
  })
  @tags("APIs")
  @authenticate({
    strategy: "auth0-jwt",
    options: { scopes: [PERMISSION.NETWORK.MANAGE], checkForVenue: true },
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
        Util.throwCustomError(
          403,
          ErrorMessage.INVALID_ORGANIZATION,
          ErrorCode.INVALID_ORGANIZATION
        );
      }

      let selectQuery = `select network.network_id as "networkId",network.network_name as "networkName",client.banned_date as "bannedDate", client.last_access as "lastAccess" from public."Network" network inner join (select * from public."BlockNetwork" where block_client_id=$1) client on client.network_id = network.network_id and network.is_active=true and network.org_id=$2`;

      let response = await this.blockClientRepository.execute(selectQuery, [id, orgId]);

      blockClientData.networks = response;

      return blockClientData;
    } catch (e) {
      this.error(`Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }

  @get("/v1/blockClients/count", {
    responses: {
      '200': {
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
      },
    },
    summary: "Get total count of banned clients",
    description: `Returns the total count of banned clients for an organization or venue with optional filtering.

**Query Parameters:**
- \`orgId\` or \`venueId\` (one required): Scope for counting banned clients
- \`search\`: Filter count by network name, client name, or MAC address
- \`clientType\`: Filter count by client type

**Key Validations:**
- Organization access validation for the user
- Venue existence and active status validation

**Response:**
- Object with \`bannedCount\` integer representing total blocked clients matching criteria

**Error Responses:**
- 403: Invalid organization access
- 404: Venue not found`,
  })
  @tags("APIs")
  @authenticate({
    strategy: "auth0-jwt",
    options: { scopes: [PERMISSION.PROFILE.VIEW], checkForVenue: true },
  })
  async profileCount(
    @param(clientTypeQueryProperty) clientType: string,
    @param(searchBlockClientProperty) search: string,
    @param({
      name: "venueId",
      in: "query",
      schema: { type: "number" },
    })
    venueId?: number,
    @param({
      name: "orgId",
      in: "query",
      schema: { type: "number" },
    })
    orgId?: number,
  ): Promise<any> {
    const identId = this.currentUser?.identityId;

    try {
      this.info(
        `Params => orgId: ${orgId} search: ${search} clientType: ${clientType}`
      );
      search = search ? search.trim().toLowerCase() : search;
      var _search = "";
      if (clientType) {
        _search = `and client_type = '${Util.escapeSqlString(clientType)}'`;
      }
      if (search) {
        const escapedSearch = Util.escapeSqlLike(search);
        _search = `${_search} and ("networkName" ilike '%${escapedSearch}%' or client.client_name ilike '%${escapedSearch}%' or client.mac ilike '%${escapedSearch}%')`;
      }

      if(orgId){
      const validateOrg = await this.orgUtil.verifyParent(orgId);
      this.debug(`ValidateOrg result: ${validateOrg}`);

      if (!validateOrg) {
        this.error(`Error: ${ErrorMessage.INVALID_ORGANIZATION}`);
        Util.throwCustomError(
          403,
          ErrorMessage.INVALID_ORGANIZATION,
          ErrorCode.INVALID_ORGANIZATION
        );
      }
      let countQuery = `select
      count(client.block_client_id) as "bannedCount"
      from public."BlockClient" client inner join
      (select network.network_id as "networkId",network.network_name as "networkName",block.* from public."Network" network inner join
      (select block_client_id, network_id, banned_date as "bannedDate", last_access as "lastAccess" from public."BlockNetwork")
      block on block.network_id = network.network_id and network.is_active=true and network.org_id = $1)
      networkdata on networkdata.block_client_id = client.block_client_id and client.is_active = true ${_search}`;

      const response = await this.blockClientRepository.execute(countQuery, [orgId]);

      return response[0];
      }
      if (venueId) {
        const venueDetails = await this.venueRepository.findOne({
          where: { venueId: venueId, isActive: true },
          fields: { isActive: false, tipVenueId: false },
        });
        if (!venueDetails) {
          Util.throwCustomError(
            404,
            ErrorMessage.VENUE_NOT_FOUND,
            ErrorCode.VENUE_NOT_FOUND
          );
        }
        const venueQuery = `
          SELECT
            COUNT(client.block_client_id)::int AS "bannedCount"
          FROM public."BlockClient" client
          JOIN public."BlockNetwork" bn
            ON bn.block_client_id = client.block_client_id
            AND client.is_active = true
          JOIN public."Network" n
            ON n.network_id = bn.network_id
            AND n.is_active = true
          JOIN public."AttachedNetwork" an
            ON an.networkId = n.network_id
          WHERE an.venueId = $1
          ${_search}
        `;

        const resp = await this.blockClientRepository.execute(venueQuery, [venueId]);
        return resp[0];
      }

    } catch (e) {
      this.error(`Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }

  @get("/v1/blockClients/network/{networkId}", {
    responses: {
      '201': {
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
      },
    },
    summary: "Retrieve blocked clients for a specific network",
    description: `Fetches paginated list of all clients blocked on a specific network with search and sorting.

**Path Parameters:**
- \`networkId\` (required): The network identifier

**Query Parameters:**
- \`offset\`, \`limit\`: Pagination controls
- \`search\`: Filter by client name or MAC address
- \`orderBy\`: Sort field
- \`order\`: Sort direction (asc/desc)
- \`clientType\`: Filter by client type

**Key Validations:**
- Network must exist and be active
- User must have organizational access to the network's parent organization

**Response:**
- Array of blocked clients with client details, MAC address, type, last access, and ban date

**Error Responses:**
- 400: Network not found
- 403: Invalid organization access`,
  })
  @tags("APIs")
  @authenticate({
    strategy: "auth0-jwt",
    options: { scopes: [PERMISSION.NETWORK.MANAGE], checkForVenue: true },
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
        Util.throwCustomError(
          403,
          ErrorMessage.INVALID_ORGANIZATION,
          ErrorCode.INVALID_ORGANIZATION
        );
      }

      var _search = "";

      if (clientType) {
        _search = `and client_type = '${Util.escapeSqlString(clientType)}'`;
      }

      if (search) {
        const escapedSearch = Util.escapeSqlLike(search);
        _search = `${_search} and (client.client_name ilike '%${escapedSearch}%' or client.mac ilike '%${escapedSearch}%')`;
      }

      let blockNetworkQuery = `select
      client.block_client_id as "blockClientId",
      client.client_name as "clientName",
      client.mac,
      client.client_type as "clientType",
      block.last_access as "lastAccess",
      block.banned_date as "bannedDate"
      from public."BlockClient" client inner join
      (select * from public."BlockNetwork" where network_id = $1)
      block on block.block_client_id = client.block_client_id and client.is_active=true ${_search} order by "${orderBy}" ${order}
      limit $2 offset $3`;

      let response = await this.blockClientRepository.execute(
        blockNetworkQuery, [networkId, limit, offset]
      );

      return response;
    } catch (e) {
      this.error(`Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }

  @post("/v1/blockClients", {
    responses: {
      '201': {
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
      },
    },
    summary: "Block a client on a network",
    description: `Blocks a client device from accessing a specific network and triggers configuration updates on affected infrastructure.


**Key Validations:**
- Network must exist at the specified venue and be active
- User must have organizational access with manage permissions
- Client cannot already be blocked on the network

**Behavior:**
- Creates block client record if it doesn't exist
- Associates client block with the network
- Triggers infrastructure configuration updates for all APs on affected networks
- Sends banned client event

**Error Responses:**
- 400: Network not found, client already blocked
- 403: Invalid organization access`,
  })
  @tags("APIs")
  @authenticate({
    strategy: "auth0-jwt",
    options: { scopes: [PERMISSION.NETWORK.MANAGE], checkForVenue: true },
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
        let selectQuery = `select network_name as "networkName",network_id as "networkId" ,org_id as "orgId" from public."Network" network inner join (select networkid from public."AttachedNetwork" where venueid = $1) net on network.network_id = net.networkid where network.network_name = $2 and network.is_active = true`;
        networkData = await this.blockClientRepository.execute(selectQuery, [client.venueId, client.networkName]);

        if (networkData.length) {
          networkData = networkData[0];
        }
      }

      this.info(`Network: ${JSON.stringify(networkData)}`);

      if (!networkData) {
        this.error(
          `Error: No Network found by name ${client.networkName} for the given venue`
        );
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
        `select * from public."AttachedNetwork" where networkid = $1`, [networkData.networkId]
      );

      let venuesUpdated: number[] = attachedVenues.map(
        (net: any) => net.venueid
      );

      var attachedInfras = await this.networkRepository.execute(
        `select * from public."InfraNetwork" where network_id = $1`, [networkData.networkId]
      );

      let infrasUpdated: number[] = attachedInfras.map(
        (net: any) => net.infra_item_id
      );



      this.infraProcessUtil.updateNetworkProcess(infrasUpdated,venuesUpdated, identId,this.toString());
      this.response.status(201);
      return blockClientResponse;

      // update the configuration of the network
    } catch (e) {
      this.error(`Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }

  @post("/v1/blockClients/network/{networkId}", {
    responses: {
      '201': {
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
      },
    },
    summary: "Block a client on a network by network ID",
    description: `Blocks a client device on a specific network identified by network ID and retrieves client details from telemetry.

**Path Parameters:**
- \`networkId\` (required): The network identifier

**Required Fields:** \`mac\`, \`clientType\`

**Auto-populated Fields:**
- \`clientName\` is retrieved from telemetry service based on MAC vendor lookup
- \`lastAccess\` is retrieved from telemetry service

**Key Validations:**
- Network must exist and be active
- User must have organizational access with manage permissions
- Client cannot already be blocked on the network

**Behavior:**
- Fetches client details from telemetry service
- Creates block client record if it doesn't exist
- Triggers infrastructure configuration updates for all APs on the network
- Sends banned client event

**Error Responses:**
- 400: Network not found, client already blocked
- 403: Invalid organization access`,
  })
  @tags("APIs")
  @authenticate({
    strategy: "auth0-jwt",
    options: { scopes: [PERMISSION.NETWORK.MANAGE], checkForVenue: true },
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
        Util.throwCustomError(
          403,
          ErrorMessage.INVALID_ORGANIZATION,
          ErrorCode.INVALID_ORGANIZATION
        );
      }

      var clientData = await this.getClientDetails(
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
        `select * from public."AttachedNetwork" where networkid = $1`, [networkId]
      );

      let venuesUpdated: number[] = attachedVenues.map(
        (net: any) => net.venueid
      );

      var attachedInfras = await this.networkRepository.execute(
        `select * from public."InfraNetwork" where network_id = $1`, [networkId]
      );

      let infrasUpdated: number[] = attachedInfras.map(
        (net: any) => net.infra_item_id
      );

      this.infraProcessUtil.updateNetworkProcess(infrasUpdated,venuesUpdated, identId,this.toString());

      return blockClientResponse;

      // update the configuration of the network
    } catch (e) {
      this.error(`Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }

  @put("/v1/blockClients/{id}/removenetwork", {
    responses: {
      '204': {
        description: "Block Client DELETE success",
      },
    },
    summary: "Unblock client from specified networks",
    description: `Removes a client block from one or more networks and triggers configuration updates on affected infrastructure.

**Path Parameters:**
- \`id\`: The block client ID

**Required Fields:** \`networks\` (array of network IDs), \`orgId\`

**Key Validations:**
- Block client must exist and be active
- Networks must exist and belong to the specified organization
- User must have organizational access with manage permissions

**Behavior:**
- Removes client block associations from specified networks
- If client is not blocked on any other networks, marks the block client record as inactive
- Triggers infrastructure configuration updates for all APs on affected networks
- Sends remove banned client events

**Error Responses:**
- 400: Block client not found, network not found
- 403: Invalid organization access`,
  })
  @tags("APIs")
  @authenticate({
    strategy: "auth0-jwt",
    options: { scopes: [PERMISSION.NETWORK.MANAGE], checkForVenue: true },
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

      if (!client.networks || !client.networks.length) {
        Util.throwCustomError(
          400,
          ErrorMessage.NETWORK_NOT_FOUND,
          ErrorCode.NETWORK_NOT_FOUND
        );
      }

      const networkPlaceholders = client.networks.map((_: any, i: number) => `$${i + 2}`).join(',');
      let selectQuery = `select * from public."Network" network inner join (select * from public."BlockNetwork" where block_client_id = $1 and network_id in (${networkPlaceholders}) ) block on block.network_id = network.network_id and network.is_active=true and network.org_id = $${client.networks.length + 2}`;

      const events = await Promise.all([
        this.blockClientRepository.findOne({
          where: { blockClientId: id, isActive: true },
        }),
        this.networkRepository.execute(selectQuery, [id, ...client.networks, client.orgId]),
      ]);

      if (!events[0]) {
        this.error(`Error: No Block Client found for this id ${id}`);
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
        Util.throwCustomError(
          403,
          ErrorMessage.INVALID_ORGANIZATION,
          ErrorCode.INVALID_ORGANIZATION
        );
      }

      let updatedNetworks = events[1].map((net: any) => net.network_id);

      const delPlaceholders = updatedNetworks.map((_: any, i: number) => `$${i + 1}`).join(',');
      let deleteBlockNetwork = `delete from public."BlockNetwork" where network_id in(${delPlaceholders}) and block_client_id = $${updatedNetworks.length + 1}`;
      const selPlaceholders = updatedNetworks.map((_: any, i: number) => `$${i + 2}`).join(',');
      let selectBlockNetwork = `select * from public."BlockNetwork" where block_client_id = $1 and network_id not in (${selPlaceholders})`;

      const responses = await Promise.all([
        this.blockClientRepository.execute(deleteBlockNetwork, [...updatedNetworks, id]),
        this.blockClientRepository.execute(selectBlockNetwork, [id, ...updatedNetworks]),
      ]);

      events[1].map((net:any) => {
        let eventData = {
          mac: events[0]?.mac,
          networkName: net.network_name,
          orgId: net.org_id,
          networkId: net.network_id,
        }

        this.cloudEventUtil.removebannedClientEvent(eventData, identId);
      })

      if (responses[1].length == 0) {
        await this.blockClientRepository.updateById(id, { isActive: false });
      }

      const venueNetPlaceholders = updatedNetworks.map((_: any, i: number) => `$${i + 1}`).join(',');
      var attachedVenues = await this.networkRepository.execute(
        `select * from public."AttachedNetwork" where networkid in (${venueNetPlaceholders})`, updatedNetworks
      );

      let venuesUpdated: number[] = attachedVenues.map(
        (net: any) => net.venueid
      );

      const infraNetPlaceholders = updatedNetworks.map((_: any, i: number) => `$${i + 1}`).join(',');
      var attachedInfras = await this.networkRepository.execute(
        `select * from public."InfraNetwork" where network_id in (${infraNetPlaceholders})`, updatedNetworks
      );

      let infrasUpdated: number[] = attachedInfras.map(
        (net: any) => net.infra_item_id
      );

      this.debug(`Venues to updated : ${JSON.stringify(venuesUpdated)}`);
      this.debug(`Infras to updated : ${JSON.stringify(infrasUpdated)}`);

      this.infraProcessUtil.updateNetworkProcess(infrasUpdated,venuesUpdated, identId, this.toString());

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
        let insertBlockNetworkQuery = `INSERT INTO public."BlockNetwork"(network_id, block_client_id, banned_date, last_access) VALUES ($1, $2, $3, $4);`;
        let selectQuery = `select block_client_id as "blockClientId", banned_date as "bannedDate", network_id as "networkId"  from public."BlockNetwork" where block_client_id = $1 and network_id = $2`;
        const networkBlockData = await this.blockClientRepository.execute(
          selectQuery, [alreadyBlock.blockClientId, network.networkId]
        );

        if (networkBlockData.length) {
          this.error(
            `Error: Client is already blocked on this network ${network.networkId}`
          );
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
      var insertParams: any[] = [];

      if (client.lastAccess) {
        insertBlockNetworkQuery = `INSERT INTO public."BlockNetwork"(network_id, block_client_id, banned_date, last_access) VALUES ($1, $2, $3, $4);`;
        insertParams = [network.networkId, alreadyBlock.blockClientId, new Date().toISOString(), client.lastAccess];
      } else {
        insertBlockNetworkQuery = `INSERT INTO public."BlockNetwork"(network_id, block_client_id, banned_date) VALUES ($1, $2, $3);`;
        insertParams = [network.networkId, alreadyBlock.blockClientId, new Date().toISOString()];
      }

      this.info(
        `network block create data : ${JSON.stringify(insertBlockNetworkQuery)}`
      );

      const attachBlockResponse = await this.blockClientRepository.execute(
        insertBlockNetworkQuery, insertParams
      );

      let eventData = {
        mac: client.mac,
        networkName: network.networkName,
        orgId: network.orgId,
        networkId: network.networkId,
      }

      this.cloudEventUtil.bannedClientEvent(eventData, identId);

      this.info(
        `network block create response : ${JSON.stringify(attachBlockResponse)}`
      );

      return alreadyBlock;
    } catch (e) {
      this.error(`Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }

  getClientDetails = async (macAddress: string, orgId: number) => {
    try {
      let newMac = macAddress.replace(/.{2}/g, '$&:')?.slice(0, -1);

      const res = await this.apiClient.interMicroServiceCallUsingReq({
        method: "GET",
        url: `${process.env.TELEMETRY_URL}/userdevice/${newMac}?org_id=${orgId}`,
      });
      if (res.error) {
        if (Util.extractErrorCode(res.error) == "0x717") {
          var errorData = {
            "data": {
              "ssid": "",
              "vendor": "-",
              "macAddress": macAddress,
              "last_reported_time": "",
            }
          }

          return errorData
        }
        this.error(`Error: from telemetry `,res.error);
        throw res.error;
      }

      return res;
    } catch (e) {
      throw e;
    }
  };
}
