import {authenticate, AuthenticationBindings} from '@loopback/authentication'
import {inject} from '@loopback/core'
import {repository} from '@loopback/repository'
import {RestBindings, Request, Response, get, param, response, put, requestBody} from '@loopback/rest'
import {DbDataSource} from '../datasources'
import {BaseLogger} from '../logging'
import {TicketRepository, IdentityRepository, OrganizationRepository} from '../repositories'
import {StatusRepository} from '../repositories/status.repository'
import {APIClient, APIClientBindings, AWSBindings, CGWBindings, EntityBindings, EntityHandler, S3ClientHandler} from '../components'
import {CacheBindings, StatusCache} from '../components/cache'
import {TicketApiService} from '../services'

export class InternalTicketController extends BaseLogger {
  constructor(
    @repository(TicketRepository)
    public ticketRepository: TicketRepository,
    @repository(IdentityRepository)
    public identityRepository: IdentityRepository,
    @repository(OrganizationRepository)
    public organizationRepository: OrganizationRepository,
    @repository(StatusRepository)
    public statusRepository: StatusRepository,
    @inject(RestBindings.Http.REQUEST)
    protected req: Request,
    @inject(RestBindings.Http.RESPONSE) protected response: Response,
    @inject("datasources.db") private DataSource: DbDataSource,
    @inject(AuthenticationBindings.CURRENT_USER, {optional: true}) private currentUser: IdentityContext,
    @inject(CGWBindings.CGW_ENABLED, {optional: true}) private CGW_ENABLED: boolean,
    @inject(AWSBindings.S3_HANDLER) protected s3ClientHandler: S3ClientHandler,
    @inject('services.ticketapi') private ticketapi: TicketApiService,
    @inject(EntityBindings.ENTITY_HANDLER) private entityHandler: EntityHandler,
    @inject(APIClientBindings.CLIENT) private apiClient: APIClient,
    @inject(CacheBindings.STATUS_CACHE) private statusCache: StatusCache,
  ) {
    currentUser = currentUser || {}
    super({method: currentUser.method, identifier: `${currentUser.tokenType} user:${currentUser?.identityId || 'unknown'}`, url: currentUser.url, os: currentUser.os, browser: currentUser.browser})
  }

  @get('/ticket/organization/count', {
    responses: {
      '200': {
        description: "get count of open tickets for orgs",
        content: {
          "application/json": {
            schema: {
              title: "GetOrgTicketCountResponse",
              type: "object",
            },
          },
        },
      },
      '500': {
        description: "Internal Server Error - JSON parsing failure, database error, or cache retrieval failure",
      },
    },
    summary: "Get open ticket count for organizations",
    description: `Retrieves the total count of open tickets across multiple organizations using a single query.

**Purpose:**
- Count all open tickets associated with specified organization IDs
- Support bulk organization ticket count retrieval
- Provide aggregate ticket metrics for dashboard displays

**Key Validations:**
- \`orgs\` query parameter must be valid JSON array format
- Only active tickets are counted (\`is_active = true\`)
- Only tickets with open status IDs are included

**Required Fields:**
- Query parameter \`orgs\`: JSON string array of organization IDs

**Query/Path Parameters:**
- \`orgs\` (query, required): JSON-encoded string array of organization IDs (e.g., \`"[1,2,3]"\`)

**Response:**
- Returns single integer count of open tickets across all specified organizations

**Behavior:**
- Fetches open status IDs from \`StatusCache\`
- Parses \`orgs\` parameter as JSON array
- Executes parameterized SQL query with dynamic placeholders for org IDs
- Returns aggregate count across all organizations (not per-org breakdown)

**Error Responses:**
- \`500\`: Invalid JSON format for \`orgs\` parameter, database query failure, cache retrieval failure, or any internal processing error`,
  })
  @authenticate({strategy: "custom-auth", options: {scopes: ["discrepancies"]}})
  async getTicketCountForOrg(
    @param({
      name: 'orgs',
      in: 'query',
      required: true,
      description: 'array of org Ids',
      schema: {type: 'string'},
    })
    orgs: string
  ): Promise<any> {
    try {
      const orgArray = JSON.parse(orgs);
      const openStatusIds = await this.statusCache.getOpenStatusIds();
      const orgPlaceholders = orgArray.map((_: any, i: number) => `$${i + 1}`).join(',');
      const statusPlaceholders = openStatusIds.map((_: number, i: number) => `$${orgArray.length + i + 1}`).join(',');
      const res = await this.DataSource.execute(
        `select count(*) from public."Ticket" where org_id in (${orgPlaceholders}) and is_active = true and status in (${statusPlaceholders})`,
        [...orgArray, ...openStatusIds]
      );
      this.info(`List of orgs: ${orgs}, tickets: ${res[0]?.count}`);
      return res[0]?.count;
    } catch (e) {
      this.error(`getTicketCountForOrg: Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }

  @get('/ticket/venue/count', {
    responses: {
      '200': {
        description: "get count of open/awaiting tickets for venue",
        content: {
          "application/json": {
            schema: {
              title: "GetVenueTicketCountResponse",
              type: "object",
            },
          },
        },
      },
      '400': {
        description: "Bad Request - Invalid venue ID",
      },
      '500': {
        description: "Internal Server Error",
      },
    },
    summary: "Get open and awaiting ticket counts for a venue",
    description: `Retrieves both open and awaiting customer ticket counts for a specific venue, including tickets from child venues.

**Purpose:**
- Count open Bug-type tickets for a venue and its venue hierarchy
- Track tickets in 'Awaiting Customer' status separately
- Support venue-level ticket metrics and SLA monitoring

**Key Validations:**
- \`venueId\` must be a valid numeric identifier
- Only active Bug tickets are counted (\`type = 'Bug'\`)
- Only active venues are considered (\`is_active = true\`)

**Required Fields:**
- Query parameter \`venueId\`: Venue identifier

**Query/Path Parameters:**
- \`venueId\` (query, required): Numeric venue ID

**Response:**
- Returns object with two integer fields:
  - \`openTickets\`: Total count of open Bug tickets
  - \`awaitingTickets\`: Count of tickets in 'Awaiting Customer' status
- Default values are 0 if no tickets found

**Behavior:**
- Fetches open status IDs for 'Bug' type from \`StatusCache\`
- Retrieves 'Awaiting Customer' status ID from cache
- Joins venue data with tickets, including child venue tickets via \`ANY(children)\` array check
- Filters by Bug type tickets only
- Uses PostgreSQL aggregate filter for awaiting ticket count

**Error Responses:**
- \`400\`: Invalid \`venueId\` format or missing parameter
- \`500\`: Database error, cache retrieval failure, or SQL execution error`,
  })
  @authenticate({strategy: "custom-auth", options: {scopes: ["discrepancies"]}})
  async getTicketCountForVenue(
    @param({
      name: 'venueId',
      in: 'query',
      required: true,
      description: 'venueId',
      schema: {type: 'number'},
    })
    venueId: number
  ): Promise<any> {
    try {
      const openStatusIds = await this.statusCache.getOpenStatusIds('Bug');
      const awaitingCustomerId = await this.statusCache.getIdByName('Awaiting Customer');
      const statusPlaceholders = openStatusIds.map((_: number, i: number) => `$${i + 2}`).join(',');
      const awaitingIdx = openStatusIds.length + 2;
      const res = await this.DataSource.execute(`select
      count (distinct ticket_id)::int as "openTickets",
	    count (distinct ticket_id) filter(where status = $${awaitingIdx})::int as "awaitingTickets"
      from "Venue" venue
      left join (select ticket_id, venue_id, status from "Ticket"
      where is_active = true and status in (${statusPlaceholders}) and type = 'Bug') ticket
      on (ticket.venue_id = venue.venue_id or ticket.venue_id = ANY(children))
      where is_active = true
      and venue.venue_id = $1
      group by venue.venue_id`, [venueId, ...openStatusIds, awaitingCustomerId]);

      this.info(`getTicketCountForVenue: res: ${JSON.stringify(res)}`);

      return {"openTickets": res[0]?.openTickets || 0, "awaitingTickets": res[0]?.awaitingTickets || 0};
    } catch (e) {
      this.error(`getTicketCountForVenue: Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }

  @get('/ticket/infra/count', {
    responses: {
      '200': {
        description: "get count of open/awaiting tickets for infra",
        content: {
          "application/json": {
            schema: {
              title: "GetInfraTicketCountResponse",
              type: "object",
            },
          },
        },
      },
      '400': {
        description: "Bad Request - Invalid infrastructure ID",
      },
      '500': {
        description: "Internal Server Error",
      },
    },
    summary: "Get open and awaiting ticket counts for infrastructure",
    description: `Retrieves both open and awaiting customer ticket counts for a specific infrastructure item.

**Purpose:**
- Count open Bug-type tickets associated with specific infrastructure
- Track tickets in 'Awaiting Customer' status separately
- Support infrastructure-level health monitoring and SLA tracking

**Key Validations:**
- \`infraId\` must be a valid numeric identifier
- Only active Bug tickets are counted (\`type = 'Bug'\`)
- Only active tickets are considered (\`is_active = true\`)

**Required Fields:**
- Query parameter \`infraId\`: Infrastructure item identifier

**Query/Path Parameters:**
- \`infraId\` (query, required): Numeric infrastructure ID

**Response:**
- Returns object with two integer fields:
  - \`openTickets\`: Total count of open Bug tickets for this infrastructure
  - \`awaitingTickets\`: Count of tickets in 'Awaiting Customer' status
- Default values are 0 if no tickets found

**Behavior:**
- Fetches open status IDs for 'Bug' type from \`StatusCache\`
- Retrieves 'Awaiting Customer' status ID from cache
- Queries tickets directly by \`infra_id\` match
- Filters by Bug type tickets only
- Uses PostgreSQL aggregate filter for awaiting ticket count

**Error Responses:**
- \`400\`: Invalid \`infraId\` format or missing parameter
- \`500\`: Database error, cache retrieval failure, or SQL execution error`,
  })
  @authenticate({strategy: "custom-auth", options: {scopes: ["discrepancies"]}})
  async getTicketCountForInfra(
    @param({
      name: 'infraId',
      in: 'query',
      required: true,
      description: 'infraId',
      schema: {type: 'number'},
    })
    infraId: number
  ): Promise<any> {
    try {
      const openStatusIds = await this.statusCache.getOpenStatusIds('Bug');
      const awaitingCustomerId = await this.statusCache.getIdByName('Awaiting Customer');
      const statusPlaceholders = openStatusIds.map((_: number, i: number) => `$${i + 2}`).join(',');
      const awaitingIdx = openStatusIds.length + 2;
      const res = await this.DataSource.execute(`select
      count (distinct ticket_id)::int as "openTickets",
	    count (distinct ticket_id) filter(where status = $${awaitingIdx})::int as "awaitingTickets"
      from "Ticket"
      where is_active = true and status in (${statusPlaceholders}) and type = 'Bug'
      and infra_id = $1`, [infraId, ...openStatusIds, awaitingCustomerId]);

      this.info(`getTicketCountForInfra: res: ${JSON.stringify(res)}`);

      return {"openTickets": res[0]?.openTickets || 0, "awaitingTickets": res[0]?.awaitingTickets || 0};
    } catch (e) {
      this.error(`getTicketCountForInfra: Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }

  @get('/ticket/venuelist/count', {
    responses: {
      '200': {
        description: "get count of open tickets for venue list",
        content: {
          "application/json": {
            schema: {
              title: "GetVenueTicketCountResponse",
              type: "object",
            },
          },
        },
      },
      '400': {
        description: "Bad Request - Invalid venue IDs or malformed query parameter",
      },
      '500': {
        description: "Internal Server Error",
      },
    },
    summary: "Get per-venue open ticket counts for multiple venues",
    description: `Retrieves open Bug ticket counts for multiple venues in a single query, returning per-venue breakdown including child venue tickets.

**Purpose:**
- Batch query ticket counts for multiple venues
- Provide per-venue ticket metrics for dashboards and list views
- Include tickets from venue hierarchy (parent and children)

**Key Validations:**
- \`venueIds\` must be comma-separated numeric values
- Only active Bug tickets are counted (\`type = 'Bug'\`)
- Only active venues are considered (\`is_active = true\`)

**Required Fields:**
- Query parameter \`venueIds\`: Comma-separated venue IDs

**Query/Path Parameters:**
- \`venueIds\` (query, required): Comma-separated string of venue IDs (e.g., \`"1,2,3,10,25"\`)

**Response:**
- Returns array of objects, each containing:
  - \`venueId\`: The venue ID
  - \`tickets\`: Integer count of open Bug tickets for that venue
- Returns empty array if no venues found

**Behavior:**
- Parses comma-separated \`venueIds\` and converts to integer array
- Fetches open status IDs for 'Bug' type from \`StatusCache\`
- Left joins venues with tickets including child venue tickets via \`ANY(children)\` array check
- Groups results by \`venue_id\` to provide per-venue counts
- Filters by Bug type tickets only

**Error Responses:**
- \`400\`: Invalid \`venueIds\` format, non-numeric values, or missing parameter
- \`500\`: Database error, cache retrieval failure, or SQL execution error`,
  })
  @authenticate({strategy: "custom-auth", options: {scopes: ["discrepancies"]}})
  async getTicketCountForVenueList(
    @param({
      name: 'venueIds',
      in: 'query',
      required: true,
      description: 'venueIds must be comma seperated',
      schema: {type: 'string'},
    })
    venueIds: string
  ): Promise<any> {
    try {
      const venueIdArray = venueIds.split(',').map((id: string) => parseInt(id.trim(), 10));
      const openStatusIds = await this.statusCache.getOpenStatusIds('Bug');
      const venuePlaceholders = venueIdArray.map((_: any, i: number) => `$${i + 1}`).join(',');
      const statusPlaceholders = openStatusIds.map((_: number, i: number) => `$${venueIdArray.length + i + 1}`).join(',');
      const res = await this.DataSource.execute(`
      select venue.venue_id as "venueId",
      count (distinct ticket_id)::int as tickets
      from "Venue" venue
      left join (select ticket_id, venue_id from "Ticket"
      where is_active = true and status in (${statusPlaceholders}) and type = 'Bug') ticket
      on (ticket.venue_id = venue.venue_id or ticket.venue_id = ANY(children))
      where is_active = true
      and venue.venue_id in (${venuePlaceholders})
      group by venue.venue_id`, [...venueIdArray, ...openStatusIds]);

      return res ? res : [];
    } catch (e) {
      this.error(`getTicketCountForVenueList: Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }

  @get('/ticket/orglist/count', {
    responses: {
      '200': {
        description: "get count of open tickets for org list",
        content: {
          "application/json": {
            schema: {
              title: "GetOrgTicketCountResponse",
              type: "object",
            },
          },
        },
      },
      '400': {
        description: "Bad Request - Invalid organization IDs or malformed query parameter",
      },
      '500': {
        description: "Internal Server Error",
      },
    },
    summary: "Get per-org open ticket counts with hierarchy",
    description: `Retrieves open Bug ticket counts for multiple organizations including all child organizations in their hierarchy.

**Purpose:**
- Batch query ticket counts across multiple organizations
- Include tickets from entire organizational hierarchy (children, grandchildren, etc.)
- Provide per-organization ticket metrics for dashboard and reporting

**Key Validations:**
- \`orgIds\` must be comma-separated numeric values
- Only active Bug tickets are counted (\`type = 'Bug'\`)
- Only active organizations are considered (\`is_active = true\`)

**Required Fields:**
- Query parameter \`orgIds\`: Comma-separated organization IDs

**Query/Path Parameters:**
- \`orgIds\` (query, required): Comma-separated string of organization IDs (e.g., \`"10,20,30"\`)

**Response:**
- Returns array of objects, each containing:
  - \`orgId\`: The organization ID
  - \`tickets\`: Integer count of open Bug tickets for that org and its children
- Returns empty array if no organizations found

**Behavior:**
- Parses comma-separated \`orgIds\` and converts to integer array
- Fetches open status IDs for 'Bug' type from \`StatusCache\`
- Uses recursive CTE (\`org_list\`) to build complete organization hierarchy tree
- Aggregates child org IDs into array for each root organization
- Left joins with tickets matching org or any child org via \`ANY(children)\` check
- Groups results by \`org_id\` to provide per-organization counts
- Filters by Bug type tickets only

**Error Responses:**
- \`400\`: Invalid \`orgIds\` format, non-numeric values, or missing parameter
- \`500\`: Database error, cache retrieval failure, or SQL execution error`,
  })
  @authenticate({strategy: "custom-auth", options: {scopes: ["discrepancies"]}})
  async getTicketCountForOrgList(
    @param({
      name: 'orgIds',
      in: 'query',
      required: true,
      description: 'orgIds must be comma seperated',
      schema: {type: 'string'},
    })
    orgIds: string
  ): Promise<any> {
    try {
      const orgIdArray = orgIds.split(',').map((id: string) => parseInt(id.trim(), 10));
      const openStatusIds = await this.statusCache.getOpenStatusIds('Bug');
      const placeholders1 = orgIdArray.map((_: any, i: number) => `$${i + 1}`).join(',');
      const placeholders2 = orgIdArray.map((_: any, i: number) => `$${i + 1 + orgIdArray.length}`).join(',');
      const statusPlaceholders = openStatusIds.map((_: number, i: number) => `$${2 * orgIdArray.length + i + 1}`).join(',');
      const res = await this.DataSource.execute(`with recursive org_list as (
      select org_id, parent_org_id, org_id as root_org_id
      from public."Organization"
      where org_id in (${placeholders1}) and is_active = true
      union all
      select org_table.org_id, org_table.parent_org_id, org_list.root_org_id
      from public."Organization" as org_table
      inner join org_list on (
      org_list.org_id = org_table.parent_org_id and org_table.is_active = true
      )),
      org_result as (select
      root.org_id,
      coalesce(array_agg(distinct child.org_id) filter (where child.org_id is not null), '{}') as children
      from (
      select distinct org_id
      from public."Organization"
      where org_id in (${placeholders2}) and is_active = true
      ) as root
      left join org_list as child on root.org_id = child.root_org_id and child.org_id != root.org_id
      group by root.org_id)
      select org.org_id as "orgId", count (distinct ticket_id)::int as tickets
      from org_result org
      left join (select ticket_id, org_id from "Ticket"
      where is_active = true and status in (${statusPlaceholders}) and type = 'Bug') ticket
      on (ticket.org_id = org.org_id or ticket.org_id = ANY(org.children))
      group by org.org_id;`, [...orgIdArray, ...orgIdArray, ...openStatusIds]);

      return res ? res : [];
    } catch (e) {
      this.error(`getTicketCountForOrgList: Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }

  @put('/infrastructure/{id}/asb', {
    responses: {
      '200': {
        description: "Fetch asb for an infrastructure",
        content: {
          "application/json": {
            schema: {
              title: "FetchASBResponse",
              type: "object",
            },
          },
        },
      },
      '400': {
        description: "Bad Request - Empty body or invalid parameters",
      },
      '500': {
        description: "Internal Server Error - Gateway communication failure",
      },
    },
    summary: "Request ASB (Auto Support Bundle) from infrastructure",
    description: `Triggers ASB collection from network infrastructure device with firmware-version-aware upload strategy (S3 PUT or gateway callback).

**Purpose:**
- Initiate ASB (Auto Support Bundle) collection from AP or Switch infrastructure
- Generate appropriate upload URL based on firmware version capabilities
- Track command history and callback metadata for upload processing

**Key Validations:**
- Request body must not be empty
- \`id\` path parameter must be positive integer
- Firmware version determines upload method (PUT vs POST callback)

**Auto-populated Fields:**
- \`bucket\`: S3 upload bucket from \`UPLOAD_BUCKET\` environment variable
- \`key\`: Generated as \`upload/{macAddress}-{timestamp}.tar\`
- \`timestamp\`: Current time in milliseconds
- \`uri\`: Either S3 presigned PUT URL or API Gateway callback URL
- \`usePut\`: Boolean flag based on firmware version

**Required Fields:**
- Path parameter \`id\`: Infrastructure ID
- Request body:
  - \`orgId\`: Organization ID
  - \`venueId\`: Venue ID
  - \`siteId\`: Site ID
  - \`macAddress\`: Device MAC address
  - \`identityId\`: User identity ID

**Path Parameters:**
- \`id\` (path, required): Infrastructure ID (numeric, minimum 1)

**Response:**
- Returns gateway response data from entity handler
- Contains command execution result from TIP/CGW gateway

**Behavior:**
- Queries firmware service to determine device firmware version and category (AP=1, Switch=2)
- For newer firmware (\`firmwareVersion >= CGW_ASB_PUT_AP_VERSION\` or \`CGW_ASB_PUT_SWITCH_VERSION\`):
  - Generates S3 presigned PUT URL with \`customUrl: true\`
  - Rewrites URL through Fastly CDN via \`replaceWithFastly()\`
  - Sets \`usePut: true\` in payload
  - Callback executes \`checkCgwResponse()\` for all responses
- For older firmware:
  - Provides API Gateway callback URL: \`https://{API_GATEWAY_URL}/ticket/asb/upload/uuid\`
  - Sets \`usePut: false\` in payload
  - Callback executes \`checkCgwResponse()\` only on failure
- Populates \`cmdHistory\` with identity, infrastructure, venue, and org metadata
- Calls \`entityHandler.getASB_URL()\` to send command to device via TIP or CGW gateway

**Error Responses:**
- \`400\`: Empty request body or missing required fields
- \`500\`: Firmware service failure, S3 presigned URL generation error, TIP/CGW gateway communication failure`,
  })
  @authenticate({strategy: "custom-auth", options: {scopes: ["discrepancies"]}})
  async getASB(
    @param({
      name: 'id',
      in: 'path',
      required: true,
      description: 'infraId',
      schema: {type: 'number', minimum: 1},
    })
    id: number,
    @requestBody({
      content: {
        "application/json": {
          schema: {
            type: "object",
            additionalProperties: false,
            properties: {
              orgId: {type: "number", minimum: 1},
              venueId: {type: "number", minimum: 1},
              siteId: {type: "number", minimum: 1},
              macAddress: {type: "string"},
              identityId: {type: "string"}
            },
          },
        },
      },
    })
    payload: any
  ): Promise<any> {
    try {
      this.info(`getASB: infraId: ${id}, payload: ${JSON.stringify(payload)}`);
      if (Object.keys(payload).length === 0) {
        this.error('getASB: Request body cannot be empty');
        Util.throwCustomError(
          400,
          ErrorMessage.EMPTY_BODY,
          ErrorCode.EMPTY_BODY,
        );
      }

      let options = {};

      let asbPayload = {
        macAddress: payload.macAddress,
        orgId: payload.orgId,
        siteId: payload.siteId
      } as any;


      let checkFwVersion: any = await this.apiClient.interMicroServiceCall({method: 'GET', url: process.env.FIRMWARE_URL + `/firmware/upgrade/details?infraId=${id}`})
      this.info(`getASB: Firmware version response: ${JSON.stringify(checkFwVersion)}`);
      let fwRes = checkFwVersion?.data || {};
      let infraCategory = fwRes?.infraCategory || 1;
      let putSupportedFw = process.env.CGW_ASB_PUT_AP_VERSION || 'none';
      let isCelesticaSwitch = false;
      if (infraCategory == 2) {
        putSupportedFw = process.env.CGW_ASB_PUT_SWITCH_VERSION || 'none';
        isCelesticaSwitch = await this.ticketapi.isCelesticaSwitch(fwRes?.infraTypeId);
      }

      const bucket: any = process.env.UPLOAD_BUCKET;
      const timestamp = Date.now();
      const key = `upload/${payload.macAddress}-${timestamp}.tar`;

      const callbackMetadata = {
        macAddress: payload.macAddress,
        identId: payload.identityId,
        infraItemId: id,
        venueId: payload.venueId,
        orgId: payload.orgId,
        attachToTicket: false,
        bucket,
        key
      };

      if (isCelesticaSwitch || (putSupportedFw != 'none' && Object.keys(fwRes).length && fwRes?.firmwareVersion >= putSupportedFw)) {
        this.info(`getASB: Firmware version ${fwRes?.firmwareVersion} supports ASB PUT upload.`);

        let putUrl = await this.s3ClientHandler.getPresignedUrl(bucket,
          key,
          'putObject',
          {customUrl: true}
        );

        putUrl = this.ticketapi.replaceWithFastly(putUrl);

        asbPayload['uri'] = putUrl;
        asbPayload['usePut'] = true;
        options = {
          callback: (response: any) => {
            this.ticketapi.checkCgwResponse(response, callbackMetadata);
          }
        };
      } else {
        asbPayload['uri'] = `https://${process.env.API_GATEWAY_URL}/ticket/asb/upload/uuid?macAddress=${payload.macAddress}&infraId=${id}`;
        asbPayload['usePut'] = false;
        options = {
          callback: (response: any) => {
            if (!response.success) {
              this.ticketapi.checkCgwResponse(response, callbackMetadata);
            }
          }
        };
      }
      asbPayload['cmdHistory'] = {
        identId: payload.identityId,
        infraItemId: id,
        venueId: payload.venueId,
        orgId: payload.orgId
      };


      const res: any = await this.entityHandler.getASB_URL(asbPayload, options);
      if (res.error) {
        if (this.CGW_ENABLED) {
          this.error(`getASB: Error: ${JSON.stringify(res.error)}`);
        } else {
          this.error(`getASB: Error: ${JSON.stringify(Util.getTipGTWError(res.error),)}`);
        }
      } else {
        this.info(`getASB: response: ${JSON.stringify(res)}`);
        return res?.data;
      }
    } catch (e) {
      this.error(`getASB: Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }

}
