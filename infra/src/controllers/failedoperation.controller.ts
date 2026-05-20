import {authenticate, AuthenticationBindings} from "@loopback/authentication";
import {inject} from "@loopback/core";
import {repository} from "@loopback/repository";
import {
  get, param,
  post,
  response,
  tags
} from "@loopback/rest";
import {BaseLogger} from '../logging';
import {
  limitProperty,
  offsetProperty,
  orgIdPathProperty
} from "../models";
import {

  InfrastructureRepository,
  VenueRepository
} from "../repositories";
import {OrgUtility} from "../services";
import {LAMBDA_SMARTRETRY} from '../constants';
import {FailedOperationRepository} from '../repositories/failed-operation.repository';
import {ConfigUtil} from '../components/util/sevices/config-util.service';
import {failedOperationProperty} from '../models/failed-operation';
import {EntityBindings, EntityHandler} from '../components/entity';
import {UtilBindings, SmartRetryUtil} from '../components/util';
import {CacheBindings, VenueCache} from '../components/cache';
import {DocDBElastic} from 'aws-sdk';

const {PromisePool} = require("@supercharge/promise-pool");

export class FailedOperationController extends BaseLogger {
  constructor(
    @repository(InfrastructureRepository)
    public infrastructureRepository: InfrastructureRepository,
    @repository(VenueRepository)
    public venueRepository: VenueRepository,
    @repository(FailedOperationRepository)
    public failedOperationRepository: FailedOperationRepository,
    @inject("services.org-service") private orgUtil: OrgUtility,
    @inject(EntityBindings.ENTITY_HANDLER) private entityHandler: EntityHandler,
    @inject(UtilBindings.SMARTRETRY_UTIL) private smartRetryUtil: SmartRetryUtil,
    @inject(UtilBindings.CONFIG_UTIL) private configUtil: ConfigUtil,
    @inject(CacheBindings.VENUE_CACHE) private venueCache: VenueCache,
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

  @authenticate({
    strategy: "custom-auth",
    options: {scopes: ["smartretry"]},
  })
  @post("/v1/failedoperation/retry", {
    responses: {
      '201': {
        description: "Failed operations retry process completed successfully",
      },
    },
    summary: "Retry all failed infrastructure configuration operations",
    description: `Processes and retries all failed infrastructure configuration operations by re-attempting configuration deployment to online, active devices. This endpoint is designed for automated smart retry mechanisms.

**Key Validations:**
- Infrastructure must be **active** (\`isActive = true\`)
- Infrastructure must be **online** (\`status = 'ONLINE'\`)
- Infrastructure must be **enabled** (\`enabled = true\`)
- Infrastructure must not have **custom configuration** (\`customConfig = false\`)
- MAC address and infraItemId must match failed operation record
- Organization ID must match failed operation record


**Behavior:**
- Fetches all failed operation records from database
- Processes operations in parallel with **concurrency limit of 10**
- For each failed operation:
  1. Validates infrastructure still exists and meets retry criteria
  2. Fetches venue data from cache to populate \`siteId\`
  3. Attempts configuration creation via \`entityHandler.createConfiguration()\`
  4. Registers smart retry callback for response handling
  5. On **success**: Removes failed operation record
  6. On **failure**: Updates failed operation with "Configuration Failure" reason
- Skips retry if infrastructure not found or doesn't meet criteria
- Returns early if no failed operations exist

**Side Effects:**
- Creates device configuration requests
- Updates or removes failed operation records
- Triggers smart retry callbacks
- Logs retry attempts and outcomes

**Response:**
- Returns empty on completion
- No response body on success

**Error Responses:**
- **500**: Internal server error during retry process`,
  })
  async retryFailedOperation(
  ) {

    try {

      const failedOperations = await this.failedOperationRepository.find();

      this.info(`Retrying Operations: total ${failedOperations.length}`);
      if(!failedOperations.length){
        return;
      }

      await PromisePool.withConcurrency(Math.min(failedOperations.length, 10))
        .for(failedOperations)
        .process(async (infraItem: any) => {
          this.info(`Retrying Operation: failed entry ${JSON.stringify(infraItem)}`);
          var infraData:any = await this.infrastructureRepository.findOne({
            where: {
              macAddress: infraItem.macAddress,
              infraItemId: infraItem.infraItemId,
              isActive: true,
              orgId: infraItem.orgId,
              status: 'ONLINE',
              enabled: true,
              customConfig: false
            },
          });

          if (infraData) {

            const venueData = await this.venueCache.get(infraData.venueId);

            infraData.siteId = venueData?.siteId;

            const options = {
              callback: (response: any, options: any) => {
                this.configUtil.smartRetryCallback(response,{
                  infrastructure: infraData,
                  lastUpdated: new Date(),
                  identityId: "Lambda"
                },this.toString())
              }
            }

            infraData.identityId = "LAMBDA";

            const res = await this.entityHandler.createConfiguration(infraData, options);

            if (res.data) {
              this.info(`Removing failed operation for macAddress ${infraData.macAddress}`);
              this.smartRetryUtil.removeFailedOperation(infraData.orgId, infraData, new Date(), LAMBDA_SMARTRETRY, "",this.toString())
            } else if(res.error) {
              this.info(`Adding failed operation for macAddress ${infraData.macAddress}, Error: `,res.error);
              this.smartRetryUtil.addFailedOperation(infraData.orgId, infraData, infraItem.operation, [] ,new Date(), LAMBDA_SMARTRETRY, "Configuration Failure",this.toString())
            }
          }else{
            this.info(`Infrastructure not found for macAddress ${infraItem.macAddress}`);
          }

        });
    } catch (e) {
      this.error(
        `Error:`,e
      );
      Util.throwInternalError(e);
    }
  }

  @get("/v1/failedoperation/organization/{orgId}", {
    responses: {
      '200': {
        description: "Failed infrastructure operations retrieved successfully",
        content: {
          "application/json": {
            schema: {
              type: "array",
              items: {
                type: "object",
                properties: {...Util._objectWithoutProperties(failedOperationProperty, []),
                  createdAt: { type : "string" },
                  updatedAt: { type: "string" },
                  configDifferences: {type: "array", items: {type: "object" }}
                },
              },
            },
          },
        },
      },
    },
    summary: "Get failed operations for a specific organization",
    description: `Retrieves a paginated list of failed infrastructure configuration operations for a specific organization. Returns detailed failure information including configuration differences and associated venue details.

**Key Validations:**
- Organization must be accessible to the requesting user (parent validation)
- Organization ID must be valid and active


**Path Parameters:**
- \`orgId\` (required): Organization ID to retrieve failed operations for

**Query Parameters:**
- \`offset\` (optional): Number of records to skip for pagination
  - **Default**: Value from \`offsetProperty.schema.default\`
- \`limit\` (optional): Maximum number of records to return
  - **Default**: Value from \`limitProperty.schema.default\`

**Response Fields:**
Each failed operation includes:
- All fields from \`failedOperationProperty\`
- \`createdAt\`: Timestamp when failed operation was recorded (ISO 8601 string)
- \`updatedAt\`: Timestamp of last update (ISO 8601 string)
- \`configDifferences\`: Array of configuration difference objects
- \`venueId\`: Associated venue ID (enriched from Infrastructure table)
- \`venueName\`: Associated venue name (enriched from Venue table)

**Behavior:**
- Validates organizational access before fetching data
- Queries failed operations filtered by \`orgId\`
- Enriches each record with venue information via SQL join
- Joins Infrastructure and Venue tables to fetch venue details
- Only includes active infrastructure (\`is_active = true\`) and active venues
- Results sorted by \`failedOperationId\` in **descending order** (newest first)
- Pagination applied via \`offset\` and \`limit\`

**Error Responses:**
- **403**: Invalid organization or insufficient access permissions
- **500**: Database query error or internal processing error`,
  })
  @tags("APIs")
  @authenticate({
    strategy: "auth0-jwt",
    options: {scopes: [PERMISSION.FIRMWARE.MANAGE]},
  })
  async findFailedInfraOfOrg(
    @param(offsetProperty) offset: number,
    @param(limitProperty) limit: number,
    @param(orgIdPathProperty) orgId: number
  ): Promise<any> {
    const identId = this.currentUser?.identityId;

    try {
      this.info(
        `Params => orgId: ${orgId} offset: ${offset} limit: ${limit} `
      );
      const validateOrg = await this.orgUtil.verifyParent(orgId);
      this.debug(
        `ValidateOrg result: ${validateOrg}`
      );
      if (!validateOrg) {
        this.error(
          `Error: ${ErrorMessage.INVALID_ORGANIZATION
          }`
        );
        Util.throwCustomError(
          403,
          ErrorMessage.INVALID_ORGANIZATION,
          ErrorCode.INVALID_ORGANIZATION
        );
      }

      offset = offset ? offset : offsetProperty.schema.default;
      limit = limit ? limit : limitProperty.schema.default;
      this.debug(
        `offset: ${offset} limit: ${limit}`
      );
      var _where: any = {orgId: orgId};
      this.debug(`_where: ${JSON.stringify(_where)}`);

      let res = [] as any;
      const response = await this.failedOperationRepository.find({
        offset,
        limit,
        where: _where,
        order: ["failedOperationId ASC"],
      });
      this.debug(`Response from failed operation db: ${JSON.stringify(response)}`);
      await Promise.all(
        response.map(async (fail: any) => {
          let failObj = {} as any;
          failObj = fail;

          const DbResponse = await this.venueRepository.execute(`select venueData.* from ((select venue_id,org_id from public."Infrastructure" where infra_item_id=$1 and is_active=true and org_id=$2) infraData inner join Public."Venue" as ven on ven.org_id = infraData.org_id and ven.is_active = true and ven.venue_id = infraData.venue_id) venueData`, [fail.infraItemId, fail.orgId])
          if (DbResponse.length > 0) {
            failObj.venueId = DbResponse[0].venue_id;
            failObj.venueName = DbResponse[0].name;
          }
          res.push(Object.assign({}, failObj));
        })
      );


      return res.sort(
        (a: any, b: any) => b.failedOperationId - a.failedOperationId
      );
    } catch (e) {
      this.error(`Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }

  @get("/v1/failedoperation", {
    responses: {
      '200': {
        description: "All failed infrastructure operations retrieved successfully",
        content: {
          "application/json": {
            schema: {
              type: "array",
              items: {
                type: "object",
                properties:{...Util._objectWithoutProperties(failedOperationProperty, [
                  "venueId",
                  "venueName"
                  ]),
                  createdAt: { type: "string" },
                  updatedAt: { type: "string" },
                  configDifferences: {type: "array", items: {type: "object" }}
                }
              },
            },
          },
        },
      },
    },
    summary: "Get all failed operations across all organizations",
    description: `Retrieves a paginated list of all failed infrastructure configuration operations across the entire system. Returns basic failure information without venue enrichment.

**Key Validations:**
- No organization-specific filtering applied

**Query Parameters:**
- \`offset\` (optional): Number of records to skip for pagination
  - **Default**: Value from \`offsetProperty.schema.default\`
- \`limit\` (optional): Maximum number of records to return
  - **Default**: Value from \`limitProperty.schema.default\`

**Response Fields:**
Each failed operation includes:
- All fields from \`failedOperationProperty\` **except** \`venueId\` and \`venueName\`
- \`createdAt\`: Timestamp when failed operation was recorded (ISO 8601 string)
- \`updatedAt\`: Timestamp of last update (ISO 8601 string)
- \`configDifferences\`: Array of configuration difference objects showing what failed

**Behavior:**
- Fetches all failed operations without organization filtering
- No venue information enrichment (unlike org-specific endpoint)
- Results sorted by \`failedOperationId\` in **ascending order** (oldest first)
- Pagination applied via \`offset\` and \`limit\`
- Suitable for system-wide monitoring and reporting

**Use Cases:**
- System administrators monitoring global failure rates
- Cross-organization failure analysis
- Infrastructure health dashboards
- Identifying systemic configuration issues

**Error Responses:**
- **500**: Database query error or internal processing error`,
  })
  @tags("APIs")
  @authenticate({
    strategy: "auth0-jwt",
    options: {scopes: [PERMISSION.ORG.VIEW]},
  })
  async findFailedInfra(
    @param(offsetProperty) offset: number,
    @param(limitProperty) limit: number,
  ): Promise<any> {
    const identId = this.currentUser?.identityId;

    try {
      this.info(
        `Params =>  offset: ${offset} limit: ${limit} `
      );


      offset = offset ? offset : offsetProperty.schema.default;
      limit = limit ? limit : limitProperty.schema.default;
      this.debug(
        `offset: ${offset} limit: ${limit}`
      );

      const response = await this.failedOperationRepository.find({
        offset,
        limit,
        order: ["failedOperationId ASC"],
      });
      this.debug(
        `Response from failed operation db: ${JSON.stringify(response)}`
      );

      return response;
    } catch (e) {
      this.error(
        `Error: ${Util.stringifyError(e)}`
      );
      Util.throwInternalError(e);
    }
  }
}
