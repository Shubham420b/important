import {authenticate, AuthenticationBindings} from "@loopback/authentication";
import {inject} from "@loopback/core";
import {repository} from "@loopback/repository";
import {
  get,
  param,
  post,
  response,
  Response,
  RestBindings,
  tags
} from "@loopback/rest";
import {LAMBDA_CONFIGAUDIT} from '../constants';
import {BaseLogger} from '../logging';
import { infraItemIdPathProperty} from '../models';
import {

  InfrastructureRepository,
  VenueRepository
} from "../repositories";
import {FailedOperationRepository} from '../repositories/failed-operation.repository';
import {OrgUtility} from '../services/validateorg.service';
import {configAuditProperty} from '../models/config-audit';
import {TipBindings, TipRestAPI} from '../components/tip';
import {UtilBindings, ConfigAuditUtil, SmartRetryUtil, CloudEventUtil} from '../components/util';
import {CGWBindings} from '../components';
const {PromisePool} = require("@supercharge/promise-pool");

export class ConfigAuditController extends BaseLogger {
  constructor(
    @repository(InfrastructureRepository)
    public infrastructureRepository: InfrastructureRepository,
    @repository(VenueRepository)
    public venueRepository: VenueRepository,
    @repository(FailedOperationRepository)
    public failedOperationRepository: FailedOperationRepository,
    @inject("services.org-service") private orgUtil: OrgUtility,
    @inject(UtilBindings.CONFIGAUDIT_UTIL) private configService: ConfigAuditUtil,
    @inject(UtilBindings.SMARTRETRY_UTIL) private smartRetry: SmartRetryUtil,
    @inject(UtilBindings.CLOUD_EVENT_UTIL) private cloudEvent: CloudEventUtil,
    @inject(TipBindings.REST_API) public tipService: TipRestAPI,
    @inject(CGWBindings.CGW_ENABLED, {optional: true}) private CGW_ENABLED: boolean,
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
  @post("/v1/configaudit", {
    responses: {
      '200': {
        description: "Infrastructure configuration audit initiated successfully",
      },
    },
    summary: "Audit infrastructure configuration and retry failures",
    description: `Initiates a comprehensive audit of all active infrastructure configurations to detect and retry failed operations. This endpoint compares current device configurations against expected configurations stored in the database.

**Key Validations:**
- Validates CGW_ENABLED flag - skips audit if Cloud Gateway is enabled
- Only processes active, online, enabled infrastructure with MAC addresses
- Excludes devices with custom configurations

**Authentication:**
- Requires custom-auth strategy with "smartretry" scope
- Typically invoked by automated services or scheduled jobs

**Behavior:**
- Fetches all eligible infrastructure items (active, online, enabled, non-custom config)
- Concurrently audits device connection status (max 10 concurrent)
- Compares gateway configuration against stored configuration
- Creates failed operation records for any configuration mismatches
- Triggers cloud disconnection events for offline devices
- Processes infrastructure in parallel with concurrency limit of 10

**Side Effects:**
- Creates entries in failed operation repository for configuration mismatches
- Emits cloud disconnection events for offline devices
- Triggers smart retry mechanism for detected configuration drift

**Response:**
- Returns empty on success
- Early return if CGW is enabled

**Error Responses:**
- 500: Internal server error during audit process`,
  })
  async configAudit(
  ) {

    try {
        if(this.CGW_ENABLED){
            this.info(`CGW is enabled`)
            return;
        }
      this.auditInfrastructure();
    } catch (err) {
      this.error(
        `Error: ${Util.stringifyError(err)}`
      );
      Util.throwInternalError(err);
    }
  }

  @authenticate({
    strategy: "auth0-jwt",
    options: {scopes: [PERMISSION.INFRA.VIEW], checkForVenue: true},
  })
  @tags("APIs")
  @get("/v1/configaudit/infrastructure/{id}", {
    responses: {
      '200': {
        description: "Configuration differences and failed operation details retrieved successfully",
        content: {
          "application/json": {
            schema: {
              title: "ConfigDifferenceResponse",
              description: "ConfigDifferenceResponse",
              type: "object",
              properties: {
                ...Util._objectWithoutProperties(configAuditProperty, [
                  "venueName",
                  "configAuditId",
                  "venueId"
                ]),
                failedOperationId: {type: "integer"},
                nextRetryTime: {type: "string"},
                operation: {type: "string"}
              },
            },
          },
        },
      },
    },
    summary: "Get configuration audit details for infrastructure",
    description: `Retrieves configuration audit information and failed operation details for a specific infrastructure item. Returns configuration differences, retry information, and operation status.

**Key Validations:**
- Infrastructure item must exist and be active
- User must have access to the infrastructure's organization (parent validation)
- User must have venue-level access to the infrastructure's venue
- Infrastructure must belong to an organization accessible to the requesting user

**Path Parameters:**
- \`id\` (required): Infrastructure item ID (infraItemId) to retrieve audit details for

**Response:**
- Returns failed operation record including:
  - Configuration differences detected during audit
  - Failed operation ID for tracking
  - Next retry time for the failed operation
  - Operation type that failed
  - All config audit properties except venueName, configAuditId, and venueId
- Returns null if no failed operations exist for the infrastructure

**Behavior:**
- Fetches infrastructure details by infraItemId
- Queries failed operation repository for matching records
- Validates organizational hierarchy access
- Verifies venue-level permissions

**Error Responses:**
- 404: Infrastructure not found or not active
- 403: Invalid organization or insufficient venue permissions
- 500: Internal server error during retrieval`,
  })
  async configDifferencesOfInfra(
    @param(infraItemIdPathProperty) id: number,
  ) {

    try {

      this.info(
        `Params=> id: ${id}`
      );

      const response = await this.infrastructureRepository.findOne({
        where: {infraItemId: id, isActive: true},
      });
      this.debug(
        `infraItem ${id} response: ${JSON.stringify(
          response
        )}`
      );
      if (!response) {
        this.error(
          `infraItemId: ${id} Error: ${ErrorMessage.INFRASTRUCTURE_NOT_FOUND
          }`
        );
        Util.throwCustomError(
          404,
          ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
          ErrorCode.INFRASTRUCTURE_NOT_FOUND
        );
      }

      const finalResponse = await this.failedOperationRepository.findOne({where: {infraItemId: id}});



      const validateOrg = await this.orgUtil.verifyParent(
        response?.orgId ? response.orgId : -1
      );
      this.debug(
        `ValidateOrg result: ${validateOrg}`
      );
      if (!validateOrg) {
        this.error(
          `orgID: ${response?.orgId ? response.orgId : -1
          } Error: ${ErrorMessage.INVALID_ORGANIZATION}`
        );
        Util.throwCustomError(
          403,
          ErrorMessage.INVALID_ORGANIZATION,
          ErrorCode.INVALID_ORGANIZATION
        )
      }
      this.orgUtil.verifyVenueLevel({venueId: response?.venueId, sessionId: response?.orgId})
      return finalResponse;

    } catch (e) {
      this.error(
        `Error: ${Util.stringifyError(e)}`
      );
      Util.throwInternalError(e);
    }
  }

  auditInfrastructure = async () => {
    try {

      const infraData = await this.infrastructureRepository.find({where: {isActive: true, status: 'ONLINE', enabled: true, customConfig: false, macAddress: {neq: null}}});
      if(infraData.length == 0){
        this.info(`No infrastructure found`)
        return;
      }
      this.auditInfraStatus(infraData)

      const {results, errors} = await PromisePool.withConcurrency(Math.min(infraData.length, 10))
        .for(infraData)
        .process(async (infraItem: any) => {

          if (infraItem && infraItem.macAddress) {
            const configCopy = JSON.parse(JSON.stringify(infraItem.configuration));

            const differences = await this.configService.compareGatewayConfig(infraItem.macAddress, configCopy,this.toString());

            if (differences && differences.length > 0) {

              this.info(
                `Response: ${JSON.stringify(differences)}`
              );

              this.info(`Inserting into smart retry`)

              this.smartRetry.addFailedOperation(infraItem.orgId, infraItem, "Mismatch", differences, new Date(), LAMBDA_CONFIGAUDIT, "",this.toString())

            }

          }

        });
    } catch (e) {
      this.error(
        `Error: ${Util.stringifyError(e)}`
      );
      Util.throwInternalError(e);
    }

  }
  auditInfraStatus = async (infraData: any) => {
    try {
      this.info(`auditInfraStatus: ${infraData.length}`);
      const {results, errors} = await PromisePool.withConcurrency(10)
        .for(infraData)
        .process(async (infraItem: any) => {
          if (infraItem) {
            await this.checkConnection(infraItem.macAddress);
          }

        });
    } catch (e) {
      this.error(
        `Error: ${Util.stringifyError(e)}`
      );
      Util.throwInternalError(e);
    }

  }
  checkConnection = async (macAddress: string) => {

    try {
      const status = await this.tipService.deviceStatus(macAddress);

      if(status.error){
        this.error(`checkConnection: macAddress: ${macAddress} error: `,status.error);
      }

      if (status.data?.connected == false) {
        this.cloudEvent.connectionEvent( 'cloud_disconnection',{serialNumber: macAddress}, "LAMBDA",);
      }

    } catch (err) {
      this.error(
        `Error: `,err
      );
      Util.throwInternalError(err);
    }
  }

}
