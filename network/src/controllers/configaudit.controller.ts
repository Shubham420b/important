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
import {configAuditProperty, infraItemIdPathProperty} from '../models';
import {
  FailedOperationRepository,
  InfrastructureRepository,
  VenueRepository
} from "../repositories";
import {CloudEventService, ConfigAuditService, OrgUtility, SmartRetryService} from "../services";
import {TipBindings, TipRestAPI} from '../components';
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
    @inject("services.configaudit-service") private configService: ConfigAuditService,
    @inject("services.smartretry-service") private smartRetry: SmartRetryService,
    @inject("services.cloudevent-service") private cloudEvent: CloudEventService,
    @inject(TipBindings.REST_API) public tipService: TipRestAPI,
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

  @authenticate({
    strategy: "custom-auth",
    options: {scopes: ["smartretry"]},
  })
  @post("/configaudit")
  @response(201, {
    description: "Retrying failed configuration of Infrastructure",
  })
  async configAudit(
  ) {

    try {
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
  @get("/configaudit/infrastructure/{id}")
  @response(200, {
    description: "Fetching Differences of an Infra Configuration",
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
        this.response.status(404);
        Util.throwCustomError(
          404,
          ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
          ErrorCode.INFRASTRUCTURE_NOT_FOUND
        );
      }

      const finalResponse = await this.failedOperationRepository.findOne({where: {infraItemId: id}});

      // if (!finalResponse) {
      //   this.error(
      //     `infraItemId: ${id} Error: ${ErrorMessage.NO_CONFIG_DIFFERENCES
      //     }`
      //   );
      //   this.response.status(404);
      //   Util.throwCustomError(
      //     404,
      //     ErrorMessage.NO_CONFIG_DIFFERENCES,
      //     ErrorCode.NO_CONFIG_DIFFERENCES
      //   );
      // }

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
        this.response.status(403);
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

      const infraData = await this.infrastructureRepository.find({where: {isActive: true, status: 'connected', enabled: true, customConfig: false, macAddress: {neq: null}}});

      this.auditInfraStatus(infraData)

      const {results, errors} = await PromisePool.withConcurrency(10)
        .for(infraData)
        .process(async (infraItem: any) => {

          if (infraItem && infraItem.macAddress) {
            const configCopy = JSON.parse(JSON.stringify(infraItem.configuration));

            const differences = await this.configService.compareGatewayConfig(infraItem.macAddress, configCopy);

            if (differences && differences.length > 0) {

              this.info(
                `Response: ${JSON.stringify(differences)}`
              );

              this.info(`Inserting into smart retry`)

              this.smartRetry.addFailedOperation(infraItem.orgId, infraItem, "Mismatch", differences, new Date(), LAMBDA_CONFIGAUDIT, "")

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
        var data = {
          system: {},
          payload: {
            cloud_disconnection: {
              serialNumber: macAddress,
              timestamp: Math.floor(Date.now() / 1000),
            }
          }
        }
        this.debug(`checkConnection: macAddress: ${macAddress} data: ${JSON.stringify(data)}`);
        this.cloudEvent.connectionEvent(JSON.stringify(data), "LAMBDA",);
      }

    } catch (err) {
      this.error(
        `Error: `,err
      );
      Util.throwInternalError(err);
    }
  }

}
