import {authenticate, AuthenticationBindings} from "@loopback/authentication";
import {inject} from "@loopback/core";
import {repository} from "@loopback/repository";
import {
  get, param,
  post,
  response,
  Response,
  RestBindings,
  tags
} from "@loopback/rest";
import {BaseLogger} from '../logging';
import {
  failedOperationProperty,
  limitProperty,
  offsetProperty,
  orgIdPathProperty
} from "../models";
import {
  FailedOperationRepository,
  InfrastructureRepository,
  VenueRepository
} from "../repositories";
import { InfraFunctionService, OrgUtility, SmartRetryService} from "../services";
import {LAMBDA_SMARTRETRY} from '../constants';
import {EntityBindings, EntityHandler} from '../components';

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
    @inject("services.smartretry-service") private smartRetry: SmartRetryService,
    @inject("services.function-service") private infraFunction: InfraFunctionService,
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
  @post("/failedoperation/retry")
  @response(201, {
    description: "Retrying failed operations of Infrastructure",
  })
  async retryFailedOperation(
  ) {

    try {

      const failedOperations = await this.failedOperationRepository.find();

      this.info(`Retrying Operations: ${JSON.stringify(failedOperations)}`);

      const {results, errors} = await PromisePool.withConcurrency(10)
        .for(failedOperations)
        .process(async (infraItem: any) => {
          var infraData:any = await this.infrastructureRepository.findOne({
            where: {
              macAddress: infraItem.macAddress,
              infraItemId: infraItem.infraItemId,
              isActive: true,
              orgId: infraItem.orgId,
              status: 'connected',
              enabled: true,
              customConfig: false
            },
          });

          if (infraData) {

            const venueData = await this.venueRepository.findOne({where: {venueId: infraData.venueId, isActive: true, orgId: infraData.orgId}});

            infraData.siteId = venueData?.siteId;

            const options = {
              callback: (response: any, options: any) => {
                this.infraFunction.smartRetryCallback(response,{
                  infrastructure: infraData,
                  lastUpdated: new Date(),
                  identityId: "Lambda"
                })
              }
            }

            infraData.identityId = "LAMBDA";

            const res = await this.entityHandler.createConfiguration(infraData, options);

            this.info(`Response for macAddress ${infraData.macAddress} is : ${JSON.stringify(res)}`);

            if (res.data) {
              this.smartRetry.removeFailedOperation(infraData.orgId, infraData, new Date(), LAMBDA_SMARTRETRY, "")
            } else {
              this.smartRetry.addFailedOperation(infraData.orgId, infraData, infraItem.operation, [] ,new Date(), LAMBDA_SMARTRETRY, "Configuration Failure")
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

  @get("/failedoperation/organization/{orgId}")
  @tags("APIs")
  @authenticate({
    strategy: "auth0-jwt",
    options: {scopes: [PERMISSION.FIRMWARE.MANAGE]},
  })
  @response(200, {
    description: "Array of Infrastructure model instances",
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
        this.response.status(403);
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

          const DbResponse = await this.venueRepository.execute(`select venueData.* from ((select venue_id,org_id from public."Infrastructure" where infra_item_id=${fail.infraItemId} and is_active=true and org_id=${fail.orgId}) infraData inner join Public."Venue" as ven on ven.org_id = infraData.org_id and ven.is_active = true and ven.venue_id = infraData.venue_id) venueData`)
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

  @get("/failedoperation")
  @tags("APIs")
  @authenticate({
    strategy: "auth0-jwt",
    options: {scopes: [PERMISSION.ORG.VIEW]},
  })
  @response(200, {
    description: "Array of Infrastructure model instances",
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
