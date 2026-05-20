import {authenticate, AuthenticationBindings} from "@loopback/authentication";
import {inject} from "@loopback/core";
import {repository} from "@loopback/repository";
import {
  get,
  param,
  response,
  Response,
  RestBindings,
  tags,
} from "@loopback/rest";
import {BaseLogger} from "../logging";
import {bandTypeQueryProperty, childrenQueryProperty, limitProperty, networkColumnProperty, networkIdQueryProperty, networkProperty, networkTypeQueryProperty, offsetProperty, orderByProperty, orderProperty, organizationAssociationProperty, orgIdPathProperty, orgIdsFilterProperty, orgPathProperty, profileIdQueryProperty, profileTypeIdQueryProperty, searchNetworkProperty} from "../models";

import {
  InfrastructureRepository,
  OrganizationRepository,
} from "../repositories";
import {InfraProcessingService, OrgUtility} from "../services";
import {NetworkFlatGrid} from '../services/datagrid/network/network-flat';


export class OrganizationController extends BaseLogger {
  constructor(
    @repository(InfrastructureRepository)
    public infrastructureRepository: InfrastructureRepository,
    @repository(OrganizationRepository)
    public organizationRepository: OrganizationRepository,
    @inject("services.org-service") private orgUtil: OrgUtility,
    @inject("services.infraprocessing-service") private infraProcessing: InfraProcessingService,
    @inject(RestBindings.Http.RESPONSE) protected response: Response,
    @inject("services.network-flat-grid") private networkFlatGrid: NetworkFlatGrid,

    @inject(AuthenticationBindings.CURRENT_USER, {optional: true})
    private currentUser: IdentityContext = {} as IdentityContext
  ) {
    super({
      method: currentUser.method,
      identifier: `${currentUser?.tokenType} user:${currentUser?.identityId || "unknown"}`,
      url: currentUser.url,
      os: currentUser.os,
      browser: currentUser.browser,
    });
  }

  @get("/organization/{id}/association")
  @tags("APIs")
  @authenticate({
    strategy: "auth0-jwt",
    options: {scopes: [PERMISSION.INFRA.VIEW], checkForVenue: true},
  })
  @response(200, {
    description: "Associations of an organization",
    content: {
      "application/json": {
        schema: {
          type: "object",
          properties: Util._objectWithoutProperties(
            organizationAssociationProperty,
            []
          ),
        },
      },
    },
  })
  async getInfraVxLAN(
    @param(orgPathProperty) id: number,
    @param(networkIdQueryProperty) networkId: number,
    @param(profileIdQueryProperty) profileId: number,
    @param(profileTypeIdQueryProperty) profileTypeId: number,
  ): Promise<any> {
    const identId = this.currentUser?.identityId;

    try {
      this.info(`Params => orgId id: ${id} networkId: ${networkId} profileId: ${profileId} profileTypeId: ${profileTypeId}`);

      const org = await this.organizationRepository.findOne({
        where: {orgId: id, isActive: true},
      });
      if (!org) {
        this.error(`Error: No Org ${id} found`);
        this.response.status(404);
        Util.throwCustomError(
          404,
          ErrorMessage.ORGANIZATION_NOT_FOUND,
          ErrorCode.ORGANIZATION_NOT_FOUND
        );
      }
      const events = await this.orgUtil.verifyParent(id);

      this.debug(`ValidateOrg result: ${events}`);

      if (!events) {
        this.error(`Error: ${ErrorMessage.INVALID_ORGANIZATION}`);
        this.response.status(403);
        Util.throwCustomError(
          403,
          ErrorMessage.INVALID_ORGANIZATION,
          ErrorCode.INVALID_ORGANIZATION
        );
      }

      const res = await this.infraProcessing.getAssociationData(id, profileId, profileTypeId, networkId, identId);

      return res;
    } catch (e) {
      this.error(`Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }
  @get("/network/organization/{orgId}")
  @tags("APIs")
  @authenticate({strategy: "auth0-jwt", options: {scopes: [PERMISSION.NETWORK.VIEW]}})
  @response(200, {
    description: "Array of Network model instances",
    content: {
      "application/json": {
        schema: {
          type: "array",
          items: {
            type: "object",
            properties: Util._objectWithoutProperties(networkProperty, [
              "orgId",
              "venueId",
              "venueIdDelete",
            ]),
          },
        },
      },
    },
  })
  async find(
    @param(orgIdPathProperty) orgId: number,
    @param(offsetProperty) offset: number,
    @param(limitProperty) limit: number,
    @param(searchNetworkProperty) search: string,
    @param(orgIdsFilterProperty) orgIds: string,
    @param(networkColumnProperty) columns: string,
    @param(orderProperty) order: string,
    @param(orderByProperty) orderBy: string,
    @param(childrenQueryProperty) children: boolean,
    @param(networkTypeQueryProperty) networkType: string,
    @param(bandTypeQueryProperty) bandType: string

  ): Promise<any> {
    const identId = this.currentUser?.identityId;
    try {
      // For now use all columns
      columns = columns ?? 'Type, Bands, Organization, Venue, Infrastructure';
      columns = Util.toArray(columns ? columns?.trim() : '', false);

      search = (() => {
        search = search?.trim()?.toLowerCase() ?? '';
        return search?.includes('\'') ? search.replace(/'/g, "''") : search;
      })();
      children = children ?? false;

      offset = offset ? offset : offsetProperty.schema.default;
      limit = limit ? limit : limitProperty.schema.default;

      order = orderProperty.schema.enum.includes(order) ? order : orderProperty.schema.default
      orderBy = orderByProperty.schema.enum.includes(orderBy) ? orderBy : orderByProperty.schema.default
      this.debug(`offset: ${offset} limit: ${limit} , orderBy: ${orderBy}, order: ${order} `);

      let orgRes: any = await this.organizationRepository.execute(`select org_id as "orgId", org_type_id as "orgTypeId", children from "Organization" where org_id = ${orgId} and is_active = true`)
      orgRes = orgRes?.length ? orgRes[0] : null;
      if (!orgRes) {
        this.debug(`getNetworkList: orgID: ${orgId} Error: ${ErrorMessage.ORGANIZATION_NOT_FOUND}`)
        Util.throwCustomError(
          404,
          ErrorMessage.ORGANIZATION_NOT_FOUND,
          ErrorCode.ORGANIZATION_NOT_FOUND,
        )
      }
      await this.orgUtil.verifyParent(orgId);
      const {orglist, proceed} = this.infraProcessing.getOrgList({orgId, children: orgRes.children, orgTypeId: orgRes.orgTypeId, orgIds, includeChildren: children})

      if (!proceed) {
        return [];
      }
      return this.networkFlatGrid.getNetworks({orgId, orglist, search, offset, limit, order, orderBy, networkType, bandType, columns})
    } catch (e) {
      this.error(
        `Error: ${Util.stringifyError(
          e
        )}`
      );
      Util.throwInternalError(e);
    }
  }
}
