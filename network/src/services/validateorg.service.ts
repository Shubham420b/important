import {AuthenticationBindings} from "@loopback/authentication";
import {BindingScope, inject, injectable} from "@loopback/core";
import {repository} from "@loopback/repository";
import {HierarchySession, OrgTypeSession} from ".";
import {APIClientBindings, APIClientReq} from "../components";
import {OrganizationRepository} from "../repositories";

@injectable({scope: BindingScope.REQUEST})
export class OrgUtility {
  triggerAction: Function | undefined;

  constructor(
    @repository(OrganizationRepository)
    private organizationRepository: OrganizationRepository,
    @inject("services.org-type-session")
    private typeSession: OrgTypeSession,
    @inject("services.hierarchy")
    private hierarchySession: HierarchySession,
    @inject(APIClientBindings.CLIENT_REQ) private apiClient: APIClientReq,
    @inject(AuthenticationBindings.CURRENT_USER, {optional: true})
    private currentUser: IdentityContext = {} as IdentityContext
  ) { }

  restrictMSP = (orgId: number) => {
    return new Promise(async (resolve, reject) => {
      let orgTypeId = this.typeSession.get(orgId);
      if (!orgTypeId) {
        const org = await this.organizationRepository.execute(`
                select org_type_id from "Organization" where org_id = ${orgId} and is_active = true
                `);

        if (!org.length) {
          return reject({
            statusCode: 404,
            message: ErrorMessage.ORGANIZATION_NOT_FOUND,
            code: ErrorCode.ORGANIZATION_NOT_FOUND,
          });
        }
        this.typeSession.set(orgId, org[0].org_type_id);
        orgTypeId = org[0].org_type_id;
      }
      if (orgTypeId == 2 || orgTypeId == 1) {
        return reject({
          statusCode: 403,
          message: ErrorMessage.UNAUTHORIZED,
          code: ErrorCode.UNAUTHORIZED,
        });
      }
      return resolve(true);
    });
  };
  verifyParent = async (orgId: number, checkResource: boolean = false) => {
    try {
      if (typeof this.triggerAction == "function") {
        this.triggerAction(orgId);
      }
      let _vs = this.currentUser.validateSession(orgId);
      if (_vs == CONSTANT.HIERARCHY.INVALID) {
        Util.throwCustomError(
          403,
          ErrorMessage.INVALID_ORGANIZATION,
          ErrorCode.INVALID_ORGANIZATION
        );
      } else if (_vs == CONSTANT.HIERARCHY.VALIDATED) {
        if (checkResource)
          await this.restrictMSP(orgId);
        return true;
      }
      if (checkResource)
        await this.restrictMSP(orgId);
      const parentOrgId = this.currentUser.permissionId;
      const isChild = this.hierarchySession.get(parentOrgId, orgId);
      if (isChild) {
        return true;
      }

      const res = await this.apiClient.interMicroServiceCallUsingReq({
        method: "GET",
        url: `${process.env.ORG_URL}/organization/${orgId}/validate`,
      });

      if (res.error) {
        throw Util.getOrgError(res.error);
      }
      this.hierarchySession.set(parentOrgId, orgId);
      return true;
    } catch (e) {
      throw e;
    }
  };

  getAllVenues = async (orgId: number) => {
    const res = await this.apiClient.interMicroServiceCallUsingReq({
      method: "GET",
      url: `${process.env.ORG_URL}/venues/organization/${orgId}`,
    });

    if (res.error) {
      if (res.error?.response?.data?.error) {
        throw res.error?.response?.data?.error;
      } else {
        Util.throwError(500, "");
      }
    }

    return res.data;
  };

  verifyVenueLevel = (data: {venueId?: number; sessionId?: number}) => {
    try {
      const venueId = data?.venueId;
      const sessionId = data?.sessionId || this.currentUser.sessionId;
      if (!venueId || this.currentUser.permissionId != sessionId) {
        if (!this.currentUser.orgLevel) {
          Util.throwCustomError(
            403,
            ErrorMessage.NOT_AUTHORIZED,
            ErrorCode.NOT_AUTHORIZED + ErrorCode.AUTH0_OFFSET
          );
        }
        return;
      }
      if (
        !this.currentUser.scope ||
        (this.currentUser.orgLevel && this.currentUser.isAdmin)
      ) {
        return;
      }
      let venue = this.currentUser.venues?.find((it) => it.venueId == venueId);
      if (venue) {
        if (!venue.permissions) {
          if (!this.currentUser.orgLevel) {
            Util.throwCustomError(
              403,
              ErrorMessage.NOT_AUTHORIZED,
              ErrorCode.NOT_AUTHORIZED + ErrorCode.AUTH0_OFFSET
            );
          }
        } else {
          const p = this.currentUser.scope;
          let tag: string | string[] = p.split(":");
          if (tag.length < 2) {
            return;
          }
          tag = tag[1];
          if (
            (!this.currentUser.orgLevel ||
              venue.permissions.some((it: any) => it.includes(":" + tag))) &&
            !venue.permissions.includes(p)
          ) {
            Util.throwCustomError(
              403,
              ErrorMessage.NOT_AUTHORIZED,
              ErrorCode.NOT_AUTHORIZED + ErrorCode.AUTH0_OFFSET
            );
          }
        }
      } else if (!this.currentUser.allVenues || !this.currentUser.orgLevel) {
        Util.throwCustomError(
          403,
          ErrorMessage.NOT_AUTHORIZED,
          ErrorCode.NOT_AUTHORIZED + ErrorCode.AUTH0_OFFSET
        );
      }
    } catch (e) {
      throw e;
    }
  };

  allowedVenues = (sessionId?: number) => {
    sessionId = sessionId || this.currentUser.sessionId;
    if (this.currentUser.permissionId != sessionId) {
      return [];
    }
    return this.currentUser.venues?.map((it) => it.venueId) || [];
  };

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

        throw Util.getTelemetryError(res.error);
      }

      return res;
    } catch (e) {
      throw e;
    }
  };
}
