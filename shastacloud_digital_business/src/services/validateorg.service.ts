import {AuthenticationBindings} from '@loopback/authentication';
import {BindingScope, inject, injectable} from '@loopback/core';
import {HierarchySession} from '.';
import {APIClientBindings, APIClientReq} from '../components/api-client';

export interface UserData {
  authUserId: string,
  authOrgId: string,
  orgId: number,
  userId: string,
  roleId: number,
  authRoleId: string,
  orgTypeId: number,
  roleName: string,
  isShastaAdmin: Boolean,
  isNormalAdmin: Boolean,
  parentOrgId: number | null
}
export interface CrossOrg {
  valid: Boolean,
  parentId: number
}
export interface HirerachyDetails {
  valid: Boolean,
  isSame: Boolean,
  parentOrgName?: string,
  childOrgName?: string
}

export interface UserDetails {
  valid: Boolean,
  isSame: Boolean,
  authUserId: string,
  userId: string
}
export interface OrgDetails {
  valid: Boolean,
  isSame: Boolean,
  authOrgId: string,
  orgId: number,
  orgTypeId: number
}


@injectable({scope: BindingScope.REQUEST})
export class OrgUtility {
  constructor(
    @inject('services.hierarchy')
    private hierarchySession: HierarchySession,
    @inject(APIClientBindings.CLIENT_REQ)
    public apiClient: APIClientReq,
    @inject(AuthenticationBindings.CURRENT_USER, {optional: true}) private currentUser: IdentityContext = {} as IdentityContext) {
  }

  verifyParent = async (orgId: number) => {
    try {
      const parentOrgId = this.currentUser.permissionId
      let _vs = this.currentUser.validateSession(orgId)
      if (_vs == CONSTANT.HIERARCHY.INVALID) {
        Util.throwCustomError(
          403,
          ErrorMessage.INVALID_ORGANIZATION,
          ErrorCode.INVALID_ORGANIZATION
        );
        return null;
      } else if (_vs == CONSTANT.HIERARCHY.VALIDATED) {
        return true;
      }
      const isChild = this.hierarchySession.get(parentOrgId, orgId);
      if (isChild) {
        return true;
      }
      const res = await this.apiClient.interMicroServiceCallUsingReq({method: 'GET', url: `${process.env.ORG_URL}/organization/${orgId}/validate`, data: null})
      if (res.error) {
        console.error(` ${this.currentUser.os} ${this.currentUser.browser} ${this.currentUser.method} ${this.currentUser.url} -- verifyParent: ${Util.stringifyError(res.error)}`)
        throw Util.getOrgError(res.error)
      }
      this.hierarchySession.set(parentOrgId, orgId);
      return true;
    } catch (e) {
      throw e
    }
  }

}
