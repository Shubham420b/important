import {BindingScope, inject, injectable} from '@loopback/core';
import { AuthenticationBindings } from '@loopback/authentication';
import { APIClientBindings, APIClientReq, CacheBindings, OrgCache } from '../components';
import { REL_CACHE_ORG_CODE } from '../components/cache/enum';
import { BaseLogger } from '../logging';

@injectable({scope: BindingScope.REQUEST})
export class OrgUtility  extends BaseLogger{
    constructor(
        @inject(CacheBindings.ORG_CACHE)
        private orgCache: OrgCache,
        @inject(APIClientBindings.CLIENT_REQ) private apiClient: APIClientReq,
        @inject(AuthenticationBindings.CURRENT_USER, { optional: true }) private currentUser: IdentityContext = {} as IdentityContext,
        ) {
            super({ method: currentUser.method, identifier: `${currentUser.tokenType} user:${currentUser?.identityId || 'unknown'}`, url: currentUser.url, os: currentUser.os, browser: currentUser.browser })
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
            const cacheRes:REL_CACHE_ORG_CODE = await this.orgCache.exist(parentOrgId, orgId);
            if (cacheRes == REL_CACHE_ORG_CODE.SUCCESS) {
                return true;
            }
            if (cacheRes == REL_CACHE_ORG_CODE.NOT_FOUND) {
                Util.throwCustomError(404, ErrorMessage.ORGANIZATION_NOT_FOUND, ErrorCode.ORGANIZATION_NOT_FOUND)
            } else if (cacheRes == REL_CACHE_ORG_CODE.FAILED) {
                Util.throwCustomError(403, ErrorMessage.INVALID_ORGANIZATION, ErrorCode.INVALID_ORGANIZATION)
            }
            return true;
        } catch (e) {
            throw e
        }
    }


    verifyVenueLevel = (data: { venueId?: number, sessionId?: number }) => {
        try {
            if (!this.currentUser.isBusiness) return
            const venueId = data?.venueId
            const sessionId = data?.sessionId || this.currentUser.sessionId
            if (!venueId || (this.currentUser.permissionId != sessionId)) {
                if (!this.currentUser.orgLevel) {
                    Util.throwCustomError(
                        403,
                        ErrorMessage.NOT_AUTHORIZED,
                        ErrorCode.NOT_AUTHORIZED + ErrorCode.AUTH0_OFFSET
                    )
                }
                return
            }
            if (!this.currentUser.scope || (this.currentUser.orgLevel && this.currentUser.isAdmin)) {
                return
            }
            let venue = this.currentUser.venues?.find(it => it.venueId == venueId)
            if (venue) {
                if (!venue.permissions) {
                    if (!this.currentUser.orgLevel) {
                        Util.throwCustomError(
                            403,
                            ErrorMessage.NOT_AUTHORIZED,
                            ErrorCode.NOT_AUTHORIZED + ErrorCode.AUTH0_OFFSET
                        )
                    }
                } else {
                    const p = this.currentUser.scope
                    let tag: string | string[] = p.split(":")
                    if (tag.length < 2) {
                        return
                    }
                    tag = tag[1]
                    if (
                        (!this.currentUser.orgLevel ||
                            venue.permissions.some((it: any) => it.includes(':' + tag))) && !venue.permissions.includes(p)
                    ) {
                        Util.throwCustomError(
                            403,
                            ErrorMessage.NOT_AUTHORIZED,
                            ErrorCode.NOT_AUTHORIZED + ErrorCode.AUTH0_OFFSET
                        )
                    }
                }
            } else if (!this.currentUser.allVenues || !this.currentUser.orgLevel) {
                Util.throwCustomError(
                    403,
                    ErrorMessage.NOT_AUTHORIZED,
                    ErrorCode.NOT_AUTHORIZED + ErrorCode.AUTH0_OFFSET
                )
            }

        } catch (e) {
            throw e
        }
    }

    allowedVenues = (sessionId?: number) => {
        sessionId = sessionId || this.currentUser.sessionId
        if (this.currentUser.permissionId != sessionId) {
            return []
        }
        return this.currentUser.venues?.map(it => it.venueId) || []
    }
    bannedValidationCallback = async (options: any) => {
        const bannedRes = await this.apiClient.interMicroServiceCallUsingReq(options);
        if(bannedRes?.error){
            this.error(`Banned client validation: orgId: ${options?.data?.orgId} Error: `,bannedRes.error)
        }else if(bannedRes?.data){
            return bannedRes.data.reduce((acc: any, item: any) => {
                acc[item.macAddress?.match(/.{2}/g).join(':')] = item;
                return acc;
            }, {})
        }
        return {};
    }
}
