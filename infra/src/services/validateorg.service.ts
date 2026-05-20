import {AuthenticationBindings} from "@loopback/authentication";
import {BindingScope, inject, injectable} from "@loopback/core";
import {REL_CACHE_ORG_CODE} from '../components/cache/enum';
import {APIClientBindings, APIClientReq} from '../components/api-client';
import {CacheBindings, OrgCache} from '../components/cache';

@injectable({scope: BindingScope.REQUEST})
export class OrgUtility {
    triggerAction: Function | undefined;

    constructor(
        @inject(CacheBindings.ORG_CACHE)
        private orgCache: OrgCache,
        @inject(APIClientBindings.CLIENT_REQ) private apiClient: APIClientReq,
        @inject(AuthenticationBindings.CURRENT_USER, {optional: true})
        private currentUser: IdentityContext = {} as IdentityContext
    ) { }

    restrictMSP = (orgId: number) => {
        return new Promise(async (resolve, reject) => {
            const org = await this.orgCache.get(orgId);
            if(!org){
                //this.error(`restrictMSP: [${orgId}] Organization not found`);
                return reject({
                    statusCode: 404,
                    message: ErrorMessage.ORGANIZATION_NOT_FOUND,
                    code: ErrorCode.ORGANIZATION_NOT_FOUND,
                });
            }
            if ([CONSTANT.LEVEL_TYPE.SHASTA.ID, CONSTANT.LEVEL_TYPE.MSP.ID].includes(org.orgTypeId!)) {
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
                if(checkResource){
                    await this.restrictMSP(orgId);
                }
                return true;
            }
            if(checkResource){
                await this.restrictMSP(orgId);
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


    getAllVenues = async (orgId: number, venueId?: number) => {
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

        if(res.data.length > 0 && venueId){
            const venueIds = await this.apiClient.interMicroServiceCall({url:process.env.TELEMETRY_URL + `/venues/${venueId}/ids`, method:'GET'})
            if(venueIds.error){
                console.log(`getVenuesInfra: Error: `, venueIds.error)
                throw venueIds.error
            }
            if(venueIds.data.length > 0){
                return res.data.filter((it: any) => venueIds.data.includes(it.venueId))
            }
        }
        return res.data;
    };

    verifyVenueLevel = (data: {venueId?: number; sessionId?: number}) => {
        try {
            if (!this.currentUser.isBusiness) return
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
}
