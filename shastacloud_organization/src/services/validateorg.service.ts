import {
    BindingScope,
    inject,
    injectable
} from "@loopback/core";
import { Options, repository } from "@loopback/repository";

import {
    OrganizationRepository,
    UserRepository,
} from "../repositories";
import { AuthenticationBindings } from "@loopback/authentication";
import PromisePool from "@supercharge/promise-pool";
import { Auth0Bindings, ManagementClientHandler, REL_CACHE_ORG_CODE, SessionBindings, SessionManager, OrgCache, RoleCache } from "../components";
import { CacheBindings } from "../components/cache";
/***
 *
 * Service class for orgUtility
 * @file validateorg.service.ts
 * @description Define org operations for validating property.
 * @author Ajay Kumawat
 * @since 24 Jun 2022
 */

@injectable({ scope: BindingScope.REQUEST })
export class OrgUtility {
    constructor(
        @repository(OrganizationRepository)
        private organizationRepository: OrganizationRepository,
        @repository(UserRepository)
        private userRepository: UserRepository,
        @inject(CacheBindings.ORG_CACHE)
        private orgCache: OrgCache,
        @inject(Auth0Bindings.MGMT_HANDLER) 
        private mgmtClientHandler: ManagementClientHandler,
        @inject(CacheBindings.ROLE_CACHE) private roleCache: RoleCache,
        @inject(AuthenticationBindings.CURRENT_USER, { optional: true }) private currentUser: IdentityContext = {} as IdentityContext,

    ) { }





    verifyVenues = async (orgId: number, venues: number[]) => {
        const count = await this.userRepository.execute(
            `select count(*)::integer as venues_count from "Venue" where org_id = ${orgId} and venue_id in (${venues.join(',')}) and is_active = true`
        )
        if (venues.length != count[0].venues_count) {
            Util.throwCustomError(403, ErrorMessage.VENUE_INVALID_ACCESS, ErrorCode.VENUE_INVALID_ACCESS);
        }
    }
    insertAssignedVenues = async (orgId: number, identityId: string, venues: number[]) => {
        if(!venues?.length){
            return
        }
        let list = venues.map((it: any) => `(${orgId}, ${it}, '${identityId}')`)
        let queryBridge = `
                    insert into "IdentitywithOrgVenue"(org_id, venue_id, identity_id)
                    values
                    ${list.join(',')}
                    `
        await this.userRepository.execute(queryBridge)
    }
    getVenues = async(orgId: number, identityId: string) => {
        try{
            const res = await this.userRepository.execute(`
            select 
                jsonb_agg(jsonb_build_object('venueId',venue_id, 'permissions',permissions)) as venues
                from "IdentitywithOrgVenue" where org_id = ${orgId} and identity_id = '${identityId}'
            `)
            return res?.length ? res[0].venues || [] : []
        }catch(err){
            return []
        }
    }
    async verifyIdentityIdwithDetails(
        userid: string
    ): Promise<any> {


        if (!userid) {
            return null;
        }
        if (this.currentUser.identityId == userid) {
            return { ...Util._objectWithProperties(this.currentUser, ['identityId', 'userName', "auth0IdentityId", 'email','allVenues','phone','topMspId']), orgId: this.currentUser.permissionId, roleIds: this.currentUser.roles?.map((it: any) => it.roleId) }
        }
        const _vs = this.currentUser.validateSession(this.currentUser.sessionId)
        let query = `
    select idn.identity_id as "identityId",auth0_identity_id as "auth0IdentityId", phone,name as "userName",email,last_login as "lastLogin",editable_roles as "editableRoles", array_agg(iro.role_id) as "roleIds", iro.org_id as "orgId", bool_or(iro.all_venues) as "allVenues"  , top_msp_id as "topMspId" 
        from "Identity" idn  
        join (select role_id, org_id, identity_id, all_venues from "IdentityRolewithOrg") iro on(
            idn.identity_id = iro.identity_id and idn.is_active = true and iro.org_id = ${this.currentUser.sessionId}
        )
        where idn.identity_id = '${userid}' and idn.is_active = true and idn.blocked = false
        group by idn.identity_id,name, email, phone,iro.org_id

    `
        if (_vs == CONSTANT.HIERARCHY.INVALID) {
            Util.throwCustomError(
                403,
                ErrorMessage.INVALID_ORGANIZATION,
                ErrorCode.INVALID_ORGANIZATION
            );
            return null;
        } else if (_vs == CONSTANT.HIERARCHY.VALIDATED) {
            const res = await this.userRepository.execute(query)
            return res.length ? res[0] : null;
        }

        const res = await this.userRepository.execute(query)
        if (!res.length) {
            return null
        }

        const valid = await this.verifyHierarchyOnly(
            this.currentUser.permissionId as number,
            this.currentUser.sessionId as number
        );
        if (!valid) {

            Util.throwCustomError(
                403,
                ErrorMessage.INVALID_ORGANIZATION,
                ErrorCode.INVALID_ORGANIZATION
            );
            return null;
        }
        return res[0]
    }

    async verifyIdentityIdExist(
        userid: string
    ): Promise<any> {


        if (!userid) {
            return { valid: false };
        }
        if (this.currentUser.identityId == userid) {
            return { isSame: true, valid: true }
        }
        const _vs = this.currentUser.validateSession(this.currentUser.sessionId)
        let query = `
                select count(*)::integer as "exists", count(iro.org_id)::integer as "needtoCheck"
                from "Identity" idn  
                left join (select role_id, org_id, identity_id, all_venues from "IdentityRolewithOrg") iro on(
                    idn.identity_id = iro.identity_id and idn.is_active = true and iro.org_id = ${this.currentUser.sessionId}
                )
                where idn.identity_id = '${userid}' and idn.is_active = true and idn.blocked = false

                `
        if (_vs == CONSTANT.HIERARCHY.INVALID) {
            Util.throwCustomError(
                403,
                ErrorMessage.INVALID_ORGANIZATION,
                ErrorCode.INVALID_ORGANIZATION
            );
            return { valid: false };
        } else if (_vs == CONSTANT.HIERARCHY.VALIDATED) {
            let res = await this.userRepository.execute(query)
            if (res.length) {
                if (!res[0].exists) {
                    Util.throwCustomError(404, ErrorMessage.INVALID_IDENTITY, ErrorCode.INVALID_IDENTITY)
                    return
                } else if (!res[0].needtoCheck) {
                    Util.throwCustomError(
                        403,
                        ErrorMessage.INVALID_ORGANIZATION,
                        ErrorCode.INVALID_ORGANIZATION
                    );
                }
                return { isSame: false, valid: true }
            }
            return { valid: false };
        }
        const res = await this.userRepository.execute(query)
        if (res.length) {
            if (!res[0].exists) {
                Util.throwCustomError(404, ErrorMessage.INVALID_IDENTITY, ErrorCode.INVALID_IDENTITY)
                return
            } else if (!res[0].needtoCheck) {
                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_ORGANIZATION,
                    ErrorCode.INVALID_ORGANIZATION
                );
            } else {
                const valid = await this.verifyHierarchyOnly(
                    this.currentUser.permissionId as number,
                    this.currentUser.sessionId as number
                );
                if (!valid) {

                    Util.throwCustomError(
                        403,
                        ErrorMessage.INVALID_ORGANIZATION,
                        ErrorCode.INVALID_ORGANIZATION
                    );
                }
                return { isSame: false, valid: true }
            }
        }
        return { valid: false };
    }
    async verifyIdentityIdWithBlocked(
        userid: string
    ): Promise<any> {


        if (!userid) {
            return null;
        }

        const _vs = this.currentUser.validateSession(this.currentUser.sessionId)
        let query = `
        select idn.blocked, idn.auth0_identity_id, idn.top_msp_id, count(*)::integer as "exists", count(iro.org_id)::integer as "needtoCheck"
                from "Identity" idn  
                left join (select role_id, org_id, identity_id, all_venues from "IdentityRolewithOrg") iro on(
                    idn.identity_id = iro.identity_id and idn.is_active = true and iro.org_id = ${this.currentUser.sessionId}
                )
                where idn.identity_id = '${userid}' and idn.is_active = true
                group by iro.org_id,auth0_identity_id,blocked,top_msp_id
              
                `
        if (_vs == CONSTANT.HIERARCHY.INVALID) {
            Util.throwCustomError(
                403,
                ErrorMessage.INVALID_ORGANIZATION,
                ErrorCode.INVALID_ORGANIZATION
            );
        } else if (_vs == CONSTANT.HIERARCHY.VALIDATED) {
            let res = await this.userRepository.execute(query)
            if (res.length) {
                if (!res[0].exists) {
                    Util.throwCustomError(404, ErrorMessage.INVALID_IDENTITY, ErrorCode.INVALID_IDENTITY)
                } else if (!res[0].needtoCheck) {
                    Util.throwCustomError(
                        403,
                        ErrorMessage.INVALID_ORGANIZATION,
                        ErrorCode.INVALID_ORGANIZATION
                    );
                }
                return res[0]
            }else{
                Util.throwCustomError(404, ErrorMessage.INVALID_IDENTITY, ErrorCode.INVALID_IDENTITY)
            }
        }
        const res = await this.userRepository.execute(query)
        if (res.length) {
            if (!res[0].exists) {
                Util.throwCustomError(404, ErrorMessage.INVALID_IDENTITY, ErrorCode.INVALID_IDENTITY)
                return
            } else if (!res[0].needtoCheck) {
                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_ORGANIZATION,
                    ErrorCode.INVALID_ORGANIZATION
                );
            } else {
                const valid = await this.verifyHierarchyOnly(
                    this.currentUser.permissionId as number,
                    this.currentUser.sessionId as number
                );
                if (!valid) {
                    Util.throwCustomError(
                        403,
                        ErrorMessage.INVALID_ORGANIZATION,
                        ErrorCode.INVALID_ORGANIZATION
                    );
                }
                return res[0]
            }
        }
        return null;
    }
    async verifyIdentityIdwithDelete(
        userid: string
    ): Promise<any> {

        if (!userid) {
            return false;
        }
        if (this.currentUser.identityId == userid) {
            Util.throwCustomError(
                403,
                ErrorMessage.CANNOT_DELETE_ITSELF,
                ErrorCode.CANNOT_DELETE_ITSELF,
            )
            return false
        }
        return await this.verifyHierarchywithChildDetails(this.currentUser.permissionId as number,
            this.currentUser.sessionId as number, ['auth0_org_id'])

    }
    async verifyHierarchyOnly(parent: number, child: number, throwError: boolean = true): Promise<boolean> {
            if (parent == child) {
                return true
            }
            let _sv = this.currentUser.validateSession(child)

            if (_sv == CONSTANT.HIERARCHY.INVALID) {
                if (throwError) {
                    Util.throwCustomError(403, ErrorMessage.INVALID_ORGANIZATION, ErrorCode.INVALID_ORGANIZATION)
                }
                return false
            }
            const cacheRes:REL_CACHE_ORG_CODE = await this.orgCache.exist(parent, child);
            if (cacheRes == REL_CACHE_ORG_CODE.SUCCESS) {
                return true;
            }else if (cacheRes == REL_CACHE_ORG_CODE.NOT_FOUND) {
                Util.throwCustomError(404, ErrorMessage.ORGANIZATION_NOT_FOUND, ErrorCode.ORGANIZATION_NOT_FOUND)
            } else if (cacheRes == REL_CACHE_ORG_CODE.FAILED) {
                if (throwError) {
                    Util.throwCustomError(403, ErrorMessage.INVALID_ORGANIZATION, ErrorCode.INVALID_ORGANIZATION)
                }
                return false;
            }
            return true

        
    }
    async verifyHierarchywithChildDetails(parent: number, child: number, fields: string[] = ['org_id']): Promise<any> {
        try {
            let _sv = this.currentUser.validateSession(child)
            if (_sv == CONSTANT.HIERARCHY.INVALID) {
                Util.throwCustomError(403, ErrorMessage.INVALID_ORGANIZATION, ErrorCode.INVALID_ORGANIZATION)
            } else if (_sv == CONSTANT.HIERARCHY.VALIDATED) {
                const org = await this.userRepository.execute(`
                    select ${fields.length ? fields.join(',') : '*'} from "Organization" where org_id = ${child} and is_active = true
                `)
                if (!org.length) {
                    Util.throwCustomError(404, ErrorMessage.ORGANIZATION_NOT_FOUND, ErrorCode.ORGANIZATION_NOT_FOUND)
                }
                return org[0]
            }
            let list = ['org_id', 'parent_org_id']
            let plist = ['t2.org_id', 't2.parent_org_id']
            if (fields.length) {
                fields = Array.from(new Set(fields))
                list = list.concat(fields)
                list = Array.from(new Set(list))
                plist = list.map((it: any) =>  `t2.${it}`)
                
            }

            let query = `
                    WITH RECURSIVE cte
                    AS
                    (
                        SELECT  ${list.join(',')}
                        FROM    "Organization" t1
                        WHERE   org_id = ${child} and is_active = true
                        UNION ALL
                        SELECT  ${plist.join(',')}
                        from "Organization" AS t2
                                JOIN cte AS m ON m.parent_org_id = t2.org_id and t2.is_active = true
                    )
                    select ${list.join(',')},coalesce((select true from cte where org_id = ${parent}), false) as validated from cte
                `
            const res = await this.userRepository.execute(query)
            if (!res.length) {
                Util.throwCustomError(404, ErrorMessage.ORGANIZATION_NOT_FOUND, ErrorCode.ORGANIZATION_NOT_FOUND)
            }
            if (!res[0].validated) {
                Util.throwCustomError(403, ErrorMessage.INVALID_ORGANIZATION, ErrorCode.INVALID_ORGANIZATION)
            }
            return Util._objectWithProperties(res[0], list)

        } catch (e) {
            throw e
        }
    }
    crossVerifyLevel(child_org_type_id: number): boolean {
        if (this.currentUser.isShasta && child_org_type_id != CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID) {
            return true
        }
        
        if (this.currentUser.isMSP && [CONSTANT.LEVEL_TYPE.MSP.ID,CONSTANT.LEVEL_TYPE.BUSINESS.ID].includes(child_org_type_id)) {
            return true
        }
        if (this.currentUser.isBusiness && child_org_type_id == CONSTANT.LEVEL_TYPE.BUSINESS.ID) {
            return true
        }
        return false
    }
    async crossVerifyLevelForOrg(child_org_type_id: number, orgTypeId: number, parentLevel: number, p_org_id: number, mspId: number): Promise<any> {
        if (orgTypeId == CONSTANT.LEVEL_TYPE.SHASTA.ID && child_org_type_id == CONSTANT.LEVEL_TYPE.MSP.ID) {
            console.log('[Success]: When parent is shasta and child is msp')
            return {validated: true, mspId: null}
        }
        if (orgTypeId == CONSTANT.LEVEL_TYPE.MSP.ID && [CONSTANT.LEVEL_TYPE.MSP.ID, CONSTANT.LEVEL_TYPE.BUSINESS.ID, CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID].includes(child_org_type_id)) {
            if([CONSTANT.LEVEL_TYPE.MSP.ID,CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID].includes(child_org_type_id) && parentLevel > 2){
                console.log('[Failed]: When parent is msp and parent level is greater than 2')
                return {validated: false, mspId: null};
            }
            if(child_org_type_id == CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID){
                console.log('[Success]: When parent is msp and child is virtual warehouse')
                return {validated: true, mspId: mspId}
            }
            if(child_org_type_id == CONSTANT.LEVEL_TYPE.BUSINESS.ID){
                console.log('[Success]: When parent is msp and child is business org')
                return {validated: true, mspId: mspId}
            }
            console.log('[Success]: When parent is msp and child is msp or business')
            return {validated: true, mspId: null}
        }
        if (orgTypeId == CONSTANT.LEVEL_TYPE.BUSINESS.ID && child_org_type_id == CONSTANT.LEVEL_TYPE.BUSINESS.ID) {
            if(parentLevel == 3){
                console.log('[Success]: When parent is business and child is business and parent level is 3')
                return {validated: true, mspId: mspId};
            }
            const p_porg = await this.organizationRepository.execute(`select org_type_id from "Organization" where org_id = ${p_org_id} and is_active = true`)

            if (parentLevel == 4 && p_porg[0].org_type_id == CONSTANT.LEVEL_TYPE.MSP.ID) {
                console.log('[Success]: When parent is business and child is business and parent level is 4 and parent parent org type is msp')
                return {validated: true, mspId: mspId}
            }
            console.log('[Failed]: When parent is business and child is business and parent level is 4 and parent parent org type is not msp')
            return {validated: false, mspId: mspId}
        }
        console.log('[Failed]: When parent is not shasta or msp and child is not msp or business')
        return {validated: false, mspId: null}
    }

    async roleVerify(child_org_type_id: number, roles: number[]): Promise<boolean> {
        const systemRoles = await this.roleCache.getRolesByOrg(child_org_type_id)
        if (!systemRoles || !systemRoles.length) {
            return false
        }
        const sRoleIds = systemRoles.map((it: any) => it.roleId)
        if (!roles.every((role: any) => sRoleIds.includes(role))) {
            return false
        }
        const adminRole = systemRoles.find((it: any) => it.tags?.includes('admin'));
        const readOnlyRole = systemRoles.find((it: any) => it.tags?.includes('read_only'));
        if(!(roles.includes(adminRole?.roleId!) || roles.includes(readOnlyRole?.roleId!))){
            return false
        }
        return true
    }


    async deleteMultipleUsers(ids: string[], hardDelete: boolean = false){
        try {
            if (!ids.length) {
                return { data: '', error: null }
            }
            let finalResult:any = {}
            if(hardDelete){
                finalResult = await this.userRepository.execute(`   
                delete from "Identity"
                where identity_id in (${ids.map((it: any) => `'${it}'`).join(',')})
            `)
            }else{
                finalResult = await this.userRepository.execute(`   
                update "Identity"
                set is_active = false
                where identity_id in (${ids.map((it: any) => `'${it}'`).join(',')})
            `)
            }
            
            const ret: MAPI = {
                data: finalResult,
                error: null,
            };
            return ret;
        } catch (e) {
            const ret: MAPI = {
                data: null,
                error: e,
            };
            return ret;
        }
    }

    restrictMSP = (orgId: number) => {
        return new Promise(async (resolve, reject) => {
            let orgCache = await this.orgCache.get(orgId);
            if (!orgCache) {
                return reject({
                    statusCode: 404,
                    message: ErrorMessage.ORGANIZATION_NOT_FOUND,
                    code: ErrorCode.ORGANIZATION_NOT_FOUND
                })
            }
            if ([CONSTANT.LEVEL_TYPE.SHASTA.ID, CONSTANT.LEVEL_TYPE.MSP.ID, CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID].includes(orgCache.orgTypeId)) {
                return reject({
                    statusCode: 403,
                    message: ErrorMessage.INVALID_ACCESS,
                    code: ErrorCode.INVALID_ACCESS
                })
            }
            return resolve(true)
        })
    }

    verifyParent = async (orgId: number, checkResource: boolean = false) => {
            let _vs = this.currentUser.validateSession(orgId)
            if (_vs == CONSTANT.HIERARCHY.INVALID) {
                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_ORGANIZATION,
                    ErrorCode.INVALID_ORGANIZATION
                );
            } else if (_vs == CONSTANT.HIERARCHY.VALIDATED) {
                if(checkResource)
                    await this.restrictMSP(orgId);
                return true;
            }
            if(checkResource)
                await this.restrictMSP(orgId);
            const parentOrgId = this.currentUser.permissionId
            if(parentOrgId == orgId){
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
    }

    verifyVenueLevel = (data:{venueId?: number, sessionId?: number}) => {
        try {
            const venueId = data?.venueId
            const sessionId = data?.sessionId || this.currentUser.sessionId
            if(!venueId || (this.currentUser.permissionId != sessionId)){
                if(!this.currentUser.orgLevel){
                    Util.throwCustomError(
                             403,
                            ErrorMessage.NOT_AUTHORIZED,
                            ErrorCode.NOT_AUTHORIZED + ErrorCode.AUTH0_OFFSET
                    )
                }
                return
            }
           if(!this.currentUser.scope || (this.currentUser.orgLevel && this.currentUser.isAdmin)){
                return
           }
           let venue = this.currentUser.venues?.find(it => it.venueId == venueId)
           if(venue){
                if(!venue.permissions){
                    if(!this.currentUser.orgLevel){
                        Util.throwCustomError(
                                 403,
                                ErrorMessage.NOT_AUTHORIZED,
                                ErrorCode.NOT_AUTHORIZED + ErrorCode.AUTH0_OFFSET
                        )
                       }
                }else{
                    const p = this.currentUser.scope
                    let tag: string | string[] = p.split(":")
                    if(tag.length < 2){
                       return
                    }
                    tag = tag[1]
                    if (
                        (!this.currentUser.orgLevel ||
                            venue.permissions.some((it: any) => it.includes(':' + tag))) && !venue.permissions.includes(p)
                    ){
                        Util.throwCustomError(
                            403,
                           ErrorMessage.NOT_AUTHORIZED,
                           ErrorCode.NOT_AUTHORIZED + ErrorCode.AUTH0_OFFSET
                        )
                    }
                }
           }else if(!this.currentUser.allVenues || !this.currentUser.orgLevel){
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
        if(this.currentUser.permissionId != sessionId){
            return []
        }
        return this.currentUser.venues?.map(it => it.venueId) || []
    }


    performMFACheck = async(orgId: number, mfa: boolean):Promise<any> =>{
        return new Promise(async(resolve, reject) => {
            let query = '';
            if(mfa){
                query = `with identity as (
                    select distinct identity_id from "IdentityRolewithOrg" where org_id = ${orgId}
                )
                select "Identity".identity_id as "identityId", 
                    "Identity".auth0_identity_id as "auth0IdentityId", top_msp_id as "topMspId" from identity 
                    join "Identity" on (identity.identity_id = "Identity".identity_id) 
                    where is_active = true`
            
            
            }else{
                query = `
                    with identity as (
                        select distinct identity_id from "IdentityRolewithOrg" where org_id = ${orgId}
                        
                    ),identity_with_active_otherorg as (
                        select distinct identity_id,org_id from "IdentityRolewithOrg" where org_id != ${orgId} and identity_id in (select identity_id from identity)
                    ),ignore_identity as (
                    select identity_id from identity_with_active_otherorg 
                        join "Organization" org on (org.org_id = identity_with_active_otherorg.org_id)
                        where is_active = true and (capabilities->'mfa'->>'ok')::boolean = true
                    )
                    select "Identity".identity_id as "identityId", 
                        "Identity".auth0_identity_id as "auth0IdentityId", top_msp_id as "topMspId" from identity 
                        join "Identity" on (identity.identity_id = "Identity".identity_id) 
                        where is_active = true and "Identity".identity_id not in (select identity_id from ignore_identity)`
            }
            const res: any = await this.userRepository.execute(query)
            if(!res?.length){
                resolve([])
                return;
            }

            const failed: any = [];
             await PromisePool.withConcurrency(Math.min(10, res.length))
            .for(res)
            .process(async (it: any) => {
                const result = await this.mgmtClientHandler.updateUser({id: it.auth0IdentityId, app_metadata:{ use_mfa: mfa}}, {topMspId: it.topMspId})
                if(result.error){
                    failed.push(it.identityId);
                }
            })
            resolve(failed)
        })
    }

    updateMFAOnIdentities = async (list: {auth0_identity_id: string, top_msp_id: number}[], obj: any) => {
        return new Promise(async(resolve, reject) => {
                if(!list.length){
                    return resolve([]);
                }
            const failed: any = [];
             await PromisePool.withConcurrency(Math.min(10, list.length))
            .for(list)
            .process(async (it: any) => {
                const result = await this.mgmtClientHandler.updateUser({id: it.auth0_identity_id, app_metadata:obj}, {topMspId: it.top_msp_id})
                if(result.error){
                    failed.push(it.auth0_identity_id);
                }
            })
            resolve(failed)
        })
    }

    async deleteTosAndAcceptances(orgId: number, identityIds: string[], hardDelete: boolean = false): Promise<void> {
        if (hardDelete) {
            // Hard delete: remove records
            console.log('Hard deleting ToS and acceptances for orgId:', orgId, 'and identityIds:', identityIds);
            await this.userRepository.execute(
                `DELETE FROM public.tos_versions WHERE msp_id = $1`,
                [orgId]
            );
            if (identityIds && identityIds.length > 0) {
                await this.userRepository.execute(
                    `DELETE FROM public.identity_tos_acceptance WHERE identity_id = ANY($1::text[])`,
                    [identityIds]
                );
            }
        } else {
            // Soft delete: mark records inactive
            console.log('Soft deleting ToS and acceptances for orgId:', orgId, 'and identityIds:', identityIds);
            await this.userRepository.execute(
                `UPDATE public.tos_versions SET is_active = false, updated_at = NOW() WHERE msp_id = $1 AND is_active = true`,
                [orgId]
            );
            if (identityIds && identityIds.length > 0) {
                await this.userRepository.execute(
                    `UPDATE public.identity_tos_acceptance SET is_active = false WHERE identity_id = ANY($1::text[]) AND is_active = true`,
                    [identityIds]
                );
            }
        }
    }

}
