import {
    BindingScope,
    ContextTags,
    inject,
    injectable
} from "@loopback/core";
import { Options } from "@loopback/repository";
import { ReaderDbDataSource } from "../../../datasources";
import { UtilBindings } from "../keys";
import { CacheBindings } from "../../cache/keys";
import { OrgCache } from "../../cache";

/**
 * Utility service for handling identity and access-related operations.
 * This service interacts with the database to execute queries and retrieve
 * identity, access, and permission-related information.
 *
 * @remarks
 * This service is implemented as a singleton and is tagged with the `IDENTITY_ACCESS_UTIL` key.
 */
@injectable({ tags: { [ContextTags.KEY]: UtilBindings.IDENTITY_ACCESS_UTIL }, scope: BindingScope.SINGLETON })
export class IdentityAccessUtil {
    private identityFunctionCache = new Map<string, Promise<any>>();

    constructor(
        @inject('datasources.reader_db') private readerDataSource: ReaderDbDataSource,
        @inject(CacheBindings.ORG_CACHE)
        private orgCache: OrgCache,
    ) { }

    /**
     * Executes a raw SQL command on the database.
     *
     * @param command - The SQL command to execute, either as a string or an object.
     * @param parameters - Optional parameters for the SQL command, either as an array or an object.
     * @param options - Optional execution options.
     * @returns A promise that resolves with the result of the SQL execution.
     */
    execute(
        command: string | object,
        parameters?: any[] | object,
        options?: Options,
    ): Promise<any> {
        return this.readerDataSource.execute(command, parameters, options)
    }
    /**
     * Retrieves the access level of a user based on their identity.
     *
     * @param sub - The Auth0 identity ID of the user.
     * @returns A promise that resolves with the user's access level information.
     */
    getAccessLevel = async (sub: string) => {
        if (this.identityFunctionCache.has(sub)) {
            return this.identityFunctionCache.get(sub);
        }

        const promise = new Promise<any>(async (resolve, reject) => {
            try {
                let query = `
                with res as (
                    select idn.identity_id,idn.auth0_identity_id, idn.org_id as default_org_id, 
                        iro.org_id, bool_or(iro.all_venues) as all_venues
                        from "Identity" idn
                            left join (select role_id, org_id, identity_id, all_venues from "IdentityRolewithOrg")  iro on(
                                    idn.identity_id = iro.identity_id and idn.is_active = true 
                                )
                            where idn.auth0_identity_id = '${sub}' and idn.is_active = true
                            group by iro.org_id, idn.identity_id,idn.auth0_identity_id
                
                )
                select 
                identity_id,auth0_identity_id,default_org_id,
                jsonb_agg(jsonb_build_object('orgId',org_id, 'allVenues', all_venues)) as "orgs"
                from res
                group by   identity_id,auth0_identity_id,default_org_id
                
                `
                const result = await this.readerDataSource.execute(query);
                resolve(result);
            } catch (e) {
                console.error(e);
                resolve([]); // Resolve with empty array instead of rejecting
            } finally {
                this.identityFunctionCache.delete(sub);
            }
        });

        this.identityFunctionCache.set(sub, promise);
        return promise;
    }
    /**
     * Retrieves the context user information for a specific organization and session.
     *
     * @param sub - The Auth0 identity ID of the user.
     * @param orgId - The organization ID.
     * @returns A promise that resolves with the context user information.
     */
    getContextUser = async (sub: string, orgId: number) => {
        const cacheKey = `${sub}:${orgId}`;
        if (this.identityFunctionCache.has(cacheKey)) {
            return this.identityFunctionCache.get(cacheKey);
        }

        const promise = new Promise<any>(async (resolve, reject) => {
            try {
                let query = `
        with idres as (
            select idn.identity_id,idn.auth0_identity_id,name,top_msp_id, ext_roles,email,phone ,iro.role_id, iro.org_id, r.role, r.custom as is_custom_role, r.org_type_id, r.tags  
                from "Identity" idn  
                join (select role_id, org_id, identity_id, all_venues,ext_roles from "IdentityRolewithOrg") iro on(
                    idn.identity_id = iro.identity_id and idn.is_active = true and iro.org_id = ${orgId}
                )
                join "Role" r on(
                    r.role_id = iro.role_id
                )
                where idn.auth0_identity_id = '${sub}' and idn.is_active = true and idn.blocked = false
        ),
        perm_res as(
        select 
            idres.identity_id as "identityId",
            idres.name as "userName",
            idres.email,
            idres.phone,
            jsonb_agg(distinct jsonb_build_object('roleId',idres.role_id, 'role',idres.role, 'tags', idres.tags, 'custom', idres.is_custom_role)) as "roles",
            idres.org_id as "orgId",
            idres.org_type_id as "orgTypeId",
            idres.top_msp_id as "topMspId",
            bool_or(idres.is_custom_role) as "isCustomRole",
            (SELECT array_agg(DISTINCT x) FROM unnest(array_accum(per.custom_permission)) t(x) ) as "customPermission",
            (SELECT array_agg(DISTINCT x) FROM unnest(array_accum(per.system_permission)) t(x) ) as "systemPermission"
               from idres
                    join lateral (
                        select 
                        rp.role_id,
                    array_agg(r.name) filter(where r.custom = false) system_permission,
                    array_agg(r.name) filter(where r.custom = true) custom_permission
                    
                    from "RolePermission" rp 
                    join "Permission" r on(
                        r.permission_id = rp.permission_id
                    )
                    group by rp.role_id
                    ) as per
                    on (per.role_id = idres.role_id or per.role_id = any(idres.ext_roles))   
               group by org_id,org_type_id,identity_id,name,email,phone, top_msp_id)
               select *,(select level from "Organization" where org_id = ${orgId}) from perm_res
			   
        `
                const val = await this.readerDataSource.execute(query);
                /**
                 * Post-processing to filter system permissions based on organization's hierarchical level.
                 * 
                 * When the organization's hierarchical level is greater than 2, exclude all billing and ticket-related permissions.
                 * Billing and ticket permissions are identified by patterns: '1:billing', '2:billing', '3:billing', '4:billing', '1:ticket', '2:ticket', '3:ticket', '4:ticket'.
                 * 
                 * This filtering logic ensures that organizations at higher hierarchical levels do not have access to 
                 * billing and ticket-related permissions, regardless of the user's individual permissions.
                 */
                if (val && val[0] && val[0].level > 2) {
                    // Filter out billing and ticket permissions from systemPermission array
                    val[0].systemPermission = this.filterSystemPermission(val[0].systemPermission);
                }
                resolve(val);
            } catch (e) {
                console.error(e);
                resolve([]);
            } finally {
                this.identityFunctionCache.delete(cacheKey);
            }
        });

        this.identityFunctionCache.set(cacheKey, promise);
        return promise;
    }
    private filterSystemPermission = (permission: string[]) => {
        return permission.filter(
            (perm: string) => ![
                '1:billing', '2:billing', '3:billing', '4:billing',
                '1:ticket', '2:ticket', '3:ticket', '4:ticket',
                '1:firmware', '2:firmware', '3:firmware', '4:firmware',
                '4:schedule', '3:schedule',
            ].includes(perm)
        );
    }
    /**
     * Retrieves the administrative context for a given organization.
     *
     * This function queries the database to fetch the top MSP ID, level,
     * organization type ID, and system permissions associated with the admin role
     * for the specified organization ID.
     *
     * @param orgId - The ID of the organization to retrieve the admin context for.
     * @returns A promise that resolves with an object containing the top MSP ID,
     *          level, organization type ID, and an array of system permissions.
     */
    getAdminContext = async (orgId: number) => {
        const cacheKey = `${orgId}`;
        if (this.identityFunctionCache.has(cacheKey)) {
            return this.identityFunctionCache.get(cacheKey);
        }
        const promise = new Promise<any>(async(resolve, reject) => {
            try {
                let query = `with org as (
                select top_msp_id, level,org_type_id  from "Organization"
                where org_id = $1 and is_active = true
                ),enriched_org as (
                select role.role_id as admin_role_id,org.* from "Role" role
                    join org on (role.org_type_id = org.org_type_id)
                    where 'admin' = any(tags) order by role_id asc limit 1
                )
                select top_msp_id as "topMspId", level,org_type_id as "orgTypeId",
                (select array_agg(name)as "systemPermission" from public."Permission" per inner join (select * from public."RolePermission" where role_id = admin_role_id) rol on rol.permission_id = per.permission_id) as "systemPermission" from enriched_org
                `
                const val = await this.readerDataSource.execute(query,[orgId]);
                
                if (val && val[0] && val[0].level > 2) {
                    // Filter out billing and ticket permissions from systemPermission array
                    val[0].systemPermission = this.filterSystemPermission(val[0].systemPermission);
                }
                resolve(val);
            } catch (e) {
                console.error(e)
                resolve([]);
            } finally {
                this.identityFunctionCache.delete(cacheKey);
            }
        })
        this.identityFunctionCache.set(cacheKey, promise);
        return promise;
    }

    /**
     * Retrieves the permission ID for a session based on allowed parent organizations.
     *
     * @param sessionId - The session ID.
     * @param allowedParents - An array of allowed parent organization IDs.
     * @returns A promise that resolves with the permission ID or undefined if not found.
     */
    getPermissionId = async (sessionId: number | undefined, allowedParents: number[] = []): Promise<number | void> => {
        try {
            if (!allowedParents.length || !sessionId) {
                return
            }
            const res = await this.orgCache.get(sessionId)
            if (!res) {
                return
            }
            return (res.parentPath || []).reverse().find((orgId: number) => allowedParents.includes(orgId));
        } catch (e) {
            console.error(e)
            return
        }
    }
    /**
     * Retrieves the venues associated with a specific organization and identity.
     *
     * @param orgId - The organization ID.
     * @param identityId - The identity ID of the user.
     * @param sessionId - The session ID.
     * @returns A promise that resolves with an array of venues and their permissions.
     */
    getVenues = async (orgId: number, identityId: string) => {
        const cacheKey = `${orgId}:${identityId}`;
        if (this.identityFunctionCache.has(cacheKey)) {
            return this.identityFunctionCache.get(cacheKey);
        }
        const promise = new Promise<any>(async (resolve, reject) => {
        try {
            const res = await this.readerDataSource.execute(`
            select 
                jsonb_agg(jsonb_build_object('venueId',venue_id, 'permissions',permissions)) as venues
                from "IdentitywithOrgVenue" where org_id = $1 and identity_id = $2
            `, [orgId, identityId])
            resolve(res?.length ? res[0].venues || [] : [])
        } catch (err) {
            console.error(err)
            resolve([])
        } finally {
            this.identityFunctionCache.delete(cacheKey);
        } 
    })
    this.identityFunctionCache.set(cacheKey, promise);
    return promise;
}
}
