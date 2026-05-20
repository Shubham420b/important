import { BindingScope, ContextTags, inject, injectable } from '@loopback/core';
import { CacheBindings } from '../keys';
import { ReaderDbDataSource } from '../../../datasources';
import { Role } from '../../../models';
import { util } from '../../util/decorators';
import { UtilBindings } from '../../util/keys';
import { RetryUtil } from '../../util';
const fields: string = `role_id as "roleId", role, org_type_id as "orgTypeId", description, custom, tags`;

/**
 * Cache for role data
 */
@injectable({ tags: { [ContextTags.KEY]: CacheBindings.ROLE_CACHE }, scope: BindingScope.SINGLETON })
export class RoleCache {  
    item: Role[];
    private isCacheInitialized: boolean = false;
    private cacheLoadLock: Promise<boolean> | null = null;

    constructor(
        @inject(UtilBindings.RETRY_UTIL) private retryUtil: RetryUtil,
        @inject('datasources.reader_db') private readerDataSource: ReaderDbDataSource,
    ) {
        this.item = []
    }

    /**
     * Retrieves a role from the cache by its ID.
     * If the cache is not loaded, it will fetch the data from the database.
     * 
     * @param {number} roleId - The ID of the role to retrieve.
     * @param {string[]} [without] - Optional array of properties to exclude from the result.
     * @returns {Promise<Role | void>} A promise that resolves to the role object if found, or undefined otherwise.
     */
    @util.LoadDataIfNotPresent
    async getRole(roleId: number,without:string[] = []): Promise<Role | void> {
        if (!roleId) {
            return
        }
        const _role = this.item.find((role: Role) => role.roleId == roleId)
        if (!_role) {
            return
        }
        if(without.length)
            return Util._objectWithoutProperties(_role,without)
        return _role
    }
    /**
     * Determines if a given role ID corresponds to an admin role.
     * If the cache is not loaded, it will fetch the data from the database.
     * 
     * @param {number | number[]} roleId - The ID of the role to check.
     * @returns {Promise<boolean>} A promise that resolves to true if the role is an admin, false otherwise.
     */
    @util.LoadDataIfNotPresent
    async isAdminRole(roleId: number | number[]): Promise<boolean> {
        if (!roleId) {
            return false
        }
        const _roleIds = Array.isArray(roleId) ? roleId : [roleId]
        return this.item.some((role: Role) => _roleIds.includes(role.roleId!) && role.tags?.includes('admin'))
    }
    /**
     * Determines if a given role ID corresponds to a support role.
     * If the cache is not loaded, it will fetch the data from the database.
     * 
     * @param {number | number[]} roleId - The ID of the role to check.
     * @returns {Promise<boolean>} A promise that resolves to true if the role is a support role, false otherwise.
     */
    @util.LoadDataIfNotPresent
    async isSupportRole(roleId: number | number[]): Promise<boolean> {
        if (!roleId) {
            return false
        }
        const _roleIds = Array.isArray(roleId) ? roleId : [roleId]
        return this.item.some((role: Role) => _roleIds.includes(role.roleId!) && role.tags?.includes('support'))
    }
    /**
     * Retrieves roles associated with a specific organization type ID.
     * If the cache is not loaded, it will fetch the data from the database.
     * 
     * @param {number} orgTypeId - The ID of the organization type to retrieve roles for.
     * @param {string[]} [excludeFields] - Optional array of properties to exclude from each role object.
     * @returns {Promise<Role[]>} A promise that resolves to an array of role objects, possibly excluding specified properties.
     */
    @util.LoadDataIfNotPresent
    async getRolesByOrg(orgTypeId: number, options: { excludeFields?: string[], tag?: string } = { excludeFields: [] }): Promise<Role[]> {
        if (!orgTypeId) {
            return []
        }
        const { excludeFields, tag } = options;
        const _roles = this.item.filter((role: Role) => role.orgTypeId == orgTypeId && (!tag || role.tags?.includes(tag)))
        if(excludeFields?.length)
            return _roles.map((role:Role) => Util._objectWithoutProperties(role,excludeFields))
        return _roles
    }
    /**
     * Retrieves the names of roles associated with the provided role IDs.
     * If the cache is not loaded, it will fetch the data from the database.
     * 
     * @param {number[]} [roleIds] - Optional array of role IDs to retrieve names for.
     * @returns {Promise<string>} A promise that resolves to a comma-separated string of role names.
     */
    @util.LoadDataIfNotPresent
    async getRoleName(roleIds: number[] = []): Promise<string> {
        return this.item.filter((it:Role) => roleIds.includes(it.roleId!)).map((it:Role) => it.role).join()
    }
    /**
     * Fetches all roles from the database and caches them in memory.
     * Ensures only one database load happens at a time.
     * @returns A promise that resolves to true if the data is successfully fetched and cached, false otherwise.
     */
    private async initializeCache(): Promise<boolean> {
        // If we already have a pending load, return that promise
        if (this.cacheLoadLock) {
            return this.cacheLoadLock;
        }

        // Create a new promise for this load
        this.cacheLoadLock = new Promise(async (resolve, reject) => {
            try {
                const res = await this.retryUtil.retry(
                    () => this.readerDataSource.execute(`select ${fields} from "Role" where custom = false and is_active = true
                        order by org_type_id asc, 
                            (case when 'admin' = any(tags) then 2 
                            when 'read_only' = any(tags) then 1
                            else 0 end) desc`), 
                    { invokeErrorMode: 'throw', tag: 'RoleCache', maxRetry: 3, waitingPeriodMS: [2000, 4000, 6000]   });

                if (res.length) {
                    console.log(`initializeCache: ${res.length} roles fetched`);
                    this.item = res;
                    this.isCacheInitialized = true;
                    resolve(true);
                } else {
                    resolve(false);
                }
            } catch (e) {
                console.error(`initializeCache: Error`, e);
                reject(e);
            } finally {
                // Clear the promise after completion
                this.cacheLoadLock = null;
            }
        });

        return this.cacheLoadLock;
    }
}