import { InvocationContext, Next } from '@loopback/core';
import { AuthenticationBindings } from '@loopback/authentication';
import { CacheBindings, OrgCache } from '../components/cache';
import { BaseLogger } from '../logging';

const logger = new BaseLogger({ identifier: 'warehousePermissionInterceptor' });

/**
 * Interceptor factory that enforces Virtual Warehouse (VWH) org restrictions for users
 * who hold `4:warehouse` permission but lack the standard org-level resource permission.
 *
 * ## Permission flow
 * 1. If the current user has `opts.orgPermission` (e.g. `4:infra`) → full access, no VWH
 *    check is performed. The interceptor passes through immediately.
 * 2. If the user has `4:warehouse` but NOT `opts.orgPermission` → the target org is looked
 *    up via `OrgCache`. Access is granted only when `orgTypeId` equals
 *    `CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID`; otherwise a 403 is thrown.
 * 3. If the user has neither permission → 403 is thrown immediately.
 *
 * ## orgId resolution (in priority order)
 * - **Query param endpoints** (`orgIdArgIndex` set): reads `ctx.args[orgIdArgIndex]` directly.
 *   `ctx.args` order is determined by **method parameter declaration order**, not the
 *   client's HTTP query string order — LoopBack resolves named query params to positional
 *   args by name via `@param`, so client-side ordering is irrelevant. Set `orgIdArgIndex`
 *   to the zero-based position of the `orgId` parameter in the method signature and keep
 *   `orgId` as the first param by convention to make this predictable.
 * - **Create endpoints** (body contains `orgId`): reads `ctx.args[0].orgId` from the body.
 * - **Update / Delete endpoints** (id-based): reads `orgId` from `cache.infraObj` bound
 *   by `infraCacheInterceptor`. Always chain `infraCacheInterceptor` before this one on
 *   those endpoints.
 *
 * ## Reusability
 * The `orgPermission` option makes this interceptor reusable across different resource
 * types. Pass the standard manage permission for the resource being protected:
 *
 * @param opts.orgPermission - The org-level manage permission that grants unrestricted
 *   access (bypasses the VWH check). Typically `PERMISSION.<RESOURCE>.MANAGE`.
 * @param opts.orgIdArgIndex - Zero-based index of the `orgId` parameter in the method
 *   signature. Use this for query-param endpoints where `orgId` is not in the request body.
 *   By convention, declare `orgId` as the first method parameter so this is always `0`.
 *
 * @example
 * // Query param endpoint — orgId is first declared param (ctx.args[0])
 * @intercept(warehousePermissionInterceptor({ orgPermission: PERMISSION.INFRA.MANAGE, orgIdArgIndex: 0 }))
 * async import(@param orgId: number, @param uuid: string, ...) { ... }
 *
 * @example
 * // Create endpoint — orgId comes from the request body
 * @intercept(warehousePermissionInterceptor({ orgPermission: PERMISSION.INFRA.MANAGE }))
 * async create(@requestBody() body: any) { ... }
 *
 * @example
 * // Delete endpoint — orgId comes from infraCacheInterceptor
 * @intercept(infraCacheInterceptor())
 * @intercept(warehousePermissionInterceptor({ orgPermission: PERMISSION.INFRA.MANAGE }))
 * async deleteById(@param(...) id: number) { ... }
 */
export function warehousePermissionInterceptor(opts: { orgPermission: string; orgIdArgIndex?: number }) {
    return async (ctx: InvocationContext, next: Next) => {
        const currentUser = await ctx.get<any>(AuthenticationBindings.CURRENT_USER, {optional: true});
        const prefix = `${currentUser?.os || 'os'} ${currentUser?.browser || 'browser'} ${currentUser?.method || ''} ${currentUser?.url || ''} -- ${currentUser?.tokenType || ''} user:${currentUser?.identityId || 'unknown'}`;

        if (!currentUser) return next();

        const systemPermission: string[] = currentUser.systemPermission || [];

        // Users with the org-level permission can operate on any org
        if (systemPermission.includes(opts.orgPermission)) {
            logger.debugWithPrefix(prefix, `has ${opts.orgPermission}, skipping VWH check`);
            return next();
        }

        // Warehouse manage permission — restrict to VWH orgs only
        if (!systemPermission.includes(PERMISSION.WAREHOUSE.MANAGE)) {
            logger.errorWithPrefix(prefix, `missing both ${opts.orgPermission} and ${PERMISSION.WAREHOUSE.MANAGE}`);
            throw {statusCode: 403, message: ErrorMessage.NOT_AUTHORIZED, code: ErrorCode.NOT_AUTHORIZED + ErrorCode.AUTH0_OFFSET};
        }

        // Determine orgId: explicit arg index, request body (create), or cached infra (update/delete)
        let orgId: number | undefined;
        if (opts.orgIdArgIndex !== undefined) {
            orgId = ctx.args[opts.orgIdArgIndex] as number;
        } else {
            const body = ctx.args[0];
            if (body && typeof body === 'object' && !Array.isArray(body) && body.orgId) {
                orgId = body.orgId;
            } else {
                try {
                    const infra = ctx.getSync<any>('cache.infraObj');
                    orgId = infra?.orgId;
                } catch (_e) {
                    orgId = undefined;
                }
            }
        }

        logger.debugWithPrefix(prefix, `checking orgId=${orgId}`);

        if (!orgId) {
            logger.errorWithPrefix(prefix, `orgId not found`);
            throw {statusCode: 403, message: ErrorMessage.NOT_AUTHORIZED, code: ErrorCode.NOT_AUTHORIZED + ErrorCode.AUTH0_OFFSET};
        }

        const orgCache = await ctx.get<OrgCache>(CacheBindings.ORG_CACHE);
        const org = await orgCache.get(orgId);
        if (!org || org.orgTypeId !== CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID) {
            logger.errorWithPrefix(prefix, `org ${orgId} (typeId=${org?.orgTypeId}) is not a VWH org`);
            throw {statusCode: 403, message: ErrorMessage.NOT_AUTHORIZED, code: ErrorCode.NOT_AUTHORIZED + ErrorCode.AUTH0_OFFSET};
        }

        logger.debugWithPrefix(prefix, `VWH check passed for orgId=${orgId}`);
        return next();
    };
}
