import { InvocationContext, Next } from '@loopback/core';
import { AuthenticationBindings } from '@loopback/authentication';
import { InfrastructureRepository } from '../repositories';
import { BaseLogger } from '../logging';

const logger = new BaseLogger({ identifier: 'infraCacheInterceptor' });

/**
 * Interceptor factory that fetches an infrastructure item by ID before the controller
 * method executes and stores it in the invocation context under `cache.infraObj`.
 *
 * Downstream interceptors (e.g. `warehousePermissionInterceptor`) and controller methods
 * can retrieve the cached object via `ctx.getSync('cache.infraObj')` to avoid a second
 * database round-trip for the same record.
 *
 * If the infrastructure item is not found or the fetch fails, the interceptor does NOT
 * throw — it simply skips the bind and lets the controller handle the 404 as usual.
 *
 * @param opts.argIndex - Index of the `id` argument in `ctx.args`. Defaults to `0`.
 *   Use a non-zero value when the path `{id}` parameter is not the first argument on
 *   a particular endpoint (e.g. `@intercept(infraCacheInterceptor({ argIndex: 1 }))`).
 * @param opts.orgPermission - If provided and the current user holds this permission,
 *   the DB fetch is skipped entirely. The downstream `warehousePermissionInterceptor`
 *   will short-circuit on the same permission check, so `cache.infraObj` is never needed.
 *
 * @example
 * // id is the first path parameter (default)
 * @intercept(infraCacheInterceptor())
 * async deleteById(@param(...) id: number) { ... }
 *
 * @example
 * // Skip DB fetch for users who already have full org permission
 * @intercept(infraCacheInterceptor({ orgPermission: PERMISSION.INFRA.MANAGE }))
 * async deleteById(@param(...) id: number) { ... }
 */
export function infraCacheInterceptor(opts: { argIndex?: number; orgPermission?: string } = {}) {
    return async (ctx: InvocationContext, next: Next) => {
        const currentUser = await ctx.get<any>(AuthenticationBindings.CURRENT_USER, {optional: true});
        const prefix = `${currentUser?.os || 'os'} ${currentUser?.browser || 'browser'} ${currentUser?.method || ''} ${currentUser?.url || ''} -- ${currentUser?.tokenType || ''} user:${currentUser?.identityId || 'unknown'}`;

        const systemPermission: string[] = currentUser?.systemPermission || [];
        if (opts.orgPermission && systemPermission.includes(opts.orgPermission)) {
            logger.debugWithPrefix(prefix, `has ${opts.orgPermission}, skipping DB fetch`);
            return next();
        }

        const id = ctx.args[opts.argIndex ?? 0] as number;
        if (id) {
            try {
                const infraRepo = await ctx.get<InfrastructureRepository>('repositories.InfrastructureRepository');
                const infra = await infraRepo.findOne({
                    where: {infraItemId: id, isActive: true},
                    fields: {infraItemId: true, orgId: true} as any,
                });
                if (infra) {
                    logger.debugWithPrefix(prefix, `cached infraItemId=${id} orgId=${infra.orgId}`);
                    ctx.bind('cache.infraObj').to(infra);
                } else {
                    logger.debugWithPrefix(prefix, `infra not found for id=${id}`);
                }
            } catch (e) {
                logger.errorWithPrefix(prefix, `error fetching infra id=${id}`, e);
            }
        }
        return next();
    };
}
