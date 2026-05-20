import { BindingScope, ContextTags, inject, injectable } from '@loopback/core';
import { DbDataSource } from '../../../datasources';
import { CacheBindings } from '../keys';
import { BaseLogger } from '../../../logging/base-logger';

/**
 * Cache service for infrastructure statistics data
 */
@injectable({ tags: { [ContextTags.KEY]: CacheBindings.INFRA_STATS_CACHE }, scope: BindingScope.SINGLETON })
export class InfraStatsCache extends BaseLogger {
    private cacheLoadLock: Map<string, Promise<boolean>> = new Map();
    constructor(
        @inject('datasources.db') private dataSource: DbDataSource,
    ) {
        super({method: 'get',identifier: 'InfraStatsCache'})
    }



    /**
     * Fetches infrastructure statistics data. If the data is already being fetched, returns the existing promise.
     * @param orgId The organization ID
     * @param children Whether to include children organizations
     * @returns A promise that resolves to an object with the following properties:
     * - connected: The number of connected infrastructures
     * - disconnected: The number of disconnected infrastructures
     * - demo: The number of demo infrastructures
     * - pending: The number of pending infrastructures
     * - disabled: The number of disabled infrastructures
     * - total: The total number of infrastructures
     * - connectedInfraTrend: The trend of connected infrastructures (percentage increase/decrease)
     * - disconnectedInfraTrend: The trend of disconnected infrastructures (percentage increase/decrease)
     * - pendingInfraTrend: The trend of pending infrastructures (percentage increase/decrease)
     * - demoInfraTrend: The trend of demo infrastructures (percentage increase/decrease)
     */
    get(orgId: number, children: boolean): Promise<any> {
        const key = `${orgId}-${children}`;
        if (this.cacheLoadLock.has(key)) {
            this.debug(`Found existing promise for ${key}, returning cached promise`)
            return this.cacheLoadLock.get(key)!;
        }
        const promise = new Promise<any>(async (resolve, _) => {
            try {
                let query = ''
                let responseObj = {} as any
                if (!orgId) {
                    resolve({});
                    return;
                }

                if (children) {
                    query = `
        
                             with org_list as (
                            select array_append(children,${orgId}) as children from public."Organization" where org_id = ${orgId} and is_active = true
                          ),
                          curr_infra as (
                              select count(*) filter(where status = 'connected' and enabled = true)::integer as connected,
                                     count(*) filter( where status = 'disconnected' and enabled = true)::integer as disconnected,
                                     count(*) filter( where status = 'demo' and enabled = true)::integer as demo,
                                     count(*) filter( where status = 'pending' and enabled = true)::integer as pending,
                                     count(*) filter( where enabled =  false)::integer as disabled,
                                     count(*) as total
                              from public."Infrastructure" 
                              join org_list on (is_active = true and org_id = any(children))
                        ),
                        current_ts as (
                              select now() as ts, extract(minute from now()) as curr_min
                          ),
                          bounds as (
                            select
                              case when curr_min > 30 then date_trunc('hour', ts) + interval '30 minutes' - interval '1 day' else date_trunc('hour', ts) - interval '1 day' end as lower_bound,
                              case when curr_min > 30 then date_trunc('hour', ts + interval '30 minutes') - interval '1 day' else date_trunc('hour', ts) + interval '30 minutes' - interval '1 day' end as upper_bound
                            from current_ts
                          ),
                          prev_infra as(
                          select coalesce(sum(demo_infra_count), 0)::integer as prev_demo, coalesce(sum(pending_infra_count), 0)::integer as prev_pending, coalesce(sum(online_infra_count), 0)::integer as prev_connected, coalesce(sum(offline_infra_count), 0)::integer as prev_disconnected
                          from infra_trend_30_m_org 
                          join org_list on (org_id = any(children))
        
                          where bucket_30_m = (select lower_bound from bounds) )
                          SELECT
                        ci.connected,
                        ci.disconnected,
                        ci.demo,
                        ci.pending,
                        ci.disabled,
                        ci.total,
                        pi.prev_demo,
                        pi.prev_pending,
                        pi.prev_connected,
                        pi.prev_disconnected
                    FROM
                        curr_infra ci,
                        prev_infra pi;
                          
                         `
                  } else {
        
                      query = `
                      with curr_infra as( select count(*) filter(where status = 'connected' and enabled = true)::integer as connected,
                                     count(*) filter( where status = 'disconnected' and enabled = true)::integer as disconnected,
                                     count(*) filter( where status = 'demo' and enabled = true)::integer as demo,
                                     count(*) filter( where status = 'pending' and enabled = true)::integer as pending,
                                     count(*) filter( where enabled =  false)::integer as disabled,
                                     count(*) as total
                              from public."Infrastructure" 
                              where org_id= ${orgId} and is_active = true),
         
                            current_ts as (
                              select now() as ts, extract(minute from now()) as curr_min
                          ),
                          bounds as (
                            select
                              case when curr_min > 30 then date_trunc('hour', ts) + interval '30 minutes' - interval '1 day' else date_trunc('hour', ts) - interval '1 day' end as lower_bound,
                              case when curr_min > 30 then date_trunc('hour', ts + interval '30 minutes') - interval '1 day' else date_trunc('hour', ts) + interval '30 minutes' - interval '1 day' end as upper_bound
                            from current_ts
                          ),
                          prev_infra as(
                          select coalesce(sum(demo_infra_count), 0)::integer as prev_demo, coalesce(sum(pending_infra_count), 0)::integer as prev_pending, coalesce(sum(online_infra_count), 0)::integer as prev_connected, coalesce(sum(offline_infra_count), 0)::integer as prev_disconnected
                          from infra_trend_30_m_org where bucket_30_m = (select lower_bound from bounds) and org_id = ${orgId})
                          SELECT
                            ci.connected,
                            ci.disconnected,
                            ci.demo,
                            ci.pending,
                            ci.disabled,
                            ci.total,
                            pi.prev_demo,
                            pi.prev_pending,
                            pi.prev_connected,
                            pi.prev_disconnected
                        FROM
                            curr_infra ci,
                            prev_infra pi;
                                        
                                        
                      `
                  }
        
                  let result = (await this.dataSource.execute(query))[0]
                  responseObj = Util._objectWithProperties(result,['connected','disconnected','demo','pending','disabled','total'])
                  
                  let connected_trend = result.prev_connected > 0 ? ((result.connected - result.prev_connected) * 100  / result.prev_connected) : (result.connected == 0 ? 0 : 100)
                  let disconnected_trend = result.prev_disconnected > 0 ? ((result.disconnected - result.prev_disconnected) * 100  / result.prev_disconnected) : (result.disconnected == 0 ? 0 : 100)
                  let pending_trend = result.prev_pending > 0 ? ((result.pending - result.prev_pending) * 100  / result.prev_pending) : (result.pending == 0 ? 0 : 100) 
                  let demo_trend = result.prev_demo > 0 ? ((result.demo - result.prev_demo) * 100  / result.prev_demo) : (result.demo == 0 ? 0 : 100)
        
                  responseObj["connectedInfraTrend"] = connected_trend >= 100 ? 100 : (connected_trend <= -100 ? -100 : Number(connected_trend.toFixed(2)))
                  responseObj["disconnectedInfraTrend"] = disconnected_trend >= 100 ? 100 : (disconnected_trend <= -100 ? -100 : Number(disconnected_trend.toFixed(2)))
                  responseObj["pendingInfraTrend"] = pending_trend >= 100 ? 100 : (pending_trend <= -100 ? -100 : Number(pending_trend.toFixed(2)))
                  responseObj["demoInfraTrend"] = demo_trend >= 100 ? 100 : (demo_trend <= -100 ? -100 : Number(demo_trend.toFixed(2)))
        
                resolve(responseObj);
            } catch (e) {
                this.error(`${key} Error:`, e)
                resolve({});
            }
        });

        this.cacheLoadLock.set(key, promise);
        promise.finally(() => {
            this.cacheLoadLock.delete(key);
        });
        return promise;
    }
} 