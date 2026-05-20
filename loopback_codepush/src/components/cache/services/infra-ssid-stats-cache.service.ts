import { BindingScope, ContextTags, inject, injectable } from '@loopback/core';
import { DbDataSource } from '../../../datasources';
import { CacheBindings } from '../keys';
import { BaseLogger } from '../../../logging/base-logger';

/**
 * Cache service for infrastructure SSID statistics data
 */
@injectable({ tags: { [ContextTags.KEY]: CacheBindings.INFRA_SSID_STATS_CACHE }, scope: BindingScope.SINGLETON })
export class InfraSSIDStatsCache extends BaseLogger {
    private cacheLoadLock: Map<string, Promise<boolean>> = new Map();
    constructor(
        @inject('datasources.db') private dataSource: DbDataSource,
    ) {
        super({method: 'get',identifier: 'InfraSSIDStatsCache'})
    }

    

        /**
         * Returns the latest infra ssid statistics for the given mac address and org id.
         * If the data is already being loaded, it will return the existing promise.
         * @param macAddress - The mac address of the infrastructure.
         * @param orgId - The org id of the infrastructure.
         * @returns A promise that resolves to an array of objects with the following properties:
         * - band: The band of the ssid (2.4 or 5).
         * - timestamp: The timestamp of the latest data.
         * - rxBytes: The total number of bytes received.
         * - rxPackets: The total number of packets received.
         * - rxDropped: The total number of packets dropped.
         * - rxError: The total number of packets with errors.
         * - txBytes: The total number of bytes transmitted.
         * - txPackets: The total number of packets transmitted.
         * - txDropped: The total number of packets dropped.
         * - txError: The total number of packets with errors.
         * - txFailed: The total number of packets that failed to transmit.
         * - txRetries: The total number of packets that were retried.
         */
    get(macAddress: string, orgId: number): Promise<any> {
        const key = `${macAddress}-${orgId}`;
        if (this.cacheLoadLock.has(key)) {
            this.debug(`get: Found existing promise for ${key}, returning cached promise`)
            return this.cacheLoadLock.get(key)!;
        }

        const promise = new Promise<any>(async (resolve, _) => {
            try {
                if (!macAddress || !orgId) {
                    resolve([]);
                    return;
                }

                const query = `
                    with ts as (
                        select max(timestamp) as timestamp from infra_ssid_stats_history where mac_address = '${macAddress}' and org_id = ${orgId}
                    )
                    select 
                        band,
                        max(timestamp) as timestamp,
                        sum(delta_rx)::bigint as "rxBytes",
                        sum(rx_packets)::bigint as "rxPackets",
                        sum(rx_dropped)::bigint as "rxDropped",
                        sum(rx_error)::bigint as "rxError",
                        sum(delta_tx)::bigint as "txBytes",
                        sum(tx_packets)::bigint as "txPackets",
                        sum(tx_dropped)::bigint as "txDropped",
                        sum(tx_error)::bigint as "txError",
                        sum(tx_failed)::bigint as "txFailed",
                        sum(tx_retries)::bigint as "txRetries"
                        
                    from infra_ssid_stats_history
                    where timestamp = (select timestamp from ts) and mac_address = '${macAddress}' and org_id = ${orgId}
                    group by band
                `;

                const res = await this.dataSource.execute(query);
                resolve(res);
            } catch (e) {
                this.error(`${key} Error:`, e)
                resolve([]);
            }
        });

        this.cacheLoadLock.set(key, promise);
        promise.finally(() => {
            this.cacheLoadLock.delete(key);
        });
        return promise;
    }
} 