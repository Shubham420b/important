import { BindingScope, ContextTags, inject, injectable } from '@loopback/core';
import { DbDataSource } from '../../../datasources';
import { CacheBindings } from '../keys';
import { BaseLogger } from '../../../logging/base-logger';

/**
 * Cache service for infrastructure inventory data
 */
@injectable({ tags: { [ContextTags.KEY]: CacheBindings.INFRA_INVENTORY_CACHE }, scope: BindingScope.SINGLETON })
export class InfraInventoryCache extends BaseLogger {
    private cacheLoadLock: Map<string, Promise<boolean>> = new Map();
    constructor(
        @inject('datasources.db') private dataSource: DbDataSource,
    ) {
        super({method: 'get',identifier: 'InfraInventoryCache'})
    }



   
    get(orgId: number, type: string): Promise<any> {
        const key = `${orgId}-${type}`;
        if (this.cacheLoadLock.has(key)) {
            this.debug(`Found existing promise for ${key}, returning cached promise`)
            return this.cacheLoadLock.get(key)!;
        }
        const promise = new Promise<any>(async (resolve, _) => {
            try {
                let query = ''
                if (!orgId || !type) {
                    resolve({});
                    return;
                }

                        switch(type){
                            case 'Type':
                                query = `        
                                 with cte as 
                                ( 
                                    select type, infra_category as "infraCategory", count(infra_item_id)::integer
                                    from "Infrastructure" infra
                                    join (select array_append(children, ${orgId}) as children from "Organization" where org_id = ${orgId} and is_active = true) org_list on (infra.org_id = any(org_list.children))
                                    where is_active = true AND mac_address is not null
                                    group by type, infra_category
                                )
                                select * from cte order by "infraCategory" asc, count desc, lower(type) asc;
                                `
                                break;
                            case 'Model':
                                query = `
                                    with cte as 
                                    ( 
                                        select infra.infra_type_id as "infraTypeId", infra.infra_type as "infraType", infra.infra_category as "infraCategory", count(infra_item_id)::integer, infra_type.color
                                        from "Infrastructure" infra
                                        join (select array_append(children, ${orgId}) as children from "Organization" where org_id = ${orgId} and is_active = true) org_list on (infra.org_id = any(org_list.children))
                                        left join (select infra_type_id, color from "InfraType") infra_type on (infra.infra_type_id = infra_type.infra_type_id)
                                        where infra.is_active = true AND mac_address is not null
                                        group by infra.infra_type_id, infra.infra_type, infra.infra_category, infra_type.color
                                    )
                                    select * from cte order by "infraCategory" asc, count desc, lower("infraType") asc;
                                    `   
                                break;
                                default:
                                    resolve(null);
                                    return;
                        }
                    
                        let totalCount = 0;
                        const infraList = await this.dataSource.execute(query)
                        if(infraList.length){
                            totalCount = infraList.reduce((acc: number, it: any) => acc + it.count, 0);
                        }
            
                        resolve({
                            totalCount,
                            infraList
                        })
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