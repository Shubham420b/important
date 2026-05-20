import {BindingScope, ContextTags, inject, injectable} from '@loopback/core';
import {CacheBindings} from '../keys';
import {InfraType} from '../../../models';
import {util} from '../../util/decorators';
import {UtilBindings} from '../../util/keys';
import {RetryUtil} from '../../util';
import {CATEGORY_ALL, CATEGORY_AP, CATEGORY_SWITCH, CUSTOM_MODEL} from '../../../constants/string';
import PromisePool from '@supercharge/promise-pool';
import { InfraDbDataSource } from '../../../datasources';

/**
 * Cache for infra model data
 */
@injectable({tags: {[ContextTags.KEY]: CacheBindings.INFRA_MODEL_CACHE}, scope: BindingScope.SINGLETON})
export class InfraModelCache {
    item: InfraType[];
    private isCacheInitialized: boolean = false;
    private cacheLoadLock: Promise<boolean> | null = null;

    constructor(
        @inject(UtilBindings.RETRY_UTIL) private retryUtil: RetryUtil,
        @inject('datasources.infra_db') public infraDataSource: InfraDbDataSource,
    ) {
        this.item = []
    }


    @util.LoadDataIfNotPresent
    async getInfraTypes(category: string): Promise<number[]> {
        switch (category) {
            case CATEGORY_SWITCH:
                return this.item.filter((it: InfraType) => it.infraCategory == 2).map((it: InfraType) => it.infraTypeId!);
            case CATEGORY_AP:
                return this.item.filter((it: InfraType) => it.infraCategory == 1).map((it: InfraType) => it.infraTypeId!);
            case CATEGORY_ALL:
                return this.item.map((it: InfraType) => it.infraTypeId!);
            case CUSTOM_MODEL:
                return this.item.filter((it: InfraType) => it.customModel).map((it: InfraType) => it.infraTypeId!);
            default:
                return []
        }
    }
    @util.LoadDataIfNotPresent
    async get(infraTypeId: number, forceRefresh: boolean = true): Promise<InfraType | undefined> {
        try {
            if (!infraTypeId || typeof infraTypeId != 'number') {
                return undefined
            }
            const value: InfraType | undefined = this.item.find((it: InfraType) => it.infraTypeId == infraTypeId)
            if (value) {
                return value
            }
            if (forceRefresh) {
                this.isCacheInitialized = false;
                return this.get(infraTypeId, false);
            }
            return undefined;
        } catch (e) {
            console.error(`get: [${infraTypeId}] Error`, e);
            return undefined
        }
    }

    @util.LoadDataIfNotPresent
    async getCategory(infraTypeId: number): Promise<string | undefined> {
        try {
            if (!infraTypeId || typeof infraTypeId != 'number') {
                return undefined
            }
            const infraModel = await this.get(infraTypeId);
            if (!infraModel) {
                return undefined;
            }
            switch (infraModel.infraCategory) {
                case 1:
                    return CATEGORY_AP;
                case 2:
                    return CATEGORY_SWITCH;
                default:
                    return undefined;
            }
        } catch (e) {
            console.error(`getCategory: [${infraTypeId}] Error`, e);
            return undefined
        }
    }

    @util.LoadDataIfNotPresent
    async getArray(data: number[]): Promise<(InfraType | undefined)[]> {
        if (!data || !(Array.isArray(data) && data.length)) {
            return []
        }
        const {results, errors} = await PromisePool.withConcurrency(Math.min(20, data.length))
            .for(data)
            .process(async (infraTypeId: number) => {
                return await this.get(infraTypeId);
            })
        return results.filter((item: any) => item != undefined)
    }

    @util.LoadDataIfNotPresent
    async listAll(): Promise<InfraType[]> {
        return this.item;
    }
    @util.LoadDataIfNotPresent
    async getModelFromTipDeviceType(tipDeviceType: string, forceRefresh: boolean = true): Promise<InfraType & {category: string | undefined} | undefined> {
        try {
            if (!tipDeviceType || typeof tipDeviceType != 'string') {
                return undefined
            }
            const infraModel:InfraType | undefined = this.item.find((it: InfraType) => it.tipDeviceType == tipDeviceType);
            if(infraModel){
                return {...infraModel,category:infraModel?.infraCategory == 1 ? CATEGORY_AP : infraModel?.infraCategory == 2 ? CATEGORY_SWITCH : undefined} as InfraType & {category: string | undefined};
            }
            if (forceRefresh) {
                this.isCacheInitialized = false;
                return this.getModelFromTipDeviceType(tipDeviceType, false);
            }
            return undefined;

        } catch (e) {
            console.error(`getModelFromTipDeviceType: [${tipDeviceType}]Error: `,e)
            return undefined
        }
    }
    async reset() {
        this.item = [];
        this.isCacheInitialized = false;
        return this.initializeCache();
    }
    private async initializeCache(): Promise<boolean> {
        // If we already have a pending load, return that promise
        if (this.cacheLoadLock) {
            return this.cacheLoadLock;
        }

        // Create a new promise for this load
        this.cacheLoadLock = new Promise(async (resolve, reject) => {
            try {
                const res = await this.retryUtil.retry(
                    () => this.infraDataSource.execute(`
                            select 
                                infra_type_id as "infraTypeId",
                                infra_type as "infraType",
                                infra_category as "infraCategory",
                                tip_device_type as "tipDeviceType",
                                custom_model as "customModel",
                                "LAN", images, ports, uplink, "USB", bands, type, thumbnail, color
                            from "InfraType"`),
                    {invokeErrorMode: 'throw', tag: 'InfraModelCache', maxRetry: 3, waitingPeriodMS: [2000, 4000, 6000]});

                if (res.length) {
                    console.log(`initializeCache: ${res.length} infra types fetched`);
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
