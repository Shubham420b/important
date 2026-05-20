import {BindingScope, ContextTags, inject, injectable} from '@loopback/core';
import {CacheBindings} from '../keys';
import {util} from '../../util/decorators';
import {UtilBindings} from '../../util/keys';
import {RetryUtil} from '../../util';
import {repository} from '@loopback/repository';
import {NetworkTypeRepository} from '../../../repositories/network-type.repository';
import {NetworkType} from '../../../models/network-type';

/**
 * Cache for infra model data
 */
@injectable({tags: {[ContextTags.KEY]: CacheBindings.NETWORK_TYPE_CACHE}, scope: BindingScope.SINGLETON})
export class NetworkTypeCache {
    item: NetworkType[];
    private isCacheInitialized: boolean = false;
    private cacheLoadLock: Promise<boolean> | null = null;

    constructor(
        @inject(UtilBindings.RETRY_UTIL) private retryUtil: RetryUtil,
        @repository(NetworkTypeRepository) private networkTypeRepository: NetworkTypeRepository,
    ) {
        this.item = []
    }
    // async _add(typeId: number) {
    //     try {
    //         if (!typeId || typeof typeId != "number") {
    //             return undefined;
    //         }
    //         const value: NetworkType | undefined = await this.typeRepository.findById(
    //             typeId
    //         );
    //         if (!value || value == undefined || value == null) {
    //             return undefined;
    //         } else {
    //             this.info(
    //                 `_add: returning from db: [${typeId}] value: ${JSON.stringify(value)}`
    //             );
    //             this.typeMap.set(typeId, value);
    //             return value;
    //         }
    //     } catch (e) {
    //         this.error(`_add: [${typeId}] Error: ${e}`);
    //         return undefined;
    //     }
    // }
    @util.LoadDataIfNotPresent
    async listAll() {
        return this.item;
    }
    @util.LoadDataIfNotPresent
    async isPassphrase(networkTypeId: number): Promise<boolean> {
        try {
            const value: NetworkType | undefined = await this.get(networkTypeId)
            if (!value) {
                console.error(`isPassphrase: [${networkTypeId}] Not found`);
                return false
            }
            return value?.networkTypeName?.toLocaleLowerCase() == 'passphrase'
        } catch (e) {
            console.error(`isPassphrase: [${networkTypeId}] Error: `,e);
            return false;
        }
    }
    @util.LoadDataIfNotPresent
    async isPublic(networkTypeId: number): Promise<boolean> {
        try {
            const value: NetworkType | undefined = await this.get(networkTypeId)
            if (!value) {
                console.error(`isPublic: [${networkTypeId}] Not found`);
                return false
            }
            return value?.networkTypeName?.toLocaleLowerCase() == 'public'
        } catch (e) {
            console.error(`isPublic: [${networkTypeId}] Error: `,e);
            return false;
        }
    }
    @util.LoadDataIfNotPresent
    async isPublicAAAMacAuth(networkTypeId: number): Promise<boolean> {
        try {
            const value: NetworkType | undefined = await this.get(networkTypeId)
            if (!value) {
                console.error(`isPublicAAAMacAuth: [${networkTypeId}] Not found`);
                return false
            }
            return value?.networkTypeName?.toLocaleLowerCase() == 'public (aaa mac auth)'
        } catch (e) {
            console.error(`isPublicAAAMacAuth: [${networkTypeId}] Error: `,e);
            return false;
        }
    }
    @util.LoadDataIfNotPresent
    async get(networkTypeId: number): Promise<NetworkType | undefined> {
        try {
            const value: NetworkType | undefined = this.item.find((item: NetworkType) => item.networkTypeId == networkTypeId)
            if (!value) {
                console.error(`get: [${networkTypeId}] Not found`);
                return undefined
            }
            return value
        } catch (e) {
            console.error(`get: [${networkTypeId}] Error: `,e);
            return undefined
        }
    }
    @util.LoadDataIfNotPresent
    async isMPSK_AAA(networkTypeId: number): Promise<boolean> {
        try {
            const value: NetworkType | undefined = await this.get(networkTypeId)
            if (!value) {
                console.error(`isMPSK_AAA: [${networkTypeId}] Not found`);
                return false
            }
            return value?.networkTypeName?.toLocaleLowerCase() == 'mpsk aaa'
        } catch (e) {
            console.error(`isMPSK_AAA: [${networkTypeId}] Error: `,e);
            return false;
        }
    }

    @util.LoadDataIfNotPresent
    async isMPSK_Service(networkTypeId: number): Promise<boolean> {
        try {
            const value: NetworkType | undefined = await this.get(networkTypeId)
            if (!value) {
                console.error(`isMPSK_Service: [${networkTypeId}] Not found`);
                return false
            }
            return value?.networkTypeName?.toLocaleLowerCase() == 'mpsk service'
        } catch (e) {
            console.error(`isMPSK_Service: [${networkTypeId}] Error: `,e);
            return false;
        }
    }

    @util.LoadDataIfNotPresent
    async isEnterprise_AAA(networkTypeId: number): Promise<boolean> {
        try {
            const value: NetworkType | undefined = await this.get(networkTypeId)
            if (!value) {
                console.error(`isEnterprise_AAA: [${networkTypeId}] Not found`);
                return false
            }
            return value?.networkTypeName?.toLocaleLowerCase() == 'enterprise aaa'
        } catch (e) {
            console.error(`isEnterprise_AAA: [${networkTypeId}] Error: `,e);
            return false;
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
                    () => this.networkTypeRepository.find(),
                    {invokeErrorMode: 'throw', tag: 'NetworkTypeCache', maxRetry: 3, waitingPeriodMS: [2000, 4000, 6000]});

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
