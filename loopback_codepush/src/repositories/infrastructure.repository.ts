import {
    bind,
    Getter,
    inject,
    BindingScope
} from '@loopback/core';

import {
    BelongsToAccessor,
    DefaultCrudRepository,
    Filter,
    Options,
    repository
} from '@loopback/repository';

import {
    DbDataSource,
    DbDataSourceMaster
} from '../datasources';

import {
    Infrastructure,
    InfrastructureRelations,
    Organization
} from '../models';

import {
    OrganizationRepository
} from './organization.repository';
import { LoggerMixin } from '../logging';

@bind({ scope: BindingScope.SINGLETON })
export class InfrastructureRepository extends LoggerMixin(
    DefaultCrudRepository<
    Infrastructure,
    typeof Infrastructure.prototype.infraItemId,
    InfrastructureRelations
>, { method: 'get', identifier: 'InfrastructureRepository' }) {
    private cacheLoadLock: Map<string, Promise<Infrastructure | null>> = new Map();

    public readonly containsInfrastructures: BelongsToAccessor<Organization, typeof Infrastructure.prototype.infraItemId>;
    constructor(
        @inject('datasources.db') dataSource: DbDataSource,
        @repository.getter('OrganizationRepository') protected organizationRepositoryGetter: Getter<OrganizationRepository>,
    ) {
        super(Infrastructure, dataSource);
        this.containsInfrastructures = this.createBelongsToAccessorFor('containsInfrastructures', organizationRepositoryGetter,);
        this.registerInclusionResolver('containsInfrastructures', this.containsInfrastructures.inclusionResolver);
    }
    async findOne(filter?: Filter<Infrastructure> | undefined, options?: Options): Promise<Infrastructure | null> {
        const key = JSON.stringify(filter);
        if (this.cacheLoadLock.has(key)) {
            this.debug(`Found existing promise for ${key}, returning cached promise`)
            return this.cacheLoadLock.get(key)!
        }
        const promise = super.findOne(filter, options);
        this.cacheLoadLock.set(key, promise);
        promise.finally(() => {
            this.cacheLoadLock.delete(key);
        });
        return promise
    }
}

@bind({ scope: BindingScope.SINGLETON })
export class InfrastructureMasterDBRepository extends DefaultCrudRepository<
    Infrastructure,
    typeof Infrastructure.prototype.infraItemId,
    InfrastructureRelations
> {

    public readonly containsInfrastructures: BelongsToAccessor<Organization, typeof Infrastructure.prototype.infraItemId>;
    constructor(
        @inject('datasources.db_master') MasterDataSource: DbDataSourceMaster,
        @repository.getter('OrganizationRepository') protected organizationRepositoryGetter: Getter<OrganizationRepository>,
    ) {
        super(Infrastructure, MasterDataSource);
        this.containsInfrastructures = this.createBelongsToAccessorFor('containsInfrastructures', organizationRepositoryGetter,);
        this.registerInclusionResolver('containsInfrastructures', this.containsInfrastructures.inclusionResolver);
    }
    async create(entity: Infrastructure, options?: object): Promise<Infrastructure> {
        this.transformEmptyStringsToNull(entity);
        return super.create(entity, options);
    }
    async updateById(
        id: typeof Infrastructure.prototype.infraItemId,
        data: Partial<Infrastructure>,
        options?: object,
    ): Promise<void> {
        this.transformEmptyStringsToNull(data);
        return super.updateById(id, data, options);
    }

    private transformEmptyStringsToNull(data: Partial<Infrastructure>) {
        // Loop through properties or specifically list them
        for (const key in data) {
            if (key == 'assetTag' || key == 'serialNumber' || key == 'macAddress') {
                if (Object.prototype.hasOwnProperty.call(data, key)) {
                    const value = (data as any)[key];
                    if (typeof value === 'string' && value === '') {
                        (data as any)[key] = null;
                    }
                }
            }
        }
    }
}