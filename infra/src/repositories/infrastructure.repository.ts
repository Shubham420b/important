
import {bind, BindingScope, Getter, inject} from '@loopback/core';
import {BelongsToAccessor, DefaultCrudRepository, repository, HasOneRepositoryFactory, HasManyThroughRepositoryFactory} from '@loopback/repository';
import {DbDataSource} from '../datasources';
import {Infrastructure, InfrastructureRelations, InfraType, Organization, Venue, Source} from '../models';
import {InfraTypeRepository} from './infra-type.repository';
import {OrganizationRepository} from './organization.repository';
import {VenueRepository} from './venue.repository';
import {InheritRepository} from './inherit.repository';
import {NetworkRepository} from './network.repository';
import {InfraNetworkRepository} from './infra-network.repository';
import {SourceRepository} from './source.repository';
import {Network} from '../models/network';
import {Inherit} from '../models/inherit';
import {InfraNetwork} from '../models/infra-network';

@bind({scope: BindingScope.SINGLETON})
export class InfrastructureRepository extends DefaultCrudRepository<
    Infrastructure,
    typeof Infrastructure.prototype.infraItemId,
    InfrastructureRelations
> {

    public readonly infraType: BelongsToAccessor<InfraType, typeof Infrastructure.prototype.infraItemId>;

    public readonly containsInfrastructures: BelongsToAccessor<Organization, typeof Infrastructure.prototype.infraItemId>;

    public readonly belongsToVenue: BelongsToAccessor<Venue, typeof Infrastructure.prototype.infraItemId>;

    public readonly hasInfraNetworks: HasManyThroughRepositoryFactory<Network, typeof Network.prototype.networkId, InfraNetwork, typeof Infrastructure.prototype.infraItemId>;

    public readonly inherits: HasOneRepositoryFactory<Inherit, typeof Infrastructure.prototype.infraItemId>;

    public readonly hasSource: BelongsToAccessor<Source, typeof Infrastructure.prototype.infraItemId>;

    constructor(
        @inject('datasources.db') dataSource: DbDataSource,
        @repository.getter('InfraTypeRepository') protected infraTypeRepositoryGetter: Getter<InfraTypeRepository>,
        @repository.getter('OrganizationRepository') protected organizationRepositoryGetter: Getter<OrganizationRepository>,
        @repository.getter('VenueRepository') protected venueRepositoryGetter: Getter<VenueRepository>,
        @repository.getter('InheritRepository') protected inheritRepositoryGetter: Getter<InheritRepository>,
        @repository.getter('NetworkRepository') protected networkRepositoryGetter: Getter<NetworkRepository>,
        @repository.getter('InfraNetworkRepository') protected infraNetworkRepositoryGetter: Getter<InfraNetworkRepository>,
        @repository.getter('SourceRepository') protected sourceRepositoryGetter: Getter<SourceRepository>,

    ) {
        super(Infrastructure, dataSource);

        this.hasSource = this.createBelongsToAccessorFor('hasSource', sourceRepositoryGetter,);
        this.registerInclusionResolver('hasSource', this.hasSource.inclusionResolver);


        this.inherits = this.createHasOneRepositoryFactoryFor('inherits', inheritRepositoryGetter);
        this.registerInclusionResolver('inherits', this.inherits.inclusionResolver);
        this.containsInfrastructures = this.createBelongsToAccessorFor('containsInfrastructures', organizationRepositoryGetter,);
        this.registerInclusionResolver('containsInfrastructures', this.containsInfrastructures.inclusionResolver);
        this.belongsToVenue = this.createBelongsToAccessorFor('belongsToVenue', venueRepositoryGetter,);
        this.registerInclusionResolver('belongsToVenue', this.belongsToVenue.inclusionResolver);
        this.infraType = this.createBelongsToAccessorFor('infraType', infraTypeRepositoryGetter,);
        this.registerInclusionResolver('infraType', this.infraType.inclusionResolver);
        this.hasInfraNetworks = this.createHasManyThroughRepositoryFactoryFor('hasInfraNetworks', networkRepositoryGetter, infraNetworkRepositoryGetter);
        this.registerInclusionResolver('hasNetworks', this.hasInfraNetworks.inclusionResolver);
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
