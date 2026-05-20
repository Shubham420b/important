import {bind, BindingScope, Getter, inject} from '@loopback/core';
import {BelongsToAccessor, DefaultCrudRepository, repository, HasOneRepositoryFactory, HasManyThroughRepositoryFactory} from '@loopback/repository';
import {DbDataSource} from '../datasources';
import {Infrastructure, InfrastructureRelations, InfraType, Organization, Venue, Inherit, InfraNetwork, Network} from '../models';
import {InfraTypeRepository} from './infra-type.repository';
import {OrganizationRepository} from './organization.repository';
import {VenueRepository} from './venue.repository';
import {InheritRepository} from './inherit.repository';
import {NetworkRepository} from './network.repository';
import {InfraNetworkRepository} from './infra-network.repository';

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

  constructor(
    @inject('datasources.db') dataSource: DbDataSource,
    @repository.getter('InfraTypeRepository') protected infraTypeRepositoryGetter: Getter<InfraTypeRepository>,
    @repository.getter('OrganizationRepository') protected organizationRepositoryGetter: Getter<OrganizationRepository>,
    @repository.getter('VenueRepository') protected venueRepositoryGetter: Getter<VenueRepository>,
    @repository.getter('InheritRepository') protected inheritRepositoryGetter: Getter<InheritRepository>,
    @repository.getter('NetworkRepository') protected networkRepositoryGetter: Getter<NetworkRepository>,
    @repository.getter('InfraNetworkRepository') protected infraNetworkRepositoryGetter: Getter<InfraNetworkRepository>,
  ) {
    super(Infrastructure, dataSource);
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
}
