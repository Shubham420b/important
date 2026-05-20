import {inject, Getter, bind, BindingScope} from '@loopback/core';
import {DefaultCrudRepository, repository, BelongsToAccessor, HasManyRepositoryFactory, HasManyThroughRepositoryFactory} from '@loopback/repository';
import {DbDataSource, ReaderDbDataSource} from '../datasources';
import {Venue, VenueRelations, Organization, Infrastructure,} from '../models';
import {OrganizationRepository} from './organization.repository';
import {NetworkRepository} from './network.repository';
import {InfrastructureRepository} from './infrastructure.repository';
import {AttachedNetworkRepository} from './attached-network.repository';
import {Network} from '../models/network';
import {AttachedNetwork} from '../models/attached-network';
@bind({scope: BindingScope.SINGLETON})
export class VenueRepository extends DefaultCrudRepository<
  Venue,
  typeof Venue.prototype.venueId,
  VenueRelations
> {

  public readonly organization: BelongsToAccessor<Organization, typeof Venue.prototype.venueId>;

  public readonly manyInfrastructure: HasManyRepositoryFactory<Infrastructure, typeof Venue.prototype.venueId>;

  public readonly hasNetworks: HasManyThroughRepositoryFactory<Network, typeof Network.prototype.networkId, AttachedNetwork, typeof Venue.prototype.venueId>;

  constructor(
    @inject('datasources.db') dataSource: DbDataSource,
    @repository.getter('OrganizationRepository') protected organizationRepositoryGetter: Getter<OrganizationRepository>,
    @repository.getter('NetworkRepository') protected networkRepositoryGetter: Getter<NetworkRepository>,
    @repository.getter('InfrastructureRepository') protected infrastructureRepositoryGetter: Getter<InfrastructureRepository>,
    @repository.getter('AttachedNetworkRepository') protected attachedNetworkRepositoryGetter: Getter<AttachedNetworkRepository>,
  ) {
    super(Venue, dataSource);
    this.manyInfrastructure = this.createHasManyRepositoryFactoryFor('manyInfrastructure', infrastructureRepositoryGetter,);
    this.registerInclusionResolver('manyInfrastructure', this.manyInfrastructure.inclusionResolver);
    this.organization = this.createBelongsToAccessorFor('organization', organizationRepositoryGetter,);
    this.registerInclusionResolver('organization', this.organization.inclusionResolver);
    this.hasNetworks = this.createHasManyThroughRepositoryFactoryFor('hasNetworks', networkRepositoryGetter, attachedNetworkRepositoryGetter);
    this.registerInclusionResolver('hasNetworks', this.hasNetworks.inclusionResolver);

  }
}


@bind({scope: BindingScope.SINGLETON})
export class ReaderVenueRepository extends DefaultCrudRepository<
  Venue,
  typeof Venue.prototype.venueId,
  VenueRelations
> {
  constructor(
    @inject('datasources.reader_db') dataSource: ReaderDbDataSource
    ) {
    super(Venue, dataSource);
   }
}
