
import {bind, BindingScope, Getter, inject} from '@loopback/core';
import {DefaultCrudRepository, HasManyRepositoryFactory, repository} from '@loopback/repository';
import {DbDataSource} from '../datasources';
import {Infrastructure, Organization, OrganizationRelations, Venue} from '../models';
import {InfrastructureRepository} from './infrastructure.repository';
import {NetworkRepository} from './network.repository';
import {VenueRepository} from './venue.repository';
import {ProfileRepository} from './profile.repository';
import {Network} from '../models/network';
import {Profile} from '../models/profile';

@bind({scope: BindingScope.SINGLETON})
export class OrganizationRepository extends DefaultCrudRepository<
  Organization,
  typeof Organization.prototype.orgId,
  OrganizationRelations
> {

  public readonly hasNetworks: HasManyRepositoryFactory<Network, typeof Organization.prototype.orgId>;

  public readonly hasVenues: HasManyRepositoryFactory<Venue, typeof Organization.prototype.orgId>;

  public readonly manyInfrastructures: HasManyRepositoryFactory<Infrastructure, typeof Organization.prototype.orgId>;

  public readonly hasManyProfiles: HasManyRepositoryFactory<Profile, typeof Organization.prototype.orgId>;



  constructor(
    @inject('datasources.db') dataSource: DbDataSource,
    @repository.getter('NetworkRepository') protected networkRepositoryGetter: Getter<NetworkRepository>,
    @repository.getter('VenueRepository') protected venueRepositoryGetter: Getter<VenueRepository>,
    @repository.getter('InfrastructureRepository') protected infrastructureRepositoryGetter: Getter<InfrastructureRepository>,
    @repository.getter('ProfileRepository') protected profileRepositoryGetter: Getter<ProfileRepository>,

  ) {
    super(Organization, dataSource);
    this.hasManyProfiles = this.createHasManyRepositoryFactoryFor('hasManyProfiles', profileRepositoryGetter,);
    this.registerInclusionResolver('hasManyProfiles', this.hasManyProfiles.inclusionResolver);
    this.hasVenues = this.createHasManyRepositoryFactoryFor('hasVenues', venueRepositoryGetter,);
    this.registerInclusionResolver('hasVenues', this.hasVenues.inclusionResolver);
    this.hasNetworks = this.createHasManyRepositoryFactoryFor('hasNetworks', networkRepositoryGetter,);
    this.registerInclusionResolver('hasNetworks', this.hasNetworks.inclusionResolver);
    this.manyInfrastructures = this.createHasManyRepositoryFactoryFor('manyInfrastructures', infrastructureRepositoryGetter,);
    this.registerInclusionResolver('manyInfrastructures', this.manyInfrastructures.inclusionResolver);
  }
}

