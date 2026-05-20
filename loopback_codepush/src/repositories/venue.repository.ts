import {
    bind,
    Getter,
    inject,
    BindingScope
} from '@loopback/core';

import {
  BelongsToAccessor,
  DefaultCrudRepository,
  HasManyRepositoryFactory,
  repository
} from '@loopback/repository';

import {
  DbDataSource, 
  DbDataSourceMaster
} from '../datasources';

import {
  Infrastructure,
  Organization,
  Venue,
  VenueRelations
} from '../models';

import {
  InfrastructureRepository
} from './infrastructure.repository';

import {
  OrganizationRepository
} from './organization.repository';

@bind({scope: BindingScope.SINGLETON})
export class VenueRepository extends DefaultCrudRepository<
  Venue,
  typeof Venue.prototype.venueId,
  VenueRelations
> {

  public readonly subVenues: HasManyRepositoryFactory<Venue, typeof Venue.prototype.venueId>;

  public readonly parentVenue: BelongsToAccessor<Venue, typeof Venue.prototype.venueId>;

  public readonly organization: BelongsToAccessor<Organization, typeof Venue.prototype.venueId>;

  public readonly manyInfrastructure: HasManyRepositoryFactory<Infrastructure, typeof Venue.prototype.venueId>;
  constructor(
    @inject('datasources.db') dataSource: DbDataSource,
    @repository.getter('InfrastructureRepository') protected infrastructureRepositoryGetter: Getter<InfrastructureRepository>,
  ) {
    super(Venue, dataSource);
    this.parentVenue = this.createBelongsToAccessorFor('parentVenue', Getter.fromValue(this),);
    this.registerInclusionResolver('parentVenue', this.parentVenue.inclusionResolver);
    this.subVenues = this.createHasManyRepositoryFactoryFor('subVenues', Getter.fromValue(this),);
    this.registerInclusionResolver('subVenues', this.subVenues.inclusionResolver);
    this.manyInfrastructure = this.createHasManyRepositoryFactoryFor('manyInfrastructure', infrastructureRepositoryGetter,);
    this.registerInclusionResolver('manyInfrastructure', this.manyInfrastructure.inclusionResolver);

  }
}


@bind({scope: BindingScope.SINGLETON})
export class VenueMasterDBRepository extends DefaultCrudRepository<
  Venue,
  typeof Venue.prototype.venueId,
  VenueRelations
> {

  public readonly subVenues: HasManyRepositoryFactory<Venue, typeof Venue.prototype.venueId>;

  public readonly parentVenue: BelongsToAccessor<Venue, typeof Venue.prototype.venueId>;

  
  public readonly manyInfrastructure: HasManyRepositoryFactory<Infrastructure, typeof Venue.prototype.venueId>;
  constructor(
    @inject('datasources.db_master')  MasterDataSource: DbDataSourceMaster,
    @repository.getter('InfrastructureRepository') protected infrastructureRepositoryGetter: Getter<InfrastructureRepository>,
  ) {
    super(Venue, MasterDataSource);
    this.parentVenue = this.createBelongsToAccessorFor('parentVenue', Getter.fromValue(this),);
    this.registerInclusionResolver('parentVenue', this.parentVenue.inclusionResolver);
    this.subVenues = this.createHasManyRepositoryFactoryFor('subVenues', Getter.fromValue(this),);
    this.registerInclusionResolver('subVenues', this.subVenues.inclusionResolver);
    this.manyInfrastructure = this.createHasManyRepositoryFactoryFor('manyInfrastructure', infrastructureRepositoryGetter,);
    this.registerInclusionResolver('manyInfrastructure', this.manyInfrastructure.inclusionResolver);

  }
}

