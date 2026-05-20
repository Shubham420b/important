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
  TmDbDataSource, 
  TmDbDataSourceMaster
} from '../datasources';

import {
  Infrastructure,
  Organization,
  Venue,
  VenueRelations
} from '../models';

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
    @inject('datasources.tm_db') dataSource: TmDbDataSource,
  ) {
    super(Venue, dataSource);
    this.parentVenue = this.createBelongsToAccessorFor('parentVenue', Getter.fromValue(this),);
    this.registerInclusionResolver('parentVenue', this.parentVenue.inclusionResolver);
    this.subVenues = this.createHasManyRepositoryFactoryFor('subVenues', Getter.fromValue(this),);
    this.registerInclusionResolver('subVenues', this.subVenues.inclusionResolver);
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
    @inject('datasources.tm_db_master')  MasterDataSource: TmDbDataSourceMaster,
  ) {
    super(Venue, MasterDataSource);
    this.parentVenue = this.createBelongsToAccessorFor('parentVenue', Getter.fromValue(this),);
    this.registerInclusionResolver('parentVenue', this.parentVenue.inclusionResolver);
    this.subVenues = this.createHasManyRepositoryFactoryFor('subVenues', Getter.fromValue(this),);
    this.registerInclusionResolver('subVenues', this.subVenues.inclusionResolver);
    this.registerInclusionResolver('manyInfrastructure', this.manyInfrastructure.inclusionResolver);

  }
}

