import {
    bind,
  BindingScope,
  Getter,
  inject
} from '@loopback/core';

import {
  DefaultCrudRepository,
  HasManyRepositoryFactory,
  repository,
  BelongsToAccessor
} from '@loopback/repository';

import {
  TmDbDataSource,
  TmDbDataSourceMaster
} from '../datasources';

import {
  Infrastructure,
  Organization,
  OrganizationRelations,
  Venue
} from '../models';


import {
  VenueRepository
} from './venue.repository';

@bind({scope: BindingScope.SINGLETON})  
export class OrganizationRepository extends DefaultCrudRepository<
  Organization,
  typeof Organization.prototype.orgId,
  OrganizationRelations
> {
  public readonly parentOrg: BelongsToAccessor<Organization, typeof Organization.prototype.orgId>;

  public readonly organizations: HasManyRepositoryFactory<Organization, typeof Organization.prototype.orgId>;

  public readonly manyVenues: HasManyRepositoryFactory<Venue, typeof Organization.prototype.orgId>;

  constructor(
    @inject('datasources.tm_db') dataSource: TmDbDataSource, 
    @repository.getter('VenueRepository') protected venueRepositoryGetter: Getter<VenueRepository>, 
  ) {
    super(Organization, dataSource);
    this.manyVenues = this.createHasManyRepositoryFactoryFor('manyVenues', venueRepositoryGetter,);
    this.parentOrg = this.createBelongsToAccessorFor('parentOrg', Getter.fromValue(this),);
    this.organizations = this.createHasManyRepositoryFactoryFor('subOrganizations', Getter.fromValue(this),);
    
    // Register inclusion resolvers after creating relations
    // this.registerInclusionResolver('manyInfrastructures', this.manyInfrastructures.inclusionResolver);
    this.registerInclusionResolver('manyVenues', this.manyVenues.inclusionResolver);
    this.registerInclusionResolver('parentOrg', this.parentOrg.inclusionResolver);
    this.registerInclusionResolver('subOrganizations', this.organizations.inclusionResolver);
  }
}


@bind({scope: BindingScope.SINGLETON})
export class OrganizationMasterDBRepository extends DefaultCrudRepository<
  Organization,
  typeof Organization.prototype.orgId,
  OrganizationRelations
> {
  public readonly parentOrg: BelongsToAccessor<Organization, typeof Organization.prototype.orgId>;

  public readonly organizations: HasManyRepositoryFactory<Organization, typeof Organization.prototype.orgId>;

  public readonly manyVenues: HasManyRepositoryFactory<Venue, typeof Organization.prototype.orgId>;

  public readonly manyInfrastructures: HasManyRepositoryFactory<Infrastructure, typeof Organization.prototype.orgId>;
  constructor(
    @inject('datasources.tm_db_master')  MasterDataSource: TmDbDataSourceMaster,
    @repository.getter('VenueRepository') protected venueRepositoryGetter: Getter<VenueRepository>, 
  ) {
    super(Organization, MasterDataSource);
    
    // Create relations first
    // TODO: Need Infrastructure repository to properly create this relation
    // this.manyInfrastructures = this.createHasManyRepositoryFactoryFor('manyInfrastructures', infrastructureRepositoryGetter);
    this.manyVenues = this.createHasManyRepositoryFactoryFor('manyVenues', venueRepositoryGetter,);
    this.parentOrg = this.createBelongsToAccessorFor('parentOrg', Getter.fromValue(this),);
    this.organizations = this.createHasManyRepositoryFactoryFor('subOrganizations', Getter.fromValue(this),);
    
    // Register inclusion resolvers after creating relations
    // this.registerInclusionResolver('manyInfrastructures', this.manyInfrastructures.inclusionResolver);
    this.registerInclusionResolver('manyVenues', this.manyVenues.inclusionResolver);
    this.registerInclusionResolver('parentOrg', this.parentOrg.inclusionResolver);
    this.registerInclusionResolver('subOrganizations', this.organizations.inclusionResolver);
  }
}