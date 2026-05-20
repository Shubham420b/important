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
  DbDataSource,
  DbDataSourceMaster
} from '../datasources';

import {
  Infrastructure,
  Organization,
  OrganizationRelations,
  Venue
} from '../models';

import {
  InfrastructureRepository
} from './infrastructure.repository';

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

  public readonly manyInfrastructures: HasManyRepositoryFactory<Infrastructure, typeof Organization.prototype.orgId>;
  constructor(
    @inject('datasources.db') dataSource: DbDataSource, 
    @repository.getter('VenueRepository') protected venueRepositoryGetter: Getter<VenueRepository>, 
    @repository.getter('InfrastructureRepository') protected infrastructureRepositoryGetter: Getter<InfrastructureRepository>,
  ) {
    super(Organization, dataSource);
    this.manyInfrastructures = this.createHasManyRepositoryFactoryFor('manyInfrastructures', infrastructureRepositoryGetter,);
    this.registerInclusionResolver('manyInfrastructures', this.manyInfrastructures.inclusionResolver);
    this.manyVenues = this.createHasManyRepositoryFactoryFor('manyVenues', venueRepositoryGetter,);
    this.registerInclusionResolver('manyVenues', this.manyVenues.inclusionResolver);
    this.parentOrg = this.createBelongsToAccessorFor('parentOrg', Getter.fromValue(this),);
    this.registerInclusionResolver('parentOrg', this.parentOrg.inclusionResolver);
    this.organizations = this.createHasManyRepositoryFactoryFor('subOrganizations', Getter.fromValue(this),);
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
    @inject('datasources.db_master')  MasterDataSource: DbDataSourceMaster,
    @repository.getter('VenueRepository') protected venueRepositoryGetter: Getter<VenueRepository>, 
    @repository.getter('InfrastructureRepository') protected infrastructureRepositoryGetter: Getter<InfrastructureRepository>,
  ) {
    super(Organization, MasterDataSource);
    this.manyInfrastructures = this.createHasManyRepositoryFactoryFor('manyInfrastructures', infrastructureRepositoryGetter,);
    this.registerInclusionResolver('manyInfrastructures', this.manyInfrastructures.inclusionResolver);
    this.manyVenues = this.createHasManyRepositoryFactoryFor('manyVenues', venueRepositoryGetter,);
    this.registerInclusionResolver('manyVenues', this.manyVenues.inclusionResolver);
    this.parentOrg = this.createBelongsToAccessorFor('parentOrg', Getter.fromValue(this),);
    this.registerInclusionResolver('parentOrg', this.parentOrg.inclusionResolver);
    this.organizations = this.createHasManyRepositoryFactoryFor('subOrganizations', Getter.fromValue(this),);
    this.registerInclusionResolver('subOrganizations', this.organizations.inclusionResolver);
  }
}