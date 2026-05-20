import {inject, Getter, bind, BindingScope} from '@loopback/core';
import {DefaultCrudRepository, repository, BelongsToAccessor} from '@loopback/repository';
import {DbDataSource} from '../datasources';
import {Profile, ProfileRelations, Organization, ProfileType} from '../models';
import {OrganizationRepository} from './organization.repository';
import {ProfileTypeRepository} from './profile-type.repository';

@bind({scope: BindingScope.SINGLETON})
export class ProfileRepository extends DefaultCrudRepository<
  Profile,
  typeof Profile.prototype.profileId,
  ProfileRelations
> {

  public readonly profileBelongsToOrganization: BelongsToAccessor<Organization, typeof Profile.prototype.profileId>;

  public readonly profileType: BelongsToAccessor<ProfileType, typeof Profile.prototype.profileId>;

  constructor(
    @inject('datasources.db') dataSource: DbDataSource, @repository.getter('OrganizationRepository') protected organizationRepositoryGetter: Getter<OrganizationRepository>, @repository.getter('ProfileTypeRepository') protected profileTypeRepositoryGetter: Getter<ProfileTypeRepository>,
  ) {
    super(Profile, dataSource);
    this.profileType = this.createBelongsToAccessorFor('profileType', profileTypeRepositoryGetter,);
    this.registerInclusionResolver('profileType', this.profileType.inclusionResolver);
    this.profileBelongsToOrganization = this.createBelongsToAccessorFor('profileBelongsToOrganization', organizationRepositoryGetter,);
    this.registerInclusionResolver('profileBelongsToOrganization', this.profileBelongsToOrganization.inclusionResolver);
  }
}
