import {inject, Getter, bind, BindingScope} from '@loopback/core';
import {DefaultCrudRepository, repository, BelongsToAccessor, Options, Filter} from '@loopback/repository';
import {DbDataSource} from '../datasources';
import { Organization,} from '../models';
import {OrganizationRepository} from './organization.repository';
import {ProfileTypeRepository} from './profile-type.repository';
import { ProfileType } from '../models/profile-type';
import { Profile, ProfileRelations } from '../models/profile';
import {LoggerMixin} from '../logging/base-logger';

@bind({scope: BindingScope.SINGLETON})
export class ProfileRepository extends LoggerMixin(DefaultCrudRepository<
  Profile,
  typeof Profile.prototype.profileId,
  ProfileRelations
>, { method: 'get', identifier: 'ProfileRepository' }) {
private cacheLoadLock: Map<string, Promise<Profile | null>> = new Map();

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
  async findOne(filter?: Filter<Profile> | undefined, options?: Options): Promise<Profile | null> {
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
