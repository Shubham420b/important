import {BindingScope, Getter, bind, inject} from '@loopback/core';
import {BelongsToAccessor, DefaultCrudRepository, HasManyRepositoryFactory} from '@loopback/repository';
import {DbDataSource} from '../datasources';
import {Organization, OrganizationRelations} from '../models';

@bind({scope: BindingScope.SINGLETON})
export class OrganizationRepository extends DefaultCrudRepository<
  Organization,
  typeof Organization.prototype.orgId,
  OrganizationRelations
> {
  public readonly organizations: HasManyRepositoryFactory<Organization, typeof Organization.prototype.orgId>;

  constructor(
    @inject('datasources.db') dataSource: DbDataSource,
  ) {
    super(Organization, dataSource);

    this.organizations = this.createHasManyRepositoryFactoryFor('subOrganizations', Getter.fromValue(this),);
    this.registerInclusionResolver('subOrganizations', this.organizations.inclusionResolver);
  }
}
