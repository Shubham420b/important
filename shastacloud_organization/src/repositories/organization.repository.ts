import {bind, BindingScope, inject} from '@loopback/core';
import {DefaultCrudRepository} from '@loopback/repository';
import {DbDataSource, ReaderDbDataSource} from '../datasources';
import {Organization, OrganizationRelations} from '../models';
/***
 * 
 * Repository class for Organization
 * @file organization.repository.ts
 * @description Define Organization Repository class to Connect to db.
 * @author Ajay Kumawat
 * @since 24 Jun 2022
 */
@bind({scope: BindingScope.SINGLETON})
export class OrganizationRepository extends DefaultCrudRepository<
  Organization,
  typeof Organization.prototype.orgId,
  OrganizationRelations
> {
  constructor(
    @inject('datasources.db') dataSource: DbDataSource,
  ) {
    super(Organization, dataSource);
  }
}
@bind({scope: BindingScope.SINGLETON})
export class ReaderOrganizationRepository extends DefaultCrudRepository<
  Organization,
  typeof Organization.prototype.orgId,
  OrganizationRelations
> {
  constructor(
    @inject('datasources.reader_db') dataSource: ReaderDbDataSource,
  ) {
    super(Organization, dataSource);
  }
}

