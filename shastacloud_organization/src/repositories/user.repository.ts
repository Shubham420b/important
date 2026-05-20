import {bind, BindingScope, inject, Getter} from '@loopback/core';
import {DefaultCrudRepository} from '@loopback/repository';
import {DbDataSource, ReaderDbDataSource} from '../datasources';
import {Identity, IdentityRelations} from '../models';
/***
 * 
 * Repository class for Identity
 * @file user.repository.ts
 * @description Define Identity Repository class to Connect to db.
 * @author Ajay Kumawat
 * @since 24 Jun 2022
 */
@bind({scope: BindingScope.SINGLETON})
export class UserRepository extends DefaultCrudRepository<
Identity,
  typeof Identity.prototype.identityId,
  IdentityRelations
> {
  constructor(
    @inject('datasources.db') dataSource: DbDataSource,
  ) {
    super(Identity, dataSource);
    }
}

@bind({scope: BindingScope.SINGLETON})
export class ReaderUserRepository extends DefaultCrudRepository<
Identity,
  typeof Identity.prototype.identityId,
  IdentityRelations
> {
  constructor(
    @inject('datasources.reader_db') dataSource: ReaderDbDataSource,
  ) {
    super(Identity, dataSource);
    }
}
