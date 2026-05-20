import {bind, BindingScope, inject} from '@loopback/core';
import {DefaultCrudRepository} from '@loopback/repository';
import {DbDataSource, ReaderDbDataSource} from '../datasources';
import {APIKey, APIKeyRelations} from '../models';

@bind({scope: BindingScope.SINGLETON})
export class APIKeyRepository extends DefaultCrudRepository<
APIKey,
  typeof APIKey.prototype.apiId,
  APIKeyRelations
> {
  constructor(
    @inject('datasources.db') dataSource: DbDataSource,
  ) {
    super(APIKey, dataSource);
  }
}
@bind({scope: BindingScope.SINGLETON})
export class ReaderAPIKeyRepository extends DefaultCrudRepository<
APIKey,
  typeof APIKey.prototype.apiId,
  APIKeyRelations
> {
  constructor(
    @inject('datasources.reader_db') dataSource: ReaderDbDataSource,
  ) {
    super(APIKey, dataSource);
  }
}
