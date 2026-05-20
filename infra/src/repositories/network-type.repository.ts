import {bind, BindingScope, inject} from '@loopback/core';
import {DefaultCrudRepository} from '@loopback/repository';
import {DbDataSource} from '../datasources';
import {NetworkType, NetworkTypeRelations} from '../models/network-type';

@bind({scope: BindingScope.SINGLETON})
export class NetworkTypeRepository extends DefaultCrudRepository<
  NetworkType,
  typeof NetworkType.prototype.networkTypeId,
  NetworkTypeRelations
> {
  constructor(
    @inject('datasources.db') dataSource: DbDataSource,
  ) {
    super(NetworkType, dataSource);
  }
}
