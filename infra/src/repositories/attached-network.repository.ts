import {bind, BindingScope, inject} from '@loopback/core';
import {DefaultCrudRepository} from '@loopback/repository';
import {DbDataSource} from '../datasources';
import {AttachedNetwork, AttachedNetworkRelations} from '../models/attached-network';

@bind({scope: BindingScope.SINGLETON})
export class AttachedNetworkRepository extends DefaultCrudRepository<
  AttachedNetwork,
  typeof AttachedNetwork.prototype.id,
  AttachedNetworkRelations
> {
  constructor(
    @inject('datasources.db') dataSource: DbDataSource,
  ) {
    super(AttachedNetwork, dataSource);
  }
}
