import {bind, BindingScope, inject} from '@loopback/core';
import {DefaultCrudRepository} from '@loopback/repository';
import {DbDataSource} from '../datasources';
import {InfraNetwork, InfraNetworkRelations} from '../models/infra-network';

@bind({scope: BindingScope.SINGLETON})
export class InfraNetworkRepository extends DefaultCrudRepository<
  InfraNetwork,
  typeof InfraNetwork.prototype.infraTypeId & typeof InfraNetwork.prototype.networkId,
  InfraNetworkRelations
> {
  constructor(
    @inject('datasources.db') dataSource: DbDataSource,
  ) {
    super(InfraNetwork, dataSource);
  }
}
