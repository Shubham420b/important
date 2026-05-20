import {bind, BindingScope, inject} from '@loopback/core';
import {DefaultCrudRepository} from '@loopback/repository';
import {DbDataSource} from '../datasources';
import {WiredPortNetworkMapping, WiredPortNetworkMappingRelations} from '../models';

export type WiredPortNetworkMappingId = {
  infraItemId: typeof WiredPortNetworkMapping.prototype.infraItemId;
  portId: typeof WiredPortNetworkMapping.prototype.portId;
  networkId: typeof WiredPortNetworkMapping.prototype.networkId;
};

@bind({scope: BindingScope.SINGLETON})
export class WiredPortNetworkMappingRepository extends DefaultCrudRepository<
  WiredPortNetworkMapping,
  WiredPortNetworkMappingId,
  WiredPortNetworkMappingRelations
> {
  constructor(
    @inject('datasources.db') dataSource: DbDataSource,
  ) {
    super(WiredPortNetworkMapping, dataSource);
  }
}
