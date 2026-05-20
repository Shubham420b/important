import {bind, BindingScope, inject} from '@loopback/core';
import {DefaultCrudRepository} from '@loopback/repository';
import {DbDataSource} from '../datasources';
import {WiredPorts, WiredPortsRelations} from '../models';

export type WiredPortId = {
  infraItemId: typeof WiredPorts.prototype.infraItemId;
  portId: typeof WiredPorts.prototype.portId;
};

@bind({scope: BindingScope.SINGLETON})
export class WiredPortsRepository extends DefaultCrudRepository<
  WiredPorts,
  WiredPortId,
  WiredPortsRelations
> {
  constructor(
    @inject('datasources.db') dataSource: DbDataSource,
  ) {
    super(WiredPorts, dataSource);
  }
}
