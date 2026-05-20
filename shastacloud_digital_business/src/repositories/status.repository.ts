import {BindingScope, bind, inject} from '@loopback/core';
import {DefaultCrudRepository} from '@loopback/repository';
import {DbDataSource} from '../datasources';
import {Status, StatusRelations} from '../models/status.model';

@bind({scope: BindingScope.SINGLETON})
export class StatusRepository extends DefaultCrudRepository<
  Status,
  typeof Status.prototype.statusId,
  StatusRelations
> {

  constructor(
    @inject('datasources.db') dataSource: DbDataSource,
  ) {
    super(Status, dataSource);
  }
}
