import {bind, BindingScope, inject} from '@loopback/core';
import {DefaultCrudRepository} from '@loopback/repository';
import {DbDataSource} from '../datasources';
import {Inherit, InheritRelations} from '../models/inherit';

@bind({scope: BindingScope.SINGLETON})
export class InheritRepository extends DefaultCrudRepository<
  Inherit,
  typeof Inherit.prototype.inheritId,
  InheritRelations
> {
  constructor(
    @inject('datasources.db') dataSource: DbDataSource,
  ) {
    super(Inherit, dataSource);
  }
}
