import {bind, BindingScope, inject} from '@loopback/core';
import {DefaultCrudRepository} from '@loopback/repository';
import {DbDataSource} from '../datasources';
import {Source, SourceRelations} from '../models';

@bind({scope: BindingScope.SINGLETON})
export class SourceRepository extends DefaultCrudRepository<
  Source,
  typeof Source.prototype.sourceId,
  SourceRelations
> {
  constructor(
    @inject('datasources.db') dataSource: DbDataSource,
  ) {
    super(Source, dataSource);
  }
}
