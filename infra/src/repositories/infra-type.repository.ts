import {bind, BindingScope, inject} from '@loopback/core';
import {DefaultCrudRepository} from '@loopback/repository';
import {DbDataSource, ReaderDbDataSource} from '../datasources';
import {InfraType, InfraTypeRelations} from '../models';

@bind({scope: BindingScope.SINGLETON})
export class InfraTypeRepository extends DefaultCrudRepository<
  InfraType,
  typeof InfraType.prototype.infraTypeId,
  InfraTypeRelations
> {
  constructor(
    @inject('datasources.db') dataSource: DbDataSource,
  ) {
    super(InfraType, dataSource);
  }
}

@bind({scope: BindingScope.SINGLETON})
export class ReaderInfraTypeRepository extends DefaultCrudRepository<
  InfraType,
  typeof InfraType.prototype.infraTypeId,
  InfraTypeRelations
> {
  constructor(
    @inject('datasources.reader_db') dataSource: ReaderDbDataSource,
  ) {
    super(InfraType, dataSource);
  }
}
