import {bind, inject, BindingScope} from '@loopback/core';
import {DefaultCrudRepository} from '@loopback/repository';
import {DbDataSource, DbDataSourceMaster} from '../datasources';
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
export class InfraTypeMasterDBRepository extends DefaultCrudRepository<
  InfraType,
  typeof InfraType.prototype.infraTypeId,
  InfraTypeRelations
> {
  constructor(
    @inject('datasources.db_master') dataSource: DbDataSourceMaster,
  ) {
    super(InfraType, dataSource);
  }
}