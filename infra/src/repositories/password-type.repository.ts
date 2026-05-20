import {bind, BindingScope, inject} from '@loopback/core';
import {DefaultCrudRepository} from '@loopback/repository';
import {DbDataSource} from '../datasources';
import {PasswordType, PasswordTypeRelations} from '../models/password-type';

@bind({scope: BindingScope.SINGLETON})
export class PasswordTypeRepository extends DefaultCrudRepository<
  PasswordType,
  typeof PasswordType.prototype.passwordTypeId,
  PasswordTypeRelations
> {
  constructor(
    @inject('datasources.db') dataSource: DbDataSource,
  ) {
    super(PasswordType, dataSource);
  }
}
