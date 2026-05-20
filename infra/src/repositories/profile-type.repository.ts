import {bind, BindingScope, inject} from '@loopback/core';
import {DefaultCrudRepository} from '@loopback/repository';
import {DbDataSource} from '../datasources';
import {ProfileType, ProfileTypeRelations} from '../models/profile-type';

@bind({scope: BindingScope.SINGLETON})
export class ProfileTypeRepository extends DefaultCrudRepository<
  ProfileType,
  typeof ProfileType.prototype.profileTypeId,
  ProfileTypeRelations
> {
  constructor(
    @inject('datasources.db') dataSource: DbDataSource,
  ) {
    super(ProfileType, dataSource);
  }
}
