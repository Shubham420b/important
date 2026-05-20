import {
    bind,
    inject,
    BindingScope
} from '@loopback/core';

import {
  DefaultCrudRepository
} from '@loopback/repository';

import {
  DbDataSource
} from '../datasources';

import {
  UpLinkDownLink,
  UpLinkDownLinkRelations
} from '../models';

@bind({scope: BindingScope.SINGLETON})
export class upLinkDownLinkRepo extends DefaultCrudRepository<
  UpLinkDownLink,
  typeof UpLinkDownLink.prototype.device_serial,
  UpLinkDownLinkRelations
> {
  constructor(
    @inject('datasources.db') dataSource: DbDataSource,
  ) {
    super(UpLinkDownLink, dataSource);
  }
}

