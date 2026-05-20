import {inject, Getter, bind, BindingScope} from '@loopback/core';
import {DefaultCrudRepository, repository, HasManyThroughRepositoryFactory} from '@loopback/repository';
import {DbDataSource} from '../datasources';
import {BlockClient, BlockClientRelations} from '../models/block-client';
import {Network} from '../models/network'
import {BlockNetwork} from '../models/block-network'

@bind({scope: BindingScope.SINGLETON})
export class BlockClientRepository extends DefaultCrudRepository<
  BlockClient,
  typeof BlockClient.prototype.blockClientId,
  BlockClientRelations
> {

  public readonly networks: HasManyThroughRepositoryFactory<Network, typeof Network.prototype.networkId, BlockNetwork,typeof BlockClient.prototype.blockClientId>;

  constructor(
    @inject('datasources.db') dataSource: DbDataSource,
  ) {
    super(BlockClient, dataSource);
  }
}
