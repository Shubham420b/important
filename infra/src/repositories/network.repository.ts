import {bind, BindingScope, Getter, inject} from '@loopback/core';
import {BelongsToAccessor, DefaultCrudRepository, HasManyThroughRepositoryFactory, repository} from '@loopback/repository';
import {DbDataSource, ReaderDbDataSource} from '../datasources';
import {AttachedNetworkRepository} from './attached-network.repository';
import {InfrastructureRepository} from './infrastructure.repository';
import {NetworkTypeRepository} from './network-type.repository';
import {OrganizationRepository} from './organization.repository';
import {VenueRepository} from './venue.repository';
import {BlockClientRepository} from './block-client.repository';
import {InfraNetworkRepository} from './infra-network.repository';
import { AttachedNetwork } from '../models/attached-network';
import { BlockClient } from '../models/block-client';
import { BlockNetwork } from '../models/block-network';
import { Infrastructure } from '../models/infrastructure';
import { InfraNetwork } from '../models/infra-network';
import { NetworkType } from '../models/network-type';
import { Organization } from '../models/organization';
import { Venue } from '../models/venue';
import { Network } from '../models/network';
import { NetworkRelations } from '../models/network';

@bind({scope: BindingScope.SINGLETON})
export class NetworkRepository extends DefaultCrudRepository<
  Network,
  typeof Network.prototype.networkId,
  NetworkRelations
> {

  public readonly netType: BelongsToAccessor<NetworkType, typeof Network.prototype.networkId>;

  public readonly belongsToOrganization: BelongsToAccessor<Organization, typeof Network.prototype.networkId>;

  public readonly hasVenues: HasManyThroughRepositoryFactory<Venue, typeof Venue.prototype.venueId, AttachedNetwork, typeof Network.prototype.networkId>;

  public readonly hasInfrastructures: HasManyThroughRepositoryFactory<Infrastructure, typeof Infrastructure.prototype.infraItemId, InfraNetwork, typeof Network.prototype.networkId>;

  public readonly blockClients: HasManyThroughRepositoryFactory<BlockClient, typeof BlockClient.prototype.blockClientId, BlockNetwork, typeof Network.prototype.networkId>;

  constructor(
    @inject('datasources.db') dataSource: DbDataSource,
    @repository.getter('NetworkTypeRepository') protected networkTypeRepositoryGetter: Getter<NetworkTypeRepository>,
    @repository.getter('OrganizationRepository') protected organizationRepositoryGetter: Getter<OrganizationRepository>,
    @repository.getter('InfrastructureRepository') protected infrastructureRepositoryGetter: Getter<InfrastructureRepository>,
    @repository.getter('VenueRepository') protected venueRepositoryGetter: Getter<VenueRepository>,
    @repository.getter('AttachedNetworkRepository') protected attachedNetworkRepositoryGetter: Getter<AttachedNetworkRepository>,
    @repository.getter('BlockClientRepository') protected blockClientRepositoryGetter: Getter<BlockClientRepository>,
    @repository.getter('InfraNetworkRepository') protected infraNetworkRepositoryGetter: Getter<InfraNetworkRepository>,

  ) {
    super(Network, dataSource);
    this.hasVenues = this.createHasManyThroughRepositoryFactoryFor('hasVenues', venueRepositoryGetter, attachedNetworkRepositoryGetter);
    this.registerInclusionResolver('hasVenues', this.hasVenues.inclusionResolver);
    this.hasInfrastructures = this.createHasManyThroughRepositoryFactoryFor('hasInfrastructures', infrastructureRepositoryGetter, infraNetworkRepositoryGetter);
    this.registerInclusionResolver('hasInfrastructures', this.hasInfrastructures.inclusionResolver);
    this.belongsToOrganization = this.createBelongsToAccessorFor('belongsToOrganization', organizationRepositoryGetter,);
    this.registerInclusionResolver('belongsToOrganization', this.belongsToOrganization.inclusionResolver);
    this.netType = this.createBelongsToAccessorFor('netType', networkTypeRepositoryGetter,);
    this.registerInclusionResolver('netType', this.netType.inclusionResolver);
  }
}

@bind({scope: BindingScope.SINGLETON})
export class ReaderNetworkRepository extends DefaultCrudRepository<
  Network,
  typeof Network.prototype.networkId,
  NetworkRelations
> {

  public readonly netType: BelongsToAccessor<NetworkType, typeof Network.prototype.networkId>;

  public readonly belongsToOrganization: BelongsToAccessor<Organization, typeof Network.prototype.networkId>;

  public readonly hasVenues: HasManyThroughRepositoryFactory<Venue, typeof Venue.prototype.venueId, AttachedNetwork, typeof Network.prototype.networkId>;

  public readonly hasInfrastructures: HasManyThroughRepositoryFactory<Infrastructure, typeof Infrastructure.prototype.infraItemId, InfraNetwork, typeof Network.prototype.networkId>;

  public readonly blockClients: HasManyThroughRepositoryFactory<BlockClient, typeof BlockClient.prototype.blockClientId, BlockNetwork, typeof Network.prototype.networkId>;

  constructor(
    @inject('datasources.reader_db') dataSource: ReaderDbDataSource,
    @repository.getter('NetworkTypeRepository') protected networkTypeRepositoryGetter: Getter<NetworkTypeRepository>,
    @repository.getter('OrganizationRepository') protected organizationRepositoryGetter: Getter<OrganizationRepository>,
    @repository.getter('InfrastructureRepository') protected infrastructureRepositoryGetter: Getter<InfrastructureRepository>,
    @repository.getter('VenueRepository') protected venueRepositoryGetter: Getter<VenueRepository>,
    @repository.getter('AttachedNetworkRepository') protected attachedNetworkRepositoryGetter: Getter<AttachedNetworkRepository>,
    @repository.getter('BlockClientRepository') protected blockClientRepositoryGetter: Getter<BlockClientRepository>,
    @repository.getter('InfraNetworkRepository') protected infraNetworkRepositoryGetter: Getter<InfraNetworkRepository>,
  ) {
    super(Network, dataSource);
    this.hasVenues = this.createHasManyThroughRepositoryFactoryFor('hasVenues', venueRepositoryGetter, attachedNetworkRepositoryGetter);
    this.registerInclusionResolver('hasVenues', this.hasVenues.inclusionResolver);
    this.hasInfrastructures = this.createHasManyThroughRepositoryFactoryFor('hasInfrastructures', infrastructureRepositoryGetter, infraNetworkRepositoryGetter);
    this.registerInclusionResolver('hasInfrastructures', this.hasInfrastructures.inclusionResolver);
    this.belongsToOrganization = this.createBelongsToAccessorFor('belongsToOrganization', organizationRepositoryGetter,);
    this.registerInclusionResolver('belongsToOrganization', this.belongsToOrganization.inclusionResolver);
    this.netType = this.createBelongsToAccessorFor('netType', networkTypeRepositoryGetter,);
    this.registerInclusionResolver('netType', this.netType.inclusionResolver);
  }
}
