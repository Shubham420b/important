import {bind, BindingScope, Getter, inject} from '@loopback/core';
import {BelongsToAccessor, DefaultCrudRepository, repository} from '@loopback/repository';
import {DbDataSource} from '../datasources';
import {CommandHistory, CommandHistoryRelations, Infrastructure, Organization, Venue} from '../models';
import {InfrastructureRepository} from './infrastructure.repository';
import {OrganizationRepository} from './organization.repository';
import {VenueRepository} from './venue.repository';

@bind({scope: BindingScope.SINGLETON})
export class CommandHistoryRepository extends DefaultCrudRepository<
  CommandHistory,
  typeof CommandHistory.prototype.commandHistoryId,
  CommandHistoryRelations
> {
  public readonly infra: BelongsToAccessor<Infrastructure, typeof CommandHistory.prototype.commandHistoryId>;

  public readonly containsInfrastructures: BelongsToAccessor<Organization, typeof CommandHistory.prototype.commandHistoryId>;

  public readonly belongsToVenue: BelongsToAccessor<Venue, typeof CommandHistory.prototype.commandHistoryId>;

  constructor(
    @inject('datasources.db') dataSource: DbDataSource,
    @repository.getter('InfrastructureRepository') protected infrastructureRepositoryGetter: Getter<InfrastructureRepository>,
    @repository.getter('OrganizationRepository') protected organizationRepositoryGetter: Getter<OrganizationRepository>,
    @repository.getter('VenueRepository') protected venueRepositoryGetter: Getter<VenueRepository>,
  ) {
    super(CommandHistory, dataSource);
    this.containsInfrastructures = this.createBelongsToAccessorFor('containsInfrastructures', organizationRepositoryGetter,);
    this.registerInclusionResolver('containsInfrastructures', this.containsInfrastructures.inclusionResolver);
    this.belongsToVenue = this.createBelongsToAccessorFor('belongsToVenue', venueRepositoryGetter,);
    this.registerInclusionResolver('belongsToVenue', this.belongsToVenue.inclusionResolver);
    this.infra = this.createBelongsToAccessorFor('infra', infrastructureRepositoryGetter,);
    this.registerInclusionResolver('infra', this.infra.inclusionResolver);
  }
}
