import {inject, Getter, BindingScope, bind} from '@loopback/core';
import {DefaultCrudRepository, repository, BelongsToAccessor, HasManyRepositoryFactory} from '@loopback/repository';
import {DbDataSource} from '../datasources';
import {Identity, IdentityRelations, Organization, Ticket} from '../models';
import {OrganizationRepository} from './organization.repository';
import {TicketRepository} from './ticket.repository';

@bind({scope: BindingScope.SINGLETON})
export class IdentityRepository extends DefaultCrudRepository<
  Identity,
  typeof Identity.prototype.identityId,
  IdentityRelations
> {

  public readonly belongsToOrganization: BelongsToAccessor<Organization, typeof Identity.prototype.identityId>;

  constructor(
    @inject('datasources.db') dataSource: DbDataSource, @repository.getter('OrganizationRepository') protected organizationRepositoryGetter: Getter<OrganizationRepository>, @repository.getter('TicketRepository') protected ticketRepositoryGetter: Getter<TicketRepository>,
  ) {
    super(Identity, dataSource);
    this.belongsToOrganization = this.createBelongsToAccessorFor('belongsToOrganization', organizationRepositoryGetter,);
    this.registerInclusionResolver('belongsToOrganization', this.belongsToOrganization.inclusionResolver);
  }
}
