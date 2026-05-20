import {inject, Getter, BindingScope, bind} from '@loopback/core';
import {DefaultCrudRepository, repository, BelongsToAccessor} from '@loopback/repository';
import {DbDataSource} from '../datasources';
import {Ticket, TicketRelations, Identity, Organization} from '../models';
import {IdentityRepository} from './identity.repository';
import {OrganizationRepository} from './organization.repository';

@bind({scope: BindingScope.SINGLETON})
export class TicketRepository extends DefaultCrudRepository<
  Ticket,
  typeof Ticket.prototype.ticketId,
  TicketRelations
> {

  public readonly belongsToIdentity: BelongsToAccessor<Identity, typeof Ticket.prototype.ticketId>;

  public readonly tktHasOneOrg: BelongsToAccessor<Organization, typeof Ticket.prototype.ticketId>;

  constructor(
    @inject('datasources.db') dataSource: DbDataSource, @repository.getter('IdentityRepository') protected identityRepositoryGetter: Getter<IdentityRepository>, @repository.getter('OrganizationRepository') protected organizationRepositoryGetter: Getter<OrganizationRepository>,
  ) {
    super(Ticket, dataSource);
    this.tktHasOneOrg = this.createBelongsToAccessorFor('tktHasOneOrg', organizationRepositoryGetter,);
    this.registerInclusionResolver('tktHasOneOrg', this.tktHasOneOrg.inclusionResolver);
    this.belongsToIdentity = this.createBelongsToAccessorFor('belongsToIdentity', identityRepositoryGetter,);
    this.registerInclusionResolver('belongsToIdentity', this.belongsToIdentity.inclusionResolver);
  }
}
