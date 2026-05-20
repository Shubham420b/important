import {inject, Getter, bind, BindingScope} from '@loopback/core';
import {DefaultCrudRepository, repository, BelongsToAccessor} from '@loopback/repository';
import {DbDataSource} from '../datasources';
import { Organization, Infrastructure} from '../models';
import {OrganizationRepository} from './organization.repository';
import {InfrastructureRepository} from './infrastructure.repository';
import {ConfigAudit, ConfigAuditRelations} from '../models/config-audit';

@bind({scope: BindingScope.SINGLETON})
export class ConfigAuditRepository extends DefaultCrudRepository<
  ConfigAudit,
  typeof ConfigAudit.prototype.configAuditId,
  ConfigAuditRelations
> {

  public readonly configAuditForOrganization: BelongsToAccessor<Organization, typeof ConfigAudit.prototype.configAuditId>;

  public readonly configForInfraItem: BelongsToAccessor<Infrastructure, typeof ConfigAudit.prototype.configAuditId>;

  constructor(
    @inject('datasources.db') dataSource: DbDataSource, @repository.getter('OrganizationRepository') protected organizationRepositoryGetter: Getter<OrganizationRepository>, @repository.getter('InfrastructureRepository') protected infrastructureRepositoryGetter: Getter<InfrastructureRepository>,
  ) {
    super(ConfigAudit, dataSource);
    this.configForInfraItem = this.createBelongsToAccessorFor('configForInfraItem', infrastructureRepositoryGetter,);
    this.registerInclusionResolver('configForInfraItem', this.configForInfraItem.inclusionResolver);
    this.configAuditForOrganization = this.createBelongsToAccessorFor('configAuditForOrganization', organizationRepositoryGetter,);
    this.registerInclusionResolver('configAuditForOrganization', this.configAuditForOrganization.inclusionResolver);
  }
}
