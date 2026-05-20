import {inject, Getter, bind, BindingScope} from '@loopback/core';
import {DefaultCrudRepository, repository, BelongsToAccessor} from '@loopback/repository';
import {DbDataSource} from '../datasources';
import {Organization, Infrastructure} from '../models';
import {OrganizationRepository} from './organization.repository';
import {InfrastructureRepository} from './infrastructure.repository';
import {FailedOperation, FailedOperationRelations} from '../models/failed-operation';

@bind({scope: BindingScope.SINGLETON})
export class FailedOperationRepository extends DefaultCrudRepository<
  FailedOperation,
  typeof FailedOperation.prototype.failedOperationId,
  FailedOperationRelations
> {

  public readonly failedOperationBelongsToOrganization: BelongsToAccessor<Organization, typeof FailedOperation.prototype.failedOperationId>;

  public readonly operationOnInfra: BelongsToAccessor<Infrastructure, typeof FailedOperation.prototype.failedOperationId>;

  constructor(
    @inject('datasources.db') dataSource: DbDataSource, @repository.getter('OrganizationRepository') protected organizationRepositoryGetter: Getter<OrganizationRepository>, @repository.getter('InfrastructureRepository') protected infrastructureRepositoryGetter: Getter<InfrastructureRepository>,
  ) {
    super(FailedOperation, dataSource);
    this.operationOnInfra = this.createBelongsToAccessorFor('operationOnInfra', infrastructureRepositoryGetter,);
    this.registerInclusionResolver('operationOnInfra', this.operationOnInfra.inclusionResolver);
    this.failedOperationBelongsToOrganization = this.createBelongsToAccessorFor('failedOperationBelongsToOrganization', organizationRepositoryGetter,);
    this.registerInclusionResolver('failedOperationBelongsToOrganization', this.failedOperationBelongsToOrganization.inclusionResolver);
  }
}
