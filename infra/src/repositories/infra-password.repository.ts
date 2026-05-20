import {bind, BindingScope, Getter, inject} from '@loopback/core';
import {BelongsToAccessor, DefaultCrudRepository, repository} from '@loopback/repository';
import {DbDataSource} from '../datasources';
import {InfraPassword, InfraPasswordRelations} from '../models/infra-password';
import {InfrastructureRepository} from './infrastructure.repository';
import {PasswordTypeRepository} from './password-type.repository';
import { Infrastructure } from '../models/infrastructure';
import { PasswordType } from '../models/password-type';


@bind({scope: BindingScope.SINGLETON})
export class InfraPasswordRepository extends DefaultCrudRepository<
  InfraPassword,
  typeof InfraPassword.prototype.passwordId,
  InfraPasswordRelations
> {
  public readonly infra: BelongsToAccessor<Infrastructure, typeof InfraPassword.prototype.passwordId>;
  public readonly passwordtype: BelongsToAccessor<PasswordType, typeof InfraPassword.prototype.passwordId>;
  constructor(
    @inject('datasources.db') dataSource: DbDataSource,
    @repository.getter('InfrastructureRepository') protected infrastructureRepositoryGetter: Getter<InfrastructureRepository>,
    @repository.getter('PasswordTypeRepository') protected passwordTypeRepositoryGetter: Getter<PasswordTypeRepository>,
  ) {
    super(InfraPassword, dataSource);
    this.infra = this.createBelongsToAccessorFor('infra', infrastructureRepositoryGetter);
    this.registerInclusionResolver('infra', this.infra.inclusionResolver);
    this.passwordtype = this.createBelongsToAccessorFor('passwordtype', passwordTypeRepositoryGetter);
    this.registerInclusionResolver('passwordtype', this.passwordtype.inclusionResolver);
  }
}
