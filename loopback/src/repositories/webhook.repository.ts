import {
    bind,
    Getter,
    inject,
    BindingScope
  } from '@loopback/core';
  
  import {
    BelongsToAccessor,
    DefaultCrudRepository,
    repository
  } from '@loopback/repository';
  
  import {
    DbDataSource, 
    DbDataSourceMaster
  } from '../datasources';
  
  import {
    Organization,
    Webhook,
    WebhookRelations
  } from '../models';

  import {
    OrganizationRepository
  } from './organization.repository';
  
  @bind({scope: BindingScope.SINGLETON})
  export class WebhookRepository extends DefaultCrudRepository<
    Webhook,
    typeof Webhook.prototype.webhookId,
    WebhookRelations
  > {
    public readonly organization: BelongsToAccessor<Organization, typeof Webhook.prototype.webhookId>;
    constructor(
      @inject('datasources.db') dataSource: DbDataSource,
      @repository.getter('OrganizationRepository') protected organizationRepositoryGetter: Getter<OrganizationRepository>,
    ) {
      super(Webhook, dataSource);
      this.organization = this.createBelongsToAccessorFor('organization', organizationRepositoryGetter,);
      this.registerInclusionResolver('organization', this.organization.inclusionResolver);
  
    }
  }
  
  @bind({scope: BindingScope.SINGLETON})
  export class WebhookMasterDBRepository extends DefaultCrudRepository<
    Webhook,
    typeof Webhook.prototype.webhookId,
    WebhookRelations
  > {  
    public readonly organization: BelongsToAccessor<Organization, typeof Webhook.prototype.webhookId>;
    constructor(
      @inject('datasources.db_master')  MasterDataSource: DbDataSourceMaster,
      @repository.getter('OrganizationRepository') protected organizationRepositoryGetter: Getter<OrganizationRepository>, 
    ) {
      super(Webhook, MasterDataSource);
      this.organization = this.createBelongsToAccessorFor('organization', organizationRepositoryGetter,);
      this.registerInclusionResolver('organization', this.organization.inclusionResolver);
  
    }
  }
  
  