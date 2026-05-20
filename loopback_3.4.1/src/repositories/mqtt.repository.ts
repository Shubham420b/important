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
    Organization
} from '../models';

import {
    OrganizationRepository
} from './organization.repository';

import { Mqtt, MqttRelations } from '../models/mqtt.model';

@bind({scope: BindingScope.SINGLETON})
export class MqttRepository extends DefaultCrudRepository<
    Mqtt,
    typeof Mqtt.prototype.mqttId,
    MqttRelations
> {
    public readonly organization: BelongsToAccessor<Organization, typeof Mqtt.prototype.mqttId>;
    constructor(
        @inject('datasources.db') dataSource: DbDataSource,
        @repository.getter('OrganizationRepository') protected organizationRepositoryGetter: Getter<OrganizationRepository>,
    ) {
        super(Mqtt, dataSource);
        this.organization = this.createBelongsToAccessorFor('organization', organizationRepositoryGetter,);
        this.registerInclusionResolver('organization', this.organization.inclusionResolver);

    }
}

@bind({scope: BindingScope.SINGLETON})
export class MqttMasterDBRepository extends DefaultCrudRepository<
    Mqtt,
    typeof Mqtt.prototype.mqttId,
    MqttRelations
> {
    public readonly organization: BelongsToAccessor<Organization, typeof Mqtt.prototype.mqttId>;
    constructor(
        @inject('datasources.db_master') MasterDataSource: DbDataSourceMaster,
        @repository.getter('OrganizationRepository') protected organizationRepositoryGetter: Getter<OrganizationRepository>,
    ) {
        super(Mqtt, MasterDataSource);
        this.organization = this.createBelongsToAccessorFor('organization', organizationRepositoryGetter,);
        this.registerInclusionResolver('organization', this.organization.inclusionResolver);

    }
}

