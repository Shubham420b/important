import {bind, BindingScope, inject} from '@loopback/core';
import {DefaultCrudRepository} from '@loopback/repository';
import {DbDataSource} from '../datasources';
import {ModelMismatch, ModelMismatchRelations} from '../models/model-mismatch';

@bind({scope: BindingScope.SINGLETON})
export class ModelMismatchRepository extends DefaultCrudRepository<
    ModelMismatch,
    typeof ModelMismatch.prototype.infraItemId,
    ModelMismatchRelations
> {
    constructor(
        @inject('datasources.db') dataSource: DbDataSource,
    ) {
        super(ModelMismatch, dataSource);
    }
}
