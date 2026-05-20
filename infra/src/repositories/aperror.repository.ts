import {bind, BindingScope, inject} from '@loopback/core';
import {DefaultCrudRepository} from '@loopback/repository';
import {DbDataSource} from '../datasources';
import {APError, APErrorRelations} from '../models/aperror';

@bind({scope: BindingScope.SINGLETON})
export class APErrorRepository extends DefaultCrudRepository<
    APError,
    typeof APError.prototype.errorId,
    APErrorRelations
> {
    constructor(
        @inject('datasources.db') dataSource: DbDataSource,
    ) {
        super(APError, dataSource);
    }
}
