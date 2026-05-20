import {bind, BindingScope, inject} from '@loopback/core';
import {DefaultCrudRepository} from '@loopback/repository';
import {DbDataSource} from '../datasources';
import { job, jobRelations } from '../models/job.model';

@bind({scope: BindingScope.SINGLETON})
export class jobRepository extends DefaultCrudRepository<
  job,
  typeof job.prototype.jobId,
  jobRelations
> {
  constructor(
    @inject('datasources.db') dataSource: DbDataSource,
  ) {
    super(job, dataSource);
  }
}
