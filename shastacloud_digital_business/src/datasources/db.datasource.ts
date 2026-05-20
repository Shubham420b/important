import {ApplicationMetadata, CoreBindings, inject, lifeCycleObserver, LifeCycleObserver} from '@loopback/core';
import {juggler} from '@loopback/repository';

// Observe application's life cycle to disconnect the datasource when
// application is stopped. This allows the application to be shut down
// gracefully. The `stop()` method is inherited from `juggler.DataSource`.
// Learn more at https://loopback.io/doc/en/lb4/Life-cycle.html
@lifeCycleObserver('datasource')
export class DbDataSource extends juggler.DataSource
  implements LifeCycleObserver {
  static dataSourceName = 'db';

  constructor(
    @inject(CoreBindings.APPLICATION_METADATA) public appMetadata: ApplicationMetadata,
    @inject('datasources.config.db', {optional: true})
    dsConfig: object = {
      name: 'db',
      connector: 'postgresql',
      url: '',
      host: process.env.DB_HOST,
      port: process.env.DB_PORT,
      user: process.env.DB_USER,
      password: process.env.DB_PASSWORD,
      database: process.env.DB_NAME,
      ssl: process.env.DB_SSL === 'true' ? {
        mode: 'require',
        rejectUnauthorized: false,
      } : undefined,
      max: 5,
      min: 2,
      idleTimeoutMillis: 60000,
      application_name: appMetadata.name,
      defaultIdSort: false,
    },
  ) {
    super(dsConfig);
  }
}
