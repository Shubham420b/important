import { ApplicationMetadata, CoreBindings, inject, lifeCycleObserver, LifeCycleObserver } from '@loopback/core';
import { juggler } from '@loopback/repository';


@lifeCycleObserver('datasource')
export class DbDataSource extends juggler.DataSource
  implements LifeCycleObserver {
  static dataSourceName = 'db';
  private reconnectAttempts = 0;
  private static MAX_RECONNECT_ATTEMPTS = 50;

  constructor(
    @inject(CoreBindings.APPLICATION_METADATA) public appMetadata: ApplicationMetadata,
    @inject('datasources.config.db', { optional: true })
    dsConfig: object = {
      name: 'db',
      connector: 'postgresql',
      url: '',
      host: process.env.DB_HOST,
      port: process.env.DB_PORT,
      user: process.env.DB_USER,
      password: process.env.DB_PASSWORD,
      database: process.env.DB_NAME,
      application_name: appMetadata.name + '-db',
      defaultIdSort: false,
      ssl: process.env.DB_SSL === 'true' ? {
        mode: 'require',
        rejectUnauthorized: false,
      } : undefined,
      // max: 10,
      // min: 3,
      // idleTimeoutMillis: 60000,
    },
  ) {
    super(dsConfig);
    this.addListener('connected', () => {
      console.log('Connected to database');
      this.reconnectAttempts = 0;
    });
    this.addListener('error', (err: any) => {
      console.log(`DbDataSource error:`, err);
      reconnect(async () => { this.reconnectAttempts++; await this.connect() }, {
        reconnectAttempts: this.reconnectAttempts,
        maxReconnectAttempts: DbDataSource.MAX_RECONNECT_ATTEMPTS,
        logPrefix: 'DbDataSource'
      });
    });
  }
}


@lifeCycleObserver('datasource')
export class ReaderDbDataSource extends juggler.DataSource
  implements LifeCycleObserver {
  static dataSourceName = 'reader_db';
  private reconnectAttempts = 0;
  private static MAX_RECONNECT_ATTEMPTS = 100;

  constructor(
    @inject(CoreBindings.APPLICATION_METADATA) public appMetadata: ApplicationMetadata,
    @inject('datasources.config.reader_db', { optional: true })
    dsConfig: object = {
      name: 'reader_db',
      connector: 'postgresql',
      url: '',
      host: process.env.READER_DB_HOST,
      port: process.env.READER_DB_PORT,
      user: process.env.READER_DB_USER,
      password: process.env.READER_DB_PASSWORD,
      database: process.env.READER_DB_NAME,
      ssl: process.env.READER_DB_SSL === 'true' ? {
        mode: 'require',
        rejectUnauthorized: false,
      } : undefined,
      max: 10,
      min: 3,
      idleTimeoutMillis: 60000,
      application_name: appMetadata.name + '-reader_db',
      defaultIdSort: false,
    },
  ) {
    super(dsConfig);
    this.addListener('connected', () => {
      console.log('Connected to reader database');
      this.reconnectAttempts = 0;
    });
    this.addListener('error', (err: any) => {
      console.log(`ReaderDbDataSource error:`, err);
      reconnect(async () => { this.reconnectAttempts++; await this.connect() }, {
        reconnectAttempts: this.reconnectAttempts,
        maxReconnectAttempts: ReaderDbDataSource.MAX_RECONNECT_ATTEMPTS,
        logPrefix: 'ReaderDbDataSource'
      });
    });
  }
}

const reconnect = (callback: () => Promise<void>, options: { reconnectAttempts: number, maxReconnectAttempts: number, logPrefix: string }) => new Promise(async (resolve, reject) => {
  const { reconnectAttempts, maxReconnectAttempts, logPrefix } = options;
  try {
    if (reconnectAttempts >= maxReconnectAttempts) {
      console.error(`${logPrefix}: Max reconnection attempts (${maxReconnectAttempts}) reached. Exiting process.`);
      process.exit(1);
    }

    console.log(`${logPrefix}: Reconnect attempt ${reconnectAttempts} of ${maxReconnectAttempts}`);

    await new Promise((resolve, reject) => {
      setTimeout(() => { resolve(true); }, 5000);
    });

    await callback();
    resolve(true);
  } catch (err) {
    console.log(`${logPrefix}: Reconnect failed:`, err); resolve(false);
    if (reconnectAttempts >= maxReconnectAttempts) {
      console.error(`${logPrefix}: Max reconnection attempts reached after failure. Exiting process.`);
      process.exit(1);
    }
    resolve(false);
  }
});
