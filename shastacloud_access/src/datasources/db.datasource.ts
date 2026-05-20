import {ApplicationMetadata, CoreBindings, inject, lifeCycleObserver, LifeCycleObserver} from '@loopback/core';
import {juggler} from '@loopback/repository';


@lifeCycleObserver('datasource')
export class TmDbDataSource extends juggler.DataSource
  implements LifeCycleObserver {
  static dataSourceName = 'tm_db';
  private reconnectAttempts = 0;
  private static MAX_RECONNECT_ATTEMPTS = 100;

  constructor(
    @inject(CoreBindings.APPLICATION_METADATA) public appMetadata: ApplicationMetadata,
    @inject('datasources.config.tm_db', {optional: true})
    dsConfig: object = {
      name: 'tm_db',
      connector: 'postgresql',
      url: '',
      host: process.env.TELEMETRY_DB_HOST,
      port: process.env.TELEMETRY_DB_PORT,
      user: process.env.TELEMETRY_DB_USER,
      password: process.env.TELEMETRY_DB_PASSWORD,
      database: process.env.TELEMETRY_DB_NAME,
      ssl: process.env.DB_SSL === 'true' ? {
        mode: 'require',
        rejectUnauthorized: false,
      } : undefined,
      max: 20,
      min: 5,
      idleTimeoutMillis: 60000,
      application_name: appMetadata.name+'telemetry-replica',
      defaultIdSort: false,
    },
  ) {
    super(dsConfig);
    this.addListener('connected', () => {
      console.log('Connected to Telemetry Database with Read Access');
      this.reconnectAttempts = 0;
    });
    this.addListener('error', (err: any) => {
      console.log(`ReaderTelemetryDbDataSource error:`, err);
      reconnect(async () => {this.reconnectAttempts++; await this.connect()}, {
        reconnectAttempts: this.reconnectAttempts,
        maxReconnectAttempts: TmDbDataSource.MAX_RECONNECT_ATTEMPTS,
        logPrefix: 'ReaderTelemetryDbDataSource'
      });
    });
  }
}


@lifeCycleObserver('datasource')
export class TmDbDataSourceMaster extends juggler.DataSource
  implements LifeCycleObserver {
  static dataSourceName = 'tm_db_master';
  private reconnectAttempts = 0;
  private static MAX_RECONNECT_ATTEMPTS = 50;

  constructor(
    @inject(CoreBindings.APPLICATION_METADATA) public appMetadata: ApplicationMetadata,
    @inject('datasources.config.tm_db_master', {optional: true})
    dsConfigMaster: object = {
      name: 'tm_db_master',
      connector: 'postgresql',
      url: '',
      host: process.env.TELEMETRY_DB_HOST_MASTER,
      port: process.env.TELEMETRY_DB_PORT_MASTER,
      user: process.env.TELEMETRY_DB_USER_MASTER,
      password: process.env.TELEMETRY_DB_PASSWORD_MASTER,
      database: process.env.TELEMETRY_DB_NAME_MASTER,
      ssl: process.env.DB_SSL === 'true' ? {
        mode: 'require',
        rejectUnauthorized: false,
      } : undefined,
      // max: 10,
      // min: 2,
      application_name: appMetadata.name + 'telemetry-master',
      defaultIdSort: false,
    },
  ) {
    super(dsConfigMaster);
    this.addListener('connected', () => {
      console.log('Connected to Telemetry Database with Write Access');
      this.reconnectAttempts = 0;
    });
    this.addListener('error', (err: any) => {
      console.log(`TelemetryDbDataSource error:`, err);
      reconnect(async () => {this.reconnectAttempts++; await this.connect()}, {
        reconnectAttempts: this.reconnectAttempts,
        maxReconnectAttempts: TmDbDataSourceMaster.MAX_RECONNECT_ATTEMPTS,
        logPrefix: 'TelemetryDbDataSource'
      });
    });
  }
}

@lifeCycleObserver('datasource')
export class InfraDbDataSource extends juggler.DataSource
  implements LifeCycleObserver {
  static dataSourceName = 'infra_db';
  private reconnectAttempts = 0;
  private static MAX_RECONNECT_ATTEMPTS = 100;

  constructor(
    @inject(CoreBindings.APPLICATION_METADATA) public appMetadata: ApplicationMetadata,
    @inject('datasources.config.infra_db', {optional: true})
    dsConfig: object = {
      name: 'infra_db',
      connector: 'postgresql',
      url: '',
      host: process.env.INFRA_DB_HOST,
      port: process.env.INFRA_DB_PORT,
      user: process.env.INFRA_DB_USER,
      password: process.env.INFRA_DB_PASSWORD,
      database: process.env.INFRA_DB_NAME,
      ssl: process.env.DB_SSL === 'true' ? {
        mode: 'require',
        rejectUnauthorized: false,
      } : undefined,
      max: 10,
      min: 3,
      idleTimeoutMillis: 60000,
      application_name: appMetadata.name+'infra-replica',
      defaultIdSort: false,
    },
  ) {
    super(dsConfig);
    this.addListener('connected', () => {
      console.log('Connected to Infra Database with Read Access');
      this.reconnectAttempts = 0;
    });
    this.addListener('error', (err: any) => {
      console.log(`ReaderInfraDbDataSource error:`, err);
      reconnect(async () => {this.reconnectAttempts++; await this.connect()}, {
        reconnectAttempts: this.reconnectAttempts,
        maxReconnectAttempts: InfraDbDataSource.MAX_RECONNECT_ATTEMPTS,
        logPrefix: 'ReaderInfraDbDataSource'
      });
    });
  }
}

@lifeCycleObserver('datasource')
export class InfraDbDataSourceMaster extends juggler.DataSource
  implements LifeCycleObserver {
  static dataSourceName = 'infra_db_master';
  private reconnectAttempts = 0;
  private static MAX_RECONNECT_ATTEMPTS = 50;

  constructor(
    @inject(CoreBindings.APPLICATION_METADATA) public appMetadata: ApplicationMetadata,
    @inject('datasources.config.infra_db_master', {optional: true})
    dsConfigMaster: object = {
      name: 'infra_db_master',
      connector: 'postgresql',
      url: '',
      host: process.env.INFRA_DB_HOST_MASTER,
      port: process.env.INFRA_DB_PORT_MASTER,
      user: process.env.INFRA_DB_USER_MASTER,
      password: process.env.INFRA_DB_PASSWORD_MASTER,
      database: process.env.INFRA_DB_NAME_MASTER,
      ssl: process.env.DB_SSL === 'true' ? {
        mode: 'require',
        rejectUnauthorized: false,
      } : undefined,
      // max: 10,
      // min: 2,
      application_name: appMetadata.name + 'infra-master',
      defaultIdSort: false,
    },
  ) {
    super(dsConfigMaster);
    this.addListener('connected', () => {
      console.log('Connected to Infra Database with Write Access');
      this.reconnectAttempts = 0;
    });
    this.addListener('error', (err: any) => {
      console.log(`InfraDbDataSource error:`, err);
      reconnect(async () => {this.reconnectAttempts++; await this.connect()}, {
        reconnectAttempts: this.reconnectAttempts,
        maxReconnectAttempts: InfraDbDataSourceMaster.MAX_RECONNECT_ATTEMPTS,
        logPrefix: 'InfraDbDataSource'
      });
    });
  }
}

const reconnect = (callback: () => Promise<void>, options: {reconnectAttempts: number, maxReconnectAttempts: number, logPrefix: string}) => new Promise(async (resolve, reject) => {
  const {reconnectAttempts, maxReconnectAttempts, logPrefix} = options;
  try {
    if (reconnectAttempts >= maxReconnectAttempts) {
      console.error(`${logPrefix}: Max reconnection attempts (${maxReconnectAttempts}) reached. Exiting process.`);
      process.exit(1);
    }

    console.log(`${logPrefix}: Reconnect attempt ${reconnectAttempts} of ${maxReconnectAttempts}`);

    await new Promise((resolve, reject) => {
      setTimeout(() => {resolve(true);}, 5000);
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
