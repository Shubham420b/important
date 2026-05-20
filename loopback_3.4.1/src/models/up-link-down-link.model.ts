import {Entity, model, property} from '@loopback/repository';

@model({
  settings: {
    strict: true, postgresql: {schema: 'public', table: 'device_counters'},
  }
})
export class UpLinkDownLink extends Entity {
  @property({
    type: 'string',
    id: true,
    postgresql: {
      columnName: 'device_serial',
    }
  })
  device_serial?: string;
  
  @property({
    type: 'bigint',
    required: true,
    postgresql: {
      columnName: 'collisions',
    }
  })
  collisions: bigint;

  @property({
    type: 'bigint',
    postgresql: {
      columnName: 'multicast',
    }
  })
  multicast: bigint;

  @property({
    type: 'bigint',
    postgresql: {
      columnName: 'rx_bytes',
    }
  })
  rx_bytes: bigint;

  @property({
    type: 'bigint',
    postgresql: {
      columnName: 'rx_dropped',
    }
  })
  rx_dropped: bigint;

  @property({
    type: 'bigint',
    postgresql: {
      columnName: 'rx_errors',
    }
  })
  rx_errors: bigint;

  @property({
    type: 'bigint',
    postgresql: {
      columnName: 'rx_packets',
    }
  })
  rx_packets: bigint;

  @property({
    type: 'bigint',
    postgresql: {
      columnName: 'tx_bytes',
    }
  })
  tx_bytes: bigint;

  @property({
    type: 'bigint',
    postgresql: {
      columnName: 'tx_dropped',
    }
  })
  tx_dropped: bigint;

  @property({
    type: 'bigint',
    postgresql: {
      columnName: 'tx_errors',
    }
  })
  tx_errors: bigint;

  @property({
    type: 'bigint',
    postgresql: {
      columnName: 'tx_packets',
    }
  })
  tx_packets: bigint;


  @property({
    type: 'string',
    postgresql: {
      columnName: 'name',
    }
  })
  name: string;

  @property({
    type: 'date',
    postgresql: {
      columnName: 'ingestion_timestamp',
    }
  }) 
  ingestion_timestamp?: Date
  
  constructor(data?: Partial<UpLinkDownLink>) {
    super(data);
  }
}

export interface UpLinkDownLinkRelations {
  // describe navigational properties here
}

export type UpLinkDownLinkWithRelations = UpLinkDownLink & UpLinkDownLinkRelations;
