import {Entity, model, property, hasMany} from '@loopback/repository';
import {Network} from '../network';
import {BlockNetwork} from '../block-network';

@model({
  settings: {
    strict: true,
    postgresql: {schema: 'public', table: 'BlockClient'},
  }
})
export class BlockClient extends Entity {
  @property({
    type: 'number',
    id: true,
    generated: true,
    postgresql: {
      columnName: 'block_client_id',
    }
  })
  blockClientId?: number;

  @property({
    type: 'string',
    required: true,
    postgresql: {
      columnName: 'client_name',
    }
  })
  clientName: string;

  @property({
    type: 'string',
    required: true,
    default: 'wireless',
    postgresql: {
      columnName: 'client_type',
    }
  })
  clientType: string;

  @property({
    type: 'string',
    required: true,
    postgresql: {
      columnName: 'mac',
    }
  })
  mac: string;

  @property({
    type: 'boolean',
    default: true,
    postgresql: {
      columnName: 'is_active',
      default: true,
    }
  })
  isActive?: boolean;

  @hasMany(() => Network, {through: {model: () => BlockNetwork,keyFrom: 'blockClientId',keyTo: 'networkId'}})
  networks: Network[];
  // Define well-known properties here

  // Indexer property to allow additional data
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  [prop: string]: any;

  constructor(data?: Partial<BlockClient>) {
    super(data);
  }
}

export interface BlockClientRelations {
  // describe navigational properties here
  networks: Network[],
}

export type BlockClientWithRelations = BlockClient & BlockClientRelations;
