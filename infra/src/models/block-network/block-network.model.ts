import {Entity, model, property} from '@loopback/repository';

@model({
  settings: {
    strict: true,
    postgresql: {schema: 'public', table: 'BlockNetwork'},
    fkNetworkTypeId: {
      name: 'fk_network_id',
      entity: 'Network',
      entityKey: 'network_id',
      foreignKey: 'network_id',
      onDelete: 'CASCADE',
      onUpdate: 'SET NULL'
    },
    fkOrgId: {
      name: 'fk_block_client_id',
      entity: 'BlockClient',
      entityKey: 'block_client_id',
      foreignKey: 'block_client_id',
      onDelete: 'CASCADE',
      onUpdate: 'SET NULL'
    }
  }
})
export class BlockNetwork extends Entity {

  @property({
    type: 'number',
    required: true,
    postgresql: {
      columnName: 'network_id',
    }
  })
  networkId: number;

  @property({
    type: 'number',
    required: true,
    postgresql: {
      columnName: 'block_client_id',
    }
  })
  blockClientId: number;

  @property({
    type: 'date',
    default: () => new Date(),
    postgresql: {
      columnName: 'banned_date',
    }
  })
  bannedDate?: string;

  @property({
    type: 'date',
    postgresql: {
      columnName: 'last_access',
    }
  })
  lastAccess?: string;

  // Define well-known properties here

  // Indexer property to allow additional data
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  [prop: string]: any;

  constructor(data?: Partial<BlockNetwork>) {
    super(data);
  }
}

export interface BlockNetworkRelations {
  // describe navigational properties here
}

export type BlockNetworkWithRelations = BlockNetwork & BlockNetworkRelations;
