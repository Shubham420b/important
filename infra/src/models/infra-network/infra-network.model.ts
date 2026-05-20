import {Entity, model, property} from '@loopback/repository';
import {NETWORK_BANDS, NetworkBand} from './types';

@model({
  settings: {
    strict: true,
    postgresql: {schema: 'public', table: 'InfraNetwork'},
    foreignKeys:{
      fkNetworkTypeId: {
        name: 'fk_network_id',
        entity: 'Network',
        entityKey: 'network_id',
        foreignKey: 'network_id',
        onDelete: 'CASCADE',
        onUpdate: 'SET NULL'
      },
      fkOrgId: {
        name: 'fk_infra_item_id',
        entity: 'Infrastructure',
        entityKey: 'infra_item_id',
        foreignKey: 'infra_item_id',
        onDelete: 'CASCADE',
        onUpdate: 'SET NULL'
      }
    }
  }
})
export class InfraNetwork extends Entity {

  @property({
    type: 'number',
    required: true,
    id: true,
    postgresql: {
      columnName: 'network_id',
    }
  })
  networkId: number;

  @property({
    type: 'number',
    required: true,
    id: true,
    postgresql: {
      columnName: 'infra_item_id',
    }
  })
  infraItemId: number;

  @property({
    type: 'date',
    default: () => new Date(),
    postgresql: {
      columnName: 'attach_date'
    }
  })
  attachDate?: Date;

  @property({
    type: 'array',
    itemType: 'string',
    default:[],
    jsonSchema: {
      type: 'array',
      items: {
        type: 'string',
        enum: NETWORK_BANDS as unknown as string[],
      },
      uniqueItems: true,
    },
    postgresql: {
      columnName: 'bands',
      // Use text[] to store string array in PostgreSQL
      dataType: 'text[]',
      nullable: 'NO',
    },
  })
  bands: NetworkBand[];

  // Define well-known properties here

  // Indexer property to allow additional data
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  [prop: string]: any;

  constructor(data?: Partial<InfraNetwork>) {
    super(data);
  }
}

export interface InfraNetworkRelations {
  // describe navigational properties here
}

export type InfraNetworkWithRelations = InfraNetwork & InfraNetworkRelations;
