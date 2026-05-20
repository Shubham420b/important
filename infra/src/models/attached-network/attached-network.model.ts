import {Entity, model, property} from '@loopback/repository';
import {NETWORK_BANDS, NetworkBand} from '../infra-network';

@model({
  settings: {
    strict: true,
    postgresql: {schema: 'public', table: 'AttachedNetwork'},
    fkNetworkId: {
      name: 'fk_network_id',
      entity: 'Network',
      entityKey: 'networkId',
      foreignKey: 'networkId',
      onDelete: 'CASCADE',
      onUpdate: 'SET NULL'
    },
    fkVenueId: {
      name: 'fk_venue_id',
      entity: 'Venue',
      entityKey: 'venueId',
      foreignKey: 'venueId',
      onDelete: 'CASCADE',
      onUpdate: 'SET NULL'
    }
  }
})
export class AttachedNetwork extends Entity {
  @property({
    type: 'number',
    id: true,
    generated: true,
  })
  id?: number;

  @property({
    type: 'number',
  })
  networkId?: number;

  @property({
    type: 'number',
  })
  venueId?: number;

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

  constructor(data?: Partial<AttachedNetwork>) {
    super(data);
  }
}

export interface AttachedNetworkRelations {
  // describe navigational properties here
}

export type AttachedNetworkWithRelations = AttachedNetwork & AttachedNetworkRelations;
