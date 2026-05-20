import {Entity, model, property} from '@loopback/repository';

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
