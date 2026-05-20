import {Entity, model, property} from '@loopback/repository';

@model({
  settings:
  {
    strict: true,
    postgresql: {schema: 'public', table: 'NetworkType'},
  }
})
export class NetworkType extends Entity {
  @property({
    type: 'number',
    id: true,
    generated: true,
    postgresql: {
      columnName: 'network_type_id',
    }
  })
  networkTypeId?: number;

  @property({
    type: 'string',
    required: true,
    postgresql: {
      columnName: 'network_type',
    }
  })
  networkTypeName: string;

  // Define well-known properties here

  // Indexer property to allow additional data
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  [prop: string]: any;

  constructor(data?: Partial<NetworkType>) {
    super(data);
  }
}

export interface NetworkTypeRelations {
  // describe navigational properties here
}

export type NetworkTypeWithRelations = NetworkType & NetworkTypeRelations;
