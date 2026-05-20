import {Entity, model, property} from '@loopback/repository';

export const networkTypeIdProperty = {
  type: 'integer'
}

export const networkTypeNameProperty = {
  type: 'string'
}

export const networkTypeProperty = {
  networkId: networkTypeIdProperty,
  networkTypeName: networkTypeNameProperty
}
export const networkTypeQueryProperty: any = {
  name: 'networkType',
  in: 'query',
  required: false,
  description: 'NetworkType must be comma seperated',
  schema: {type: 'string', maxLength: 100}
}
export const bandTypeQueryProperty: any = {
  name: 'bandType',
  in: 'query',
  required: false,
  description: 'BandType must be comma seperated',
  schema: {type: 'string', maxLength: 100}
}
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
