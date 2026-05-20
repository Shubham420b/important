import {Entity, model, property, hasMany} from '@loopback/repository';
import {Network, networkProperty} from './network.model';
import {BlockNetwork} from './block-network.model';

export const blockClientIdProperty = {
  type: "integer"
}

export const clientNameProperty = {
  type: "string",
  default: "Client Name",
}

export const macProperty = {
  type: "string",
  pattern: "[0-9a-fA-F]{12}$"
}

export const lastAccessProperty = {
  type: "string"
}

const idProperty = {
  type: "integer",
  minimum: 1,
}

const clientTypeProperty = {
  type: "string",
  default: "wireless",
  enum: ["wired", "wireless"]
}

export const clientTypeQueryProperty: any = {
  name: 'clientType',
  in: 'query',
  required: false,
  description: 'clientType must be string(wired and wireless)',
  schema: {type: 'string', enum: ["wired", "wireless"]}
}

const networkNameClientProperty = {
  type: 'string',
  default: "Network Name",
  minLength: 3,
  maxLength: 30,
  //pattern: "^[a-zA-Z0-9][a-zA-Z0-9_ '#@.-]*$"
}

export const blockClientIdPathProperty:any = {
  name: 'id',
  in: 'path',
  required:true,
  description: 'blockClientId',
  schema: { type: 'integer', minimum:1},
}

export const networkIdPathClientProperty:any = {
  name: 'networkId',
  in: 'path',
  required:true,
  description: 'networkId',
  schema: { type: 'integer', minimum:1},
}

export const orderByBlockClientProperty: any = {
  name: 'orderBy',
  required: true,
  in: 'query',
  description: 'Sort data by blockClientId, clientName, mac, networkName, lastAccess, bannedDate',
  schema: {
    type: 'string',
    default: 'blockClientId',
    maxLength: 100,
    enum: ['blockClientId', 'clientName', 'mac', 'networkName','lastAccess','bannedDate', 'clientType']
  }
}

export const searchBlockClientProperty: any = {
  name: 'search',
  in: 'query',
  required: false,
  description: 'Search by Client Name, mac address etc',
  schema: {
    type: 'string',
    minLength: 3,
  }
}

export const blockClientProperty = {
  blockClientId: blockClientIdProperty,
  networkId: idProperty,
  networkName: networkNameClientProperty,
  venueId: idProperty,
  clientName: clientNameProperty,
  clientType: clientTypeProperty,
  mac: macProperty,
  lastAccess: lastAccessProperty,
}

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
