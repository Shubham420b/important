import {Entity, model, property} from '@loopback/repository';

@model({
  settings: {
    strict: true,
    postgresql: {schema: 'public', table: 'WiredPortNetworkMapping'},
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
      },
      fkPortId: {
        name: 'fk_port_id',
        entity: 'WiredPorts',
        entityKey: 'port_id',
        foreignKey: 'port_id',
        onDelete: 'CASCADE',
        onUpdate: 'SET NULL'
      },
    }
  }
})
export class WiredPortNetworkMapping extends Entity {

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
    type: 'number',
    required: true,
    id: true,
    postgresql: {
      columnName: 'port_id',
    }
  })
  portId: number;


  // Define well-known properties here

  // Indexer property to allow additional data
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  [prop: string]: any;

  constructor(data?: Partial<WiredPortNetworkMapping>) {
    super(data);
  }
}

export interface WiredPortNetworkMappingRelations {
  // describe navigational properties here
}

export type WiredPortNetworkMappingWithRelations = WiredPortNetworkMapping & WiredPortNetworkMappingRelations;
