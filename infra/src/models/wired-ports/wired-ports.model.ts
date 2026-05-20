import {Entity, model, property} from '@loopback/repository';

@model({
  settings: {
    strict: true,
    postgresql: {schema: 'public', table: 'WiredPorts'},
    foreignKeys:{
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
export class WiredPorts extends Entity {

  @property({
    type: 'number',
    required: true,
    id: true,
    postgresql: {
      columnName: 'port_id',
    }
  })
  portId: number;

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
    type: 'string',
    postgresql: {
      columnName: 'port_name',
    }
  })
  portName: string;

  @property({
    type: 'object',
    required: true,
    postgresql: {
      columnName: 'port_config',
      dataType: 'jsonb',
      nullable: false
    }
  })
  portConfig: object;

  @property({
    type: 'string',
    length: 255,
    postgresql: {
      columnName: 'notes',
      dataType: 'text',
      nullable: true
    },
  })
  notes?: string;

  // Define well-known properties here

  // Indexer property to allow additional data
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  [prop: string]: any;

  constructor(data?: Partial<WiredPorts>) {
    super(data);
  }
}

export interface WiredPortsRelations {
  // describe navigational properties here
}

export type WiredPortsWithRelations = WiredPorts & WiredPortsRelations;
