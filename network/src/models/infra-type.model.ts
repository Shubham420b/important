import {Entity, model, property} from '@loopback/repository';

@model({
  settings: {
    postgresql: {schema: 'public', table: 'InfraType'},
    strict: true,
  }
})
export class InfraType extends Entity {
  @property({
    type: 'number',
    id: true,
    postgresql: {
      columnName: 'infra_type_id',
    }
  })
  infraTypeId?: number;

  @property({
    type: 'string',
    required: true,
    postgresql: {
      columnName: 'infra_type',
    }
  })
  infraType: string;

  @property({
    type: 'number',
    required: true,
    postgresql: {
      columnName: 'LAN',
    }
  })
  lanPort: number;


  @property({
    type: 'object',
    required: true,
    postgresql: {
      columnName: 'ports',
      dataType: 'json',
      nullable: false
    }
  })
  ports: object;

  @property({
    type: "number",
    postgresql: {
      columnName: 'infra_category',
    }
  })
  infraCategory: number;

  @property({
    type: "number",
    required: true,
    postgresql: {
      columnName: "uplink",
    },
  })
  uplinkPort: number;

  @property({
    type: "number",
    required: true,
    postgresql: {
      columnName: "USB",
    },
  })
  usbPort: number;

  @property({
    type: 'array',
    itemType: 'string',
    default:[],
    postgresql: {
      columnName: 'bands',
    }
  })
  bands?: any;

  @property({
    type: "string",
    required: true,
    postgresql: {
      columnName: "tip_device_type",
    },
  })
  tipDeviceType: string;


  // Define well-known properties here

  // Indexer property to allow additional data
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  [prop: string]: any;

  constructor(data?: Partial<InfraType>) {
    super(data);
  }
}

export interface InfraTypeRelations {
  // describe navigational properties here
}

export type InfraTypeWithRelations = InfraType & InfraTypeRelations;
