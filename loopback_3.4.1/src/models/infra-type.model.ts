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
    type: "number",
    required: true,
    postgresql: {
      columnName: 'infra_category',
      nullable: 'NO'
    }
  })
  infraCategory: number;

  @property({
    type: 'string',
    postgresql: {
      columnName: 'color',
    }
  })
  color: string;

  @property({
    type: 'number',
    postgresql: {
      columnName: 'min_threshold',
      dataType: 'double precision',
    }
  })
  minimumThreshold: number;

  @property({
    type: 'number',
    postgresql: {
      columnName: 'throttling_threshold',
      dataType: 'double precision',
    }
  })
  throttlingThreshold: number;

  @property({
    type: 'number',
    postgresql: {
      columnName: 'danger_threshold',
      dataType: 'double precision',
    }
  })
  dangerThreshold: number;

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
