import {Entity, model, property} from '@loopback/repository';

@model()
export class Status extends Entity {
  @property({
    type: 'number',
    id: true,
    generated: false,
    required: true,
    postgresql: {
      columnName: 'status_id',
      generated: false,
    }
  })
  statusId: number;

  @property({
    type: 'string',
    required: true,
    postgresql: {
      columnName: 'name',
    }
  })
  name: string;

  @property({
    type: 'array',
    itemType: 'string',
    postgresql: {
      columnName: 'tag',
      dataType: 'varchar[]',
    }
  })
  tag?: string[];

  @property({
    type: 'boolean',
    default: true,
    postgresql: {
      columnName: 'user_settable',
      default: true,
    }
  })
  userSettable?: boolean;

  constructor(data?: Partial<Status>) {
    super(data);
  }
}

export interface StatusRelations {
  // describe navigational properties here
}

export type StatusWithRelations = Status & StatusRelations;
