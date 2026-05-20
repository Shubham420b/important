import {Entity, model, property} from '@loopback/repository';

@model({
  settings:
  {
    strict: true,
    postgresql: {schema: 'public', table: 'PasswordType'},
  }
})
export class PasswordType extends Entity {
  @property({
    type: 'number',
    id: true,
    generated: true,
    postgresql: {
      columnName: 'password_type_id',
    }
  })
  passwordTypeId?: number;

  @property({
    type: 'string',
    required: true,
    postgresql: {
      columnName: 'password_type',
    }
  })
  password_type: string;

  // Define well-known properties here

  // Indexer property to allow additional data
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  [prop: string]: any;

  constructor(data?: Partial<PasswordType>) {
    super(data);
  }
}

export interface PasswordTypeRelations {
  // describe navigational properties here
}

export type PasswordTypeWithRelations = PasswordType & PasswordTypeRelations;
