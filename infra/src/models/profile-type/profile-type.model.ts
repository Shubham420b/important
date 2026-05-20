import {Entity, model, property} from '@loopback/repository';

@model({
  settings: {
    postgresql: {schema: 'public', table: 'ProfileType'},
    strict: true,
  }
})
export class ProfileType extends Entity {
  @property({
    type: 'number',
    id: true,
    generated: true,
    postgresql: {
      columnName: 'profile_type_id',
    }
  })
  profileTypeId?: number;

  @property({
    type: 'string',
    required: true,
    postgresql: {
      columnName: 'profile_type_name',
    }
  })
  profileTypeName: string;

  // Define well-known properties here

  // Indexer property to allow additional data
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  [prop: string]: any;

  constructor(data?: Partial<ProfileType>) {
    super(data);
  }
}

export interface ProfileTypeRelations {
  // describe navigational properties here
}

export type ProfileTypeWithRelations = ProfileType & ProfileTypeRelations;
