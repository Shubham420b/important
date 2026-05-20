import {belongsTo, Entity, model, property} from '@loopback/repository';
import {auth0UserIdMaxLength, emailMaxLength, phoneMaxLength, userNameMaxLength} from '../constants/string';
import {Organization} from './organization.model';
const orgIdProperty = {
  type: 'integer',
  minimum: 1
}

export const userIdProperty = {
  type: 'string',
  maxLength: auth0UserIdMaxLength
}
export const userNameProperty = {
  type: 'string',
  maxLength: userNameMaxLength,
  // pattern: "^[a-zA-Z]+(([',. -][a-zA-Z ])?[a-zA-Z0-9]*)*$"
}
const phoneProperty = {
  type: 'string',
  maxLength: phoneMaxLength,

  description: 'Phone number is validate internally'
  // pattern: "^[a-zA-Z]+(([',. -][a-zA-Z ])?[a-zA-Z]*)*$"//"/^([a-zA-Z]{2,}\s[a-zA-Z]{1,}'?-?[a-zA-Z]{2,}\s?([a-zA-Z]{1,})?)"//'\S(.*\S)?'//'^(\S.*\S|\S)*$',
}
const emailProperty = {
  type: 'string',
  maxLength: emailMaxLength,
  description: 'Email is validate internally',
  format: 'email'
  //pattern: '/^(([^<>()\[\]\\.,;:\s@"]+(\.[^<>()\[\]\\.,;:\s@"]+)*)|(".+"))@((\[[0-9]{1,3}\.[0-9]{1,3}\.[0-9]{1,3}\.[0-9]{1,3}\])|(([a-zA-Z\-0-9]+\.)+[a-zA-Z]{2,}))$/'
  // pattern: '^(("[\w-\s]+")|([\w-]+(?:\.[\w-]+)*)|("[\w-\s]+")([\w-]+(?:\.[\w-]+)*))(@((?:[\w-]+\.)*\w[\w-]{0,66})\.([a-z]{2,6}(?:\.[a-z]{2})?)$)|(@\[?((25[0-5]\.|2[0-4][0-9]\.|1[0-9]{2}\.|[0-9]{1,2}\.))((25[0-5]|2[0-4][0-9]|1[0-9]{2}|[0-9]{1,2})\.){2}(25[0-5]|2[0-4][0-9]|1[0-9]{2}|[0-9]{1,2})\]?$)'
}

const isActiveProperty = {
  type: 'boolean'
}
export const userProperty = {
  identityId: userIdProperty,
  name: userNameProperty,
  email: emailProperty,
  phone: phoneProperty,
  orgId: orgIdProperty,
  isActive: isActiveProperty
}
@model({
  settings: {
    strict: true, postgresql: {schema: 'public', table: 'Identity'},
    foreignKeys: {
      fkOrgId: {
        name: 'fk_org_id',
        entity: 'Organization',
        entityKey: 'org_id',
        foreignKey: 'org_id',
        onDelete: 'CASCADE',
        onUpdate: 'SET NULL'
      },
    },
  }
})
export class Identity extends Entity {
  @property({
    type: 'string',
    id: true,
    defaultFn: 'uuid',
    postgresql: {
      columnName: 'identity_id',
    }
  })
  identityId?: string;

  @property({
    type: 'string',
    required: true,
    postgresql: {
      columnName: 'name',
    }
  })
  name: string;

  @property({
    type: 'string',
    required: true,
    postgresql: {
      columnName: 'email',
    }
  })
  email: string;

  @property({
    type: 'boolean',
    default: true,
    postgresql: {
      columnName: 'is_active',
      nullable: 'YES',
      default: true,
    }
  })
  isActive?: boolean;

  @property({
    type: 'string',
    postgresql: {
      columnName: 'phone',
    }
  })
  phone?: string;

  @property({
    type: 'any',
    postgresql: {
      columnName: 'freshworks_user_id',
      nullable: 'YES',
    }
  })
  freshworksUserId: any;

  @belongsTo(() => Organization, {name: 'belongsToOrganization'}, {name: 'org_id'})
  orgId: number;
  // Define well-known properties here

  // Indexer property to allow additional data
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  [prop: string]: any;

  constructor(data?: Partial<Identity>) {
    super(data);
  }
}

export interface IdentityRelations {
  // describe navigational properties here
  belongsToOrganization: Organization
}

export type IdentityWithRelations = Identity & IdentityRelations;
