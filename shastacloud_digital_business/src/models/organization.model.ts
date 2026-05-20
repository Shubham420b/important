import {belongsTo, Entity, hasMany, model, property} from '@loopback/repository';
import {orgDisplayNameMaxLength, orgDisplayNameMinLength} from '../constants/string';

const orgIdProperty = {
  type: 'integer',
  minimum: 1
}

const orgTypeIdProperty = {
  type: 'integer',
  minimum: 1,
  enum:[1,2,3]
}

const orgDisplayNameProperty = {
  type: 'string',
  minLength: orgDisplayNameMinLength,
  maxLength: orgDisplayNameMaxLength,
}

export const isActiveProperty = {
  type: 'boolean'
}
export const organizationProperty = {
  orgId: orgIdProperty,
  orgDisplayName: orgDisplayNameProperty,
  orgTypeId: orgTypeIdProperty,
  isActive: isActiveProperty

}

@model({
  settings: {
    strict: true,
    postgresql: {schema: 'public', table: 'Organization'},
  }
})
export class Organization extends Entity {
  @property({
    type: 'number',
    id: true,
    postgresql: {
      columnName: 'org_id',
    }
  })
  orgId?: number;


  @property({
    type: 'string',
    required: true,
    postgresql: {
      columnName: 'display_name',
    }
  })
  orgDisplayName: string;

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
    type: 'number',
    nullable: true,
    postgresql: {
      columnName: 'parent_org_id',
      nullable: 'YES'
    }
  })
  parentOrgId?: number;

  @property({
    type: 'number',
    postgresql: {
      columnName: 'org_type_id',
    }
  })
  orgTypeId?: number;

  @property({
    type: "number",
    postgresql: {
      columnName: "children",
      nullable: "YES",
      dataType: "integer[]",
    },
  })
  children: number[];

  @property({
    type: 'number',
    postgresql: {
      columnName: 'top_msp_id',
    }
  })
  topMspId?: number;

  @hasMany(() => Organization, {keyTo: 'parentOrgId'},)
  subOrganizations: Organization[];
  // Define well-known properties here

  // Indexer property to allow additional data
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  [prop: string]: any;

  constructor(data?: Partial<Organization>) {
    super(data);
  }
}

export interface OrganizationRelations {
  // describe navigational properties here
}

export type OrganizationWithRelations = Organization & OrganizationRelations;
