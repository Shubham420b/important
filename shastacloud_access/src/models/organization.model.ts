import {
  belongsTo,
  Entity,
  hasMany,
  model,
  property,
} from "@loopback/repository";

import {
  orgDisplayNameMaxLength,
  orgDisplayNameMinLength,
} from "../constants/string";

import { Infrastructure } from "./infrastructure.model";

import { Venue } from "./venue.model";

const orgIdProperty = {
  type: "integer",
  minimum: 1,
};

export const orgIdPathProperty: any = {
  name: 'id',
  in: 'path',
  required: true,
  description: 'Organization ID',
  schema: {type: 'number', minimum: 1}
}

export const parentOrgIdProperty = {
  type: "integer",
  minimum: 1,
};

export const getAlarmsQueryProperty: any = {
  name: "getAlarms",
  in: "query",
  description: "Set true to return list of Orgs having alarms",
  schema: { type: "boolean", default: false },
};
export const getCurrentOrgProperty: any = {
  name: "getCurrentOrg",
  in: "query",
  description: "Set true to include current org",
  schema: { type: "boolean", default: false },
};
export const searchOrgProperty: any = {
  name: "search",
  in: "query",
  description: "Search by Org/Venue name",
  schema: { type: "string", minimum: 2 },
};

export const orgColumnProperty: any = {
  name: "columns",
  in: "query",
  description:
    "Comma seperated list of Columns [State, Operations, Country, Venues, Infrastructure, Live Sites, Proposed Amt, Proposed Subscription, Alarms,Design Sites, Deployment Sites, UpTime, Tasks, CreatedAt]",
  schema: { type: "string" },
};

export const orgFilterProperty: any = {
  name: "filter",
  in: "query",
  description: "Filter by",
  schema: {
    type: "string",
    enum: ["All", "Critical", "Major", "Issues", "Offline","Opportunity", "Onboarding", "Live", "Disabled"],
    default: "All",
  },
};

export const orgOrderProperty: any = {
  name: "order",
  in: "query",
  description: "Sorting order",
  schema: { type: "string", enum: ["DESC", "ASC"],default: "ASC" },
};

export const orderByOrgProperty: any = {
  name: "orderBy",
  in: "query",
  description: "Sorting key",
  schema: {
    type: "string",
    enum: [
      "Name",
      "Venues",
      "Infrastructure",
      "Country",
      "Live Sites",
      "State",
      "Alarms",
      "Deployment Sites", 
      "Design Sites",
      "CreatedAt"
    ],
  },
};

const orgDisplayNameProperty = {
  type: "string",
  minLength: orgDisplayNameMinLength,
  maxLength: orgDisplayNameMaxLength,
};

const isActiveProperty = {
  type: "boolean",
};

export const orgTypeIdProperty = {
  type: "integer",
  minimum: 1,
};

export const orgStateProperty = {
  type: "integer",
  minimum: 1,
};

export const organizationProperty = {
  orgId: orgIdProperty,
  orgDisplayName: orgDisplayNameProperty,
  isActive: isActiveProperty,
  parentOrgId: parentOrgIdProperty,
  orgTypeId: orgTypeIdProperty,
  state: orgStateProperty,
};

export const organizationResponseProperty = {
  ...organizationProperty,
};
export const organizationRequestProperty = {
  ...organizationProperty,
};

@model({
  settings: {
    postgresql: { schema: "public", table: "Organization" },
    foreignKeys: {
      fkOrgId: {
        name: "fk_org_id",
        entity: "Organization",
        entityKey: "org_id",
        foreignKey: "parent_org_id",
        onDelete: "CASCADE",
        onUpdate: "SET NULL",
      },
    },
  },
})
export class Organization extends Entity {
  @property({
    type: "number",
    id: true,
    postgresql: {
      columnName: "org_id",
    },
  })
  orgId?: number;

  @property({
    type: "string",
    required: true,
    postgresql: {
      columnName: "display_name",
    },
  })
  orgDisplayName: string;

  @property({
    type: "boolean",
    default: true,
    postgresql: {
      columnName: "is_active",
      nullable: "YES",
      default: true,
    },
  })
  isActive?: boolean;

  @property({
    type: "number",
    postgresql: {
      columnName: "org_type_id",
      dataType: "integer",
      nullable: "YES",
    },
  })
  orgTypeId: number;

  @property({
    type: "number",
    postgresql: {
      columnName: "state",
      dataType: "integer",
      nullable: "YES",
    },
  })
  state: number;


  @property({
    type: "string",
    postgresql: {
      columnName: "country",
      dataType: "text",
      nullable: "YES",
    },
  })
  country: string;

  @property({
    type: "boolean",
    default: true,
    postgresql: {
      columnName: "leaf_node",
      nullable: "YES",
      default: true,
    },
  })
  leafNode?: boolean;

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
    type: "string",
    postgresql: {
      columnName: "notes",
      dataType: "text",
      nullable: "YES",
    },
  })
  notes: string;

  @property({
    type: "date",
    default: () => new Date(),
    postgresql: {
      columnName: "created_at",
    },
  })
  createdAt?: Date;

  @property({
    type: "number",
    postgresql: {
      columnName: "msp_id",
      dataType: "integer",
      nullable: "YES",
    },
  })
  mspId: number;

  @property({
    type: 'object',
    postgresql: {
      columnName: 'address',
      dataType: 'jsonb',
      nullable: 'YES',
    }
  })
  orgAddress: object;
  

  @property({
    type: "number",
    postgresql: {
      columnName: "parent_path",
      nullable: "YES",
      dataType: "integer[]",
    },
  })
  parentPath: number[];
  
  @belongsTo(
    () => Organization,
    { name: "parentOrg" },
    { name: "parent_org_id" }
  )
  parentOrgId?: number;

  @hasMany(() => Organization, { keyTo: "parentOrgId" })
  subOrganizations: Organization[];

  @hasMany(() => Venue, { keyTo: "orgId" })
  manyVenues: Venue[];

  @hasMany(() => Infrastructure, { keyTo: "orgId" })
  manyInfrastructures: Infrastructure[];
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
  manyVenues?: Venue[];
  manyInfrastructures: Infrastructure[];
  parentOrg?: Organization;
}

export type OrganizationWithRelations = Organization & OrganizationRelations;
