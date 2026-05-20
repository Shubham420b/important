import { Entity, hasMany, model, property } from "@loopback/repository";
import {
  orgDisplayNameMaxLength,
  orgDisplayNameMinLength,
  tipEntityIdMaxLength,
} from "../constants/string";
import { Infrastructure } from "./infrastructure.model";
import { Network } from "./network.model";
import { Profile } from "./profile.model";
import { Venue } from "./venue.model";

const orgIdProperty = {
  type: "integer",
  minimum: 1,
};
const orgDisplayNameProperty = {
  type: "string",
  minLength: orgDisplayNameMinLength,
  maxLength: orgDisplayNameMaxLength,
};
const tipEntityIdProperty = {
  type: "string",
  maxLength: tipEntityIdMaxLength,
};
const isActiveProperty = {
  type: "boolean",
};
export const organizationProperty = {
  orgId: orgIdProperty,
  orgDisplayName: orgDisplayNameProperty,
  vxLAN: isActiveProperty,
  orgTypeId: orgIdProperty,
  isActive: isActiveProperty,
};

const infrastructureProperty = {
  type: "object",
  properties:{
    1: {type: "integer", enum: [0,2], default: 0},
  }
}

const venueProperty = {
  type: "object",
  properties:{
    1: {
      type: "object",
      properties: {
        applied: {type: "boolean", default:false},
        allChildren: {type: "array", default: [], items: {type: "number"}},
        inheritance: {type: "integer", enum: [0,1,2], default: 0},
        children: {type: "array", default: [], items: {type: "number"}},
        infrastructures: {type: "array", default: [], items: {type: "number"}},
      }
    }
  }
}

export const organizationAssociationProperty = {
  infrastructure: infrastructureProperty,
  venue: venueProperty,
}

export const orgIdsFilterProperty : any = {
  name: 'orgIds',
  in: 'query',
  description: 'Org Ids must be comma seperated',
  schema: { type: 'string', maxLength: 100 }
}

@model({
  settings: {
    strict: true,
    postgresql: { schema: "public", table: "Organization" },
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
    type: "number",
    postgresql: {
      columnName: "org_type_id",
    },
  })
  orgTypeId?: number;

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
    type: "boolean",
    default: false,
    postgresql: {
      columnName: "vxlan",
      nullable: "YES",
      default: false,
    },
  })
  vxLAN: boolean;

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
      columnName: 'children',
      nullable: 'YES',
      dataType: 'integer[]'
    }
  })
  children: number[]

  @hasMany(() => Network, { keyTo: "orgId" })
  hasNetworks: Network[];

  @hasMany(() => Venue, { keyTo: "orgId" })
  hasVenues: Venue[];

  @hasMany(() => Infrastructure, { keyTo: "orgId" })
  manyInfrastructures: Infrastructure[];

  @hasMany(() => Profile, { keyTo: "orgId" })
  hasManyProfiles: Profile[];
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
  hasVenues?: Venue[];
  hasNetworks?: Network[];
  manyInfrastructures: Infrastructure[];
  hasManyProfiles: Profile[];
}

export type OrganizationWithRelations = Organization & OrganizationRelations;
