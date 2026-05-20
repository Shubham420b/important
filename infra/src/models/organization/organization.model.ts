import { Entity, hasMany, model, property } from "@loopback/repository";
import { Infrastructure } from "../infrastructure";
import { Venue } from "../venue";
import {Profile} from '../profile';
import {Network} from '../network';
import {defaultOrgCapabilities} from './schema';

@model({
  settings: {
    postgresql: { schema: "public", table: "Organization" },
    strict: true,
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
      columnName: "tip_entity_id",
    },
  })
  tipEntityId: string;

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
    type: 'object',
    default: JSON.stringify(defaultOrgCapabilities),
    postgresql: {
      columnName: 'capabilities',
      dataType: 'jsonb',
    }
  })
  capabilities: {
    ols:{ok:boolean},
    vxlan:{ok:boolean},
    third_party_model:{ok:boolean} | any,
    ssh:{ap:boolean, switch:boolean} | any,
    passpoint?: {ok: boolean},
    advanced_passpoint?: {ok: boolean},
    rrm_advance_settings?: {ok: boolean},
    multi_passphrase?: {ok: boolean},
  };

  @property({
    type: "number",
    postgresql: {
      columnName: "org_type_id",
    },
  })
  orgTypeId?: number;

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
      columnName: 'top_msp_id',
    }
  })
  topMspId: number;
  @property({
    type: "number",
    postgresql: {
      columnName: "parent_path",
      nullable: "YES",
      dataType: "integer[]",
    },
  })
  parentPath: number[];

  @property({
    type: 'number',
    postgresql: {
      columnName: 'children',
      nullable: 'YES',
      dataType: 'integer[]'
    }
  })
  children: number[]
@property({
    type: 'number',
    postgresql: {
      columnName: 'level',
    }
  })
  level: number;
  @hasMany(() => Venue, { keyTo: "orgId" })
  hasVenues: Venue[];

  @hasMany(() => Infrastructure, { keyTo: "orgId" })
  manyInfrastructures: Infrastructure[];
 @hasMany(() => Network, { keyTo: "orgId" })
  hasNetworks: Network[];
  @hasMany(() => Profile, { keyTo: "orgId" })
  hasManyProfiles: Profile[];
  // Define well-known properties
  constructor(data?: Partial<Organization>) {
    super(data);
  }
}

export interface OrganizationRelations {
  // describe navigational properties here
  manyVenues?: Venue[];
  manyInfrastructures: Infrastructure[];
}

export type OrganizationWithRelations = Organization & OrganizationRelations;
