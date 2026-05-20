import {Entity, model, property, belongsTo, hasMany} from '@loopback/repository';
import { getJsonSchema, SchemaObject } from '@loopback/rest';
import { dateMaxLength, floorPlanMaxLength, maxLength, minLengthString, tipVenueIdMaxLength, venueNameMaxLength, notesPropertyLength } from '../constants/string';
import {AddressSchemaRequest, AddressSchemaResponse} from './address.model';
import {dateProperty, isActiveProperty, leafNodeProperty, levelProperty, Organization, orgIdProperty} from './organization.model';

/***
 * 
 * Model class for Venue
 * @file venue.model.ts
 * @description Define Venue's parameters.
 * @author Ajay Kumawat
 * @since 24 Jun 2022
 */

export enum VenueGroup {
  Unspecified = 0,
  Assembly = 1,
  Business = 2,
  Mercantile = 6
}

export enum VenueType {
  'Unspecified' = 0,
  'Retail Store' = 1,
  'Passenger Terminal' = 2,
  'Fire Station' = 3,
  'Shopping Mall' = 4,
  'Police Station' = 5,
  'Research and Development Facility' = 8
}

export function getVenueGroupValue(input: string | number | undefined | null): number | undefined {
  if (input === undefined || input === null) {
    return 0;
  }
  return typeof input === 'string' ? VenueGroup[input as keyof typeof VenueGroup] ?? 0 : input;
}

export function getVenueTypeValue(input: string | number | undefined | null): number | undefined {
  if (input === undefined || input === null) {
    return 0;
  }
  return typeof input === 'string' ? VenueType[input as keyof typeof VenueType] ?? 0 : input;
}

export function getVenueGroupName(value: number): string {
  return VenueGroup[value] || 'Unspecified';
}

export function getVenueTypeName(value: number): string {
  return VenueType[value] || 'Unspecified';
}

export const venueIdProperty = {
   type:'integer'
}
export const parentVenueIdProperty = {
  type: 'integer',
  minimum:0,
  description:'0 will be treated as no parent venue'
}
export const tipVenueIdProperty = {
  type: 'string',
  maxLength: tipVenueIdMaxLength
}
export const venueNameProperty = {
  type: 'string',
  maxLength: venueNameMaxLength,
  minLength:minLengthString,
//  pattern: "^[a-zA-Z]+(([',. -][a-zA-Z0-9 ])?[a-zA-Z0-9]*)*$"//'^[A-Za-z0-9]+$'
}

// export const floorPlanProperty = {
//   type: 'string',
//   maxLength: floorPlanMaxLength,
//   pattern:"^\\w+\\.(jpg|png|gif)$"//"[a-zA-Z_]*\\.[A-Za-z]{3}$"//"^[A-Za-z0-9]+\\.[A-Za-z]{3}$"
// }

export const radiusLocationProperty = {
  type:"string"
}

export const vstackProperty = {
    type: 'boolean',
    default: false
}
export const reasonProperty = {
  type: "string",
  maxLength: 255
}

export const venueTypeProperty = {
  type: "integer",
  enum: [1,2]
}


export const venueNotesProperty = {
  type: 'string',
  maxLength: notesPropertyLength
}

export const passpointProperty = {
  type: 'object',
  description: 'Passpoint configuration for venue',
  properties: {
    'venue_group': {
      type: 'string',
      description: 'Venue group identifier',
      enum: Object.keys(VenueGroup).filter(k => isNaN(Number(k))),
      example: 'Business',
    },
    'venue_type': {
      type: 'string',
      description: 'Venue type identifier',
      enum: Object.keys(VenueType).filter(k => isNaN(Number(k))),
      example: 'Shopping Mall',
    },
  },
}

export const venueProperty = {
  venueId:venueIdProperty,
  orgId:orgIdProperty,
  parentVenueId:parentVenueIdProperty,
  tipVenueId:tipVenueIdProperty,
  venueName:venueNameProperty,
  state: {
    type: "number",
    enum: [1,2,3,4],
},
  //floorPlan:floorPlanProperty,
  isActive:isActiveProperty,
  createdAt:dateProperty,
  updatedAt:dateProperty,
  level:levelProperty,
  leafNode:leafNodeProperty,
  radiusLocation: radiusLocationProperty,
  venueType: venueTypeProperty,
  reason: reasonProperty,
  venueNotes: venueNotesProperty,

  recipients: radiusLocationProperty,
  alarmNotifications: {
    type: 'boolean',
    default: false,
  },
  excludeBilling: {
    type: 'boolean',
    default: false,
  },
  vstack:vstackProperty,
  passpoint: passpointProperty
}

export const venueReponseProperty = {
  ...venueProperty,
  venueAddress:AddressSchemaResponse as SchemaObject,
  shippingAddress:AddressSchemaResponse as SchemaObject
}
export const venueRequestProperty = {
  ...venueProperty,
  venueAddress:AddressSchemaRequest as SchemaObject,
  shippingAddress:AddressSchemaRequest as SchemaObject
}
export const venueIdPathProperty: any ={
  name: 'id',
  in: 'path',
  description:'venueId',
  schema:{type:'integer'}
}

export const orgIdQueryProperty:any = {
  name: 'orgId',
  in: 'query',
  required:true,
  description: 'Get venues based on orgId', 
  schema: { type: 'integer', minimum:1},
} 
export const orderByProperty: any = {
    name: 'orderBy',
    in: 'query',
    description: 'Sort data by venueId, venueName infrastructureCount, createdAt, updatedAt',
    schema: {
      type: 'string',
      default: 'venueId',
      maxLength: 100,
      enum: ['venueId', 'venueName', 'infrastructureCount','createdAt','updatedAt']
    }
  }

@model({
  settings: {
    postgresql: {schema: 'public', table: 'Venue'},
    foreignKeys: {
      fkVenueId: {
        name: 'fk_venue_id',
        entity: 'Venue',
        entityKey: 'venue_id',
        foreignKey: 'parent_venue_id',
        onDelete: 'CASCADE',
        onUpdate: 'SET NULL'
      },
      fkVenueOrgId: {
        name: 'fk_venue_org_id',
        entity: 'Organization',
        entityKey: 'org_id',
        foreignKey: 'org_id',
        onDelete: 'CASCADE',
        onUpdate: 'SET NULL'
      },
    },
  }
})
export class Venue extends Entity {
  @property({
    type: 'number',
    id: true,
    generated: true,
    postgresql: {
      columnName: 'venue_id',
    }
  })
  venueId?: number;
  @property({
    type: 'string',
    postgresql: {
      columnName: 'tip_venue_id',
      nullable: 'YES',
    }
  })
  tipVenueId: string;
  @property({
    type: 'boolean',
    default: true,
    postgresql: {
      columnName: 'leaf_node',
    }
  })
  leafNode: boolean;
  @property({
    type: 'number',
    default: 1,
    postgresql: {
      columnName: 'level',
    }
  })
  level: number;
  @property({
    type: 'number',
    postgresql: {
      columnName: 'site_id',
    }
  })
  siteId: number;
  @property({
    type: 'string',
    required: true,
    postgresql: {
      columnName: 'name',
    }
  })
  venueName: string;
  @property({
    type: "string",
    required: true,
    postgresql: {
      columnName: "time_zone",
      nullable: 'NO',
    },
  })
  timeZone: string;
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
    type: 'boolean',
    default: false,
    postgresql: {
      columnName: 'exclude_billing',
      nullable: 'YES',
      default: false,
    }
  })
  excludeBilling?: boolean;


  @property({
    type: 'date',
    default: () => new Date(),
    postgresql: {
      columnName: 'created_at',
    }
  })
  createdAt?: Date
  @property({
    type: 'date',
    default: () => new Date(),
    postgresql: {
      columnName: 'updated_at',
    }
  })
  updatedAt?: Date

  @property({
    type: 'object',
    required: true,
    postgresql: {
      columnName: 'venue_address',
      dataType: 'json'
    }
  })
  venueAddress: object;
  @property({
    type: 'object',
    required: false,
    postgresql: {
      columnName: 'shipping_address',
      dataType: 'json'
    }
  })
  shippingAddress: object;

  @property({
    type: 'string',
    required: false,
    postgresql: {
      columnName: 'radius_location',
    }
  })
  radiusLocation: string;

  @property({
    type: 'number',
    default: 0,
    postgresql: {
      columnName: 'infrastructure_count',
    }
  })
  infrastructureCount: number;
  @property({
    type: 'number',
    default: 0,
    postgresql: {
      columnName: 'switch_count',
    }
  })
  switchCount: number;

  @property({
    type: 'number',
    postgresql: {
      columnName: 'venue_type',
      nullable: 'YES'
    }
  })
  venueType: number;

  @property({
    type: 'number',
    default: 4,
    postgresql: {
      columnName: 'state',
      nullable: 'YES'
    }
  })
  state: number;
  
  @property({
    type: 'string',
    postgresql: {
      columnName: 'reason',
      nullable: 'YES',
    }
  })
  reason?: string;

  @property({
    type: 'boolean',
    default: false,
    postgresql: {
      columnName: 'alarm_notifications',
      default: false,
    }
  })
  alarmNotifications: boolean;
  @property({
    type: 'boolean',
    default: false,
    postgresql: {
      columnName: 'vstack',
      default: false,
    }
  })
  vstack: boolean;
  @property({
    type: 'string',
    postgresql: {
      columnName: 'recipients',
      nullable: 'YES',
    }
  })
  recipients: string;

  @property({
    type: 'number',
    postgresql: {
      columnName: 'parent_venue_id',
    }
  })
  parentVenueId?: number;

  @property({
    type: 'number',
    postgresql: {
      columnName: 'org_id',
    }
  })
  orgId?: number;

  @property({
    type: 'string',
    reqired: false,
    postgresql: {
      columnName: 'venue_notes',
      nullable: 'YES',
    }
  })
  venueNotes: string;
  @property({
    type: 'object',
    required: false,
    postgresql: {
      columnName: 'passpoint',
      dataType: 'jsonb',
      nullable: 'YES',
    }
  })
  passpoint?: {
    'venue_group'?: number;
    'venue_type'?: number;
  };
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
    type: 'string',
    required: false,
    postgresql: {
      columnName: 'country',
      dataType: 'varchar',
      nullable: 'YES',
    },
  })
  country?: string;
  constructor(data?: Partial<Venue>) {
    super(data);
  }
}

export interface VenueRelations { 
}

export type VenueWithRelations = Venue & VenueRelations;
