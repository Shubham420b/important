import {belongsTo, Entity, hasMany, model, property} from '@loopback/repository';
import {SchemaObject} from '@loopback/rest';
import {minLengthString, tipVenueIdMaxLength, venueNameMaxLength} from '../constants/string';
import {AddressSchemaRequest} from './address.model';
import {AttachedNetwork} from './attached-network.model';
import {Infrastructure} from './infrastructure.model';
import {Network} from './network.model';
import {Organization} from './organization.model';
import {isActiveProperty} from './profile.model';




export const venueIdProperty = {
  type: 'integer'
}
const orgIdProperty = {
  type: 'integer',
  minimum: 1
}
const tipVenueIdProperty = {
  type: 'string',
  maxLength: tipVenueIdMaxLength
}
const venueNameProperty = {
  type: 'string',
  maxLength: venueNameMaxLength,
  minLength: minLengthString,
}
export const venueProperty = {
  venueId: venueIdProperty,
  orgId: orgIdProperty,
  venueName: venueNameProperty,
  venueAddress: AddressSchemaRequest as SchemaObject,
  isActive: isActiveProperty


}

export const childrenQueryProperty : any = {
  name: 'children',
  in: 'query',
  description: 'Set if child organizations should be included or not',
  schema: { type: 'boolean', default: false }
}

export const venueIdQueryProperty: any = {
  name: "venueId",
  in: "query",
  description: "venueId",
  schema: { type: "integer", minimum: 1 },
};

export const venueIdPathProperty: any = {
  name: 'venueId',
  in: 'path',
  description: 'venueId',
  schema: {type: 'integer'}
}

export const venueIdIdProperty: any = {
  name: 'id',
  in: 'path',
  description: 'venueId',
  schema: {type: 'integer'}
}

export const venueIdFilter:any = {
  name: 'venueIds',
  in: 'query',
  description: 'Venue Ids must be comma seperated',
  schema: { type: 'string', maxLength: 100 }
}
@model(
  {
    settings: {
      strict: true,
      postgresql: {schema: 'public', table: 'Venue'},
      foreignKeys: {
        fkOrgId: {
          name: 'fk_org_id',
          entity: 'Organization',
          entityKey: 'org_id',
          foreignKey: 'org_id',
          onDelete: 'CASCADE',
          onUpdate: 'SET NULL'
        }
      },
    },
  })
export class Venue extends Entity {
  @property({
    type: 'number',
    id: true,
    postgresql: {
      columnName: 'venue_id',
    }
  })
  venueId?: number;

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
      columnName: 'children',
      nullable: 'YES',
      dataType: 'integer[]'
    }
  })
  children: number[]

  @property({
    type: 'string',
    required: true,
    postgresql: {
      columnName: 'name',
    }
  })
  venueName: string;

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
    index: true,
    default: 0,
    nullable: true,
    postgresql: {
      columnName: 'rf_profile_id',
      nullable: 'YES',
    }
  })
  rfProfileId?: number;

  @property({
    type: 'number',
    index: true,
    default: 0,
    nullable: true,
    postgresql: {
      columnName: 'ap_profile_id',
      nullable: 'YES',
    }
  })
  apProfileId?: number;

  @property({
    type: 'number',
    index: true,
    default: 0,
    nullable: true,
    postgresql: {
      columnName: 'switch_profile_id',
      nullable: 'YES',
    }
  })
  switchProfileId?: number;

  @property({
    type: 'string',
    required: true,
    postgresql: {
      columnName: 'radius_location',
    }
  })
  radiusLocation: string;

  @property({
    type: 'number',
    postgresql: {
        columnName: 'site_id',
    }
  })
  siteId?: number;

  @property({
    type: "string",
    postgresql: {
      columnName: "time_zone",
    },
  })
  timeZone: string;

  @belongsTo(() => Organization, {name: 'organization'}, {name: 'org_id'})
  orgId: number;

  @hasMany(() => Infrastructure, {keyTo: 'venueId'})
  manyInfrastructure: Infrastructure[];

  @hasMany(() => Network,
    {
      through: {
        model: () => AttachedNetwork,
        keyFrom: 'venueId',
        keyTo: 'networkId'
      },
    }
  )
  hasNetworks: Network[];

  // Define well-known properties here

  // Indexer property to allow additional data
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  [prop: string]: any;

  constructor(data?: Partial<Venue>) {
    super(data);
  }
}

export interface VenueRelations {
  // describe navigational properties here
  manyInfrastructure?: Infrastructure[],
  hasNetworks: Network[],
  organization?: Organization,
}

export type VenueWithRelations = Venue & VenueRelations;
