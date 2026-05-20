import {Entity, model, property, belongsTo, hasMany} from '@loopback/repository';
import {dateMaxLength, minLengthString, venueNameMaxLength} from '../constants/string';
import {isActiveProperty, Organization} from './organization.model';
import {orgIdProperty, venueIdProperty} from './ticket.model';

/***
 *
 * Model class for Venue
 * @file venue.model.ts
 * @description Define Venue's parameters.
 * @author Ajay Kumawat
 * @since 24 Jun 2022
 */

export const subvenuesQueryProperty: any = {
  name: 'subvenues',
  in: 'query',
  required: false,
  description: 'subvenues boolean flag',
  schema: {type: 'boolean'},
}

export const venueTypeProperty = {
  type: 'integer'
}
export const venueStateProperty = {
  type: 'integer'
}
export const parentVenueIdProperty = {
  type: 'integer',
  minimum: 0,
  description: '0 will be treated as no parent venue'
}

export const levelProperty = {
  type: 'integer'
}

export const leafNodeProperty = {
  type: 'boolean'
}

export const venueNameProperty1 = {
  type: 'string',
  maxLength: venueNameMaxLength,
  minLength: minLengthString,
}

export const dateProperty = {
  type: 'string',
  format: 'date-time',
  maxLength: dateMaxLength
}

export const venueProperty = {
  venueId: venueIdProperty,
  orgId: orgIdProperty,
  parentVenueId: parentVenueIdProperty,
  venueName: venueNameProperty1,
  isActive: isActiveProperty,
  createdAt: dateProperty,
  updatedAt: dateProperty,
  level: levelProperty,
  leafNode: leafNodeProperty,
  venueType: venueTypeProperty
}

@model({
  settings: {
    postgresql: {schema: 'public', table: 'Venue'},
    foreignKeys: {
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
    postgresql: {
      columnName: 'venue_id',
    }
  })
  venueId?: number;

  @property({
    type: 'string',
    required: true,
    postgresql: {
      columnName: 'name',
    }
  })
  venueName: string;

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
    type: 'date',
    default: () => new Date(),
    postgresql: {
      columnName: 'created_at',
    }
  })
  createdAt?: Date;

  @property({
    type: 'date',
    default: () => new Date(),
    postgresql: {
      columnName: 'updated_at',
    }
  })
  updatedAt?: Date;

  // @property({
  //   type: 'object',
  //   required: true,
  //   postgresql: {
  //     columnName: 'venue_address',
  //     dataType: 'json'
  //   }
  // })
  // venueAddress: object;

  @property({
    type: 'number',
    postgresql: {
      columnName: 'parent_venue_id',
      nullable: 'YES'
    }
  })
  parentVenueId?: number;

  @property({
    type: 'number',
    postgresql: {
      columnName: 'venue_type',

    }
  })
  venueType?: number;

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
      columnName: 'site_id',
    }
  })
  siteId?: number;

  @belongsTo(() => Organization, {name: 'organization'}, {name: 'org_id'})
  orgId: number;

  constructor(data?: Partial<Venue>) {
    super(data);
  }
}

export interface VenueRelations {
  // describe navigational properties here

}

export type VenueWithRelations = Venue & VenueRelations;
