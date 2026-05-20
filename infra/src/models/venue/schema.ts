import {minLengthString, tipVenueIdMaxLength, venueNameMaxLength} from '../../constants/string';

const venueIdProperty = {
    type: 'integer'
}
const orgIdProperty = {
    type: 'integer',
    minimum: 1
}
const tipVenueIdProperty = {
    type: 'string',
    maxLength: tipVenueIdMaxLength,
    nullable: true
}
export const childrenQueryProperty : any = {
    name: 'children',
    in: 'query',
    description: 'Set if child venues should be included or not',
    schema: { type: 'boolean', default: false }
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
    schema: { type: 'string', maxLength: 10000 }
  }
const venueNameProperty = {
    type: 'string',
    maxLength: venueNameMaxLength,
    minLength: minLengthString,
}
const venueTypeProperty = {
    type: 'integer'
}
export const defaultProperty = {
    type: 'boolean'
}
export const passpointProperty = {
  type: 'object',
  description: 'Passpoint configuration for venue',
  properties: {
    'venue_group': {
      type: 'number',
      description: 'Venue group identifier',
      example: 2,
    },
    'venue_type': {
      type: 'number',
      description: 'Venue type identifier',
      example: 5,
    },
  },
}
export const venueProperty = {
    venueId: venueIdProperty,
    orgId: orgIdProperty,
    tipVenueId: tipVenueIdProperty,
    siteId: venueIdProperty,
    venueName: venueNameProperty,
    venueType: venueTypeProperty,
    timeZone: {type: 'string'},
    venueAddress: {type: 'object'},
    radiusLocation: {type: 'string'},
    vstack: {type: 'boolean'},
    parentVenueId: {type: 'number', nullable: true},
    parentPath: {type: 'array', items: {type: 'number'}},
    passpoint: passpointProperty
}
