import {Entity, model, property, belongsTo} from '@loopback/repository';
import {Organization} from './organization.model';
import {ProfileType} from './profile-type.model';
import {apProfileConfigProperty, apProfilePatchProperty} from './approfile.constants';
import {rfProfileConfigProperty, orgIdProperty, applyToOrgProperty, venuesProperty, infrastructuresProperty, notValidProperty, rfProfilePatchProperty} from './rfprofile.constant';
import {switchProfilePatchProperty, switchProfileProperty} from './switch-config.constants';


export const profileIdPathProperty: any = {
  name: "id",
  in: "path",
  description: "profileId",
  schema: {type: "integer"},
};

export const profileIdProperty = {
  type: "integer",
}

export const profileNameProperty = {
  type: "string",
  default: "Profile Name",
  minLength: 3,
  maxLength: 30,
}

export const profileDescriptionProperty = {
  type: "string",
  default: "Profile Description",
  minLength: 3,
  maxLength: 255,
}


export const profileConfigProperty = {
  type: "object",
  additionalProperties: false,
  properties: {
    "rfProfile": rfProfileConfigProperty,
    "apProfile":apProfileConfigProperty,
    "switchProfile":switchProfileProperty,
    "wirelessProfile":{
      type: "object",
    }
  }
}

export const profileConfigPatchProperty = {
  type: "object",
  additionalProperties: false,
  properties: {
    "rfProfile": rfProfilePatchProperty,
    "apProfile":apProfilePatchProperty,
    "switchProfile":switchProfilePatchProperty,
    "wirelessProfile":{
      type: "object",
    }
  }
}

export const isActiveProperty = {
  type: "boolean"
}

export const searchProfileProperty: any = {
  name: 'search',
  in: 'query',
  required: false,
  description: 'Search by Profile Name, description, organization etc',
  schema: {type: 'string'}
}
export const orderByForProperty: any = {
  name: 'orderBy',
  required: false,
  in: 'query',
  description: 'Sort data by profileId, profileName description, organization, profileTypeId, venueCount and infraCount',
  schema: {
    type: 'string',
    default: 'profileId',
    maxLength: 100,
    enum: ['profileId', 'profileName', 'description', 'infraCount','profileTypeId','venueCount']
  }
}

export const profileColumnProperty: any = {
  name: "columns",
  in: "query",
  description:
    "List of columns with comma seperated [Type, Description, Organization, Venue, Infrastructure]",
  schema: {type: "string"},
};

export const orderByProfileForVenueProperty: any = {
  name: 'orderBy',
  required: true,
  in: 'query',
  description: 'Sort data by profileId, profileName description, venue, profileTypeId, venueCount and infraCount',
  schema: {
    type: 'string',
    default: 'profileId',
    maxLength: 100,
    enum: ['profileId', 'profileName', 'description', 'infraCount','profileTypeId','venueCount', 'venue']
  }
}

export const profileTypeQueryProperty: any = {
  name: 'profileType',
  in: 'query',
  required: false,
  description: 'profileTypeId must be comma seperated',
  schema: {type: 'string', maxLength: 100}
}

export const profileIdQueryProperty: any = {
  name: 'profileId',
  in: 'query',
  required: true,
  description: 'profileId',
  schema: {type: "integer", minimum: 0}
}

export const profileTypeIdQueryProperty: any = {
  name: 'profileTypeId',
  in: 'query',
  required: true,
  description: 'profileTypeId',
  schema: {type: "integer", default: 0, enum:[0,1,2,3]}
}

export const defaultProfileProperty = {
  type: "boolean",
  default: false,
}

export const profileProperty = {
  profileId: profileIdProperty,
  profileName: profileNameProperty,
  description: profileDescriptionProperty,
  defaultProfile: defaultProfileProperty,
  profileConfiguration: profileConfigProperty,
  profileTypeId: profileIdProperty,
  isActive: isActiveProperty,
  orgId: orgIdProperty,
  applyToOrg: applyToOrgProperty,
  venues: venuesProperty,
  infrastructures: infrastructuresProperty,
  venueIdDelete: venuesProperty,
  infrastructureIdDelete: infrastructuresProperty,
  notValidVenues: notValidProperty,
  notValidInfras: notValidProperty,
}

@model({
  settings: {
    strict: true,
    postgresql: {schema: "public", table: "Profile"},
    foreignKeys: {
      fkOrgId: {
        name: "fk_org_id",
        entity: "Organization",
        entityKey: "org_id",
        foreignKey: "org_id",
        onDelete: "CASCADE",
        onUpdate: "SET NULL",
      },
    },
  },
})
export class Profile extends Entity {
  @property({
    type: 'number',
    id: true,
    generated: true,
    postgresql: {
      columnName: 'profile_id',
    }
  })
  profileId?: number;

  @property({
    type: 'string',
    required: true,
    postgresql: {
      columnName: 'profile_name',
    }
  })
  profileName: string;

  @property({
    type: 'string',
    required: true,
    postgresql: {
      columnName: 'description',
    }
  })
  description: string;

  @property({
    type: 'object',
    required: true,
    postgresql: {
      columnName: 'profile_configuration',
    }
  })
  profileConfiguration: object;

  @property({
    type: 'boolean',
    required: true,
    postgresql: {
      columnName: 'default_profile',
    }
  })
  defaultProfile: boolean;

  @property({
    type: 'boolean',
    default: true,
    postgresql: {
      columnName: 'is_active',
      default: true,
    }
  })
  isActive?: boolean;

  @property({
    type: 'boolean',
    default: false,
    postgresql: {
      columnName: 'apply_to_org',
      default: false,
    }
  })
  applyToOrg?: boolean;

  @property({
    type: "date",
    default: () => new Date(),
    postgresql: {
      columnName: "updated_at",
    },
  })
  updatedAt?: Date;

  @property({
    type: "date",
    default: () => new Date(),
    postgresql: {
      columnName: "created_at",
    },
  })
  createdAt?: Date;

  @belongsTo(() => Organization, {name: 'profileBelongsToOrganization'}, {name: 'org_id'})
  orgId: number;

  @belongsTo(() => ProfileType, {name: 'profileType'}, {name: 'profile_type_id'})
  profileTypeId: number;
  // Define well-known properties here

  // Indexer property to allow additional data
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  [prop: string]: any;

  constructor(data?: Partial<Profile>) {
    super(data);
  }
}

export interface ProfileRelations {
  profileBelongsToOrganization?: Organization;
  profileType?: ProfileType;
  // describe navigational properties here
}

export type ProfileWithRelations = Profile & ProfileRelations;
