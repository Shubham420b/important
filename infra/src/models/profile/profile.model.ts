import {Entity, model, property, belongsTo} from '@loopback/repository';
import {Organization} from '../organization';
import {ProfileType} from '../profile-type';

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
