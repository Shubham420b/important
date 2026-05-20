import {belongsTo, Entity, model, property, hasOne, hasMany} from '@loopback/repository';
import {InfraType} from './infra-type.model';
import {Organization} from './organization.model';
import {Venue} from './venue.model';
import {Inherit} from './inherit.model';
import {InfraNetwork} from './infra-network.model';
import {Network} from './network.model';

export const infraItemIdProperty = {
  type: 'integer'
}

const venueIdProperty = {
  type: 'integer'
}

const macAddressProperty = {
  type: 'string',
}

const infraDisplayNameProperty = {
  type: 'string',
  maxLength: 30,
  minLength: 3,
  pattern: "^[a-zA-Z]+(([',. -][a-zA-Z0-9 ])?[a-zA-Z0-9]*)*$"
}

const isActiveProperty = {
  type: 'boolean'
}

const dateProperty = {
  type: 'string',
  format: 'date-time',
  maxLength: 30
}

const orgIdProperty = {
  type: 'integer',
}

const venueNameProperty = {
  type: 'string'
}

const descriptionProperty = {
  type: 'string',
  maxLength: 512
}

const ipAddressProperty = {
  type: 'string',
}

const infrastructureConnected = {
  type: 'boolean'
}

export const infraItemIdPathProperty: any = {
  name: 'id',
  in: 'path',
  description: 'infraItemId',
  schema: {type: 'integer'}
}
const infraTypeIdProperty = {
  type: 'integer'
}

export const infraProperty = {
  infraItemId: infraItemIdProperty,
  venueId: venueIdProperty,
  infraTypeId: infraTypeIdProperty,
  macAddress: macAddressProperty,
  infraDisplayName: infraDisplayNameProperty,
  description: descriptionProperty,
  isActive: isActiveProperty,
  createdAt: dateProperty,
  updatedAt: dateProperty,
  orgId: orgIdProperty,
  venueName: venueNameProperty,
  connected: infrastructureConnected,
  ipAddress: ipAddressProperty
}

export const customConfigQueryProperty:any = {
  name: 'customConfig',
  in: 'query',
  description: 'Flag to indicate if custom configuration should be applied',
  required: true,
  schema: {
    type: 'boolean',
    default: false
  }
}

@model({
  settings: {
    postgresql: {schema: 'public', table: 'Infrastructure'},
    strict: true,
    foreignKeys: {
      fkOrgId: {
        name: 'fk_org_id',
        entity: 'Organization',
        entityKey: 'org_id',
        foreignKey: 'org_id',
        onDelete: 'CASCADE',
        onUpdate: 'SET NULL'
      },
      fkVenueId: {
        name: 'fk_venue_id',
        entity: 'Venue',
        entityKey: 'venue_id',
        foreignKey: 'venue_id',
        onDelete: 'CASCADE',
        onUpdate: 'SET NULL'
      },
      fkInfraTypeId: {
        name: 'fk_infra_type_id',
        entity: 'InfraType',
        entityKey: 'infra_type_id',
        foreignKey: 'infra_type_id',
        onDelete: 'CASCADE',
        onUpdate: 'SET NULL'
      }
    },
  }
})
export class Infrastructure extends Entity {
  @property({
    type: 'number',
    id: true,
    postgresql: {
      columnName: 'infra_item_id',
    }
  })
  infraItemId?: number;

  @property({
    type: 'string',
    postgresql: {
      columnName: 'mac_address',
    }
  })
  macAddress: string;

  @property({
    type: 'string',
    required: true,
    postgresql: {
      columnName: 'infra_display_name',
    }
  })
  infraDisplayName: string;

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
    type: 'object',
    required: true,
    postgresql: {
      columnName: 'configuration',
      dataType: 'json',
      nullable: false
    }
  })
  configuration: object;

  @property({
    type: 'boolean',
    default: true,
    postgresql: {
      columnName: 'is_active',
      default: true
    }
  })
  isActive?: boolean;

  @property({
    type: 'boolean',
    default: false,
    postgresql: {
      columnName: 'network_alert',
      default: false
    }
  })
  networkAlert?: boolean;

  @property({
    type: 'string',
    postgresql: {
        columnName: 'status',
    }
  })
  status?: string;

  @property({
    type: 'object',
    postgresql: {
      columnName: 'vxlan_configuration',
      dataType: 'json',
    }
  })
  vxLanConfiguration: object;

  @property({
    type: 'boolean',
    default: true,
    postgresql: {
      columnName: 'enabled',
    }
  })
  enabled?: boolean;

  @property({
    type: "number",
    postgresql: {
      columnName: 'infra_category',
    }
  })
  infraCategory: number;

  @property({
    type: 'boolean',
    default: false,
    postgresql: {
      columnName: 'custom_config',
      default: false
    }
  })
  customConfig?: boolean;

  // Define well-known properties here
  @belongsTo(() => Organization, {name: 'containsInfrastructures'}, {name: 'org_id'})
  orgId: number;

  @belongsTo(() => InfraType, {name: 'infraType'}, {name: 'infra_type_id'})
  infraTypeId: number;

  @hasOne(() => Inherit, {keyTo: 'infraItemId'})
  inherits: Inherit;
  @belongsTo(() => Venue, {name: 'belongsToVenue'}, {name: 'venue_id'})
  venueId: number;

  @hasMany(() => Network,
    {
      through: {
        model: () => InfraNetwork,
        keyFrom: 'infraItemId',
        keyTo: 'networkId'
      },
    }
  )
  hasInfraNetworks: Network[];

  // Indexer property to allow additional data
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  [prop: string]: any;

  constructor(data?: Partial<Infrastructure>) {
    super(data);
  }
}

export interface InfrastructureRelations {
  // describe navigational properties here
  containsInfrastructures?: Organization,
  belongsToVenue?: Venue,
  infraType?: InfraType,
  hasInfraNetworks: Network[];
}

export type InfrastructureWithRelations = Infrastructure & InfrastructureRelations;
