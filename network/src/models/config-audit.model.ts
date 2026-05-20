import {Entity, model, property, belongsTo} from '@loopback/repository';
import {Organization} from './organization.model';
import {Infrastructure} from './infrastructure.model';

export const configAuditIdProperty = {
  type: "integer",
};

const operationProperty = {
  type: "array",
  items: {
    type: "string",
    enum: ["APPROFILE", "RFPROFILE", "NETWORK"],
  },
};

const orgIdProperty = {
  type: "integer",
};

const infraItemIdProperty = {
  type: "integer",
};

const configDifferencesProperty = {
  type: "array",
  items:{
    type:"object"
  }
};

const macAddressProperty = {
  type: "string",
};

const createdAtProperty = {
  type: "string",
};

const updatedAtProperty = {
  type: "string",
};

export const configAuditProperty = {
  configAuditId: configAuditIdProperty,
  configDifferences: configDifferencesProperty,
  updatedAt: createdAtProperty,
  createdAt: updatedAtProperty,
  macAddress: macAddressProperty,
  infraItemId: infraItemIdProperty,
  orgId: orgIdProperty,
  venueName: {type: "string"},
  venueId: {type: "integer"}
};


@model({
  settings: {
    postgresql: {schema: "public", table: "Config Audit"},
    strict: true,
    foreignKeys: {
      fkOrgId: {
        name: "fk_org_id",
        entity: "Organization",
        entityKey: "org_id",
        foreignKey: "org_id",
        onDelete: "CASCADE",
        onUpdate: "SET NULL",
      },
      fkInfraTypeId: {
        name: "fk_infra_item_id",
        entity: "Infrastructure",
        entityKey: "infra_item_id",
        foreignKey: "infra_item_id",
        onDelete: "CASCADE",
        onUpdate: "SET NULL",
      },
    },
  },
})

export class ConfigAudit extends Entity {
  @property({
    type: 'number',
    id: true,
    generated: true,
    postgresql: {
      columnName: "config_audit_id",
    },
  })
  configAuditId?: number;

  @property({
    type: 'array',
    itemType: 'object',
    required: true,
    postgresql: {
      columnName: "config_differences",
    },
  })
  configDifferences: object[];

  @property({
    type: 'date',
    default: () => new Date(),
    postgresql: {
      columnName: "created_at",
    },
  })
  createdAt?: string;

  @property({
    type: 'date',
    default: () => new Date(),
    postgresql: {
      columnName: "updated_at",
    },
  })
  updatedAt?: string;

  @property({
    type: 'string',
    required: true,
    postgresql: {
      columnName: "mac_address",
    },
  })
  macAddress: string;

  @belongsTo(() => Organization, {name: 'configAuditForOrganization'}, {name: "org_id"})
  orgId: number;

  @belongsTo(() => Infrastructure, {name: 'configForInfraItem'}, {name: "infra_item_id"})
  infraItemId: number;
  // Define well-known properties here

  // Indexer property to allow additional data
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  [prop: string]: any;

  constructor(data?: Partial<ConfigAudit>) {
    super(data);
  }
}

export interface ConfigAuditRelations {
  // describe navigational properties here
  configAuditForOrganization?: Organization;
  configForInfraItem?: Infrastructure;
}

export type ConfigAuditWithRelations = ConfigAudit & ConfigAuditRelations;
