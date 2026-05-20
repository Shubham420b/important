import {belongsTo, Entity, model, property} from "@loopback/repository";
import {Infrastructure} from "./infrastructure.model";
import {Organization} from "./organization.model";

export const failedOperationIdProperty = {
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

const nextRetryTimeProperty = {
  type: "integer",
};

const macAddressProperty = {
  type: "string",
};

export const failedOperationProperty = {
  failedOperationId: failedOperationIdProperty,
  nextRetryTime: nextRetryTimeProperty,
  operation: operationProperty,
  macAddress: macAddressProperty,
  infraItemId: infraItemIdProperty,
  orgId: orgIdProperty,
  venueName: {type: "string"},
  venueId: {type: "integer"}
};

@model({
  settings: {
    postgresql: {schema: "public", table: "Failed Operation"},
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
export class FailedOperation extends Entity {
  @property({
    type: "number",
    id: true,
    generated: true,
    postgresql: {
      columnName: "failed_operation_id",
    },
  })
  failedOperationId?: number;

  @property({
    // type: 'bigint',
    required: true,
    postgresql: {
      columnName: "next_retry_time",
    },
  })
  nextRetryTime: Date;

  @property({
    type: "string",
    required: true,
    postgresql: {
      columnName: "operation",
    },
  })
  operation: string;

  @property({
    type: "string",
    required: true,
    postgresql: {
      columnName: "mac_address",
    },
  })
  macAddress: string;

  @property({
    type: 'date',
    default: () => new Date(),
    postgresql: {
      columnName: 'updated_at',
    }
  })
  updatedAt?: Date;

  @property({
    type: 'date',
    default: () => new Date(),
    postgresql: {
      columnName: 'created_at',
    }
  })
  createdAt?: Date;

  @belongsTo(
    () => Organization,
    {name: "failedOperationBelongsToOrganization"},
    {name: "org_id"}
  )
  orgId: number;

  @belongsTo(
    () => Infrastructure,
    {name: "operationOnInfra"},
    {name: "infra_item_id"}
  )
  infraItemId: number;

  @property({
    type: 'array',
    itemType: 'object',
    postgresql: {
      columnName: "config_differences",
    },
  })
  configDifferences: object[];
  // Define well-known properties here

  // Indexer property to allow additional data
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  [prop: string]: any;

  constructor(data?: Partial<FailedOperation>) {
    super(data);
  }
}

export interface FailedOperationRelations {
  // describe navigational properties here
  failedOperationBelongsToOrganization?: Organization;
  operationOnInfra?: Infrastructure;
}

export type FailedOperationWithRelations = FailedOperation &
  FailedOperationRelations;
