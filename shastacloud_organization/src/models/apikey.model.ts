import { belongsTo, Entity, model, property } from "@loopback/repository";
import {
  dateProperty,
  isActiveProperty,
  Organization,
  orgIdProperty,
} from "./organization.model";
import { userNameMaxLength } from "../constants";

/***
 *
 * Model class for APIKey
 * @file apikey.model.ts
 * @description API Key Model
 * @author Parth Patel
 * @since 22 July 2024
 */

const apiIdProperty = {
  type: "number",
};

const nameProperty = {
  type: "string",
  maxLength: userNameMaxLength,
  minLength: 3,
};

const descriptionProperty = {
  type: "string",
  maxLength: 250,
  minLength: 3,
};

const tokenProperty = {
  type: "string",
};

export const orderByAPIKeyProperty: any = {
  name: 'orderBy',
  in: 'query',
  description: 'Sort data by Name, Description, CreatedAt, UpdatedAt, ExpiredAt, Enabled, Organization',
  schema: {
      type: 'string',
      default: 'Name',
      maxLength: 100,
      enum: ['Name', 'Description', 'CreatedAt', 'UpdatedAt', 'ExpiredAt', 'Enabled', 'Organization']
  }
}
export const apiKeyColumnsProperty: any = {
    name: "columns",
    in: "query",
    description:
      "List of columns with comma seperated [Name, Description, CreatedAt, UpdatedAt, ExpiredAt, Enabled, Token, Organization]",
    schema: { type: "string" },
  };
export const apiKeyIdPathProperty: any = {
  name: "id",
  in: "path",
  required: true,
  description: "apiKeyId",
  schema: { type: "integer" },
};

export const apiKeyProperty: any = {
  apiId: apiIdProperty,
  name: nameProperty,
  description: descriptionProperty,
  createdAt: dateProperty,
  updatedAt: dateProperty,
  isActive: isActiveProperty,
  expiredAt: dateProperty,
  orgId: orgIdProperty,
  enabled: isActiveProperty,
  token: tokenProperty,
};

@model({
  settings: {
    strict: true,
    postgresql: { schema: "public", table: "APIKey" },
    foreignKeys: {
      fkOrgId: {
        name: "fk_apikey_org_id",
        entity: "Organization",
        entityKey: "org_id",
        foreignKey: "org_id",
        onDelete: "CASCADE",
        onUpdate: "SET NULL",
      },
    },
  },
})
export class APIKey extends Entity {
  @property({
    type: "string",
    id: true,
    generated: true,
    postgresql: {
      columnName: "api_id",
    },
  })
  apiId: number;

  @property({
    type: "string",
    required: true,
    postgresql: {
      columnName: "name",
    },
  })
  name: string;

  @property({
    type: "string",
    required: true,
    postgresql: {
      columnName: "token",
    },
  })
  token: string;

  @property({
    type: "string",
    required: true,
    postgresql: {
      columnName: "description",
    },
  })
  description: string;

  @belongsTo(() => Organization, { name: "organization" }, { name: "org_id" })
  orgId: number;

  @property({
    type: "boolean",
    default: true,
    postgresql: {
      columnName: "enabled",
      default: true,
    },
  })
  enabled?: boolean;

  @property({
    type: "boolean",
    default: true,
    postgresql: {
      columnName: "is_active",
      default: true,
    },
  })
  isActive?: boolean;

  @property({
    type: "date",
    default: () => new Date(),
    postgresql: {
      columnName: "created_at",
    },
  })
  createdAt?: Date;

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
    required: true,
    postgresql: {
      columnName: "expired_at",
    },
  })
  expiredAt?: Date;

  constructor(data?: Partial<APIKey>) {
    super(data);
  }
}

export interface APIKeyRelations {
  // describe navigational properties here
}

export type APIKeyWithRelations = APIKey & APIKeyRelations;
