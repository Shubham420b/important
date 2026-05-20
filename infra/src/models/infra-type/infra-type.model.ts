/**
 * LoopBack 4 model for the public.InfraType PostgreSQL table.
 *
 * This file is intentionally narrow — it describes only the DB shape and
 * declares the LoopBack `@model` class. JSON Schema property exports for
 * OpenAPI live in ./schema.ts; runtime types live in ./types.ts; pure helpers
 * live in ./helpers.ts.
 */

import { Entity, model, property } from "@loopback/repository";

@model({
  settings: {
    postgresql: { schema: "public", table: "InfraType" },
    strict: true,
  },
})
export class InfraType extends Entity {
  @property({
    type: "number",
    id: true,
    generated: true,
    postgresql: { columnName: "infra_type_id" },
  })
  infraTypeId?: number;

  @property({
    type: "string",
    required: true,
    postgresql: { columnName: "infra_type" },
  })
  infraType: string;

  @property({
    type: "string",
    required: true,
    postgresql: { columnName: "tip_device_type" },
  })
  tipDeviceType: string;

  @property({
    type: "number",
    required: true,
    postgresql: { columnName: "infra_category" },
  })
  infraCategory: number;

  @property({
    type: "object",
    default: {},
    postgresql: { columnName: "images" },
  })
  images?: object;

  @property({
    type: "object",
    default: {},
    postgresql: { columnName: "thumbnail" },
  })
  thumbnail?: object;

  @property({
    type: "number",
    required: true,
    postgresql: { columnName: "downlink" },
  })
  downlinkPort: number;

  @property({
    type: "array",
    itemType: "object",
    required: true,
    postgresql: {
      columnName: "ports",
      dataType: "json",
      nullable: false,
    },
  })
  ports: object[];

  @property({
    type: "object",
    postgresql: {
      columnName: "switch_capabilities",
      dataType: "json",
    },
  })
  switchCapabilities?: object;

  @property({
    type: "object",
    postgresql: {
      columnName: "common_capabilities",
      dataType: "json",
    },
  })
  commonCapabilities?: object;

  @property({
    type: "object",
    postgresql: {
      columnName: "ap_capabilities",
      dataType: "json",
    },
  })
  apCapabilities?: object;

  @property({
    type: "array",
    itemType: "string",
    default: [],
    postgresql: { columnName: "bands" },
  })
  bands?: any;

  @property({
    type: "boolean",
    default: false,
    postgresql: {
      columnName: "custom_model",
      default: false,
    },
  })
  customModel?: boolean;

  @property({
    type: "number",
    required: true,
    postgresql: { columnName: "uplink" },
  })
  uplinkPort: number;

  @property({
    type: "number",
    required: true,
    postgresql: { columnName: "USB" },
  })
  usbPort: number;

  @property({
    type: "string",
    required: true,
    postgresql: { columnName: "type" },
  })
  type: string;

  @property({
    type: "string",
    required: true,
    postgresql: { columnName: "color" },
  })
  color: string;

  constructor(data?: Partial<InfraType>) {
    super(data);
  }
}

export interface InfraTypeRelations {
  // describe navigational properties here
}

export type InfraTypeWithRelations = InfraType & InfraTypeRelations;
