/**
 * JSON Schema property exports for the InfraType domain.
 *
 * These are consumed by LoopBack `@requestBody` / `@response` decorators in
 * controllers (infrastructure.controller.ts, inherit.controller.ts) to
 * generate OpenAPI specs and validate payloads.
 *
 * Anything that describes the *wire shape* of an InfraType lives here.
 * Anything that describes the *DB shape* lives in ./model.ts. Anything that
 * describes the *runtime types* lives in ./types.ts.
 */

import {
  CATEGORY_ALL,
  CATEGORY_AP,
  CATEGORY_SWITCH,
} from "../../constants/string";
import { INTERFACE_ROLES } from "./types";

// ---------------------------------------------------------------------------
// Path / query parameter schemas
// ---------------------------------------------------------------------------

export const infraTypeIdProperty = {
  type: "integer",
  minimum: 1,
};

export const infraCategoryPathProperty: any = {
  name: "infracategory",
  in: "query",
  required: false,
  description: "AP, Switch, All",
  schema: {
    type: "string",
    enum: [CATEGORY_ALL, CATEGORY_SWITCH, CATEGORY_AP],
    default: CATEGORY_ALL,
  },
};

export const orgIdQueryProperty: any = {
  name: "orgId",
  in: "query",
  required: true,
  description: "orgId",
  schema: { type: "integer" },
};

export const adminQueryProperty: any = {
  name: "admin",
  in: "query",
  required: false,
  description: "admin",
  schema: { type: "boolean", default: false },
};

export const infraTypeIdPathProperty: any = {
  name: 'id',
  in: 'path',
  required: true,
  description: 'infraTypeId',
  schema: { type: 'integer' },
};

// ---------------------------------------------------------------------------
// Field-level schemas
// ---------------------------------------------------------------------------

export const infraTypeProperty = {
  type: "string",
  minLength: 3,
  pattern: "^[A-Z][A-Za-z0-9 _-]+$",
};

export const tipDeviceTypeProperty = {
  type: "string",
  minLength: 3,
  pattern: "^[a-z0-9_-]+$",
};

export const downlinkPortProperty = {
  type: "integer",
};

export const uplinkPortProperty = {
  type: "integer",
  minimum: 1,
  default: 1,
};

export const usbPortProperty = {
  type: "integer",
  default: 1,
};

export const infraCategoryProperty = {
  type: "integer",
  enum: [1, 2],
};

export const bandsProperty = {
  type: "array",
  minItems: 1,
  uniqueItems: true,
  default: ["2G", "5G"],
  items: {
    type: "string",
    enum: ["6G", "5G", "2G"],
  },
};

export const typeProperty = {
  type: "string",
  enum: ["Wall Plate", "48 Port Switch", "8 Port Switch", "24 Port Switch", "28 Port Switch", "18 Port Switch", "High Density", "Outdoor", "Ceiling"],
};

export const colorProperty = {
  type: "string",
  pattern: "^#(?:[0-9a-fA-F]{3}|[0-9a-fA-F]{6}|[0-9a-fA-F]{4}|[0-9a-fA-F]{8})$",
};

export const booleanProperty = {
  type: "boolean",
  default: false,
};

const uriProperty = {
  type: "string",
};

// ---------------------------------------------------------------------------
// Port-shape schema fragments
// ---------------------------------------------------------------------------

const portNumberProperty = {
  type: "integer",
  minimum: 1,
};

const labelProperty = {
  type: "string",
};

const speedProperty = {
  type: "integer",
};

const interfaceTypeProperty = {
  type: "string",
};

const interfaceRoleProperty = {
  type: "string",
  enum: INTERFACE_ROLES,
};

const poeLimitProp = {
  type: "integer",
  enum: [0, 4000, 7000, 15400, 30000, 45000, 60000, 75000, 90000],
};

const placementRowProperty = {
  type: "integer",
  minimum: 1,
  maximum: 2,
};

const placementColumnProperty = {
  type: "integer",
  minimum: 1,
  maximum: 28,
};

const invertedProperty = {
  type: "boolean",
  default: false,
};

export const portProperty = {
  type: "array",
  items: {
    type: "object",
    additionalProperties: false,
    required: [
      "portNumber",
      "interfaceRole",
      "label",
      "interfaceType",
      "speed",
      "placementRow",
      "placementColumn",
      "inverted",
      "poeLimit",
    ],
    properties: {
      "portNumber": portNumberProperty,
      "interfaceRole": interfaceRoleProperty,
      "label": labelProperty,
      "interfaceType": interfaceTypeProperty,
      "speed": speedProperty,
      "placementRow": placementRowProperty,
      "placementColumn": placementColumnProperty,
      "inverted": invertedProperty,
      "poeLimit": poeLimitProp,
    },
  },
};

// ---------------------------------------------------------------------------
// Capability-shape schema fragments
// ---------------------------------------------------------------------------

export const stpListProperty = {
  type: "array",
  minItems: 1,
  uniqueItems: true,
  default: ["rpvstp"],
  items: {
    type: "string",
    enum: ["rpvstp", "mstp", "none", "rstp"],
  },
};

export const supportedProtocolsProperty = {
  type: "array",
  uniqueItems: true,
  items: {
    type: "string",
    enum: [
      "2pt-dot3af",
      "2pt-dot3af+legacy",
      "4pt-dot3af",
      "4pt-dot3af+legacy",
      "dot3bt",
      "dot3bt+legacy",
      "legacy",
    ],
  },
};

export const commandSupportProperty = {
  type: "object",
  additionalProperties: false,
  required: ["rebootSupport", "factoryResetSupport", "upgradeSupport", "downgradeSupport", "rttySupport"],
  properties: {
    rebootSupport: booleanProperty,
    factoryResetSupport: booleanProperty,
    upgradeSupport: booleanProperty,
    downgradeSupport: booleanProperty,
    rttySupport: booleanProperty,
  },
};

export const poeSupportProperty = {
  type: "object",
  additionalProperties: false,
  required: ["powerCycle", "supportedProtocols"],
  properties: {
    "powerCycle": booleanProperty,
    "supportedProtocols": supportedProtocolsProperty,
  },
};

export const utilitySupportProperty = {
  type: "object",
  additionalProperties: false,
  required: ["dnsSupport", "tracerouteSupport", "pingSupport"],
  properties: {
    pingSupport: booleanProperty,
    tracerouteSupport: booleanProperty,
    dnsSupport: booleanProperty,
  },
};

export const portMirrorSupportProperty = {
  type: "object",
  additionalProperties: false,
  required: ["enable", "numberOfPorts"],
  properties: {
    enable: booleanProperty,
    numberOfPorts: portNumberProperty,
  },
};

export const thresholdProperty = {
  type: "object",
  additionalProperties: false,
  properties: {
    minimumThreshold: { type: "number" },
    throttlingThreshold: { type: "number" },
    dangerThreshold: { type: "number" },
  },
};

const groupOfProperty = {
  type: "array",
  items: {
    type: "integer",
  },
  default: [4],
};

const supportedCountriesProperty = {
  type: "array",
  items: {
    type: "string",
    default: "EU",
    enum: ["EU"],
  },
};

export const switchCapabilitiesProperty = {
  type: "object",
  additionalProperties: false,
  required: [
    "commandSupport",
    "poeSupport",
    "ieee8021xSupport",
    "stpSupport",
    "sviSupport",
    "dhcpSupport",
    "routesSupport",
    "utilitySupport",
    "portIsolationSupport",
    "multicastSupport",
    "ntpSupport",
    "portMirrorSupport",
    "jumboFrameSupport",
    "cableDiagnosticSupport",
    "lldpSupport",
    "lagSupport",
    "voiceVlanSupport",
    "groupOf",
  ],
  properties: {
    commandSupport: commandSupportProperty,
    poeSupport: poeSupportProperty,
    ieee8021xSupport: booleanProperty,
    portIsolationSupport: booleanProperty,
    multicastSupport: booleanProperty,
    stpSupport: stpListProperty,
    sviSupport: booleanProperty,
    dhcpSupport: booleanProperty,
    routesSupport: booleanProperty,
    utilitySupport: utilitySupportProperty,
    ntpSupport: booleanProperty,
    portMirrorSupport: portMirrorSupportProperty,
    jumboFrameSupport: booleanProperty,
    cableDiagnosticSupport: booleanProperty,
    lldpSupport: booleanProperty,
    lagSupport: booleanProperty,
    voiceVlanSupport: booleanProperty,
    groupOf: groupOfProperty,
    bpduSupport: booleanProperty,
    stormControlSupport: booleanProperty,
    dhcpSnoopingSupport: booleanProperty,
    arpInspectSupport: booleanProperty,
    ipSrcGuardSupport: booleanProperty,
    pvidSupport: booleanProperty,
    mLagSupport: booleanProperty,
    edgePortSupport: booleanProperty,
    guestVlanSupport: booleanProperty,
    macByPassSupport: booleanProperty,
    halfDuplexSupport: booleanProperty,
    mgmtVlanSupport: booleanProperty,
    mRouterSupport: booleanProperty,
  },
};

export const commonCapabilitiesProperty = {
  type: "object",
  additionalProperties: false,
  properties: {
    threshold: thresholdProperty,
  },
};

export const apCapabilitiesProperty = {
  type: "object",
  additionalProperties: false,
  properties: {
    supportedCountries: supportedCountriesProperty,
  },
};

// ---------------------------------------------------------------------------
// Aggregate schema (used by controllers for OpenAPI request/response specs)
// ---------------------------------------------------------------------------

export const infratypeProperty = {
  infraTypeId: infraTypeIdProperty,
  infraType: infraTypeProperty,
  customModel: booleanProperty,
  tipDeviceType: tipDeviceTypeProperty,
  downlinkPort: downlinkPortProperty,
  infraCategory: infraCategoryProperty,
  uri: uriProperty,
  release: uriProperty,
  ports: portProperty,
  uplinkPort: uplinkPortProperty,
  usbPort: usbPortProperty,
  bands: bandsProperty,
  type: typeProperty,
  color: colorProperty,
  switchCapabilities: switchCapabilitiesProperty,
  commonCapabilities: commonCapabilitiesProperty,
  apCapabilities: apCapabilitiesProperty,
};
