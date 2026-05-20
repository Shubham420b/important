import {
  orgDisplayNameMaxLength,
  orgDisplayNameMinLength,
  tipEntityIdMaxLength,
} from "../../constants/string";

export const defaultOrgCapabilities: any = {
  "mfa": { "ok": false },
  "ols": { "ok": true },
  "sso": { "ok": false, "restrict_permissions": ["4:identity"] },
  "vwh": { "ok": false },
  "vxlan": { "ok": false },
  "lidar_scan": { "ok": false },
  "marketplace": { "ok": true },
  "ucentral_tools": { "ok": false },
  "notifications": { "ok": true },
  "third_party_model": { "ok": false },
  "tos": { "ok": true },
  "ssh": { "ap": false, "switch": false },
  "passpoint": { "ok": false },
  "advanced_passpoint": { "ok": false },
  "rrm_advance_settings": { "ok": false },
  "multi_passphrase": { "ok": false },
};
const orgIdProperty = {
  type: "integer",
  minimum: 1,
};
const orgDisplayNameProperty = {
  type: "string",
  minLength: orgDisplayNameMinLength,
  maxLength: orgDisplayNameMaxLength,
};
const tipEntityIdProperty = {
  type: "string",
  maxLength: tipEntityIdMaxLength,
};
const isActiveProperty = {
  type: "boolean",
};

const infrastructureProperty = {
    type: "object",
    properties:{
      1: {type: "integer", enum: [0,2], default: 0},
    }
  }

  const venueProperty = {
    type: "object",
    properties:{
      1: {
        type: "object",
        properties: {
          applied: {type: "boolean", default:false},
          allChildren: {type: "array", default: [], items: {type: "number"}},
          inheritance: {type: "integer", enum: [0,1,2], default: 0},
          children: {type: "array", default: [], items: {type: "number"}},
          infrastructures: {type: "array", default: [], items: {type: "number"}},
        }
      }
    }
  }

  export const organizationAssociationProperty = {
    infrastructure: infrastructureProperty,
    venue: venueProperty,
  }

  export const orgIdsFilterProperty : any = {
    name: 'orgIds',
    in: 'query',
    description: 'Org Ids must be comma seperated',
    schema: { type: 'string', maxLength: 10000 }
  }


export const orgCapabilitiesProperty = {
  type: 'object',
  description: 'Organization capabilities configuration',
  properties: {
    mfa: {
      type: 'object',
      properties: {
        ok: { type: 'boolean' }
      }
    },
    ols: {
      type: 'object',
      properties: {
        ok: { type: 'boolean' }
      }
    },
    sso: {
      type: 'object',
      properties: {
        ok: { type: 'boolean' },
        restrict_permissions: {
          type: 'array',
          items: { type: 'string' }
        }
      }
    },
    tos: {
      type: 'object',
      properties: {
        ok: { type: 'boolean' }
      }
    },
    vwh: {
      type: 'object',
      properties: {
        ok: { type: 'boolean' }
      }
    },
    vxlan: {
      type: 'object',
      properties: {
        ok: { type: 'boolean' }
      }
    },
    lidar_scan: {
      type: 'object',
      properties: {
        ok: { type: 'boolean' }
      }
    },
    marketplace: {
      type: 'object',
      properties: {
        ok: { type: 'boolean' }
      }
    },
    ucentral_tools: {
      type: 'object',
      properties: {
        ok: { type: 'boolean' }
      }
    },
    notifications: {
      type: 'object',
      properties: {
        ok: { type: 'boolean' }
      }
    },
    third_party_model: {
      type: 'object',
      properties: {
        ok: { type: 'boolean' }
      }
    },
    passpoint: {
      type: 'object',
      properties: {
        ok: { type: 'boolean' }
      }
    },
    advanced_passpoint: {
      type: 'object',
      properties: {
        ok: { type: 'boolean' }
      }
    },
    ssh: {
      type: 'object',
      properties: {
        ap: { type: 'boolean' },
        switch: { type: 'boolean' }
      }
    },
    rrm_advance_settings: {
      type: 'object',
      properties: {
        ok: { type: 'boolean' }
      }
    },
    multi_passphrase: {
      type: 'object',
      properties: {
        ok: { type: 'boolean' }
      }
    }
  },
  additionalProperties: false
}
export const organizationProperty = {
  orgId: orgIdProperty,
  tipEntityId: tipEntityIdProperty,
  orgDisplayName: orgDisplayNameProperty,
  isActive: isActiveProperty,
  orgTypeId: orgIdProperty,
  capabilities: orgCapabilitiesProperty
};

export const organizationResponseProperty = {
  ...organizationProperty,
};
export const organizationRequestProperty = {
  ...organizationProperty,
};
