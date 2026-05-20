import {
  belongsTo,
  Entity,
  hasMany,
  model,
  property,
} from "@loopback/repository";
import {AttachedNetwork} from "./attached-network.model";
import {BlockClient} from "./block-client.model";
import {BlockNetwork} from "./block-network.model";
import {InfraNetwork} from './infra-network.model';
import {Infrastructure} from './infrastructure.model';
import {NetworkType, networkTypeIdProperty} from "./network-type.model";
import {Organization} from "./organization.model";
import {infrastructuresProperty} from './rfprofile.constant';
import {Venue} from "./venue.model";

export const RADIUS_REGEX = /^(25[0-5]|2[0-4][0-9]|[01]?[0-9][0-9]?)\.(25[0-5]|2[0-4][0-9]|[01]?[0-9][0-9]?)\.(25[0-5]|2[0-4][0-9]|[01]?[0-9][0-9]?)\.(25[0-5]|2[0-4][0-9]|[01]?[0-9][0-9]?)$/
export const networkColumnProperty: any = {
  name: "columns",
  in: "query",
  description:
    "List of columns with comma seperated [Type, Bands, Organization, Venue, Infrastructure]",
  schema: {type: "string"},
};

export const networkVenueColumnProperty: any = {
  name: "columns",
  in: "query",
  description:
    "List of columns with comma seperated [Type, Bands, Venue, Infrastructure]",
  schema: {type: "string"},
};

export const networkIdProperty = {
  type: "integer",
};

const venueIdProperty = {
  type: "array",
  items: {
    type: "integer",
  },
};

const orgIdProperty = {
  type: "integer",
};

export const networkNameProperty = {
  type: "string",
  default: "Network Name",
  minLength: 2,
  maxLength: 32,
  //pattern: "^[a-zA-Z0-9][a-zA-Z0-9_ #@.&-]*$",
};

export const descriptionProperty = {
  type: "string",
  minLength: 0,
  maxLength: 255,
};

export const passwordProperty = {
  type: "string",
  maxLength: 63,
  minLength: 8,
};

const vlanProperty = {
  type: "integer",
  minimum: 0,
  maximum: 4096,
  not: { enum: [1] },
  errorMessage: {
    type: "VLAN must be a number",
    minimum: "VLAN must be greater than or equal to 0",
    maximum: "VLAN must be less than or equal to 4096",
    not: "VLAN cannot be 1"
  },
  description: "VLAN ID (0, 2-4096)",
  title: "VLAN ID"
};

export const downStreamProperty = {
  type: "integer",
  minimum: 0,
  maximum: 10000,
};

export const upStreamProperty = {
  type: "integer",
  minimum: 0,
  maximum: 10000,
};

export const clientProperty = {
  type: "string",
  enum: ["AP", "NETWORK", "OFF"],
};

export const venueCountProperty = {
  type: "integer",
};

export const infrastructureCountProperty = {
  type: "integer",
};

export const radiusServerProp = {
  type: "string",
};

export const authenticationPortProp = {
  type: "integer",
  minimum: 1,
  maximum: 65535,
};

export const accountingPortProp = {
  type: "integer",
  minimum: 1,
  maximum: 65535,
};

export const secretProp = {
  type: "string",
};

export const accLevelProp = {
  type: "integer",
  minimum: 60,
  maximum: 6000,
};

export const nasIDprop = {
  type: "string",
};

export const COAProp = {
  type: "boolean",
};

export const COA_hostProp = {
  type: "string",
};

export const COA_portProp = {
  type: "integer",
  default: 3799,
};

export const COA_secretProp = {
  type: "string",
};

export const enterPriseAAAProp = {
  type: "boolean",
};

export const wifiBandsProperty = {
  type: "array",
  minItems: 1,
  uniqueItems: true,
  default: ["2G", "5G"],
  items: {
    type: "string",
    enum: ["2G", "5G", "6G"],
  },
};

export const hiddenProperty = {
  type: "boolean",
  default: false,
};

export const aaaMacAuthProp = {
  type: "boolean",
  default: false,
};

export const securityTypeProperty = {
  type: "string",
  enum: ["WPA2", "WPA3", "WPA3-Transition"],
};

const band11kProperty = {
  type: "object",
  additionalProperties: false,
  required: ["max-neighbors", "include-self", "include-bands"],
  properties: {
    "max-neighbors": {type: "number", default: 21},
    "include-self": {type: "boolean", default: true},
    "include-bands": {
      type: "object",
      additionalProperties: false,
      properties: {
        "0": {type: "string", enum: ["2G", "5G", "6G"]},
        "1": {type: "string", enum: ["2G", "5G", "6G"]},
        "2": {type: "string", enum: ["2G", "5G", "6G"]},
      },
    },
  },
};

const bandConfig11kProperty = {
  type: "object",
  additionalProperties: false,
  required: ["2G", "5G", "6G"],
  properties: {
    "2G": band11kProperty,
    "5G": band11kProperty,
    "6G": band11kProperty,
  },
};

const neighborReports11kProperty = {
  type: "object",
  additionalProperties: false,
  required: ["enable", "band-config"],
  properties: {
    enable: {type: "boolean", default: true},
    "band-config": bandConfig11kProperty,
  },
};

const ieee80211kProperty = {
  type: "object",
  additionalProperties: false,
  required: ["neighbor-reports"],
  properties: {
    "neighbor-reports": neighborReports11kProperty,
  },
};

const stickySteerProperty = {
  type: "boolean",
  default: true
}

const domainIdentifierProperty = {
  type: "string",
  pattern: "^[a-fA-F0-9]{4}$"
}

const rekeyProperty = {
  type: "integer",
  default: 3600,
  minimum: 0,
  maximum: 4194303
}

const clientIdleTimeoutProperty = {
  type: "integer",
  default: 300,
  minimum: 0,
  maximum: 86400
}

const ieee80211wProperty = {
  type: "string",
  enum: ["disabled", "required", "optional"]
}

const roamingProperty = {
  type: "boolean",
  default: true,
}

const allowedMacsProperty = {
  type: "array",
  maxItems: 5,
  items: {
    type: "object",
    additionalProperties: false,
    properties: {
      mac: {type: "string", pattern: "^(?:[0-9A-Fa-f]{2}:){5}[0-9A-Fa-f]{2}$|^[0-9A-Fa-f]{12}$", example: "3ec3393db68a", description: "Client Mac Address(12 hexadecimal characters)"},
      description: {type: "string", minLength: 0, maxLength: 32}
    }
  }
}

const captiveProperty = {
  type: "object",
  additionalProperties: false,
  required: [
    "enable",
    "auth-mode",
    "uam-port",
    "uam-secret",
    "uam-server",
    "auth-server",
    "auth-port",
    "auth-secret",
    "final-redirect-url",
    "walled-garden-fqdn"
  ],
  properties: {
    enable: {type: "boolean", default: false},
    "auth-mode": {type: "string", enum: ["uam"]},
    "uam-port": {type: "integer", minimum: 1, maximum: 65535, default: 3990},
    "uam-secret": {type: "string", maxLength: 32},
    "uam-server": {type: "string", maxLength: 256},
    "nasid": nasIDprop,
    "auth-server": {type: "string", maxLength: 256},
    "auth-port": {type: "integer", minimum: 1, maximum: 65535, default: 1812},
    "auth-secret": {type: "string", maxLength: 32},
    "final-redirect-url": {type: "string", maxLength: 256},
    "walled-garden-fqdn": {type: "array", items: {type: "string"}}
  }
}

const roamingOKCProperty = {
  type: "string",
  maxLength: 64
}

const scheduleProperty = {
  type: "array",
  items: {
    type: "object",
    additionalProperties: false,
    required: ["day", "intervals"],
    properties: {
      day: {type: "string", enum: ["Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday"]},
      intervals: {
        type: "array",
        items: {
          type: "object",
          additionalProperties: false,
          required: ["action", "time"],
          properties: {
            action: {type: "string", enum: ["turn_on", "turn_off"]},
            time: {type: "string", pattern: "^([0-1][0-9]|2[0-3]):[0-5][0-9]$"},
          }
        }
      }
    }
  }
}


export const configurationPatchProperty = {
  type: "object",
  additionalProperties: false,
  properties: {
    name: networkNameProperty,
    description: descriptionProperty,
    password: {...passwordProperty, nullable: true},
    securityType: {...securityTypeProperty, nullable: true},
    vlan: {...vlanProperty, nullable: true},
    downStream: {...downStreamProperty, nullable: true},
    upStream: {...upStreamProperty, nullable: true},
    clientIsolation: {...clientProperty, nullable: true},
    allowedMacs: {...allowedMacsProperty, nullable: true},
    radSec: {type: "boolean", default: false, nullable: true},
    radius: {...radiusServerProp, nullable: true},
    AuthPort: {...authenticationPortProp, nullable: true},
    AccPort: {...accountingPortProp, nullable: true},
    secret: {...secretProp, nullable: true},
    interval: {...accLevelProp, nullable: true},
    nas_identifier: {...nasIDprop, nullable: true},
    enable_COA: {...COAProp, nullable: true},
    COA_host: {...COA_hostProp, nullable: true},
    COA_port: {...COA_portProp, nullable: true},
    COA_secret: {...COA_secretProp, nullable: true},
    aaaMacAuth: {...aaaMacAuthProp, nullable: true},
    wifiBands: wifiBandsProperty,
    domainIdentifier: domainIdentifierProperty,
    hidden: hiddenProperty,
    ieee80211k: ieee80211kProperty,
    stickySteer: stickySteerProperty,
    reKey: {...rekeyProperty, nullable: true},
    clientIdleTimeout: {...clientIdleTimeoutProperty, nullable: true},
    ieee80211w: {...ieee80211wProperty, nullable: true},
    roaming: {...roamingProperty, nullable: true},
    captive: {...captiveProperty, nullable: true},
    roamingOKC: {...roamingOKCProperty, nullable: true},
    schedule: {...scheduleProperty, nullable: true}
  }
}

export const configurationProperty = {
  type: "object",
  required: [
    "name",
    "clientIsolation",
    "wifiBands",
    "networkTypeId",
    "ieee80211k",
    "hidden",
    "stickySteer"
  ],
  additionalProperties: false,
  properties: {
    name: networkNameProperty,
    description: descriptionProperty,
    password: passwordProperty,
    securityType: securityTypeProperty,
    vlan: vlanProperty,
    downStream: downStreamProperty,
    upStream: upStreamProperty,
    clientIsolation: clientProperty,
    allowedMacs: allowedMacsProperty,
    radSec: {type: "boolean", default: false},
    radius: radiusServerProp,
    AuthPort: authenticationPortProp,
    AccPort: accountingPortProp,
    secret: secretProp,
    interval: accLevelProp,
    nas_identifier: nasIDprop,
    enable_COA: COAProp,
    COA_host: COA_hostProp,
    COA_port: COA_portProp,
    COA_secret: COA_secretProp,
    aaaMacAuth: aaaMacAuthProp,
    wifiBands: wifiBandsProperty,
    networkTypeId: networkTypeIdProperty,
    domainIdentifier: domainIdentifierProperty,
    hidden: hiddenProperty,
    ieee80211k: ieee80211kProperty,
    stickySteer: stickySteerProperty,
    reKey: rekeyProperty,
    clientIdleTimeout: clientIdleTimeoutProperty,
    ieee80211w: ieee80211wProperty,
    roaming: roamingProperty,
    captive: captiveProperty,
    roamingOKC: roamingOKCProperty,
    schedule: scheduleProperty
  },
};
export const offsetProperty: any = {
  name: "offset",
  in: "query",
  description: "Offset",
  schema: {type: "integer", minimum: 0, default: 0},
};


export const orderByProperty: any = {
  name: "orderBy",
  in: "query",
  description:
    "Sort data by networkId, networkName, description, networkType, venueCount, infraCount",
  schema: {
    type: "string",
    default: "networkId",
    maxLength: 100,
    enum: [
      "networkId",
      "networkName",
      "description",
      "networkTypeId",
      "venueCount",
      "infraCount",
    ],
  },
};
export const orderByForVenueProperty: any = {
  name: "orderBy",
  in: "query",
  description: "Sort data by networkId, networkName, networkType, infraCount",
  schema: {
    type: "string",
    default: "networkId",
    maxLength: 100,
    enum: ["networkId", "networkName", "networkTypeId", "infraCount"],
  },
};
export const orderProperty: any = {
  name: "order",
  in: "query",
  description: "Order in which data return",
  schema: {
    type: "string",
    default: "DESC",
    maxLength: 100,
    enum: ["ASC", "DESC"],
  },
};

export const limitProperty: any = {
  name: "limit",
  in: "query",
  description: "Limit max items",
  schema: {type: "integer", minimum: 1, default: 10},
};

export const searchNetworkProperty: any = {
  name: "search",
  in: "query",
  required: false,
  description: "Search by Network Name or description",
  schema: {type: "string"},
};

export const deleteNetworkProperty: any = {
  name: "deleteNetwork",
  in: "query",
  required: false,
  description: "delete Network",
  schema: {type: "boolean", default: false},
};

export const networkProperty = {
  networkId: networkIdProperty,
  networkName: networkNameProperty,
  networkTypeId: networkTypeIdProperty,
  configuration: configurationProperty,
  venueId: venueIdProperty,
  venueIdDelete: venueIdProperty,
  infrastructures: infrastructuresProperty,
  infrastructureIdDelete: infrastructuresProperty,
  orgId: orgIdProperty,
  venueCount: venueCountProperty,
  infrastructureCount: infrastructureCountProperty,
  description: descriptionProperty,
};

export const networkIdPathProperty: any = {
  name: "id",
  in: "path",
  description: "networkId",
  schema: {type: "integer"},
};

export const networkIDPathProperty: any = {
  name: "networkId",
  in: "path",
  description: "networkId",
  schema: {type: "integer"},
};

export const orgIdPathProperty: any = {
  name: "orgId",
  in: "path",
  description: "orgId",
  schema: {type: "integer"},
};

export const orgPathProperty: any = {
  name: "id",
  in: "path",
  description: "orgId",
  schema: {type: "integer"},
};

export const orgIdQueryProperty: any = {
  name: "orgId",
  in: "query",
  required: true,
  description: "orgId",
  schema: {type: "integer", minimum: 1},
};

export const networkIdQueryProperty: any = {
  name: 'networkId',
  in: 'query',
  required: true,
  description: 'networkId',
  schema: {type: "integer", minimum: 0}
}

@model({
  settings: {
    strict: true,
    postgresql: {schema: "public", table: "Network"},
    fkNetworkTypeId: {
      name: "fk_network_type_id",
      entity: "NetworkType",
      entityKey: "network_type_id",
      foreignKey: "network_type_id",
      onDelete: "CASCADE",
      onUpdate: "SET NULL",
    },
    fkOrgId: {
      name: "fk_org_id",
      entity: "Organization",
      entityKey: "org_id",
      foreignKey: "org_id",
      onDelete: "CASCADE",
      onUpdate: "SET NULL",
    },
  },
})
export class Network extends Entity {
  @property({
    type: "number",
    id: true,
    generated: true,
    postgresql: {
      columnName: "network_id",
    },
  })
  networkId?: number;

  @property({
    type: "string",
    required: true,
    postgresql: {
      columnName: "network_name",
    },
  })
  networkName: string;

  @property({
    type: "string",
    postgresql: {
      columnName: "description",
    },
  })
  description: string;

  @property({
    type: "date",
    default: () => new Date(),
    postgresql: {
      columnName: "updated_at",
    },
  })
  updatedAt?: string;

  @property({
    type: "date",
    default: () => new Date(),
    postgresql: {
      columnName: "created_at",
    },
  })
  createdAt?: string;

  @property({
    type: "object",
    required: true,
    postgresql: {
      columnName: "configuration",
      dataType: "json",
    },
  })
  configuration: object;

  @property({
    type: "boolean",
    default: true,
    postgresql: {
      columnName: "is_active",
      nullable: "YES",
      default: true,
    },
  })
  isActive?: boolean;

  @belongsTo(
    () => NetworkType,
    {name: "netType"},
    {name: "network_type_id"}
  )
  networkTypeId: number;

  @belongsTo(
    () => Organization,
    {name: "belongsToOrganization"},
    {name: "org_id"}
  )
  orgId: number;

  @hasMany(() => Venue, {
    through: {
      model: () => AttachedNetwork,
      keyFrom: "networkId",
      keyTo: "venueId",
    },
  })
  hasVenues: Venue[];

  @hasMany(() => Infrastructure, {
    through: {
      model: () => InfraNetwork,
      keyFrom: "networkId",
      keyTo: "infraItemId",
    },
  })
  hasInfrastructures: Infrastructure[];

  @hasMany(() => BlockClient, {
    through: {
      model: () => BlockNetwork,
      keyFrom: "networkId",
      keyTo: "blockClientId",
    },
  })
  blockClients: BlockClient[];
  // Define well-known properties here

  // Indexer property to allow additional data
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  [prop: string]: any;

  constructor(data?: Partial<Network>) {
    super(data);
  }
}

export interface NetworkRelations {
  // describe navigational properties here
  netType?: NetworkType;
  hasVenues?: Venue[];
  hasInfrastructures: Infrastructure[];
  blockClients: BlockClient[];
  belongsToAOrganization?: Organization;
}

export type NetworkWithRelations = Network & NetworkRelations;
