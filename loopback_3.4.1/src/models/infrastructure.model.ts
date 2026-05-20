import { belongsTo, Entity, model, property } from "@loopback/repository";

import { Organization } from "./organization.model";

import { maxLength, STATUS_PENDING } from "../constants/string";

export const infraItemIdProperty = {
  type: "integer",
};

export const venueIdProperty = {
  type: "integer",
};

export const macAddressProperty = {
  type: "string",
  nullable: true,

};

export const infraDisplayNameProperty = {
  type: "string",
  maxLength: 30,
  minLength: 3,
  pattern: "^[a-zA-Z]+(([',. -][a-zA-Z0-9 ])?[a-zA-Z0-9]*)*$",
};

export const orgDisplayNameProperty = {
  type: "string",
};

export const venueNameProperty = {
  type: "string",
};

export const isActiveProperty = {
  type: "boolean",
};

export const dateProperty = {
  type: "string",
  format: "date-time",
  maxLength: 30,
};

export const orgIdProperty = {
  type: "integer",
};

export const descriptionProperty = {
  type: "string",
  maxLength: 512,
};

export const ipAddressProperty = {
  type: "string",
};

export const infrastructureConnected = {
  type: "boolean",
};

export const realInfraProperty = {
  type: "boolean",
  default: true,
};

export const infraCategoryProperty = {
  type: "number",
};

export const statisticsProperty = {
  load: { type: "array", items: { type: "integer" } },
  upTime: { type: "integer" },
  totalMemory: { type: "integer" },
  usedMemory: { type: "integer" },
  radios: {
    type: "array",
    items: {
      type: "object",
      properties: {
        channel: { type: "integer" },
        channelWidth: { type: "string" },
        noise: { type: "integer" },
        txPower: { type: "integer" },
        band: { type: "string" },
      },
    },
  },
};

export const infraProperty = {
  infraItemId: infraItemIdProperty,
  venueId: venueIdProperty,
  macAddress: macAddressProperty,
  infraDisplayName: infraDisplayNameProperty,
  isActive: isActiveProperty,
  orgId: orgIdProperty,
  venueName: venueNameProperty,
  orgDisplayName: orgDisplayNameProperty,
  realInfra: realInfraProperty,
  infraCategory: infraCategoryProperty,
  createdAt: dateProperty,
};
export const vwColumnProperty: any = {
  name: "columns",
  in: "query",
  description:
    "List of columns with comma seperated [Status, Name, Model, Type, MAC Address, Private IP, Firmware, Serial Number, Asset Tag, Provisioned, DHCP VSI, CreatedAt]",
  schema: { type: "string" },
};
export const searchProperty: any = {
  name: "search",
  in: "query",
  required: false,
  description: "Search by Infrastructure Name, MAC Address",
  schema: { type: "string" },
};
export const searchInfraProperty: any = {
  name: "search",
  in: "query",
  description:
    "Search by Name, Status, MAC Address, Room, Location, Private IP, Public IP, AP Profile, Switch Profile, RF Profile, Radio 2G, Radio 5G, Radio 6G, Serial Number, Asset Tag",
  schema: { type: "string", minimum: 2 },
};
export const listResponseProperty: any = {
  name: "response",
  in: "query",
  description:
    "Response type of list, whether the list will be as tree view or flat view",
  schema: { type: "string", enum: ["Tree", "Flat"], default: "Flat" },
};
export const infraItemIdPathProperty: any = {
  name: "id",
  in: "path",
  description: "infraItemId",
  schema: { type: "integer" },
};
export const viewTypeProperty: any = {
  name: "viewType",
  in: "query",
  description: "View type",
  schema: {
    type: "string",
    enum: ["Network", "Business", "Deployment"],
    default: "Network",
  },
};
export const billingFlagProperty:any = {
  name: 'billingMode',
  in: 'query',
  required:false,
  description: 'billing mode boolean flag',
  schema: { type: 'boolean'},
}
export const infraColumnProperty: any = {
  name: "columns",
  in: "query",
  description:
    "List of columns with comma seperated [Status, Tasks, Room, Location, MAC Address, Private IP, Public IP, AP Profile, Switch Profile, RF Profile, Radio 2G, Radio 5G, Radio 6G, Traffic, Clients, UpTime, Firmware, Operations, Serial Number, Asset Tag, Speedtest, Organization-Venue, Connectivity, Sku, Prepaid Usage, Postpaid Usage, Postpaid Price, Postpaid Total, Provisioned,DHCP VSI, CreatedAt, Temperature, Statistics, Configuration, Speed, Connected To, Clients Count]",
  schema: { type: "string" },
};
export const timezoneOffsetProperty: any = {
  name: "timezoneOffset",
  in: "query",
  description: "Timezone offset of user",
  schema: { type: "string" },
};
export const infraQuickFilterProperty: any = {
  name: "filter",
  in: "query",
  description: "Infra Quick filter",
  schema: {
    type: "string",
    enum: [
      "All",
      "Issues",
      "Offline",
      "Online",
      "Not Initialized",
      "No Photos",
      "Not Installed",
      "Not Validated",
      "Installed",
      "Shell",
      "Pending"
    ],
    default: "All",
  },
};
export const venueIdPathProperty: any = {
  name: "id",
  in: "path",
  description: "venueId",
  required: true,
  schema: { type: "integer", minimum: 1 },
};

export const venueIdsQueryProperty: any = {
  name: 'venueIds',
  in: 'query',
  required: false,
  description: 'list of venue Ids with comma separated',
  schema: {type: 'string'}
}

export const venueIdQueryProperty: any = {
  name: "id",
  in: "query",
  description: "venueId",
  schema: { type: "integer" },
};

export const offsetProperty: any = {
  name: "offset",
  in: "query",
  description: "Offset",
  schema: { type: "integer", minimum: 0, default: 0 },
};

export const orderByProperty: any = {
  name: "orderBy",
  in: "query",
  description:
    "Sort data by infraItemId, infraDisplayName macAddress and venueName",
  schema: {
    type: "string",
    default: "infraItemId",
    maxLength: 100,
    enum: ["infraItemId", "infraDisplayName", "macAddress", "venueName"],
  },
};

export const orderByForVenueProperty: any = {
  name: "orderBy",
  in: "query",
  description: "Sort data by infraItemId, infraDisplayName macAddress",
  schema: {
    type: "string",
    default: "infraItemId",
    maxLength: 100,
    enum: ["infraItemId", "infraDisplayName", "macAddress"],
  },
};
export const orderByInfraProperty: any = {
  name: "orderBy",
  in: "query",
  description: "Sorting key",
  schema: {
    type: "string",
    default: "Name",
    enum: [
      "Name",
      "Room",
      "Location",
      "Status",
      "UpTime",
      "AP Profile",
      "RF Profile",
      "Switch Profile",
      "Private IP",
      "MAC Address",
      "Public IP",
      "Serial Number",
      "Asset Tag",
      "Venue",
      "Organization-Venue",
      "Type",
      "Model",
      "Provisioned",
      "DHCP VSI",
      "CreatedAt",
      "Firmware"
    ],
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
export const infraNextItemProperty: any = {
    name: "infraNextItem",
    in: "query",
    description: "infra next item",
    schema: {
      type: "integer",
    },
  };
export const orderInfrasProperty: any = {
  name: "orderInfras",
  in: "query",
  description: "infra ids must be comma seperated",
  schema: { type: "string", maxLength: 100 },
};
export const limitProperty: any = {
  name: "limit",
  in: "query",
  description: "Limit max infrastructures",
  schema: { type: "integer", minimum: 1, default: 10 },
};

export const bandwidthProperty: any = {
  type: "integer",
  default: 20,
  enum: [20, 40, 80, 160],
  description: "This field is required only for wifi scan",
};
export const commandProperty: any = {
  description: "command",
  type: "string",
  default: "reboot",
  enum: ["reboot", "blink", "upgrade", "reset", "wifi-scan"],
};
export const macProperty = {
  type: "string",
};

export const durationProperty = {
  type: "integer",
  minimum: 0,
};

export const keywordsProperty = {
  type: "string",
};

export const macQueryProperty: any = {
  name: "mac",
  in: "query",
  required: true,
  description: "MAC Address of Client",
  schema: { type: "string" },
};
export const macAddressPathProperty: any = {
  name: "id",
  in: "path",
  description: "macAddress",
  schema: { type: "string" },
};
export const iesProperty: any = {
  type: "array",
  items: {
    type: "integer",
    default: 2,
    enum: [0, 1, 2, 3, 4, 5, 6],
  },
  //default: [2, 3],
  //enum: [[20, 40]],
  description: "This field is required only for wifi scan",
};

export const infraCategoryPathProperty: any = {
  name: "infraCategory",
  in: "query",
  required: false,
  description: "AP, Switch, All",
  schema: {
    type: "string",
    enum: ["ALL", "AP", "SWITCH"],
    default: "ALL",
  },
};

export const infraTypeQueryProperty: any = {
  name: "infraType",
  in: "query",
  required: false,
  description: "InfraTypeId must be comma seperated",
  schema: { type: "string", maxLength: 100 },
};


export const exportQueryProperty: any = {
    name: 'exportData',
    in: 'query',
    required: false,
    description: 'Export all data without expand the tree',
    schema: {type: 'boolean', default: false}
};
export const orgIdsQueryProperty: any = {
  name: "orgIds",
  in: "query",
  required: false,
  description: "OrgId must be comma seperated",
  schema: { type: "string" },
};

export const infraStatusQueryProperty: any = {
  name: "status",
  in: "query",
  required: false,
  description: "Status(Online, Offline, Demo, Pending, Shell) must be comma seperated",
  schema: { type: "string", maxLength: 100 },
};
export const forAssociationQueryProperty: any = {
  name: "forAssociation",
  in: "query",
  description: "For association section",
  schema: { type: "boolean", default: false },
};
export const infraIdsQueryProperty: any = {
  name: "infraIds",
  in: "query",
  description: "Infra Ids must be comma seperated",
  schema: { type: "string", maxLength: 1000 },
};
export const macAddressQueryProperty: any = {
  name: "macAddress",
  in: "query",
  required: false,
  description: "MAC Address must be comma separated. Each value must contain only hexadecimal characters and optional colons. Values that do not match this format are silently ignored.",
  schema: { type: "string", maxLength: 100 },
};

export const taskProperty: any = {
  initialized: { type: "boolean" },
  installed: { type: "boolean" },
  photos: { type: "boolean" },
  validated: { type: "boolean" },
  room: { type: "string" },
  location: { type: "string" },
  speedTestResult: { type: "object" },
  floorName: { type: "string" },
  ssid: {type: "string"}
};

@model({
  settings: {
    postgresql: { schema: "public", table: "Infrastructure" },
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
    },
  },
})
export class Infrastructure extends Entity {
  @property({
    type: "number",
    id: true,
    postgresql: {
      columnName: "infra_item_id",
    },
  })
  infraItemId?: number;

  @property({
    type: "string",
    postgresql: {
      columnName: "mac_address",
    },
  })
  macAddress?: string;

  @property({
    type: "string",
    required: true,
    postgresql: {
      columnName: "infra_display_name",
    },
  })
  infraDisplayName: string;

  @property({
    type: "number",
    index: true,
    default: 0,
    nullable: true,
    postgresql: {
      columnName: "venue_id",
      nullable: "YES",
    },
  })
  venueId?: number;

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
    type: "number",
    postgresql: {
      columnName: "infra_category",
    },
  })
  infraCategory: number;

  @property({
    type: "boolean",
    default: true,
    postgresql: {
      columnName: "real_infra",
    },
  })
  realInfra?: boolean;

  @property({
    type: "string",
    default: STATUS_PENDING.toLowerCase(),
    postgresql: {
      columnName: "status",
    },
  })
  status?: string;

  @property({
    type: "date",
    default: () => new Date(),
    postgresql: {
      columnName: "created_at",
    },
  })
  createdAt?: Date;

  @property({
    type: "string",
    postgresql: {
      columnName: "type",
    },
  })
  type: string;

  @property({
    type: "number",
    postgresql: {
      columnName: "infra_type_id",
    },
  })
  infraTypeId: number;

  @property({
    type: "date",
    postgresql: {
      columnName: "last_status_at",
    },
  })
  lastStatusAt?: Date;

  @property({
    type: "number",
    default: 1,
    postgresql: {
      columnName: "alarm_triggered",
      default: 1,
    },
  })
  alarmTriggered?: number;

  @property({
    type: "boolean",
    postgresql: {
      columnName: "initialized",
    },
  })
  initialized?: boolean;

  @property({
    type: "boolean",
    postgresql: {
      columnName: "installed",
    },
  })
  installed?: boolean;

  @property({
    type: "boolean",
    postgresql: {
      columnName: "photos",
    },
  })
  photos?: boolean;

  @property({
    type: "boolean",
    postgresql: {
      columnName: "validated",
    },
  })
  validated?: boolean;

  @property({
    type: "number",
    postgresql: {
      columnName: "source_id",
    },
  })
  sourceId?: number;

  // @property({
  //   type: 'string',
  //   nullable: true,
  //   postgresql: {
  //     columnName: 'notes',
  //     nullable: 'YES',
  //   }
  // })
  // notes: string;

  @property({
    type: "object",
    postgresql: {
      columnName: "speed_test_result",
      dataType: "json",
    },
  })
  speedTestResult: object;

  @property({
    type: "string",
    nullable: true,
    postgresql: {
      columnName: "room",
      nullable: "YES",
    },
  })
  room: string;

  @property({
    type: "string",
    nullable: true,
    postgresql: {
      columnName: "location",
      nullable: "YES",
    },
  })
  location: string;

  @property({
    type: "object",
    postgresql: {
      columnName: "radio_2g",
      dataType: "jsonb",
    },
  })
  radio2g: object;

  @property({
    type: "object",
    postgresql: {
      columnName: "radio_5g",
      dataType: "jsonb",
    },
  })
  radio5g: object;

  @property({
    type: "object",
    postgresql: {
      columnName: "radio_6g",
      dataType: "jsonb",
    },
  })
  radio6g: object;

  @property({
    type: "string",
    postgresql: {
      columnName: "ap_profile",
    },
  })
  apProfile: string;

  @property({
    type: "number",
    postgresql: {
      columnName: "ap_profile_id",
    },
  })
  apProfileId: number;

  @property({
    type: "string",
    postgresql: {
      columnName: "switch_profile",
    },
  })
  switchProfile: string;

  @property({
    type: "number",
    postgresql: {
      columnName: "switch_profile_id",
    },
  })
  switchProfileId: number;

  @property({
    type: "string",
    postgresql: {
      columnName: "rf_profile",
    },
  })
  rfProfile: string;

  @property({
    type: "number",
    postgresql: {
      columnName: "rf_profile_id",
    },
  })
  rfProfileId: number;

  @property({
    type: "string",
    postgresql: {
      columnName: "private_ip",
    },
  })
  privateIP: string;

  @property({
    type: "string",
    postgresql: {
      columnName: "public_ip",
    },
  })
  publicIP: string;

  @property({
    type: "string",
    postgresql: {
      columnName: "asset_tag",
    },
  })
  assetTag: string;

  @property({
    type: "string",
    postgresql: {
      columnName: "serial_number",
    },
  })
  serialNumber: string;

  @property({
    type: 'boolean',
    default: true,
    postgresql: {
      columnName: 'enabled',
    }
  })
  enabled?: boolean;

  @property({
    type: 'string',
    postgresql: {
      columnName: 'infra_type',
    }
  })
  infraType?: string;

  @property({
    type: "object",
    postgresql: {
      dataType: "jsonb",
      columnName: "dhcp_vsi",
    },
  })
  dhcpVSI?: object;
  @property({
    type: "date",
    postgresql: {
      columnName: "provisioned",
    },
  })
  provisioned?: Date;

  @property({
    type: 'string',
    postgresql: {
      columnName: 'config_status',
    }
  })
  configStatus?: string;

  @property({
    type: "date",
    postgresql: {
      columnName: "config_status_updated_at",
    },
  })
  configStatusUpdatedAt?: Date;

  // Define well-known properties here
  @belongsTo(
    () => Organization,
    { name: "containsInfrastructures" },
    { name: "org_id" }
  )
  orgId: number;

  // Indexer property to allow additional data
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  [prop: string]: any;

  constructor(data?: Partial<Infrastructure>) {
    super(data);
  }
}

export interface InfrastructureRelations {
  // describe navigational properties here
  containsInfrastructures?: Organization;
}

export type InfrastructureWithRelations = Infrastructure &
  InfrastructureRelations;
