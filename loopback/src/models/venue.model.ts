import {
  belongsTo,
  Entity,
  hasMany,
  model,
  property,
} from "@loopback/repository";

import {
  minLengthString,
  venueNameMaxLength,
} from "../constants/string";

import { Infrastructure } from "./infrastructure.model";

import { Organization } from "./organization.model";

const venueIdProperty = {
  type: "integer",
};

export const parentVenueIdProperty = {
  type: "integer",
  minimum: 0,
  description: "0 will be treated as no parent venue",
};

const orgIdProperty = {
  type: "integer",
  minimum: 1,
};

const venueNameProperty = {
  type: "string",
  maxLength: venueNameMaxLength,
  minLength: minLengthString,
};

export const defaultProperty = {
  type: "boolean",
};

export const venueTypeProperty = {
  type: "integer",
};

export const venueStateProperty = {
  type: "integer",
  minimum: 1,
};

export const venueProperty = {
  venueId: venueIdProperty,
  orgId: orgIdProperty,
  venueName: venueNameProperty,
  parentVenueId: parentVenueIdProperty,
  venueType: venueTypeProperty,
  state: venueStateProperty,
};

export const locationQueryProperty: any = {
  name: "country",
  in: "query",
  required: false,
  description: "Country must be comma seperated",
  schema: { type: "string", maxLength: 100 },
};

export const countryQueryProperty: any = {
  name: "country",
  in: "query",
  required: false,
  description: "Country must be comma seperated",
  schema: { type: "string", maxLength: 100 },
};

export const operationsQueryProperty: any = {
  name: "operations",
  in: "query",
  required: false,
  description: "Operations(ticket, alarm, firmware) must be comma seperated",
  schema: { type: "string", maxLength: 100 },
};

export const tasksQueryProperty: any = {
  name: "tasks",
  in: "query",
  required: false,
  description:
    "Tasks(not initialized, not installed, no photos, not validated, initialized, installed, photos, validated) must be comma seperated",
  schema: { type: "string", maxLength: 100 },
};

export const venueColumnProerty: any = {
  name: "columns",
  in: "query",
  description:
    "List of columns with comma seperated [State, Operations, Country, Organization, Infrastructure, Tasks, Traffic, Clients, In-Service, Cost, Firmware, Proposed, VenueAddress, Proposal Count, Alarms, UpTime, CreatedAt, MaxUptime, PeakTemperature]",
  schema: { type: "string" },
};

export const venueOrderProperty: any = {
  name: "order",
  in: "query",
  description: "Sorting order",
  schema: { type: "string", enum: ["DESC", "ASC"] },
};

export const venueOrderByProperty: any = {
  name: "orderBy",
  in: "query",
  description: "Sorting key",
  schema: {
    type: "string",
    enum: [
      "Name",
      "Organization",
      "State",
      "Country",
      "In-Service",
      "Infrastructure",
      "UpTime",
      "CreatedAt",
      "MaxUptime",
      "Firmware"
    ],
  },
};
export const venueFilterProperty: any = {
  name: "filter",
  in: "query",
  description: "Filter by",
  schema: {
    type: "string",
    enum: [
      'All', 'Issues', 'Offline', 'Design', 'Deployment', 'Live', 'Disabled', 'Online', 'Not Initialized', 'No Photos', 'Not Installed', 'Not Validated', 'Pending Tasks', 'Completed'
    ],
    default: "All",
  },
};

export const orderVenuesProperty: any = {
  name: "orderVenues",
  in: "query",
  description: "venue ids must be comma seperated",
  schema: { type: "string" },
};
export const rollupInfrasProperty: any = {
  name: "rollupInfras",
  in: "query",
  description:
    "set to false if the infra count for a venue need not be rolled up",
  schema: { type: "boolean" },
};
export const stateSortingProperty: any = {
  name: "stateSorting",
  in: "query",
  description: "Enable state-based primary sorting.",
  schema: { type: "boolean", default: false },
};
export const venueSearchProperty: any = {
  name: "search",
  in: "query",
  description: "Search by venue name",
  schema: { type: "string", minimum: 2 },
};
export const venuestateQueryProperty: any = {
  name: "state",
  in: "query",
  required: false,
  description: "State must be comma seperated",
  schema: { type: "string", maxLength: 100 },
};

export const firmwareVersionQueryProperty: any = {
  name: "firmwareVersion",
  in: "query",
  required: false,
  description: "Firmware versions must be comma seperated",
  schema: { type: "string", maxLength: 200 },
};

export const firmwareVersionTypeProperty: any = {
  name: "firmwareVersionType",
  in: "query",
  required: false,
  description: "Firmware version type",
  schema: { type: "string", enum: ['current', 'target'], default: 'current' },
};

export const firmwareStatusQueryProperty: any = {
  name: "firmwareStatus",
  in: "query",
  required: false,
  description: "Firmware status [Update-available, In Progress, Failed, Up to Date, Out of Date] must be comma separated",
  schema: { type: "string", maxLength: 100},
};

export const currentStatusQueryProperty: any = {
  name: "currentStatus",
  in: "query",
  required: false,
  description: "venue status",
  schema: { type: "string", enum: ["online", "pending", "offline"] },
};

@model({
  settings: {
    postgresql: { schema: "public", table: "Venue" },
    foreignKeys: {
      fkVenueId: {
        name: "fk_venue_id",
        entity: "Venue",
        entityKey: "venue_id",
        foreignKey: "parent_venue_id",
        onDelete: "CASCADE",
        onUpdate: "SET NULL",
      }
    },
  },
})
export class Venue extends Entity {
  @property({
    type: "number",
    id: true,
    postgresql: {
      columnName: "venue_id",
    },
  })
  venueId?: number;

  @property({
    type: "string",
    required: true,
    postgresql: {
      columnName: "name",
    },
  })
  venueName: string;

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


  @property({
    type: "number",
    postgresql: {
      columnName: "venue_type",
      dataType: "integer",
      nullable: "YES",
    },
  })
  venueType: number;

  @property({
    type: "number",
    default: 4,
    postgresql: {
      columnName: "state",
      dataType: "integer",
      nullable: "YES",
    },
  })
  state: number;

  @property({
    type: "number",
    postgresql: {
      columnName: "children",
      nullable: "YES",
      dataType: "integer[]",
    },
  })
  children: number[];

  @property({
    type: "number",
    postgresql: {
      columnName: "parent_path",
      nullable: "YES",
      dataType: "integer[]",
    },
  })
  parentPath: number[];

  @property({
    type: "boolean",
    default: true,
    postgresql: {
      columnName: "leaf_node",
    },
  })
  leafNode: boolean;
  @property({
    type: "string",
    postgresql: {
      columnName: "time_zone",
    },
  })
  timeZone: string;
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
      columnName: "country",
      nullable: "YES",
    },
  })
  country: string;

  @property({
    type: "object",
    postgresql: {
      columnName: "venue_address",
      dataType: "json",
      nullable: "YES",
    },
  })
  venueAddress?: object;

  @property({
    type: "boolean",
    default: false,
    postgresql: {
      columnName: "alarm_notifications",
      default: false,
    },
  })
  alarmNotifications: boolean;

  @property({
    type: "date",
    postgresql: {
      columnName: "last_status_at",
    },
  })
  lastStatusAt?: Date;
  @property({
    type: "number",
    required: true,
    postgresql: {
      columnName: "org_id",
      dataType: "integer",
    },
  })
  orgId: number;

  @property({
    type: 'boolean',
    default: false,
    postgresql: {
      columnName: 'exclude_billing',
      nullable: 'YES',
      default: false,
    }
  })
  excludeBilling?: boolean;
  
  @property({
    type: 'number',
    postgresql: {
      columnName: 'site_id',
    }
  })
  siteId?: number;
@property({
    type: 'boolean',
    default: false,
    postgresql: {
      columnName: 'vstack',
      default: false,
    }
  })
  vstack: boolean;
  @property({
    type: "string",
    postgresql: {
      columnName: "venue_notes",
      dataType: "text",
      nullable: "YES",
    },
  })
  venueNotes: string;

  @hasMany(() => Infrastructure, { keyTo: "venueId" })
  manyInfrastructure: Infrastructure[];

  @hasMany(() => Venue, { keyTo: "parentVenueId" })
  subVenues: Venue[];

  @belongsTo(() => Venue, { name: "parentVenue" }, { name: "parent_venue_id" })
  parentVenueId: number;

  // Define well-known properties here

  // Indexer property to allow additional data
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  [prop: string]: any;

  constructor(data?: Partial<Venue>) {
    super(data);
  }
}

export interface VenueRelations {
  // describe navigational properties here
  manyInfrastructure?: Infrastructure[];
  organization?: Organization;
  parentVenue?: Venue;
  subVenues?: Venue[];
}

export type VenueWithRelations = Venue & VenueRelations;
