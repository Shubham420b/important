import {
  belongsTo,
  Entity,
  hasMany,
  model,
  property,
} from "@loopback/repository";
import {AttachedNetwork} from "../attached-network";
import {BlockClient} from "../block-client";
import {BlockNetwork} from "../block-network";
import {InfraNetwork} from '../infra-network';
import {Infrastructure} from '../infrastructure';
import {NetworkType} from "../network-type";
import {Organization} from "../organization";
import {Venue} from "../venue";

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
    {name: "network_type_id", required: false, postgresql:  {nullable: "YES"}}
  )
  networkTypeId?: number;

  @belongsTo(
    () => Organization,
    {name: "belongsToOrganization"},
    {name: "org_id"}
  )
  orgId: number;

  @belongsTo(() => Venue, {name: 'venue'}, {name: 'site_id'})
  siteId?: number;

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

  @property({
    type: "string",
    default: "LEGACY",
    postgresql: {
      columnName: "network_service_type",
    },
  })
  networkServiceType: string;

  @property({
    type: "string",
    postgresql: {
      columnName: "color",
    },
  })
  color: string;

  @property({
    type: "boolean",
    default: false,
    postgresql: {
      columnName: "built_in",
      nullable: "YES",
      default: false,
    },
  })
  builtIn?: boolean;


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
  venue?: Venue;
  hasVenues?: Venue[];
  hasInfrastructures: Infrastructure[];
  blockClients: BlockClient[];
  belongsToAOrganization?: Organization;
}

export type NetworkWithRelations = Network & NetworkRelations;
