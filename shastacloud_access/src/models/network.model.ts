// import {belongsTo, Entity, hasMany, model, property} from '@loopback/repository';
// import {AttachedNetwork} from './attached-network.model';
// import {NetworkType, networkTypeIdProperty} from './network-type.model';
// import {Organization} from './organization.model';
// import {Venue} from './venue.model';

// export const networkIdProperty = {
//   type: 'integer'
// }

// const venueIdProperty = {
//   type: 'array',
//   items: {
//     type: 'integer'
//   }
// }

// const orgIdProperty = {
//   type: 'integer'
// }

// export const networkNameProperty = {
//   type: 'string',
//   default: "Network Name",
//   minLength: 3,
//   maxLength: 30,
//   pattern: "^[a-zA-Z0-9][a-zA-Z0-9_ '#@-]*$"
// }

// export const descriptionProperty = {
//   type: 'string',
//   minLength: 3,
//   maxLength: 255,
// }

// export const passwordProperty = {
//   type: 'string',
//   maxLength: 63,
//   minLength: 8,
// }

// export const vlanProperty = {
//   type: 'integer',
//   minimum: 1,
//   maximum: 4050,
// }

// export const downStreamProperty = {
//   type: 'integer',
//   minimum: 0,
//   maximum: 10000,
// }

// export const upStreamProperty = {
//   type: 'integer',
//   minimum: 0,
//   maximum: 10000,
// }

// export const clientProperty = {
//   type: 'boolean'
// }

// export const venueCountProperty = {
//   type: 'integer'
// }

// export const infrastructureCountProperty = {
//   type: 'integer'
// }

// export const radiusServerProp = {
//   type: 'string'
// }

// export const authenticationPortProp = {
//   type: 'integer'
// }

// export const accountingPortProp = {
//   type: 'integer'
// }

// export const secretProp = {
//   type: 'string'
// }

// export const accLevelProp = {
//   type: 'integer',
//   minimum: 60,
//   maximum: 600,
// }

// export const nasIDprop = {
//   type: 'string'
// }

// export const COAProp = {
//   type: 'boolean'
// }

// export const COA_hostProp = {
//   type: 'string'
// }

// export const COA_portProp = {
//   type: 'integer'
// }

// export const COA_secretProp = {
//   type: 'string'
// }

// export const configurationProperty = {
//   type: 'object',
//   required: ['name', 'description', 'clientIsolation'],
//   properties: {
//     name: networkNameProperty,
//     description: descriptionProperty,
//     password: passwordProperty,
//     vlan: vlanProperty,
//     downStream: downStreamProperty,
//     upStream: upStreamProperty,
//     clientIsolation: clientProperty,
//     radius: radiusServerProp,
//     AuthPort: authenticationPortProp,
//     AccPort: accountingPortProp,
//     secret: secretProp,
//     interval: accLevelProp,
//     nas_identifier: nasIDprop,
//     enable_COA: COAProp,
//     COA_host: COA_hostProp,
//     COA_port: COA_portProp,
//     COA_secret: COA_secretProp
//   }
// }
// export const offsetProperty: any = {
//   name: 'offset',
//   in: 'query',
//   description: 'Offset',
//   schema: {type: 'integer', minimum: 0, default: 0}
// }

// export const limitProperty: any = {
//   name: 'limit',
//   in: 'query',
//   description: 'Limit max items',
//   schema: {type: 'integer', minimum: 1, default: 10}
// }

// export const searchNetworkProperty: any = {
//   name: 'search',
//   in: 'query',
//   required: false,
//   description: 'Search by Network Name',
//   schema: {type: 'string'}
// }

// export const networkProperty = {
//   networkId: networkIdProperty,
//   networkName: networkNameProperty,
//   networkTypeId: networkTypeIdProperty,
//   configuration: configurationProperty,
//   venueId: venueIdProperty,
//   venueIdDelete: venueIdProperty,
//   orgId: orgIdProperty,
//   venueCount: venueCountProperty,
//   infrastructureCount: infrastructureCountProperty,
//   description: descriptionProperty,
// }

// export const networkIdPathProperty: any = {
//   name: 'id',
//   in: 'path',
//   description: 'networkId',
//   schema: {type: 'integer'}
// }

// export const orgIdPathProperty: any = {
//   name: 'orgId',
//   in: 'path',
//   description: 'orgId',
//   schema: {type: 'integer'}
// }

// @model({
//   settings:
//   {
//     strict: true,
//     postgresql: {schema: 'public', table: 'Network'},
//     fkNetworkTypeId: {
//       name: 'fk_network_type_id',
//       entity: 'NetworkType',
//       entityKey: 'network_type_id',
//       foreignKey: 'network_type_id',
//       onDelete: 'CASCADE',
//       onUpdate: 'SET NULL'
//     },
//     fkOrgId: {
//       name: 'fk_org_id',
//       entity: 'Organization',
//       entityKey: 'org_id',
//       foreignKey: 'org_id',
//       onDelete: 'CASCADE',
//       onUpdate: 'SET NULL'
//     }
//   }
// })
// export class Network extends Entity {
//   @property({
//     type: 'number',
//     id: true,
//     generated: true,
//     postgresql: {
//       columnName: 'network_id',
//     }
//   })
//   networkId?: number;

//   @property({
//     type: 'string',
//     required: true,
//     postgresql: {
//       columnName: 'network_name',
//     }
//   })
//   networkName: string;

//   @property({
//     type: 'string',
//     required: true,
//     postgresql: {
//       columnName: 'description',
//     }
//   })
//   description: string;

//   @property({
//     type: 'date',
//     default: () => new Date(),
//     postgresql: {
//       columnName: 'updated_at',
//     }
//   })
//   updatedAt?: string;

//   @property({
//     type: 'date',
//     default: () => new Date(),
//     postgresql: {
//       columnName: 'created_at',
//     }
//   })
//   createdAt?: string;

//   @property({
//     type: 'object',
//     required: true,
//     postgresql: {
//       columnName: 'configuration',
//       dataType: 'json'
//     }
//   })
//   configuration: object;

//   @property({
//     type: 'boolean',
//     default: true,
//     postgresql: {
//       columnName: 'is_active',
//       nullable: 'YES',
//       default: true,
//     }
//   })
//   isActive?: boolean;

//   @belongsTo(() => NetworkType, {name: 'netType'}, {name: 'network_type_id'})
//   networkTypeId: number;

//   @belongsTo(() => Organization, {name: 'belongsToOrganization'}, {name: 'org_id'})
//   orgId: number;

//   @hasMany(() => Venue,
//     {
//       through: {
//         model: () => AttachedNetwork,
//         keyFrom: 'networkId',
//         keyTo: 'venueId'
//       },
//     }
//   )
//   hasVenues: Venue[];
//   // Define well-known properties here

//   // Indexer property to allow additional data
//   // eslint-disable-next-line @typescript-eslint/no-explicit-any
//   [prop: string]: any;

//   constructor(data?: Partial<Network>) {
//     super(data);
//   }
// }

// export interface NetworkRelations {
//   // describe navigational properties here
//   netType?: NetworkType,
//   hasVenues?: Venue[],
//   belongsToAOrganization?: Organization,
// }

// export type NetworkWithRelations = Network & NetworkRelations;
