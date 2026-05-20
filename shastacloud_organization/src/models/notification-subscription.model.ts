// import {Entity, model, property} from '@loopback/repository';

// @model({
//     settings: {
//         postgresql: {
//             schema: 'public',
//             table: 'notification_subscriptions',
//         },
//         foreignKeys: {
//             fk_ns_identity_id: {
//                 name: 'fk_ns_identity_id',
//                 entity: 'Identity',
//                 entityKey: 'identity_id',
//                 foreignKey: 'identity_id',
//                 onUpdate: 'SET NULL',
//                 onDelete: 'CASCADE',
//             },
//             fk_ns_venue_id: {
//                 name: 'fk_ns_venue_id',
//                 entity: 'Venue',
//                 entityKey: 'venue_id',
//                 foreignKey: 'venue_id',
//                 onUpdate: 'SET NULL',
//                 onDelete: 'CASCADE',
//             },
//         },
//     },
// })
// export class NotificationSubscription extends Entity {
//     @property({
//         type: 'string',
//         required: true,
//         postgresql: {
//             columnName: 'device_token',
//         },
//     })
//     deviceToken: string;

//     @property({
//         type: 'string',
//         required: true,
//         postgresql: {
//             columnName: 'identity_id',
//             dataType: 'text',
//         },
//     })
//     identityId: string;

//     @property({
//         type: 'number',
//         required: true,
//         postgresql: {
//             columnName: 'venue_id',
//             dataType: 'integer',
//         },
//     })
//     venueId: number;

//     @property({
//         type: 'date',
//         postgresql: {
//             columnName: 'created_at',
//             dataType: 'timestamp with time zone',
//         },
//     })
//     createdAt?: string;

//     @property({
//         type: 'date',
//         postgresql: {
//             columnName: 'updated_at',
//             dataType: 'timestamp with time zone',
//         },
//     })
//     updatedAt?: string;

//     @property({
//         type: 'date',
//         postgresql: {
//             columnName: 'expired_at',
//             dataType: 'timestamp with time zone',
//         },
//     })
//     expiredAt?: string;

//     constructor(data?: Partial<NotificationSubscription>) {
//         super(data);
//     }
// }