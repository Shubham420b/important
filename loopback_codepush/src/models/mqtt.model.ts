import {
    belongsTo,
    Entity,
    model,
    property
} from '@loopback/repository';

import {
    Organization
} from './organization.model';

export const userNameMinLength = 3;
export const passwordMinLength = 5;

export const mqttProperty: any = {
    mqttId: { type: 'number', minimum: 1 },
    enabled: { type: 'boolean', default: false },
    brokerHost: { type: 'string', pattern:  "^(?:(?:ssl|mqtts):\/\/)?(?:(?:localhost)|(?:\\d{1,3}\\.){3}\\d{1,3}|(?:[a-zA-Z0-9](?:[a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?\\.)+[a-zA-Z]{2,})(?::\\d+)?$", minLength: 7, default: 'mqtts://example.com' },
    brokerTLSPort: { type: 'number', minimum: 1, maximum: 65535, default: 443},
    topicPrefix: { type: 'string', pattern: '^[^\#\+\*\$]*$', minLength: 3, default: '/shasta/stats'},
    userName: { type: 'string'},
    password: { type: 'string'},
    createdAt: { type: 'string', format: 'date'},
    updatedAt: { type: 'string', format: 'date'},
    orgId: { type: 'number', minimum: 1 }
}

export const mqtttrendProperty = {
    label: {type: 'string'},
    mqttCount: {type: 'number'}
  }

@model({
    settings: {
        postgresql: { schema: 'public', table: 'mqtt' },
        foreignKeys: {
            fkOrgId: {
                name: 'fk_org_id',
                entity: 'Organization',
                entityKey: 'org_id',
                foreignKey: 'org_id',
                onDelete: 'CASCADE',
                onUpdate: 'SET NULL'
            },
        },
    }
})

export class Mqtt extends Entity {
    @property({
        type: 'number',
        id: true,
        generated: true,
        postgresql: {
            columnName: 'mqtt_id',
        }
    })
    mqttId?: number;

    @property({
        type: 'boolean',
        required: true,
        default: false,
        postgresql: {
            columnName: 'enabled',
            default: false
        }
    })
    enabled: boolean;

    @property({
        type: 'string',
        required: true,
        postgresql: {
            columnName: 'broker_host',
        }
    })
    brokerHost: string;

    @property({
        type: 'number',
        required: true,
        postgresql: {
            columnName: 'broker_tls_port',
        }
    })
    brokerTLSPort: number;

    @property({
        type: 'string',
        required: true,
        postgresql: {
            columnName: 'topic_prefix',
        }
    })
    topicPrefix: string;

    @property({
        type: 'string',
        postgresql: {
            columnName: 'user_name',
        }
    })
    userName: string;

    @property({
        type: 'string',
        postgresql: {
            columnName: 'password',
        }
    })
    password: string;

    @property({
        type: 'date',
        default: () => new Date(),
        postgresql: {
            columnName: 'created_at',
        }
    })
    createdAt?: Date

    @property({
        type: 'date',
        default: () => new Date(),
        postgresql: {
            columnName: 'updated_at',

        }
    })
    updatedAt?: Date

    @belongsTo(() => Organization, { name: 'organization' }, { name: 'org_id' })
    orgId: number;

    // Define well-known properties here

    // Indexer property to allow additional data
    // eslint-disable-next-line @typescript-eslint/no-explicit-any
    [prop: string]: any;

    constructor(data?: Partial<Mqtt>) {
        super(data);
    }
}

export interface MqttRelations {
    // describe navigational properties here
    organization?: Organization,

}

export type MqttWithRelations = Mqtt & MqttRelations;