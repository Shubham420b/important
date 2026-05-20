import {
    belongsTo,
    Entity,
    model,
    property
  } from '@loopback/repository';
  
  import {
    Organization
  } from './organization.model';
  
export const webhookProperty: any = {
  webhookId: { type: 'number', minimum: 1 },
  enabled: { type: 'boolean', default: false },
  requestType: { type: 'string', default: 'put' },
  url: { type: 'string', default: 'https://webhook.com' },
  headers: { type: 'object' },
  rateLimit: { type: 'number', minimum: 1 },
  orgId: { type: 'number', default: 1 },
  portEvents: { type: 'boolean', default: false }
}

export const webhooktrendProperty = {
  label: {type: 'string'},
  webhookCount: {type: 'number'}
}
  @model({
    settings: {
      postgresql: {schema: 'public', table: 'webhooks'},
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
  
  export class Webhook extends Entity {
    @property({
      type: 'number',
      id: true,
      generated: true,
      postgresql: {
        columnName: 'webhook_id',
      }
    })
    webhookId?: number;
  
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
        columnName: 'request_type',
      }
    })
    requestType: string;
  
    @property({
      type: 'string',
      required: true,
      postgresql: {
        columnName: 'url',
      }
    })
    url: string;
  
    @property({
      type: 'object',
      required: true,
      postgresql: {
        columnName: 'headers',
        dataType: 'json'
      }
    })
    headers: object;
    
  
    @property({
      type: 'number',
      postgresql: {
        columnName: 'rate_limit',
      }
    })
    rateLimit: number;

    @property({
      type: 'boolean',
      required: true,
      default: false,
      postgresql: {
        columnName: 'port_events',
        default: false
      }
    })
    portEvents: boolean;
  
    @belongsTo(() => Organization, { name: 'organization' }, { name: 'org_id' })
    orgId: number;
  
    // Define well-known properties here
  
    // Indexer property to allow additional data
    // eslint-disable-next-line @typescript-eslint/no-explicit-any
    [prop: string]: any;
  
    constructor(data?: Partial<Webhook>) {
      super(data);
    }
  }
  
  export interface WebhookRelations {
    // describe navigational properties here
    organization?: Organization,
  
  }
  
  export type WebhookWithRelations = Webhook & WebhookRelations;