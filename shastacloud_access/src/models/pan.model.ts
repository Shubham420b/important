import { Entity, model, property } from '@loopback/repository';

@model()
export class Passphrase {
  @property({
    type: 'string',
    required: true,
    jsonSchema: {
      minLength: 8,
      maxLength: 63
  }
  })
  value: string;
}

@model()
export class Pan extends Entity {
  @property({
    type: 'string',
    required: true,
    jsonSchema: {
      minLength: 1,
      maxLength: 255
    }
  })
  pan: string;

  @property({
    type: 'number',
    required: true,
  })
  orgId: number;

  @property({
    type: 'boolean',
    required: true
  })
  enabled: boolean;

  @property({
    type: 'string',
    nullable: true,
    jsonSchema: {
      maxLength: 255
    }
  })
  name: string;

  @property({
    type: 'string',
    nullable: true,
    jsonSchema: {
      format: 'email',
      maxLength: 255
    }
  })
  email: string;

  @property({
    type: 'string',
    nullable: true,
    jsonSchema: {
      pattern: '^\\+?[1-9]\\d{1,14}$'
    }
  })
  phoneNumber: string;

  @property({
    type: 'string',
    nullable: true,
    jsonSchema: {
      maxLength: 255
    }
  })
  unitName: string;

  @property({
    type: 'string',
    nullable: true,
    jsonSchema: {
      maxLength: 255
    }
  })
  friendlyName: string;

  @property({
    type: 'number',
    required: true,
    jsonSchema: {
      minimum: 1,
      maximum: 4094
    }
  })
  vlan: number;

  @property({
    type: 'number',
    nullable: true,
    jsonSchema: {
      maximum: 10000
    }
  })
  uploadRate: number;

  @property({
    type: 'number',
    nullable: true,
    jsonSchema: {
      maximum: 10000
    }
  })
  downloadRate: number;

  @property({
    type: 'string',
    nullable: true,
    jsonSchema: {
      format: 'date-time'
    }
  })
  expiresAt: string;

  @property.array(Passphrase, {
    nullable: true,
    jsonSchema: {
      maxItems: 10
    }
  })
  passphrases?: Passphrase[];
}

export const createPanRequestBodySpec = {
  description: 'Request body for creating a PAN',
  required: true,
  content: {
    'application/json': {
      schema: {
        type: 'object' as const,
        required: [
          'pan',
          'orgId',
          'enabled',
          'vlan'
        ],
        properties: {
          pan: {
            type: 'string' as const,
            minLength: 1,
            maxLength: 255
          },
          orgId: {
            type: 'number' as const,
          },
          enabled: {
            type: 'boolean' as const
          },
          vlan: {
            type: 'number' as const,
            minimum: 1,
            maximum: 4094
          },
          name: {
            type: 'string' as const,
            maxLength: 255,
            nullable: true
          },
          email: {
            type: 'string' as const,
            format: 'email' as const,
            maxLength: 255,
            nullable: true
          },
          phoneNumber: {
            type: 'string' as const,
            nullable: true
          },
          unitName: {
            type: 'string' as const,
            maxLength: 255,
            nullable: true
          },
          friendlyName: {
            type: 'string' as const,
            maxLength: 255,
            nullable: true
          },
          uploadRate: {
            type: 'number' as const,
            description: 'Upload rate in Mbps',
            nullable: true
          },
          downloadRate: {
            type: 'number' as const,
            description: 'Download rate in Mbps',
            nullable: true
          },
          expiresAt: {
            type: 'string' as const,
            format: 'date-time' as const,
            description: 'Expiration date-time in ISO 8601 format in UTC',
            nullable: true
          },
          passphrases: {
            type: 'array' as const,
            title: 'Passphrases',
            maxItems: 10,
            items: {
              type: 'object' as const,
              title: 'Passphrase',
              required: ['value'],
              properties: {
                value: {
                  type: 'string' as const,
                  minLength: 8,
                  maxLength: 63,
                  description: 'Passphrase must be 8-63 characters long'
                }
              },
            }
          }
        }
      },
      examples: {
        'Example-1': {
          value: {
            pan: 'abc123',
            orgId: 101,
            enabled: true,
            vlan: 150,
            name: 'Emily Parker',
            email: 'emily.parker@gmail.com',
            phoneNumber: '+12125550181',
            unitName: 'Unit-201-1',
            friendlyName: 'Metro-101A',
            uploadRate: 1500,
            downloadRate: 2000,
            expiresAt: '2025-12-14T23:59:59Z',
            passphrases: [
              { value: 'Example#Pass123' }
            ]
          }
        }
      }
    }
  }
};
