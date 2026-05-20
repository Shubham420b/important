import {belongsTo, Entity, model, property} from '@loopback/repository';
import {Infrastructure} from './infrastructure.model';
import {PasswordType} from './password-type.model';

@model({
  settings: {
    postgresql: {schema: 'public', table: 'InfraPassword'},
    strict: true,
    foreignKeys: {
      fkInfraItemId: {
        name: 'fk_infra_item_id',
        entity: 'Infrastructure',
        entityKey: 'infra_item_id',
        foreignKey: 'infra_item_id',
        onDelete: 'CASCADE',
        onUpdate: 'SET NULL'
      },
      fkPasswordTypeId: {
        name: 'fk_password_type_id',
        entity: 'PasswordType',
        entityKey: 'password_type_id',
        foreignKey: 'password_type_id',
        onDelete: 'CASCADE',
        onUpdate: 'SET NULL'
      }
    },
  }
})
export class InfraPassword extends Entity {
  @property({
    type: 'number',
    id: true,
    generated: true,
    postgresql: {
      columnName: 'password_id',
    }
  })
  passwordId?: number;

  @property({
    type: 'string',
    required: true,
    postgresql: {
      columnName: 'password',
    }
  })
  password: string;

  @property({
    type: 'boolean',
    default: true,
    postgresql: {
      columnName: 'is_active',
      default: true,
    }
  })
  isActive: boolean;

  @property({
    type: 'date',
    default: () => new Date(),
    postgresql: {
      columnName: 'created_at',
    }
  })
  createdAt: string;

  @belongsTo(() => Infrastructure, {name: 'infra'}, {name: 'infra_item_id'})
  infraItemId: number;

  @belongsTo(() => PasswordType, {name: 'passwordtype'}, {name: 'password_type_id'})
  passwordTypeId: number;

  // Define well-known properties here

  // Indexer property to allow additional data
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  [prop: string]: any;

  constructor(data?: Partial<InfraPassword>) {
    super(data);
  }
}

export interface InfraPasswordRelations {
  infra?: Infrastructure;
  passwordtype?: PasswordType;
  // describe navigational properties here
}

export type InfraPasswordWithRelations = InfraPassword & InfraPasswordRelations;
