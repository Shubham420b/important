import {belongsTo, Entity, model, property} from '@loopback/repository';
import {Infrastructure} from '../infrastructure';
import {Organization} from '../organization';
import {Venue} from '../venue';

@model({
  settings: {
    postgresql: {schema: 'public', table: 'CommandHistory'},
    strict: true,
    foreignKeys: {
      fkOrgId: {
        name: 'fk_org_id',
        entity: 'Organization',
        entityKey: 'org_id',
        foreignKey: 'org_id',
        onDelete: 'CASCADE',
        onUpdate: 'SET NULL'
      },
      fkVenueId: {
        name: 'fk_venue_id',
        entity: 'Venue',
        entityKey: 'venue_id',
        foreignKey: 'venue_id',
        onDelete: 'CASCADE',
        onUpdate: 'SET NULL'
      },
      fkInfraItemId: {
        name: 'fk_infra_item_id',
        entity: 'Infrastructure',
        entityKey: 'infra_item_id',
        foreignKey: 'infra_item_id',
        onDelete: 'CASCADE',
        onUpdate: 'SET NULL'
      },
    },
  }
})
export class CommandHistory extends Entity {
  @property({
    type: 'number',
    id: true,
    generated: true,
    postgresql: {
      columnName: 'command_history_id',
    }
  })
  commandHistoryId?: number;

  @property({
    type: 'string',
    required: true,
    postgresql: {
      columnName: 'mac_address',
    }
  })
  macAddress: string;

  @property({
    type: 'string',
    required: true,
    postgresql: {
      columnName: 'status',
    }
  })
  status: string;

  @property({
    type: 'object',
    required: true,
    postgresql: {
      columnName: 'payload',
    }
  })
  payload: object;

  @property({
    type: 'object',
    postgresql: {
      columnName: 'result',
    }
  })
  result?: object;

  @property({
    type: 'string',
    postgresql: {
      columnName: 'email',
    }
  })
  email?: string;

  @property({
    type: 'string',
    postgresql: {
      columnName: 'user_name',
    }
  })
  userName?: string;

  @property({
    type: 'string',
    postgresql: {
      columnName: 'identity_id',
    }
  })
  identityId?: string;

  @property({
    type: 'string',
    required: true,
    postgresql: {
      columnName: 'command_name',
    }
  })
  commandName: string;

  @property({
    type: 'date',
    required: true,
    default: () => new Date(),
    postgresql: {
      columnName: 'ingestion_time_stamp',
    }
  })
  ingestionTimeStamp: string;

  @property({
    type: 'date',
    postgresql: {
      columnName: 'created_at',
    }
  })
  createdAt?: string;

  @property({
    type: 'string',
    required: true,
    postgresql: {
      columnName: 'uuid',
    }
  })
  uuid: string;

  @property({
    type: 'date',
    postgresql: {
      columnName: 'completed_at',
    }
  })
  completedAt?: string;

  @property({
    type: 'date',
    postgresql: {
      columnName: 'executed_at',
    }
  })
  executedAt?: string;

  @belongsTo(() => Infrastructure, {name: 'infra'}, {name: 'infra_item_id'})
  infraItemId: number;

  @belongsTo(() => Organization, {name: 'containsInfrastructures'}, {name: 'org_id'})
  orgId: number;

  @belongsTo(() => Venue, {name: 'belongsToVenue'}, {name: 'venue_id'})
  venueId: number;

  @property({
    type: 'object',
    postgresql: {
      columnName: 'status_details',
    }
  })
  statusDetails?: object;

  // Define well-known properties here

  // Indexer property to allow additional data
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  [prop: string]: any;

  constructor(data?: Partial<CommandHistory>) {
    super(data);
  }
}

export interface CommandHistoryRelations {
  // describe navigational properties here
  containsInfrastructures?: Organization,
  infra?: Infrastructure,
  belongsToVenue?: Venue,
}

export type CommandHistoryWithRelations = CommandHistory & CommandHistoryRelations;
