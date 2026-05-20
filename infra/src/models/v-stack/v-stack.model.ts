import {belongsTo, Entity, model, property} from '@loopback/repository';
import {Venue} from '../venue';

@model({settings: {
    postgresql: {schema: 'public', table: 'vstack'},
    strict: true,
    foreignKeys: {
      fkVenueId: {
        name: 'fk_venue_id',
        entity: 'Venue',
        entityKey: 'venue_id',
        foreignKey: 'venue_id',
        onDelete: 'CASCADE',
        onUpdate: 'SET NULL'
      }
    },
  }})

export class VStack extends Entity {
  @property({
    type: 'number',
    id: true,
    generated: true,
    postgresql: {
      columnName: 'vstack_id',
    }
  })
  vStackId?: number;

  @property({
    type: 'object',
    required: true,
    postgresql: {
      columnName: 'vstack_config',
    }
  })
  vStackConfig: object;

  @property({
    type: 'array',
    itemType: 'number',
    postgresql: {
      columnName: 'stack_order',
      dataType: 'integer[]',
    }
  })
  stackOrder: number[];

  @property({
    type: 'date',
    default: () => new Date(),
    postgresql: {
      columnName: 'created_at',
    }
  })
  createdAt?: Date;

  @property({
    type: 'date',
    default: () => new Date(),
    postgresql: {
      columnName: 'updated_at',
    }
  })
  updatedAt?: Date;

  @property({
    type: 'boolean',
    default: true,
    postgresql: {
      columnName: 'is_active',
    }
  })
  isActive: boolean;

  @belongsTo(() => Venue, {name: 'belongsToVenue'}, {name: 'venue_id'})
  venueId: number;

  // Define well-known properties here

  // Indexer property to allow additional data
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  [prop: string]: any;

  constructor(data?: Partial<VStack>) {
    super(data);
  }
}

export interface VStackRelations {
  // describe navigational properties here
  belongsToVenue?: Venue,
}

export type VStackWithRelations = VStack & VStackRelations;
