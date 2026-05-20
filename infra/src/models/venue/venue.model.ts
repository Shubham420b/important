import {belongsTo, Entity, hasMany, model, property} from '@loopback/repository';
import {Infrastructure} from '../infrastructure';
import {Organization} from '../organization';
import {Network} from '../network';
import {AttachedNetwork} from '../attached-network';

@model({
    settings: {
        postgresql: {schema: 'public', table: 'Venue'},
        strict: true,
        foreignKeys: {
            fkOrgId: {
                name: 'fk_org_id',
                entity: 'Organization',
                entityKey: 'org_id',
                foreignKey: 'org_id',
                onDelete: 'CASCADE',
                onUpdate: 'SET NULL'
            }
        },

    }
})
export class Venue extends Entity {

    @property({
        type: 'number',
        id: true,
        postgresql: {
            columnName: 'venue_id',
        }
    })
    venueId?: number;

    @property({
        type: 'string',
        postgresql: {
            columnName: 'tip_venue_id',
        }
    })
    tipVenueId: string;

    @property({
        type: 'string',
        required: true,
        postgresql: {
            columnName: 'name',
        }
    })
    venueName: string;

    @property({
        type: 'boolean',
        default: true,
        postgresql: {
            columnName: 'is_active',
            nullable: 'YES',
            default: true,
        }
    })
    isActive?: boolean;

    @property({
        type: 'number',
        postgresql: {
            columnName: 'site_id',
        }
    })
    siteId?: number;

    @property({
        type: 'number',
        postgresql: {
            columnName: 'venue_type',
            nullable: 'YES'
        }
    })
    venueType: number;
    @property({
        type: 'number',
        postgresql: {
            columnName: 'children',
            nullable: 'YES',
            dataType: 'integer[]'
        }
    })
    children: number[];
    @property({
        type: 'object',
        required: true,
        postgresql: {
            columnName: 'venue_address',
            dataType: 'json'
        }
    })
    venueAddress: object;
    @property({
        type: 'string',
        required: true,
        postgresql: {
            columnName: 'radius_location',
        }
    })
    radiusLocation: string;

    @property({
        type: "string",
        postgresql: {
            columnName: "time_zone",
        },
    })
    timeZone: string;

    @property({
        type: 'number',
        postgresql: {
            columnName: 'parent_venue_id',
        }
    })
    parentVenueId?: number;

    @property({
        type: 'number',
        index: true,
        default: 0,
        nullable: true,
        postgresql: {
            columnName: 'rf_profile_id',
            nullable: 'YES',
        }
    })
    rfProfileId?: number;

    @property({
        type: 'number',
        index: true,
        default: 0,
        nullable: true,
        postgresql: {
            columnName: 'ap_profile_id',
            nullable: 'YES',
        }
    })
    apProfileId?: number;

    @property({
        type: 'number',
        index: true,
        default: 0,
        nullable: true,
        postgresql: {
            columnName: 'switch_profile_id',
            nullable: 'YES',
        }
    })
    switchProfileId?: number;
    @belongsTo(() => Organization, {name: 'organization'}, {name: 'org_id'})
    orgId: number;

    @hasMany(() => Infrastructure, {keyTo: 'venueId'})
    manyInfrastructure: Infrastructure[];
    @hasMany(() => Network,
        {
        through: {
            model: () => AttachedNetwork,
            keyFrom: 'venueId',
            keyTo: 'networkId'
        },
        }
    )
    hasNetworks: Network[];

    @property({
        type: 'boolean',
        default: true,
        postgresql: {
            columnName: 'vstack',
            default: true,
        }
    })
    vstack: boolean;
    @property({
        type: 'object',
        required: false,
        postgresql: {
        columnName: 'passpoint',
        dataType: 'jsonb',
        nullable: 'YES',
        }
    })
    passpoint?: {
        'venue_group'?: number;
        'venue_type'?: number;
    };

    @property({
        type: 'string',
        postgresql: {
            columnName: 'country',
            dataType: 'varchar',
        },
    })
    country?: string;
    constructor(data?: Partial<Venue>) {
        super(data);
    }
}

export interface VenueRelations {
    manyInfrastructure?: Infrastructure[],
    organization?: Organization,
}

export type VenueWithRelations = Venue & VenueRelations;
