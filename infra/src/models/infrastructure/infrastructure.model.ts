import {belongsTo, Entity, hasMany, hasOne, model, property} from '@loopback/repository';
import {STATUS_PENDING} from '../../constants/string';
import {InfraType} from '../infra-type';
import {Organization} from '../organization';
import {Venue} from '../venue';
import {Source} from '../source';
import {Inherit} from '../inherit';
import {Network} from '../network';
import {InfraNetwork} from '../infra-network';

@model({
    settings: {
        postgresql: {schema: 'public', table: 'Infrastructure'},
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
            fkInfraTypeId: {
                name: 'fk_infra_type_id',
                entity: 'InfraType',
                entityKey: 'infra_type_id',
                foreignKey: 'infra_type_id',
                onDelete: 'CASCADE',
                onUpdate: 'SET NULL'
            },
            fkSourceId: {
                name: 'fk_source_id',
                entity: 'Source',
                entityKey: 'source_id',
                foreignKey: 'source_id',
                onDelete: 'CASCADE',
                onUpdate: 'SET NULL'
            },
        },
    }
})
export class Infrastructure extends Entity {
    @property({
        type: 'number',
        id: true,
        generated: true,
        postgresql: {
            columnName: 'infra_item_id',
        }
    })
    infraItemId?: number;

    @property({
        type: 'string',
        postgresql: {
            columnName: 'mac_address',
        }
    })
    macAddress: string | null;

    @property({
        type: 'string',
        required: true,
        postgresql: {
            columnName: 'infra_display_name',
        }
    })
    infraDisplayName: string;

    @property({
        type: 'string',
        default: "",
        nullable: true,
        postgresql: {
            columnName: 'description',
            nullable: 'YES',
        }
    })
    description?: string;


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

    @property({
        type: 'object',
        required: true,
        postgresql: {
            columnName: 'configuration',
            dataType: 'json',
            nullable: false
        }
    })
    configuration: object;
    @property({
        type: 'boolean',
        default: false,
        postgresql: {
            columnName: 'network_alert',
            default: false
        }
    })
    networkAlert?: boolean;
    @property({
        type: 'boolean',
        default: false,
        postgresql: {
            columnName: 'ieee_network_alert',
            default: false
        }
    })
    ieeeNtwkAlr?: boolean;
    @property({
        type: 'object',
        postgresql: {
            columnName: 'vxlan_configuration',
            dataType: 'json',
        }
    })
    vxLanConfiguration: object;
    @property({
        type: "number",
        postgresql: {
            columnName: 'infra_category',
        }
    })
    infraCategory: number;

    @property({
        type: 'boolean',
        default: false,
        postgresql: {
            columnName: 'custom_config',
            default: false
        }
    })
    customConfig?: boolean;
    @property({
        type: 'boolean',
        default: true,
        postgresql: {
            columnName: 'is_active',
        }
    })
    isActive?: boolean;

    @property({
        type: 'string',
        default: STATUS_PENDING,
        postgresql: {
            columnName: 'status',
        }
    })
    status?: string;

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
            columnName: 'real_infra',
        }
    })
    realInfra?: boolean;

    @property({
        type: 'object',
        default: {},
        postgresql: {
            columnName: 'installation_image',
        }
    })
    installationImage?: object;
    @property({
        type: 'object',
        postgresql: {
            columnName: 'metadata',
            dataType: 'jsonb',
        }
    })
    metadata?: object;

    @property({
        type: "string",
        postgresql: {
        columnName: "current_firmware",
        },
    })
    currentFirmware: string;

    @property({
        type: 'string',
        postgresql: {
            columnName: 'serial_number',
        }
    })
    serialNumber: string;

    @property({
        type: 'string',
        postgresql: {
            columnName: 'asset_tag',
        }
    })
    assetTag: string;

    @property({
        type: 'boolean',
        default: true,
        postgresql: {
            columnName: 'enabled',
        }
    })
    enabled?: boolean;

    @belongsTo(() => InfraType, {name: 'infraType'}, {name: 'infra_type_id'})
    infraTypeId: number;

    @belongsTo(() => Organization, {name: 'containsInfrastructures'}, {name: 'org_id'})
    orgId: number;

    @belongsTo(() => Venue, {name: 'belongsToVenue'}, {name: 'venue_id'})
    venueId: number;
    @hasOne(() => Inherit, {keyTo: 'infraItemId'})
    inherits: Inherit;
    @property({
        type: 'string',
        required: true,
        postgresql: {
            columnName: 'venue_name',
        }
    })
    venueName: string;

    @hasMany(() => Network,
        {
            through: {
                model: () => InfraNetwork,
                keyFrom: 'infraItemId',
                keyTo: 'networkId'
            },
        }
    )
    hasInfraNetworks: Network[];
    @property({
        type: 'boolean',
        default: false,
        postgresql: {
            columnName: 'alarm',
        }
    })
    alarm?: boolean;

    @property({
        type: 'date',
        postgresql: {
            columnName: 'provisioned',
        }
    })
    provisioned?: Date;

    @belongsTo(() => Source, {name: 'hasSource'}, {name: 'source_id'})
    sourceId: number;

    constructor(data?: Partial<Infrastructure>) {
        super(data);
    }
}

export interface InfrastructureRelations {
    // describe navigational properties here
    containsInfrastructures?: Organization,
    infraType?: InfraType,
    belongsToVenue?: Venue,
    hasSource?: Source,
}

export type InfrastructureWithRelations = Infrastructure & InfrastructureRelations;
