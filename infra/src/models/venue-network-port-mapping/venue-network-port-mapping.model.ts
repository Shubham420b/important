import {belongsTo, Entity, model, property} from '@loopback/repository';
import {Venue} from '../venue';
import {Network} from '../network';
import {InfraType} from '../infra-type';

@model({
    settings: {
        postgresql: {schema: 'public', table: 'VenueNetworkPortMapping'},
        strict: true,
        foreignKeys: {
            fkVenueId: {
                name: 'fk_venue_id',
                entity: 'Venue',
                entityKey: 'venue_id',
                foreignKey: 'venue_id',
                onDelete: 'CASCADE',
                onUpdate: 'CASCADE'
            },
            fkNetworkId: {
                name: 'fk_network_id',
                entity: 'Network',
                entityKey: 'network_id',
                foreignKey: 'network_id',
                onDelete: 'CASCADE',
                onUpdate: 'CASCADE'
            },
            fkInfraTypeId: {
                name: 'fk_infra_type_id',
                entity: 'InfraType',
                entityKey: 'infra_type_id',
                foreignKey: 'infra_type_id',
                onDelete: 'CASCADE',
                onUpdate: 'CASCADE'
            }
        },
        indexes: {
            idx_venue_network_port_venue: {
                keys: {venue_id: 1},
            },
            idx_venue_network_port_network: {
                keys: {network_id: 1},
            },
            idx_venue_network_port_infra_type: {
                keys: {infra_type_id: 1},
            }
        },
    }
})
export class VenueNetworkPortMapping extends Entity {

    @property({
        type: 'number',
        required: true,
        id: true,
        postgresql: {
            columnName: 'venue_id',
        }
    })
    venueId: number;

    @property({
        type: 'number',
        required: true,
        id: true,
        postgresql: {
            columnName: 'network_id',
        }
    })
    networkId: number;

    @property({
        type: 'number',
        required: true,
        id: true,
        postgresql: {
            columnName: 'infra_type_id',
        }
    })
    infraTypeId: number;

    @property({
        type: 'number',
        required: true,
        id: true,
        postgresql: {
            columnName: 'port_id',
            dataType: 'integer',
        },
    })
    portId: number;

    constructor(data?: Partial<VenueNetworkPortMapping>) {
        super(data);
    }
}

export interface VenueNetworkPortMappingRelations {
    venue?: Venue;
    network?: Network;
    infraType?: InfraType;
}

export type VenueNetworkPortMappingWithRelations = VenueNetworkPortMapping & VenueNetworkPortMappingRelations;
