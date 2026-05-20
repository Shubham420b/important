import {Entity, model, property} from '@loopback/repository';

@model({
    settings: {
        postgresql: {schema: 'public', table: 'APError'},
    }
})
export class APError extends Entity {
    @property({
        type: 'number',
        id: true,
        generated: true,
        postgresql: {
            columnName: 'error_id',
        }
    })
    errorId?: number;
    @property({
        type: 'number',
        required: true,
        postgresql: {
            columnName: 'infra_item_id',
        }
    })
    infraItemId?: number;

    @property({
        type: 'number',
        required: true,
        postgresql: {
            columnName: 'venue_id',
        }
    })
    venueId?: number;
    @property({
        type: 'string',
        required: true,
        postgresql: {
            columnName: 'mac_address',
        }
    })
    macAddress?: string;

    @property({
        type: 'string',
        required: true,
        postgresql: {
            columnName: 'error_code',
        }
    })
    errorCode: string;
    @property({
        type: 'string',
        postgresql: {
            columnName: 'description',
        }
    })
    description: string;

    @property({
        type: 'date',
        required: true,
        postgresql: {
            columnName: 'date',
        }
    })
    date: Date;


    @property({
        type: 'string',
        required: true,
        postgresql: {
            columnName: 'infra_name',
        }
    })
    infraName: string;

    constructor(data?: Partial<APError>) {
        super(data);
    }
}

export interface APErrorRelations {
    // describe navigational properties here
}

export type APErrorWithRelations = APError & APErrorRelations;
