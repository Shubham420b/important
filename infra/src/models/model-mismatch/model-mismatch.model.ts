import {Entity, model, property} from '@loopback/repository';

@model({
    settings: {
        strict: true,
        postgresql: {schema: 'public', table: 'ModelMismatch'},
        foreignKeys: {
            fkModelMismatchInfraItemId: {
                name: 'fk_model_mismatch_infra_item_id',
                entity: 'Infrastructure',
                entityKey: 'infra_item_id',
                foreignKey: 'infra_item_id',
                onDelete: 'CASCADE',
                onUpdate: 'CASCADE',
            },
            fkModelMismatchSuggestedInfraTypeId: {
                name: 'fk_model_mismatch_suggested_infra_type_id',
                entity: 'InfraType',
                entityKey: 'infra_type_id',
                foreignKey: 'suggested_infra_type_id',
                onDelete: 'SET NULL',
                onUpdate: 'CASCADE',
            },
        },
    },
})
export class ModelMismatch extends Entity {
    @property({
        type: 'number',
        required: true,
        id: true,
        postgresql: {columnName: 'infra_item_id'},
    })
    infraItemId: number;

    @property({
        type: 'string',
        nullable: true,
        postgresql: {columnName: 'reported_model', nullable: 'YES'},
    })
    reportedModel?: string;

    @property({
        type: 'number',
        nullable: true,
        postgresql: {columnName: 'suggested_infra_type_id', nullable: 'YES'},
    })
    suggestedInfraTypeId?: number;

    @property({
        type: 'date',
        default: () => new Date(),
        postgresql: {columnName: 'detected_at'},
    })
    detectedAt?: Date;

    constructor(data?: Partial<ModelMismatch>) {
        super(data);
    }
}

export interface ModelMismatchRelations {
    // describe navigational properties here
}

export type ModelMismatchWithRelations = ModelMismatch & ModelMismatchRelations;
