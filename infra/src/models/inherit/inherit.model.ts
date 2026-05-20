import { Entity, model, property } from "@loopback/repository";

@model({
  settings: {
    postgresql: {schema: 'public', table: 'Inherit'},
    strict: true,
    foreignKeys: {
      fkInfraItemId: {
        name: 'fk_infra_item_id',
        entity: 'Infrastructure',
        entityKey: 'infra_item_id',
        foreignKey: 'infra_item_id',
        onDelete: 'CASCADE',
        onUpdate: 'SET NULL'
      }
    },
  },
})
export class Inherit extends Entity {
  @property({
    type: "number",
    id: true,
    generated: true,
    postgresql: {
      columnName: "inherit_id",
    },
  })
  inheritId?: number;

  @property({
    type: "object",
    required: true,
    postgresql: {
      columnName: "inherit_configuration",
      dataType: 'json',
    },
  })
  inheritConfiguration: object;

  @property({
    type: "number",
    postgresql: {
      columnName: "infra_item_id",
    },
  })
  infraItemId?: number;
  // Define well-known properties here

  // Indexer property to allow additional data
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  [prop: string]: any;

  constructor(data?: Partial<Inherit>) {
    super(data);
  }
}

export interface InheritRelations {
  // describe navigational properties here
}

export type InheritWithRelations = Inherit & InheritRelations;
