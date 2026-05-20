/**
 * InfraType domain — public barrel.
 *
 * Files in this folder, by responsibility:
 *   • types.ts    — Pure TS types (InterfaceRole, PortItem). Zero deps. Leaf of the DAG.
 *   • helpers.ts  — Pure functions (port queries, derivations, validation). Imports types.
 *   • schema.ts   — JSON Schema property exports for OpenAPI request/response specs.
 *   • model.ts    — LoopBack @model class + relations. Describes the DB shape.
 *
 * Dependency direction:
 *   types → helpers
 *   types → schema
 *   model is independent
 *   index re-exports all four
 *
 * Adding a new helper? Put it in helpers.ts. A new capability schema? schema.ts.
 * A new column? model.ts (and add the matching JSON Schema fragment to schema.ts).
 */

export * from "./types";
export * from "./helpers";
export * from "./schema";
export * from "./infra-type.model";
