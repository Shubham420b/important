/**
 * Pure TypeScript types for the InfraType domain.
 *
 * No LoopBack imports, no JSON Schema, no helper functions — this file is the
 * leaf of the dependency graph and is safe to import from anywhere (including
 * isomorphic code, tests, and migration scripts).
 */

// ---------------------------------------------------------------------------
// InterfaceRole
// ---------------------------------------------------------------------------

/**
 * Logical role of a physical port. Use the named constants
 * (`InterfaceRole.Downlink`, etc.) instead of magic strings so a typo becomes
 * a compile error rather than a silent filter miss.
 */
export const InterfaceRole = {
  Downlink: "Downlink",
  Uplink:   "Uplink",
} as const;
export type InterfaceRole = (typeof InterfaceRole)[keyof typeof InterfaceRole];
export const INTERFACE_ROLES = Object.values(InterfaceRole) as InterfaceRole[];

// ---------------------------------------------------------------------------
// PortItem
// ---------------------------------------------------------------------------

/** A single entry of `InfraType.ports[]`. Mirrors the JSON Schema in ./schema.ts. */
export interface PortItem {
  portNumber: number;
  interfaceRole: InterfaceRole;
  label: string;
  interfaceType: string;
  speed: number;
  placementRow: number;
  placementColumn: number;
  inverted: boolean;
  poeLimit: number;
}
