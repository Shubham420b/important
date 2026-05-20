/**
 * Pure helper functions over the InfraType `ports` shape.
 *
 * No LoopBack imports — these helpers operate on plain objects shaped like
 * InfraType rows and are usable from anywhere (controllers, services, Kafka
 * processors, scripts, tests).
 */

import { InterfaceRole, PortItem } from "./types";

// ---------------------------------------------------------------------------
// Port-array accessors
// ---------------------------------------------------------------------------

/** Returns InfraType.ports as a typed array, regardless of whether the field is missing/null. */
export function portsOf(infraType: any): PortItem[] {
  return Array.isArray(infraType?.ports) ? (infraType.ports as PortItem[]) : [];
}

/** Returns the subset of ports with a given role. */
export function portsByRole(infraType: any, role: InterfaceRole): PortItem[] {
  return portsOf(infraType).filter(p => p.interfaceRole === role);
}

export const downlinkPortsOf = (infraType: any) => portsByRole(infraType, InterfaceRole.Downlink);
export const uplinkPortsOf   = (infraType: any) => portsByRole(infraType, InterfaceRole.Uplink);

/** Ports that participate in switch port configuration: downlink + uplink, in port-number order. */
export function switchablePortsOf(infraType: any): PortItem[] {
  return portsOf(infraType)
    .filter(p => p.interfaceRole === InterfaceRole.Downlink || p.interfaceRole === InterfaceRole.Uplink)
    .sort((a, b) => a.portNumber - b.portNumber);
}

/** Locate a port by 1-indexed portNumber. */
export function findPortByNumber(infraType: any, portNumber: number): PortItem | undefined {
  return portsOf(infraType).find(p => p.portNumber === portNumber);
}

// ---------------------------------------------------------------------------
// Derivations
// ---------------------------------------------------------------------------

/** Standard CGW/TIP interface name for a 1-indexed port: 1 -> "Ethernet0", 2 -> "Ethernet1", ... */
export function deriveInterfaceName(portNumber: number): string {
  return `Ethernet${portNumber - 1}`;
}

/**
 * Standard interface name for an AP wired port.
 * Single-port APs use the unsuffixed `"LAN"`; multi-port APs use 1-indexed
 * `"LAN1"`, `"LAN2"`, ... matching the wired-port `portId`.
 */
export function deriveApInterfaceName(portNumber: number, totalPorts: number): string {
  return totalPorts === 1 ? "LAN" : `LAN${portNumber}`;
}

// ---------------------------------------------------------------------------
// Validation
// ---------------------------------------------------------------------------

/**
 * Validates an InfraType port configuration:
 *   1. Downlink/Uplink subset lengths match declared counts
 *   2. portNumbers are globally unique
 *   3. Downlinks are 1..downlinkPort, Uplinks are (downlinkPort+1)..(downlinkPort+uplinkPort)
 *
 * Returns null when valid, otherwise an error string suitable for an HTTP 400 message.
 */
export function validatePortConfiguration(
  ports: unknown,
  downlinkPort: number,
  uplinkPort: number
): string | null {
  const all = Array.isArray(ports) ? (ports as PortItem[]) : [];
  const downlinks = all.filter(p => p.interfaceRole === InterfaceRole.Downlink);
  const uplinks   = all.filter(p => p.interfaceRole === InterfaceRole.Uplink);

  if (downlinks.length !== downlinkPort) {
    return `Downlink port count mismatch: declared ${downlinkPort} but ${downlinks.length} port(s) defined`;
  }
  if (uplinks.length !== uplinkPort) {
    return `Uplink port count mismatch: declared ${uplinkPort} but ${uplinks.length} port(s) defined`;
  }

  const numbers = all.map(p => p.portNumber);
  if (new Set(numbers).size !== numbers.length) {
    return `Duplicate port numbers found in port configuration`;
  }

  for (const p of downlinks) {
    if (p.portNumber < 1 || p.portNumber > downlinkPort) {
      return `Downlink port ${p.portNumber} out of range: expected 1 to ${downlinkPort}`;
    }
  }
  for (const p of uplinks) {
    const min = downlinkPort + 1;
    const max = downlinkPort + uplinkPort;
    if (p.portNumber < min || p.portNumber > max) {
      return `Uplink port ${p.portNumber} out of range: expected ${min} to ${max}`;
    }
  }

  return null;
}
