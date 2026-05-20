import { BindingScope, inject, injectable } from '@loopback/core';
import { BaseLogger } from '../logging';
import { InfraDbDataSource } from '../datasources';

@injectable({scope: BindingScope.REQUEST})
export class NetworkUtilService extends BaseLogger {
  constructor(
    @inject('datasources.infra_db') private infraDataSource: InfraDbDataSource,
  ) {
    super();
  }

  /**
   * Dynamically generates autoVlan for built-in networks (Fabric or AP Uplink)
   * by aggregating VLANs from all non-built-in networks in the organization
   * @param orgId - Organization ID
   * @param networkServiceType - The built-in network type (FABRIC or AP_UPLINK)
   * @param identityId - User identity for logging
   * @param logPrefix - Logging prefix
   * @returns Array of VLAN ranges for the autoVlan field
   */
  async generateAutoVlanForBuiltIn(
    orgId: number,
    networkServiceType: string,
    identityId: string = "unknown",
    logPrefix: string = ''
  ): Promise<Array<{start: number, end: number}>> {
    const prefix = `generateAutoVlanForBuiltIn: [${identityId}] [orgId:${orgId}] [${networkServiceType}]`;
    try {
      this.infoWithPrefix(logPrefix, `${prefix} started`);

      // Determine which checkbox to check based on network service type
      const isFabric = networkServiceType === 'FABRIC';
      const isAPUplink = networkServiceType === 'AP_UPLINK';

      if (!isFabric && !isAPUplink) {
        this.debugWithPrefix(logPrefix, `${prefix} not a built-in network type, returning empty`);
        return [];
      }

      // Fetch all non-built-in active networks scoped to the site (if provided) or org
      
      const allNetworks = await this.infraDataSource.execute(
        `SELECT network_id, configuration FROM "Network" WHERE org_id = $1 AND is_active = true AND built_in = false`, 
        [orgId]
      );

      this.debugWithPrefix(logPrefix, `${prefix} found ${allNetworks.length} non-built-in networks`);

      const vlanSet = new Set<number>();

      // Process each network to extract VLANs based on checkboxes
      allNetworks.forEach((network: any) => {
        const applyToFabric = network.configuration?.general?.applyToFabric === true;
        const applyToAPUplink = network.configuration?.general?.applyToAPUplink === true;

        // Check if this network applies to the current built-in type
        const shouldInclude = (isFabric && applyToFabric) || (isAPUplink && applyToAPUplink);

        if (!shouldInclude) {
          return; // Skip if this network doesn't apply to current built-in type
        }

        const taggedVlan = network.configuration?.general?.taggedVlan || [];
        const untaggedVlan = network.configuration?.general?.untaggedVlan;

        // Expand taggedVlan ranges into individual VLAN IDs
        taggedVlan.forEach((range: any) => {
          if (range?.start != null && range?.end != null) {
            const start = Number(range.start);
            const end = Number(range.end);

            if (Number.isInteger(start) && Number.isInteger(end) && start >= 1 && end <= 4096 && start <= end) {
              for (let vlan = start; vlan <= end; vlan++) {
                vlanSet.add(vlan);
              }
            }
          }
        });

        // Add untaggedVlan if it exists and is valid
        if (untaggedVlan != null && Number.isInteger(untaggedVlan) && untaggedVlan >= 1 && untaggedVlan <= 4096) {
          vlanSet.add(untaggedVlan);
        }
      });

      this.debugWithPrefix(logPrefix, `${prefix} collected ${vlanSet.size} unique VLANs`);

      // Optimize VLANs into ranges
      const optimizedRanges = this.optimizeVlanRanges(vlanSet);

      this.infoWithPrefix(logPrefix, `${prefix} generated ${optimizedRanges.length} VLAN ranges`);

      return optimizedRanges;

    } catch (err) {
      this.errorWithPrefix(logPrefix, `${prefix} error: ${JSON.stringify(err)}`);
      throw err;
    }
  }

  /**
   * Optimizes a set of VLAN IDs into consolidated range objects
   * @param vlanIds - Set of VLAN IDs to optimize
   * @returns Array of range objects with start and end
  */
  private optimizeVlanRanges(vlanIds: Set<number>): Array<{start: number, end: number}> {
  if (vlanIds.size === 0) return [];

  const sortedVlans = Array.from(vlanIds).sort((a, b) => a - b);
  const ranges: Array<{start: number, end: number}> = [];

  let rangeStart = sortedVlans[0];
  let rangeEnd = sortedVlans[0];

  for (let i = 1; i < sortedVlans.length; i++) {
      if (sortedVlans[i] === rangeEnd + 1) {
      // Consecutive VLAN, extend the range
      rangeEnd = sortedVlans[i];
      } else {
      // Gap found, save current range and start new one
      ranges.push({start: rangeStart, end: rangeEnd});
      rangeStart = sortedVlans[i];
      rangeEnd = sortedVlans[i];
      }
  }

  // Push the last range
  ranges.push({start: rangeStart, end: rangeEnd});

  return ranges;
  }
}
