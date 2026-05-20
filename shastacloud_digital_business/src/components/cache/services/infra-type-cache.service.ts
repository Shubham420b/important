import {BindingScope, ContextTags, inject, injectable} from '@loopback/core';
import {APIClient, APIClientBindings} from '../../api-client';
import {CacheBindings} from '../keys';

/**
 * In-memory cache of infra-type metadata. Holds the full set of known
 * infraTypeIds plus the Celestica subset (tipDeviceType contains 'cls_es').
 *
 * Refresh policy: lazy — fetched once on first use, then re-fetched only when
 * an unknown infraTypeId is queried (likely a new infra type added upstream).
 * No periodic / TTL-based refresh.
 */
@injectable({tags: {[ContextTags.KEY]: CacheBindings.INFRA_TYPE_CACHE}, scope: BindingScope.SINGLETON})
export class InfraTypeCache {
  private knownIds: Set<number> = new Set();
  private celesticaIds: Set<number> = new Set();
  private loaded: boolean = false;
  private inFlight: Promise<void> | null = null;

  constructor(
    @inject(APIClientBindings.CLIENT) private apiClient: APIClient,
  ) {}

  async isCelestica(infraTypeId: number): Promise<boolean> {
    if (!this.loaded || !this.knownIds.has(infraTypeId)) {
      await this.refresh();
    }
    return this.celesticaIds.has(infraTypeId);
  }

  private async refresh(): Promise<void> {
    if (this.inFlight) return this.inFlight;
    this.inFlight = this.fetch();
    try {
      await this.inFlight;
    } finally {
      this.inFlight = null;
    }
  }

  private async fetch(): Promise<void> {
    const url = process.env.INFRA_URL + '/infrastructure/infraTypeList';
    try {
      const res: any = await this.apiClient.interMicroServiceCall({method: 'GET', url});
      if (res?.error) {
        throw res.error;
      }
      const list: any[] = res?.data || [];
      this.knownIds = new Set<number>(
        list.filter((t: any) => typeof t?.infraTypeId === 'number').map((t: any) => t.infraTypeId),
      );
      this.celesticaIds = new Set<number>(
        list
          .filter((t: any) => typeof t?.tipDeviceType === 'string' && t.tipDeviceType.includes('cls_es'))
          .map((t: any) => t.infraTypeId),
      );
      this.loaded = true;
      console.log(`InfraTypeCache: loaded ${this.knownIds.size} infra types (${this.celesticaIds.size} Celestica)`);
    } catch (err) {
      console.error(`InfraTypeCache: fetch failed (url=${url}); keeping last-known ${this.knownIds.size} ids`, err);
    }
  }
}
