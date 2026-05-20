import {BindingScope, ContextTags, inject, injectable} from '@loopback/core';
import {CacheBindings} from '../keys';
import {DbDataSource} from '../../../datasources';
import {StatusCacheItem} from '../types';

const fields: string = `name, status_id as "statusId", tag, user_settable as "userSettable"`;
/**
 * Cache for status data - maps status names to IDs and vice versa
 */
@injectable({tags: {[ContextTags.KEY]: CacheBindings.STATUS_CACHE}, scope: BindingScope.SINGLETON})
export class StatusCache {
  private nameToIdMap: Map<string, number> = new Map();
  private idToNameMap: Map<number, string> = new Map();
  private statusItems: StatusCacheItem[] = [];
  private cacheLoadLock: Promise<boolean> | null = null;
  private isInitialized: boolean = false;

  constructor(
    @inject('datasources.db') private dataSource: DbDataSource,
  ) { }

  /**
   * Fetches all status data from the database and caches it in memory.
   * @returns A promise that resolves to true if the data is successfully fetched and cached, false otherwise.
   */
  async initialize(): Promise<boolean> {
    // If we already have a pending load, return that promise
    if (this.cacheLoadLock) {
      return this.cacheLoadLock;
    }

    this.cacheLoadLock = new Promise<boolean>(async (resolve) => {
      try {
        console.log('StatusCache: Initializing status cache from database...');
        const statuses = await this.dataSource.execute(
          `SELECT ${fields} FROM public."status"`
        );

        if (statuses && statuses.length > 0) {
          this.nameToIdMap.clear();
          this.idToNameMap.clear();
          this.statusItems = [];

          statuses.forEach((status: StatusCacheItem) => {
            this.nameToIdMap.set(status.name, status.statusId);
            this.idToNameMap.set(status.statusId, status.name);
            this.statusItems.push(status);
          });

          this.isInitialized = true;
          console.log(`StatusCache: Successfully cached ${statuses.length} statuses`);
          resolve(true);
        } else {
          console.warn('StatusCache: No statuses found in database');
          resolve(false);
        }
      } catch (e) {
        console.error(`StatusCache: Error initializing cache`, e);
        resolve(false);
      } finally {
        this.cacheLoadLock = null;
      }
    });

    return this.cacheLoadLock;
  }
  /**
   * Gets the status ID for a given status name
   * @param name The status name (e.g., "Open", "Closed")
   * @param optional If true, returns undefined instead of throwing when not found
   * @returns The status ID
   */
  async getIdByName(name: string, optional?: boolean): Promise<number | undefined> {
    if (!this.isInitialized) {
      console.warn('StatusCache: Cache not initialized, initializing now...');
      await this.initialize();
    }
    const id = this.nameToIdMap.get(name);
    if (id === undefined && !optional) {
      throw new Error(`StatusCache: Status '${name}' not found in cache`);
    }
    return id;
  }

  /**
   * Gets the status name for a given status ID
   * @param id The status ID
   * @returns The status name or undefined if not found
   */
  async getNameById(id: number): Promise<string | undefined> {
    if (!this.isInitialized) {
      console.warn('StatusCache: Cache not initialized, initializing now...');
      await this.initialize();
    }
    return this.idToNameMap.get(id);
  }

  /**
   * Gets all status mappings as an object (name -> id)
   * @returns Object mapping status names to IDs
   */
  async getNameToIdMapping(): Promise<Record<string, number>> {
    if (!this.isInitialized) {
      console.warn('StatusCache: Cache not initialized, initializing now...');
      await this.initialize();
    }
    const result: Record<string, number> = {};
    this.nameToIdMap.forEach((id, name) => {
      result[name] = id;
    });
    return result;
  }

  /**
   * Gets all status mappings as an object (id -> name)
   * @returns Object mapping status IDs to names
   */
  async getIdToNameMapping(): Promise<Record<number, string>> {
    if (!this.isInitialized) {
      console.warn('StatusCache: Cache not initialized, initializing now...');
      await this.initialize();
    }
    const result: Record<number, string> = {};
    this.idToNameMap.forEach((name, id) => {
      result[id] = name;
    });
    return result;
  }

  /**
   * Gets all statuses applicable for a given ticket type.
   * Returns statuses whose tag array includes the given type.
   * If no type is provided, returns all statuses.
   * @param type The ticket type (e.g., "Bug", "New Feature")
   * @param userSettableOnly If true, returns only statuses that are user-settable from UI
   * @returns Array of matching status items
   */
  async getStatusesByType(type?: string, userSettableOnly?: boolean): Promise<StatusCacheItem[]> {
    if (!this.isInitialized) {
      console.warn('StatusCache: Cache not initialized, initializing now...');
      await this.initialize();
    }
    let results = this.statusItems;
    if (type) {
      results = results.filter((s) => s.tag && s.tag.includes(type));
    }
    if (userSettableOnly) {
      results = results.filter((s) => s.userSettable === true);
    }
    return results.sort((a, b) => a.statusId - b.statusId);
  }

  /**
   * Gets IDs of all open statuses (not Closed or Resolved), optionally filtered by ticket type.
   * @param type The ticket type (e.g., "Bug", "New Feature")
   * @returns Array of open status IDs
   */
  async getOpenStatusIds(type?: string): Promise<number[]> {
    if (!this.isInitialized) {
      console.warn('StatusCache: Cache not initialized, initializing now...');
      await this.initialize();
    }
    let results = this.statusItems.filter(
      (s) => s.name !== 'Closed' && s.name !== 'Resolved'
    );
    if (type) {
      results = results.filter((s) => s.tag && s.tag.includes(type));
    }
    const ids = results.map((s) => s.statusId);
    if (ids.length === 0) {
      throw new Error(`StatusCache: No open statuses found${type ? ` for type '${type}'` : ''}`);
    }
    return ids;
  }

  /**
   * Checks if the cache is initialized
   * @returns true if initialized, false otherwise
   */
  isReady(): boolean {
    return this.isInitialized;
  }

}
