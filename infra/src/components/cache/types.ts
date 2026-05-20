import {Organization} from "../../models/organization";
import {Venue} from '../../models/venue';


export interface CacheEntry<T> {
    value: T;
    expiration: number;
}

export type OrgCacheItem = Pick<Organization, 'orgTypeId' | 'topMspId' | 'orgId' | 'parentPath'> &
    Pick<Venue, 'venueId' | 'siteId' | 'tipVenueId' | 'venueName' | 'vstack'> & {
        vwhOrgId?: number;
        vwhVenueId?: number;
    }
export type VenueCacheItem = Pick<Venue, 'venueId' | 'siteId' | 'vstack'>;


