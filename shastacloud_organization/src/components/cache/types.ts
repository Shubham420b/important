import { Organization } from "../../models/organization.model";
import { Venue } from "../../models/venue.model";

export type OrgCacheItem = Pick<Organization, 'parentPath' | 'orgTypeId' | 'topMspId' | 'mspId' | 'orgId' | 'tipEntityId'> & { vwh: {ok: boolean, vwhOrgId:number, vwhVenueId:number} };
export type VenueCacheItem = Pick<Venue, 'venueId' | 'siteId'>;
