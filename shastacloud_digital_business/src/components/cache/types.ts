import {Status} from '../../models';
import { Organization } from "../../models/organization.model";


export interface CacheEntry<T> {
    value: T;
    expiration: number;
}

export type OrgCacheItem = Pick<Organization, 'topMspId' | 'orgDisplayName'>;

export type StatusCacheItem = Pick<Status, 'statusId' | 'name' | 'tag' | 'userSettable'>;
