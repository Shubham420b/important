import { BindingKey } from "@loopback/core";
import { CacheComponent } from "./cache.component";
import { OrgCache, OrgTypeCache, RoleCache, VenueCache } from "./services";

export namespace CacheBindings {
    export const COMPONENT = BindingKey.create<CacheComponent>('components.CacheComponent');

    /**
         * The binding key for the Temporary Venue Cache service.
         *
         * The Temporary Venue Cache service provides functionality for caching venue information.
         * It is used to cache venue information.
         */
    export const VENUE_CACHE = BindingKey.create<VenueCache>('util.VenueCache');

    /**
     * The binding key for the Temporary Organization Cache service.
     *
     * The Temporary Organization Cache service provides functionality for caching temporary organization information.
     * It is used to cache temporary organization information.
     */
    export const ORG_CACHE = BindingKey.create<OrgCache>('util.OrgCache');

    /**
* The binding key for the Temporary Role Cache service.
*
* The Temporary Role Cache service provides functionality for caching temporary role information.
* It is used to cache temporary role information.
*/
    export const ROLE_CACHE = BindingKey.create<RoleCache>('util.RoleCache');


    export const ORG_TYPE_CACHE = BindingKey.create<OrgTypeCache>('util.OrgTypeCache');

}
