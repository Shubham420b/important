import { BindingKey } from "@loopback/core";
import { CacheComponent } from "./cache.component";
import { OrgCache } from "./services/org-cache.service";
import { VenueCache } from "./services/venue-cache.service";
import { InfraModelCache } from "./services/infra-model-cache.service";

export namespace CacheBindings {
    export const COMPONENT = BindingKey.create<CacheComponent>('components.CacheComponent');
    export const ORG_CACHE = BindingKey.create<OrgCache>('components.OrgCache');
    export const VENUE_CACHE = BindingKey.create<VenueCache>('components.VenueCache');
    export const INFRA_MODEL_CACHE = BindingKey.create<InfraModelCache>('components.InfraModelCache');
}
