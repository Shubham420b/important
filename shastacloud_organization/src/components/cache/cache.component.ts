import { BindingScope, Component, ContextTags, injectable, ProviderMap, ServiceOrProviderClass } from "@loopback/core";
import { CacheBindings } from "./keys";
import { OrgCache, OrgTypeCache, RoleCache, VenueCache } from "./services";

@injectable({tags: {[ContextTags.KEY]: CacheBindings.COMPONENT}, scope: BindingScope.SINGLETON})
export class CacheComponent implements Component {
    providers: ProviderMap = {};

    services: ServiceOrProviderClass[] = [
        OrgCache,
        OrgTypeCache,
        RoleCache,
        VenueCache,
    ];
    
}