import { Binding, BindingScope, Component, ContextTags, injectable, ProviderMap, ServiceOrProviderClass } from "@loopback/core";
import { CacheBindings } from "./keys";
import { OrgCache, InfraModelCache, VenueCache, NetworkTypeCache } from "./services";

@injectable({tags: {[ContextTags.KEY]: CacheBindings.COMPONENT}, scope: BindingScope.SINGLETON})
export class CacheComponent implements Component {
    providers: ProviderMap = {};

    services: ServiceOrProviderClass[] = [
        OrgCache,
        InfraModelCache,
        NetworkTypeCache,
        VenueCache
    ];

}
