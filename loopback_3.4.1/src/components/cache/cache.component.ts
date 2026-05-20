import { BindingScope, Component, ContextTags, injectable, ProviderMap, ServiceOrProviderClass } from "@loopback/core";
import { CacheBindings } from "./keys";
import { InfraConnectivityCache, InfraFirmwareCache, OrgCache, InfraClientCache, InfraTrafficCache, VenueCache, InfraTimelineCache, VenueTimelineCache, InfraSSIDStatsCache, InfraStatsCache, InfraInventoryCache, InfraOnlineTrendCache, ClientTrafficCache } from "./services";
import { WebhookCache } from "./services/webhook-cache.service";
import { OrgClientTrendCache } from "./services/org-client-trend-cache.service";

@injectable({tags: {[ContextTags.KEY]: CacheBindings.COMPONENT}, scope: BindingScope.SINGLETON})
export class CacheComponent implements Component {
    providers: ProviderMap = {};

    services: ServiceOrProviderClass[] = [
        InfraFirmwareCache,
        OrgCache,
        InfraConnectivityCache,
        InfraClientCache,
        InfraTrafficCache,
        VenueCache,
        InfraTimelineCache,
        VenueTimelineCache,
        InfraSSIDStatsCache,
        WebhookCache,
        InfraStatsCache,
        InfraInventoryCache,
        InfraOnlineTrendCache,
        ClientTrafficCache,
        OrgClientTrendCache
    ];
    
}