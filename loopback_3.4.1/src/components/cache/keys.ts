import { BindingKey } from "@loopback/core";
import { InfraFirmwareCache } from "./services/infra-firmware-cache.service";
import { CacheComponent } from "./cache.component";
import { OrgCache } from "./services/org-cache.service";
import { InfraConnectivityCache } from "./services/infra-connectivity-cache.service";
import { InfraClientCache } from "./services/infra-client-cache.service";
import { InfraTrafficCache } from "./services/infra-traffic-cache.service";
import { VenueCache } from "./services/venue-cache.service";
import { InfraTimelineCache } from "./services/infra-timeline-cache.service";
import { VenueTimelineCache } from "./services/venue-timeline-cache.service";
import { InfraSSIDStatsCache } from "./services/infra-ssid-stats-cache.service";
import { WebhookCache } from "./services/webhook-cache.service";
import { InfraStatsCache } from "./services/infra-stats-cache.service";
import { InfraInventoryCache } from "./services/infra-inventory-cache.service";
import { InfraOnlineTrendCache } from "./services/infra-online-trend-cache.service";
import { ClientTrafficCache } from "./services/client-traffic-cache.service";
import { OrgClientTrendCache } from "./services/org-client-trend-cache.service";

export namespace CacheBindings {
    export const COMPONENT = BindingKey.create<CacheComponent>('components.CacheComponent');
    export const INFRA_FIRMWARE_CACHE = BindingKey.create<InfraFirmwareCache>('components.InfraFirmwareCache');
    export const ORG_CACHE = BindingKey.create<OrgCache>('components.OrgCache');
    export const INFRA_CONNECTIVITY_CACHE = BindingKey.create<InfraConnectivityCache>('components.InfraConnectivityCache');
    export const INFRA_CLIENT_CACHE = BindingKey.create<InfraClientCache>('components.InfraClientCache');
    export const INFRA_TRAFFIC_CACHE = BindingKey.create<InfraTrafficCache>('components.InfraTrafficCache');
    export const VENUE_CACHE = BindingKey.create<VenueCache>('components.VenueCache');
    export const INFRA_TIMELINE_CACHE = BindingKey.create<InfraTimelineCache>('components.InfraTimelineCache');
    export const VENUE_TIMELINE_CACHE = BindingKey.create<VenueTimelineCache>('components.VenueTimelineCache');
    export const INFRA_SSID_STATS_CACHE = BindingKey.create<InfraSSIDStatsCache>('components.InfraSSIDStatsCache');
    export const WEBHOOK_CACHE = BindingKey.create<WebhookCache>('components.WebhookCache');
    export const INFRA_STATS_CACHE = BindingKey.create<InfraStatsCache>('components.InfraStatsCache');
    export const INFRA_INVENTORY_CACHE = BindingKey.create<InfraInventoryCache>('components.InfraInventoryCache');
    export const INFRA_ONLINE_TREND_CACHE = BindingKey.create<InfraOnlineTrendCache>('components.InfraOnlineTrendCache');
    export const CLIENT_TRAFFIC_CACHE = BindingKey.create<ClientTrafficCache>('components.ClientTrafficCache');
    export const ORG_CLIENT_TREND_CACHE = BindingKey.create<OrgClientTrendCache>('components.OrgClientTrendCache');
}
