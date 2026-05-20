import {inject} from '@loopback/core';
import { CacheBindings, ClientTrafficCache, InfraOnlineTrendCache } from '../components';
import { InfraClientCache } from '../components/cache/services/infra-client-cache.service';
import { InfraTrafficCache } from '../components/cache/services/infra-traffic-cache.service';
import { InfraConnectivityCache } from '../components/cache/services/infra-connectivity-cache.service';
import { cronJob, CronJob } from '@loopback/cron';
import { OrgClientTrendCache } from '../components/cache/services/org-client-trend-cache.service';


@cronJob()
export class CacheCronJob extends CronJob {
  constructor(
        @inject(CacheBindings.INFRA_CLIENT_CACHE) private infraClientCache: InfraClientCache,
        @inject(CacheBindings.INFRA_TRAFFIC_CACHE) private infraTrafficCache: InfraTrafficCache,
        @inject(CacheBindings.INFRA_CONNECTIVITY_CACHE) private infraConnectivityCache: InfraConnectivityCache,
        @inject(CacheBindings.CLIENT_TRAFFIC_CACHE) private clientTrafficCache: ClientTrafficCache,
        @inject(CacheBindings.INFRA_ONLINE_TREND_CACHE) private infraOnlineTrendCache: InfraOnlineTrendCache,
        @inject(CacheBindings.ORG_CLIENT_TREND_CACHE) private orgClientTrendCache: OrgClientTrendCache
         ) {
    super({
      name: "cache-job",
      onTick: () => {
        this.handler();
      },
      cronTime: "10,40 * * * *",
      start: false,
    });
  }

  handler() {
    console.log(new Date().toISOString(), 'CacheCronJob handler');
    this.infraClientCache.clear();
    this.infraTrafficCache.clear();
    this.infraConnectivityCache.clear();
    this.clientTrafficCache.clear();
    this.infraOnlineTrendCache.clear();
    this.orgClientTrendCache.clear();
  }

    





}

