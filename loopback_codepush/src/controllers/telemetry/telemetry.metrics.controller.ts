import { authenticate, AuthenticationBindings } from "@loopback/authentication"
import { inject } from "@loopback/core"
import { get, HttpErrors, Request, response, RestBindings } from '@loopback/rest';
import { BaseLogger } from "../../logging"
import { MetricAPICollector, MetricRedisCollector, MetricsBindings, MetricsKafkaConsumerCollector } from "../../components";
import { Registry } from "prom-client";

export class TelemetryMetricsController extends BaseLogger {
    constructor(
        @inject(AuthenticationBindings.CURRENT_USER, { optional: true }) currentUser: IdentityContext,
        @inject(MetricsBindings.REGISTRY) private registry: Registry,
        @inject(MetricsBindings.API_COLLECTOR) private apiCollector: MetricAPICollector,
        @inject(MetricsBindings.REDIS_COLLECTOR) private redisCollector: MetricRedisCollector,
        @inject(MetricsBindings.KAFKA_PRODUCER_COLLECTOR) private kafkaProducerCollector: MetricsKafkaConsumerCollector,
        @inject(MetricsBindings.KAFKA_CONSUMER_COLLECTOR) private kafkaConsumerCollector: MetricsKafkaConsumerCollector,
    ) {
        currentUser = currentUser || {}
        super({method: currentUser.method, identifier:`${currentUser.tokenType} user:${currentUser?.identityId || 'unknown'}`, url: currentUser.url, os: currentUser.os, browser: currentUser.browser})
    }


    // @authenticate({
    //     strategy: "custom-auth",
    //     options: { scopes: ["discrepancies"] },
    // })
    @get('/metrics')
    @response(200, {
        description: 'Get system metrics',
        content: {
            'application/json': {
                schema: {
                    title: 'SystemMetrics',
                    description: 'System-wide metrics and statistics',
                    type: 'string'
                },
            },
        }
    })
    async getMetrics(): Promise<any> {
        this.info('getMetrics called hostname');
        const data = this.registry.metrics();
        this.apiCollector.reset();
        this.redisCollector.reset();
        this.kafkaProducerCollector.reset();
        this.kafkaConsumerCollector.reset();
        return data;
    }
}