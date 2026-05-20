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
    @get('/metrics', {
        summary: 'Export Prometheus metrics and reset metric collectors',
        description: `Returns application performance metrics in Prometheus exposition format and resets metric collectors.

**Purpose:**
- Export system metrics for Prometheus scraping and monitoring
- Provide observability data for API calls, Redis operations, and Kafka producer/consumer activity
- Reset metric collectors after each scrape to avoid metric accumulation

**Key Validations:**
- None (public endpoint for monitoring systems)

**Response:**
- Returns metrics in Prometheus text-based exposition format
- Includes counters, gauges, histograms for:
  - API endpoint performance (request count, duration, status codes)
  - Redis operations (commands executed, latency)
  - Kafka producer metrics (messages sent, errors)
  - Kafka consumer metrics (messages consumed, lag)
  - Node.js process metrics (memory, CPU, event loop)

**Behavior:**
- Aggregates all registered metrics from the Prometheus registry
- Resets the following collectors after metrics export:
  - API collector (request metrics)
  - Redis collector (connection and command metrics)
  - Kafka producer collector (publish metrics)
  - Kafka consumer collector (consumption metrics)
- Designed to be scraped periodically by Prometheus server
- Metric reset prevents double-counting between scrape intervals

**Error Responses:**
- \`500\`: Internal server error if registry access fails`,
        responses: {
            '200': {
                description: 'Get system metrics',
                content: {
                    'text/plain': {
                        schema: {
                            title: 'SystemMetrics',
                            description: 'Prometheus exposition format metrics',
                            type: 'string'
                        },
                    },
                }
            }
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