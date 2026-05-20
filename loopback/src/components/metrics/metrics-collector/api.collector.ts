import { BindingScope, config, ContextTags, inject, injectable } from "@loopback/core";
import {  MetricsCollector, MetricsPayload, MerticsOptions, APIMetricsChunk } from "../types";
import { BaseLogger } from "../../../logging";
import { metrics } from "../decorators";
import { MetricsBindings } from "../keys";
import { Counter, Gauge, Registry } from "prom-client";
import { API_EVENT } from "../constant";


/**
 * A decorator to define this class as an injectable singleton within the LoopBack context.
 * This ensures that only one instance of the APICollector class is created and shared
 * across the application.
 */
@injectable({tags: {[ContextTags.KEY]: MetricsBindings.API_COLLECTOR}, scope: BindingScope.SINGLETON })
@metrics.merticsOption({
    category: 'api',
    description: 'API Metrics Collector',
})
export class MetricAPICollector extends BaseLogger implements MetricsCollector {
    private metrics: APIMetricsChunk[] = [];
    private overallCount: number = 0;
    private overallAvgDurationMs: number = 0;
    private counter: Record<string, Gauge | Counter> = {};

    constructor(
        @config() private options: MerticsOptions,
        @inject(MetricsBindings.REGISTRY) private registry: Registry,
    ) {
        super({ method: 'metricscltr', identifier: options?.category || 'Metrics' })
        if (this.options?.enableMetrics) {
            this.counter = {
                [API_EVENT.avg_milliseconds_by_route]: new Gauge({
                    name: API_EVENT.avg_milliseconds_by_route,
                    help: 'API request running average milliseconds by route',
                    labelNames: ['route','method'],
                    registers: [this.registry]
                }),
                [API_EVENT.avg_milliseconds]: new Gauge({
                    name: API_EVENT.avg_milliseconds,
                    help: 'API request running average milliseconds overall',
                    registers: [this.registry]
                }),
                [API_EVENT.request_count_by_route]: new Counter({
                    name: API_EVENT.request_count_by_route,
                    help: 'API request count by route',
                    labelNames: ['route','method'],
                    registers: [this.registry]
                }),
                [API_EVENT.request_count]: new Counter({
                    name: API_EVENT.request_count,
                    help: 'API request count overall',
                    registers: [this.registry]
                }),
            }
        }
    }

    getMetrics(){
        return this.metrics;
    }
    /**
     * Adds a new metrics chunk to the collection.
     * 
     * @param chunk The metrics chunk to add.
     * @returns A promise that resolves when the addition is complete.
     */
    async add(chunk: Omit<APIMetricsChunk, 'count'>): Promise<void> {
        if(!this.options?.enableMetrics){
            return;
        }
        
        const counterForRoute = this.counter[API_EVENT.request_count_by_route];
        if (!counterForRoute) {
            this.error(`Invalid API metrics chunk: ${chunk.name}`);
            return;
        }
        const counterForOverall = this.counter[API_EVENT.request_count];
        if (!counterForOverall) {
            this.error(`Invalid API metrics chunk: ${chunk.name}`);
            return;
        }
        counterForRoute.labels({ route: chunk.name, method: chunk.method }).inc();
        counterForOverall.inc();

        const avgDurationForRoute = this.counter[API_EVENT.avg_milliseconds_by_route] as Gauge;
        if (!avgDurationForRoute) {
            this.error(`Invalid API metrics chunk: ${chunk.name}`);
            return;
        }
        const existing = this.metrics.find(
            m =>
              m.name === chunk.name &&
              m.method === chunk.method
          );
        if (existing) {
            existing.count += 1;
            existing.avg_duration_ms = (existing.avg_duration_ms + (chunk.avg_duration_ms - existing.avg_duration_ms)/existing.count);
            avgDurationForRoute.labels({ route: chunk.name, method: chunk.method }).set(existing.avg_duration_ms);
        }
        else {
            this.metrics.push({name: chunk.name, method: chunk.method, count: 1, avg_duration_ms: chunk.avg_duration_ms});
            avgDurationForRoute.labels({ route: chunk.name, method: chunk.method }).set(chunk.avg_duration_ms);
        }
        const avgDurationForOverall:Gauge = this.counter[API_EVENT.avg_milliseconds] as Gauge;
        if (!avgDurationForOverall) {
            this.error(`Invalid API metrics chunk: ${chunk.name}`);
            return;
        }
        this.overallCount += 1;
        this.overallAvgDurationMs = (this.overallAvgDurationMs + (chunk.avg_duration_ms - this.overallAvgDurationMs)/this.overallCount);

        avgDurationForOverall.set(this.overallAvgDurationMs);
    }
    async reset(): Promise<void> {
        this.metrics = [];
        this.counter[API_EVENT.avg_milliseconds_by_route].reset();
        this.counter[API_EVENT.request_count_by_route].reset();
        this.counter[API_EVENT.request_count].reset();
    }
}
