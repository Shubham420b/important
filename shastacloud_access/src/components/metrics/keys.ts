import { BindingKey, MetadataAccessor } from "@loopback/core";
import { MetricsComponent } from "./metrics.component";
import { MerticsOptions } from "./types";
import { MetricRedisCollector, MetricAPICollector, MetricsKafkaProducerCollector, MetricsKafkaConsumerCollector } from "./metrics-collector";
import { Registry } from "prom-client";

export namespace MetricsBindings {
    export const COMPONENT = BindingKey.create<MetricsComponent>('components.MetricsComponent');
    export const METRICS_OPTION_METADATA_CLASS_KEY = MetadataAccessor.create<
        MerticsOptions,
        ClassDecorator
    >('metrics:class.metricsOption');

    export const API_COLLECTOR = BindingKey.create<MetricAPICollector>(
        'metrics.MetricAPICollector'
    );

    export const KAFKA_PRODUCER_COLLECTOR = BindingKey.create<MetricsKafkaProducerCollector>(
        'metrics.MetricsKafkaProducerCollector'
    );

    export const KAFKA_CONSUMER_COLLECTOR = BindingKey.create<MetricsKafkaConsumerCollector>(
        'metrics.MetricsKafkaConsumerCollector'
    );

    export const REDIS_COLLECTOR = BindingKey.create<MetricRedisCollector>(
        'metrics.MetricRedisCollector'
    );

    export const REGISTRY = BindingKey.create<Registry>(
        'metrics.registry'
    );
}
