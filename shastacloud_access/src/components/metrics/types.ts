import { BindingKey } from "@loopback/core";

export interface MetricsCollector {
    add(chunk: Omit<MetricsChunk, 'count'>): Promise<void>;
    reset(): Promise<void>;
}

export type MetricsPayload = {
    category: 'api' | 'kafka_producer' | 'kafka_consumer' | 'redis' | 'postgres' | 'healthscore'
    data?: MetricsChunk[];
    description?: string;
    service?: string;
    timestamp: number;
    score?: number;
}

export type APIMetricsChunk = {
    name: string;
    count: number;
    method: 'get' | 'post' | 'put' | 'delete' | 'patch' | string;
    status_code?: number;
    avg_duration_ms: number;
}

export type KafkaProducerMetricsChunk = {
    name: string;
    count: number;
    topic?: string;
    throughput?: number;
    status?: number;
}

export type KafkaConsumerMetricsChunk = {
    name: string;
    count: number;
    topic?: string;
    throughput?: number;
    lag?: number;
    groupId?: string;
    status?: number;
}

export type KafkaChunk = {
    name: string;
    throughput: number;
    connectError: number;
    messageError: number;
}
export type RedisMetricsChunk = {
    name: string;
    count: number;
    status?:number
}

export type MetricsChunk = {
    name: string;
    count: number;
    [key: string]: any
} | APIMetricsChunk | RedisMetricsChunk | KafkaProducerMetricsChunk | KafkaConsumerMetricsChunk | KafkaChunk


export type MerticsOptions = {
    maxSize?: number;
    enableMetrics?: boolean;
    category: 'api' | 'kafka_producer' | 'kafka_consumer' | 'redis' | 'postgres';
    description?: string;
    service?: string;
    processorBindingKey?: BindingKey<MetricsCollector>
    intervalSeconds?: number;
}
