export const REDIS_EVENT = {
    connect: 'redis_connect_total',
    error: 'redis_error_total',
    ready: 'redis_ready_total',
    reconnect: 'redis_reconnect_total',
    connection_status: 'redis_connection_status'
}

export const KAFKA_PRODUCER_EVENT = {
    connect: 'kafka_producer_connect_total',
    disconnect: 'kafka_producer_disconnect_total',
    request_timeout: 'kafka_producer_request_timeout_total',
    produce: 'kafka_producer_produce_total',
    produce_error: 'kafka_producer_produce_error_total',
    connection_status: 'kafka_producer_connection_status',
}
export const KAFKA_CONSUMER_EVENT = {
    connect: 'kafka_consumer_connect_total',
    disconnect: 'kafka_consumer_disconnect_total',
    crash: 'kafka_consumer_crash_total',
    stop: 'kafka_consumer_stop_total',
    connection_status: 'kafka_consumer_connection_status',
}
export const API_EVENT = {
    avg_milliseconds_by_route: 'http_avg_milliseconds_by_route',
    avg_milliseconds: 'http_avg_milliseconds_overall',
    request_count_by_route: 'http_request_count_by_route',
    request_count: 'http_request_count_overall',
}