package tracing

// Span name conventions. Defining them as constants keeps naming
// consistent across packages and makes dashboard queries stable.
//
// Format:
//
//	<subsystem>.<verb>[.<topic>]
//
// Examples:
//
//	kafka.consume.connection
//	kafka.produce.cloud_webhooks_queue
//	pipeline.flow.connection
//	db.query.connection.update_status
//	redis.op.infra.get
const (
	SpanKafkaConsume = "kafka.consume"
	SpanKafkaProduce = "kafka.produce"
	SpanPipelineFlow = "pipeline.flow"
	SpanDBQuery      = "db.query"
	SpanDBTx         = "db.tx"
	SpanRedisOp      = "redis.op"
	SpanOpenSearchOp = "opensearch.op"
)

// Standard attribute keys, mirrored from semconv where applicable.
const (
	AttrTopic     = "messaging.kafka.topic"
	AttrPartition = "messaging.kafka.partition"
	AttrOffset    = "messaging.kafka.offset"
	AttrFlow      = "telemetry.flow"
	AttrMAC       = "telemetry.mac"
	AttrVenueID   = "telemetry.venue_id"
	AttrOrgID     = "telemetry.org_id"
	AttrPayload   = "telemetry.payload_type"
)
