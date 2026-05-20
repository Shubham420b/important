package worker

// Backpressure is implemented as the buffered "inflight" channel on
// each partitionWorker (see partition.go). When the channel fills,
// Submit blocks until the dispatcher drains a slot; that block
// propagates up the call stack to the consumer poll loop, which is
// the desired effect — librdkafka's internal queue then absorbs more
// before applying its own backpressure to the broker.
//
// This file exists as a documentation-only anchor: future tuning that
// adds adaptive in-flight sizing (e.g. shrinking under high latency)
// belongs here so the contract stays in one place.
