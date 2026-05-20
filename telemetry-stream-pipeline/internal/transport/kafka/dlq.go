package kafka

import (
	"context"
	"strconv"
	"time"
)

// DLQ produces a poison message into the dead-letter topic with the
// original key + headers preserved so a later replay can re-key
// correctly. Augments the headers with diagnostic fields the runbook
// queries during incident triage.
type DLQ struct {
	prod  *Producer
	topic string
}

// NewDLQ constructs a DLQ writer. The producer must already be running.
func NewDLQ(prod *Producer, topic string) *DLQ {
	return &DLQ{prod: prod, topic: topic}
}

// SendOptions captures the diagnostic context for a single DLQ write.
type SendOptions struct {
	Err          error
	ErrClass     string // e.g. "permanent", "parser", "max_retries"
	AttemptCount int
}

// Send writes the original message to the DLQ with augmented headers.
// The original Topic is preserved as a header (x-dlq-original-topic);
// the new TopicPartition becomes the DLQ topic.
func (d *DLQ) Send(ctx context.Context, original *Message, opts SendOptions) error {
	if original == nil {
		return nil
	}
	headers := append([]Header(nil), original.Headers...)
	headers = setOrAppend(headers, HeaderDLQOriginalTopic, []byte(original.Topic))
	if opts.Err != nil {
		headers = setOrAppend(headers, HeaderDLQError, []byte(opts.Err.Error()))
	}
	if opts.ErrClass != "" {
		headers = setOrAppend(headers, HeaderDLQErrorClass, []byte(opts.ErrClass))
	}
	headers = setOrAppend(headers, HeaderDLQTimestamp, []byte(time.Now().UTC().Format(time.RFC3339Nano)))
	headers = setOrAppend(headers, HeaderDLQAttempt, []byte(strconv.Itoa(opts.AttemptCount)))

	out := &Message{
		Topic:   d.topic,
		Key:     original.Key,
		Value:   original.Value,
		Headers: headers,
	}
	return d.prod.ProduceSync(ctx, out)
}

func setOrAppend(headers []Header, key string, value []byte) []Header {
	for i := range headers {
		if headers[i].Key == key {
			headers[i].Value = value
			return headers
		}
	}
	return append(headers, Header{Key: key, Value: value})
}
