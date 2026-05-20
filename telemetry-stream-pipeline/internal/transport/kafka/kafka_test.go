package kafka

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestMessage_HeaderRoundTrip(t *testing.T) {
	m := &Message{Topic: "x"}
	m.SetHeader("a", []byte("1"))
	m.SetHeader("b", []byte("2"))
	assert.Equal(t, []byte("1"), m.HeaderValue("a"))
	assert.Equal(t, []byte("2"), m.HeaderValue("b"))
	assert.Nil(t, m.HeaderValue("missing"))

	// Replace existing.
	m.SetHeader("a", []byte("11"))
	assert.Equal(t, []byte("11"), m.HeaderValue("a"))
	assert.Len(t, m.Headers, 2)
}

func TestMessage_NilSafe(t *testing.T) {
	var m *Message
	assert.Nil(t, m.HeaderValue("anything"))
	assert.Equal(t, "", CorrelationFromMessage(m))
}

func TestCorrelationHelpers(t *testing.T) {
	m := &Message{Topic: "x"}
	SetCorrelationOnMessage(m, "abc-123")
	assert.Equal(t, "abc-123", CorrelationFromMessage(m))

	// Empty id is a no-op (no header added).
	m2 := &Message{Topic: "x"}
	SetCorrelationOnMessage(m2, "")
	assert.Empty(t, m2.Headers)
}

func TestSetOrAppend(t *testing.T) {
	hs := []Header{{Key: "k1", Value: []byte("v1")}}
	hs = setOrAppend(hs, "k2", []byte("v2"))
	assert.Len(t, hs, 2)
	hs = setOrAppend(hs, "k1", []byte("changed"))
	assert.Len(t, hs, 2)
	assert.Equal(t, []byte("changed"), hs[0].Value)
}

func TestNewConsumer_Validates(t *testing.T) {
	for _, tc := range []struct {
		name string
		cfg  ConsumerConfig
		want string
	}{
		{"missing brokers", ConsumerConfig{GroupID: "g", Topics: []string{"t"}}, "brokers required"},
		{"missing group", ConsumerConfig{Brokers: "localhost:9092", Topics: []string{"t"}}, "group id required"},
		{"missing topics", ConsumerConfig{Brokers: "localhost:9092", GroupID: "g"}, "at least one topic"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := NewConsumer(tc.cfg)
			if assert.Error(t, err) {
				assert.Contains(t, err.Error(), tc.want)
			}
		})
	}
}

func TestNewProducer_Validates(t *testing.T) {
	_, err := NewProducer(ProducerConfig{})
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "brokers required")
}
