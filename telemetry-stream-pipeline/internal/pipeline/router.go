package pipeline

import (
	"fmt"
	"sync"
)

// Router maps a Kafka topic name to its registered Processor. Used by
// Pipeline.Handler to dispatch incoming messages.
type Router struct {
	mu     sync.RWMutex
	byTopic map[string]Processor
}

// NewRouter returns an empty router.
func NewRouter() *Router {
	return &Router{byTopic: make(map[string]Processor)}
}

// Register associates a Processor with a topic name. Re-registering
// the same topic returns an error so configuration mistakes surface
// at startup.
func (r *Router) Register(topic string, p Processor) error {
	if topic == "" {
		return fmt.Errorf("router: empty topic")
	}
	if p == nil {
		return fmt.Errorf("router: nil processor for %q", topic)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := r.byTopic[topic]; exists {
		return fmt.Errorf("router: topic %q already registered", topic)
	}
	r.byTopic[topic] = p
	return nil
}

// Get looks up the processor for a topic. ok=false when no processor
// is registered.
func (r *Router) Get(topic string) (Processor, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	p, ok := r.byTopic[topic]
	return p, ok
}

// Topics returns the registered topic names (defensive copy).
func (r *Router) Topics() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]string, 0, len(r.byTopic))
	for t := range r.byTopic {
		out = append(out, t)
	}
	return out
}

// Each iterates over every registered processor.
func (r *Router) Each(fn func(topic string, p Processor)) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	for t, p := range r.byTopic {
		fn(t, p)
	}
}
