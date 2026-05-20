package worker

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/transport/kafka"
)

// Pool is the top-level worker. It owns the consumer poll loop, the
// per-partition workers, and the commit goroutine. It is constructed
// once and runs for the lifetime of the process.
type Pool struct {
	consumer  *kafka.Consumer
	specs     map[string]TopicSpec
	handlers  map[string]Handler
	invariant *Invariant

	// Per (topic, partition) -> worker. Created lazily as partitions
	// are assigned by the rebalance callback.
	mu       sync.RWMutex
	workers  map[topicPart]*partitionWorker
	commitCh chan kafka.OffsetCommit
	inFlight int

	// PollTimeout bounds each underlying Poll call. Default 200ms.
	PollTimeout time.Duration

	// CommitInterval is the maximum delay between batched commits.
	// Default 100ms.
	CommitInterval time.Duration
}

type topicPart struct {
	topic     string
	partition int32
}

// PoolConfig is the constructor argument bundle.
type PoolConfig struct {
	Consumer    *kafka.Consumer
	Specs       map[string]TopicSpec
	Handlers    map[string]Handler
	Invariant   *Invariant
	InFlight    int
	PollTimeout time.Duration
	CommitInterval time.Duration
}

// New constructs a Pool. Each topic in Specs must have a matching
// Handler in Handlers; otherwise messages from that topic land
// without anyone to process them.
func New(cfg PoolConfig) (*Pool, error) {
	if cfg.Consumer == nil {
		return nil, errors.New("worker: consumer required")
	}
	if len(cfg.Specs) == 0 {
		return nil, errors.New("worker: at least one topic spec required")
	}
	for topic := range cfg.Specs {
		if _, ok := cfg.Handlers[topic]; !ok {
			return nil, fmt.Errorf("worker: no handler registered for topic %q", topic)
		}
	}
	if cfg.InFlight <= 0 {
		cfg.InFlight = 64
	}
	if cfg.PollTimeout <= 0 {
		cfg.PollTimeout = 200 * time.Millisecond
	}
	if cfg.CommitInterval <= 0 {
		cfg.CommitInterval = 100 * time.Millisecond
	}
	if cfg.Invariant == nil {
		cfg.Invariant = NewInvariant(false, nil)
	}
	return &Pool{
		consumer:       cfg.Consumer,
		specs:          cfg.Specs,
		handlers:       cfg.Handlers,
		invariant:      cfg.Invariant,
		workers:        make(map[topicPart]*partitionWorker),
		commitCh:       make(chan kafka.OffsetCommit, 1024),
		inFlight:       cfg.InFlight,
		PollTimeout:    cfg.PollTimeout,
		CommitInterval: cfg.CommitInterval,
	}, nil
}

// Run blocks until ctx is canceled. Spawns the commit goroutine and
// the poll loop; both exit cleanly on cancellation.
func (p *Pool) Run(ctx context.Context) error {
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		p.commitLoop(ctx)
	}()

	// Poll loop runs on the calling goroutine so the caller controls
	// scheduling and shutdown timing.
	for {
		if err := ctx.Err(); err != nil {
			break
		}
		m, err := p.consumer.Poll(ctx, p.PollTimeout)
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				break
			}
			// Transient librdkafka errors: keep polling. Worker tests
			// inject a fake consumer so this path is exercised there.
			continue
		}
		if m == nil {
			continue
		}

		w := p.workerFor(ctx, m.Topic, m.Partition)
		if w == nil {
			// No spec for this topic: skip + commit-as-seen so we
			// don't replay the same message forever. (A real flow
			// only subscribes to topics with specs.)
			_ = p.consumer.Commit(m)
			continue
		}
		if err := w.Submit(ctx, m); err != nil {
			// ctx canceled mid-submit; loop will exit on next iteration.
			continue
		}
	}

	// Drain in-flight workers before returning.
	p.closeAll()
	wg.Wait()
	return nil
}

func (p *Pool) workerFor(ctx context.Context, topic string, partition int32) *partitionWorker {
	tp := topicPart{topic: topic, partition: partition}
	p.mu.RLock()
	w, ok := p.workers[tp]
	p.mu.RUnlock()
	if ok {
		return w
	}
	spec, ok := p.specs[topic]
	if !ok {
		return nil
	}
	handler := p.handlers[topic]

	p.mu.Lock()
	defer p.mu.Unlock()
	if w, ok := p.workers[tp]; ok {
		return w
	}
	w = newPartitionWorker(ctx, spec, partition, handler, p.invariant, p.commitCh, p.inFlight)
	p.workers[tp] = w
	return w
}

func (p *Pool) commitLoop(ctx context.Context) {
	t := time.NewTicker(p.CommitInterval)
	defer t.Stop()

	pending := make(map[topicPart]int64) // dedup by tp -> highest offset
	flush := func() {
		if len(pending) == 0 {
			return
		}
		commits := make([]kafka.OffsetCommit, 0, len(pending))
		for tp, off := range pending {
			commits = append(commits, kafka.OffsetCommit{Topic: tp.topic, Partition: tp.partition, Offset: off})
		}
		_ = p.consumer.CommitOffsets(commits)
		for k := range pending {
			delete(pending, k)
		}
	}

	for {
		select {
		case <-ctx.Done():
			// Drain any final commits before returning.
			for {
				select {
				case c := <-p.commitCh:
					tp := topicPart{topic: c.Topic, partition: c.Partition}
					if cur, ok := pending[tp]; !ok || c.Offset > cur {
						pending[tp] = c.Offset
					}
				default:
					flush()
					return
				}
			}
		case c := <-p.commitCh:
			tp := topicPart{topic: c.Topic, partition: c.Partition}
			if cur, ok := pending[tp]; !ok || c.Offset > cur {
				pending[tp] = c.Offset
			}
		case <-t.C:
			flush()
		}
	}
}

func (p *Pool) closeAll() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, w := range p.workers {
		w.Close()
	}
}
