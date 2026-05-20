package worker

import (
	"context"
	"fmt"
	"os"
	"runtime/debug"
	"strconv"
	"sync"
	"sync/atomic"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/transport/kafka"
)

// partitionWorker owns the lifecycle for a single Kafka partition.
// It buffers incoming messages, dispatches them according to the
// configured OrderingMode, tracks completion via commitTracker, and
// emits commit instructions via the commitCh channel.
type partitionWorker struct {
	topic     string
	partition int32
	spec      TopicSpec

	tracker    *commitTracker
	dispatcher *keyedDispatcher

	handler        Handler
	invariant      *Invariant
	invariantScope string // "<topic>:<partition>" — namespace passed to invariant.Acquire

	// commitCh receives offsets ready for commit. The pool's commit
	// goroutine dedups + applies them in batches.
	commitCh chan kafka.OffsetCommit

	// goroutine ID counter for invariant labels.
	gidCounter atomic.Uint64

	// inflight bounds the per-partition outstanding work, providing
	// the backpressure the consumer Poll loop needs.
	inflight chan struct{}

	closeOnce sync.Once
	doneCh    chan struct{}
}

func newPartitionWorker(ctx context.Context, spec TopicSpec, partition int32, handler Handler, inv *Invariant, commitCh chan kafka.OffsetCommit, inFlight int) *partitionWorker {
	if inFlight < 1 {
		inFlight = 1
	}
	w := &partitionWorker{
		topic:     spec.Topic,
		partition: partition,
		spec:      spec,
		tracker:   newCommitTracker(spec.Topic, partition),
		handler:   handler,
		invariant: inv,
		commitCh:  commitCh,
		inflight:  make(chan struct{}, inFlight),
		doneCh:    make(chan struct{}),
	}
	w.invariantScope = spec.Topic + ":" + strconv.Itoa(int(partition))
	w.dispatcher = newKeyedDispatcher(ctx, spec, w.runHandler)
	return w
}

// Submit hands a message off to this partition's worker. Blocks when
// inflight is full — that's the backpressure point.
func (w *partitionWorker) Submit(ctx context.Context, m *kafka.Message) error {
	if m == nil {
		return nil
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case w.inflight <- struct{}{}:
	}
	w.tracker.Submit(m.Offset)

	subKey := m.Key
	if w.spec.SubKeyFn != nil {
		subKey = w.spec.SubKeyFn(m)
	}
	item := dispatchItem{msg: m, tracker: w.tracker, subKey: subKey}
	if err := w.dispatcher.Dispatch(ctx, item); err != nil {
		<-w.inflight // release the inflight slot we reserved
		return err
	}
	return nil
}

func (w *partitionWorker) runHandler(ctx context.Context, item dispatchItem) {
	gid := w.gidCounter.Add(1)
	release := w.invariant.Acquire(w.invariantScope, item.subKey, gid)
	defer release()

	defer func() {
		<-w.inflight
	}()

	// Commit-tracker advancement runs on every exit path — return,
	// error, OR panic. The sliding-window tracker only commits up to
	// the highest contiguous Done offset, so a single un-Done offset
	// stalls commit progression for the whole partition (later
	// offsets keep finishing but the committed boundary never moves
	// past the stuck one). With OrderStrict + 100 infras on one
	// partition, one panic = the whole site-venue's commit boundary
	// freezes. Defer guarantees Done() runs after the recover below
	// catches a panic, so a crashed message still releases its slot
	// in the tracker.
	defer func() {
		item.tracker.Done(item.msg.Offset)
		if commit, ok := item.tracker.Drain(); ok {
			// Non-blocking send: commit goroutine drains continuously,
			// so a brief stall there won't deadlock — we drop the
			// notification and the next Drain will catch up.
			select {
			case w.commitCh <- commit:
			default:
			}
		}
	}()

	// Last-line panic recovery for handlers that bypass pipeline.handle
	// (which has its own recover). stderr to avoid an import cycle on
	// the logging package from this defensive path.
	defer func() {
		if r := recover(); r != nil {
			fmt.Fprintf(os.Stderr, "worker: PANIC RECOVERED in runHandler: %v\nstack:\n%s\n",
				r, debug.Stack())
		}
	}()

	// Handler-returned errors are not promoted here: the handler is
	// responsible for routing perma-fails to DLQ, and the pipeline's
	// middleware handles retries before we reach this point. The
	// deferred tracker.Done() above runs regardless of return path.
	_ = w.handler(ctx, item.msg)
}

// Close drains in-flight work and stops the dispatcher. Caller cancels
// ctx first.
func (w *partitionWorker) Close() {
	w.closeOnce.Do(func() {
		w.dispatcher.Close()
		close(w.doneCh)
	})
}

// Done returns a channel that closes after Close has finished.
func (w *partitionWorker) Done() <-chan struct{} { return w.doneCh }
