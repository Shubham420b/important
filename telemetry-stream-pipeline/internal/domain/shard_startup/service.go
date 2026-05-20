// Package shard_startup owns the CGW shard-startup recovery flow.
//
// On a CGW restart, the orchestrator emits a
// `cgw_startup_group_notification` message per infra_group_id (=
// site_id). The pipeline:
//
//	1. Marks every connected active infra under that site as
//	   is_stale=true (Infrastructure UPDATE).
//	2. Marks every connected client under that site as is_stale=true
//	   (device_realtime_clients_new UPDATE).
//	3. Hands the infra_group_id to a background dispatcher.
//
// The dispatcher waits 600s (10 minutes) and then:
//
//	4. Re-checks whether any stale rows still exist. If so, emits
//	   one `infra_leave` payload per stale infra to the connection
//	   topic.
//	5. Schedules a follow-up in 10s (giving the connection consumer
//	   time to process the infra_leaves and clean up).
//	6. After 10s, emits one `client_leave` per stale client to the
//	   topology topic, then a topomap_generate to the CNC topic.
//
// The 10-minute window gives infra that genuinely came back online
// time to clear their own is_stale flag (see the connection flow's
// stale_infra_join handling).
//
// The dispatcher is a background goroutine; graceful shutdown drains
// the queue. In-flight timers are lost on a hard crash, which is
// acceptable — the next CGW startup repeats the sweep.
package shard_startup

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/observability/logging"
)

// Default timing constants for the stale sweep.
const (
	DefaultStaleSweepDelay         = 10 * time.Minute
	DefaultInfraLeaveProcessingWait = 10 * time.Second
)

// Store is the persistence contract.
type Store interface {
	// MarkInfrastructureStale runs the Infrastructure stale UPDATE.
	MarkInfrastructureStale(ctx context.Context, infraGroupID int64) (int64, error)

	// MarkClientsStale runs the device_realtime_clients_new stale UPDATE.
	MarkClientsStale(ctx context.Context, infraGroupID int64) (int64, error)

	// HasStaleRecords runs the two existence-only SELECTs.
	HasStaleRecords(ctx context.Context, infraGroupID int64) (bool, error)

	// GetStaleInfraRecords returns the rows the stale-infra dispatcher needs.
	GetStaleInfraRecords(ctx context.Context, infraGroupID int64) ([]StaleInfraRecord, error)

	// GetStaleClientRecords returns the rows the stale-client dispatcher needs.
	GetStaleClientRecords(ctx context.Context, infraGroupID int64) ([]StaleClientRecord, error)
}

// StaleInfraRecord — row shape from GetStaleInfraRecords.
type StaleInfraRecord struct {
	MACAddress    string
	InfraItemID   int64
	OrgID         int64
	VenueID       int64
	InfraCategory int
	SiteID        int64
}

// StaleClientRecord — row shape from GetStaleClientRecords.
type StaleClientRecord struct {
	ClientMAC    string
	DeviceSerial string
	ClientType   string
	OrgID        int64
	VenueID      int64
	Band         string
	SiteID       int64
}

// Publisher is the outbound-Kafka contract. The dispatcher calls one
// of these for each stale row + one for the topomap-generate at the
// tail of stage 2.
type Publisher interface {
	PublishStaleInfraLeave(ctx context.Context, p StaleInfraLeave) error
	PublishStaleClientLeave(ctx context.Context, p StaleClientLeave) error
	PublishTopomapGenerate(ctx context.Context, infraGroupID int64, uuid string) error
}

// StaleInfraLeave — payload for the connection topic.
type StaleInfraLeave struct {
	InfraGroupID    int64
	InfraGroupInfra string // dash-formatted MAC
	CloudHeaderJSON []byte
	Timestamp       int64 // microseconds
	Source          string
}

// StaleClientLeave — payload for the topology topic.
type StaleClientLeave struct {
	InfraGroupID    int64
	InfraGroupInfra string // dash-formatted infra MAC
	Client          string // dash-formatted client MAC
	ConnectionType  string // "wireless" | "wired"
	PortParams      map[string]any
	CloudHeaderJSON []byte
	Timestamp       int64
	Source          string
}

// Service is the public entrypoint.
type Service struct {
	store      Store
	dispatcher *staleDispatcher
}

// Config bundles dependencies.
type Config struct {
	Store     Store
	Publisher Publisher

	// StaleSweepDelay overrides the default 10 minutes. 0 → default.
	StaleSweepDelay time.Duration
	// InfraLeaveProcessingWait overrides the default 10 seconds. 0 → default.
	InfraLeaveProcessingWait time.Duration
}

// NewService validates and constructs. The background dispatcher
// goroutine starts immediately; call Stop to drain on shutdown.
func NewService(cfg Config) (*Service, error) {
	if cfg.Store == nil {
		return nil, errors.New("shard_startup: store required")
	}
	if cfg.Publisher == nil {
		return nil, errors.New("shard_startup: publisher required")
	}
	if cfg.StaleSweepDelay <= 0 {
		cfg.StaleSweepDelay = DefaultStaleSweepDelay
	}
	if cfg.InfraLeaveProcessingWait <= 0 {
		cfg.InfraLeaveProcessingWait = DefaultInfraLeaveProcessingWait
	}
	d := newStaleDispatcher(cfg)
	go d.run()
	return &Service{store: cfg.Store, dispatcher: d}, nil
}

// HandleShardStartup implements the shard-startup entrypoint. Called
// from the topology consumer when a `cgw_startup_group_notification`
// message arrives.
func (s *Service) HandleShardStartup(ctx context.Context, infraGroupID int64) error {
	logger := logging.FromContext(ctx)
	logger.Info("shard startup processing", "infra_group_id", infraGroupID)

	infraRows, err := s.store.MarkInfrastructureStale(ctx, infraGroupID)
	if err != nil {
		return fmt.Errorf("shard_startup: mark infra stale: %w", err)
	}
	logger.Info("shard startup: infra marked stale",
		"infra_group_id", infraGroupID,
		"rows", infraRows,
	)

	clientRows, err := s.store.MarkClientsStale(ctx, infraGroupID)
	if err != nil {
		return fmt.Errorf("shard_startup: mark clients stale: %w", err)
	}
	logger.Info("shard startup: clients marked stale",
		"infra_group_id", infraGroupID,
		"rows", clientRows,
	)

	// Hand off to the dispatcher; non-blocking. The dispatcher will
	// fire the stale sweep after StaleSweepDelay.
	s.dispatcher.enqueue(infraGroupID)
	return nil
}

// Stop signals the background dispatcher to drain and exit.
// Returns when the dispatcher has stopped accepting new work
// (does NOT wait for in-flight timers — accepted trade-off).
func (s *Service) Stop() {
	s.dispatcher.stop()
}

// ----------------------------------------------------------------
// Background dispatcher
// ----------------------------------------------------------------

type staleDispatcher struct {
	cfg Config

	mu      sync.Mutex
	pending       map[int64]time.Time // infra_group_id → fire-at
	clientPending map[int64]time.Time

	queue   chan int64
	stopCh  chan struct{}
	stopped chan struct{}
}

func newStaleDispatcher(cfg Config) *staleDispatcher {
	return &staleDispatcher{
		cfg:           cfg,
		pending:       map[int64]time.Time{},
		clientPending: map[int64]time.Time{},
		queue:         make(chan int64, 256),
		stopCh:        make(chan struct{}),
		stopped:       make(chan struct{}),
	}
}

// enqueue is called from the main pipeline goroutine. Non-blocking
// in the common case; falls back to a blocking send if the channel
// is full (safer than dropping the work).
func (d *staleDispatcher) enqueue(infraGroupID int64) {
	select {
	case d.queue <- infraGroupID:
	case <-d.stopCh:
		// Stopped — drop silently.
	}
}

// stop signals shutdown.
func (d *staleDispatcher) stop() {
	close(d.stopCh)
	<-d.stopped
}

// run is the dispatcher main loop. Background sweeper for stale
// infrastructure/client records.
func (d *staleDispatcher) run() {
	defer close(d.stopped)

	tick := time.NewTicker(1 * time.Second)
	defer tick.Stop()

	ctx := context.Background()
	logger := logging.FromContext(ctx)
	logger.Info("shard_startup: stale dispatcher started")

	for {
		select {
		case <-d.stopCh:
			logger.Info("shard_startup: stale dispatcher stopping")
			return

		case gid := <-d.queue:
			fireAt := time.Now().Add(d.cfg.StaleSweepDelay)
			d.mu.Lock()
			if _, exists := d.pending[gid]; exists {
				logger.Debug("shard_startup: timer reset", "infra_group_id", gid)
			} else {
				logger.Info("shard_startup: stale sweep scheduled",
					"infra_group_id", gid,
					"delay", d.cfg.StaleSweepDelay,
				)
			}
			d.pending[gid] = fireAt
			d.mu.Unlock()

		case <-tick.C:
			d.fireExpiredTimers(ctx)
		}
	}
}

// fireExpiredTimers checks both pending maps for expired timers and
// runs the corresponding handler.
func (d *staleDispatcher) fireExpiredTimers(ctx context.Context) {
	now := time.Now()

	// Stage 1: stale infra leaves.
	d.mu.Lock()
	expired := make([]int64, 0, len(d.pending))
	for gid, fireAt := range d.pending {
		if now.After(fireAt) {
			expired = append(expired, gid)
		}
	}
	for _, gid := range expired {
		delete(d.pending, gid)
	}
	d.mu.Unlock()

	for _, gid := range expired {
		d.dispatchStaleInfraLeaves(ctx, gid)
	}

	// Stage 2: stale client leaves + topomap generate.
	d.mu.Lock()
	expiredClients := make([]int64, 0, len(d.clientPending))
	for gid, fireAt := range d.clientPending {
		if now.After(fireAt) {
			expiredClients = append(expiredClients, gid)
		}
	}
	for _, gid := range expiredClients {
		delete(d.clientPending, gid)
	}
	d.mu.Unlock()

	for _, gid := range expiredClients {
		d.dispatchStaleClientLeavesAndTopomap(ctx, gid)
	}
}

// dispatchStaleInfraLeaves is stage 1: emit infra_leave payloads
// for any infrastructure rows still marked stale.
func (d *staleDispatcher) dispatchStaleInfraLeaves(ctx context.Context, infraGroupID int64) {
	logger := logging.FromContext(ctx)

	hasStale, err := d.cfg.Store.HasStaleRecords(ctx, infraGroupID)
	if err != nil {
		logger.Warn("shard_startup: stale check failed", "infra_group_id", infraGroupID, "err", err)
		return
	}
	if !hasStale {
		logger.Info("shard_startup: no stale records, skipping sweep", "infra_group_id", infraGroupID)
		return
	}

	// Schedule stage 2 BEFORE running stage 1 so a partial failure
	// in stage 1 still leaves stage 2 enqueued.
	d.mu.Lock()
	d.clientPending[infraGroupID] = time.Now().Add(d.cfg.InfraLeaveProcessingWait)
	d.mu.Unlock()

	rows, err := d.cfg.Store.GetStaleInfraRecords(ctx, infraGroupID)
	if err != nil {
		logger.Warn("shard_startup: get stale infra failed", "infra_group_id", infraGroupID, "err", err)
		return
	}
	if len(rows) == 0 {
		logger.Info("shard_startup: no stale infra to send", "infra_group_id", infraGroupID)
		return
	}

	timestamp := time.Now().UnixMicro()
	for _, row := range rows {
		hdr, _ := encodeJSON(map[string]any{
			"shasta-venue":          row.VenueID,
			"shasta-infra":          row.InfraItemID,
			"shasta-org":            row.OrgID,
			"shasta-site-venue":     row.SiteID,
			"shasta-infra-category": row.InfraCategory,
		})
		if err := d.cfg.Publisher.PublishStaleInfraLeave(ctx, StaleInfraLeave{
			InfraGroupID:    infraGroupID,
			InfraGroupInfra: dashFormatMAC(row.MACAddress),
			CloudHeaderJSON: hdr,
			Timestamp:       timestamp,
			Source:          "cgw startup",
		}); err != nil {
			logger.Warn("shard_startup: publish stale infra leave failed",
				"infra_group_id", infraGroupID,
				"mac", row.MACAddress,
				"err", err,
			)
		}
	}
}

// dispatchStaleClientLeavesAndTopomap is stage 2.
func (d *staleDispatcher) dispatchStaleClientLeavesAndTopomap(ctx context.Context, infraGroupID int64) {
	logger := logging.FromContext(ctx)

	rows, err := d.cfg.Store.GetStaleClientRecords(ctx, infraGroupID)
	if err != nil {
		logger.Warn("shard_startup: get stale clients failed", "infra_group_id", infraGroupID, "err", err)
	} else {
		timestamp := time.Now().UnixMicro()
		for _, row := range rows {
			connType := "wireless"
			if row.ClientType == "wireless" || row.ClientType == "wired" {
				connType = row.ClientType
			}
			portParams := map[string]any{}
			if connType == "wireless" && row.Band != "" {
				portParams["band"] = row.Band
			}
			hdr, _ := encodeJSON(map[string]any{
				"shasta-org":        row.OrgID,
				"shasta-site-venue": row.SiteID,
			})
			if err := d.cfg.Publisher.PublishStaleClientLeave(ctx, StaleClientLeave{
				InfraGroupID:    infraGroupID,
				InfraGroupInfra: dashFormatMAC(row.DeviceSerial),
				Client:          dashFormatMAC(row.ClientMAC),
				ConnectionType:  connType,
				PortParams:      portParams,
				CloudHeaderJSON: hdr,
				Timestamp:       timestamp,
				Source:          "cgw startup",
			}); err != nil {
				logger.Warn("shard_startup: publish stale client leave failed",
					"infra_group_id", infraGroupID,
					"client", row.ClientMAC,
					"err", err,
				)
			}
		}
	}

	// Stage-2 topomap-generate (no consumer_metadata block).
	if err := d.cfg.Publisher.PublishTopomapGenerate(ctx, infraGroupID, newUUID()); err != nil {
		logger.Warn("shard_startup: publish topomap generate failed",
			"infra_group_id", infraGroupID,
			"err", err,
		)
	}
}
