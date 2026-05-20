package topomap

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/observability/logging"
)

// Store is the persistence contract. Mirrors *store.TopomapStore.
type Store interface {
	GetInfraSnapshot(ctx context.Context) (map[string]string, error)
	GetDRCSnapshot(ctx context.Context, deviceSerials []string) ([]DRCSnapshotRow, error)
	OverwriteHelperTable(ctx context.Context, rows []OnlineRow) error
	RunOnlineUpsert(ctx context.Context) (int64, error)
	RunOfflineUpsert(ctx context.Context, deviceSerials []string) (int64, error)

	UpsertSwitchClients(ctx context.Context, edges []SwitchEdge) error
	UpsertSwitchRealtime(ctx context.Context, deviceSerials []string) error
	CreateSwitchUEEvents(ctx context.Context, edges []SwitchEdge) ([]string, error)
	GetActiveSwitchUEs(ctx context.Context, edges []SwitchEdge) ([]string, error)
}

// Publisher is the outbound-emit contract.
type Publisher interface {
	PublishClientJoin(ctx context.Context, evt ClientEvent) error
	PublishClientLeave(ctx context.Context, evt ClientEvent) error

	// Switch publishes hand a per-org JSON payload already aggregated
	// by the store-side SQL.
	PublishSwitchJoin(ctx context.Context, orgID int64, payload string) error
	PublishSwitchLeave(ctx context.Context, orgID int64, payload string) error
}

// ClientEvent is the per-emission envelope. NewlyConnected=true → join.
type ClientEvent struct {
	NewlyConnected bool
	Timestamp      time.Time
	OrgID          int64
	VenueID        int64
	InfraID        int64
	DeviceSerial   string
	MAC            string
	ClientName     string // leave events only
	SSID           string
	Band           string
	Channel        string
	RSSI           *int64
	ClientType     string
	Vlan           *int64
	Port           string
	Vendor         string
	InfraName      string
}

type service struct {
	store     Store
	publisher Publisher

	// Test hook: lets a caller override BuildParentTypeIndex. Nil in
	// production.
	parentTypeOverride map[string]string

	vendor VendorLookup
	aaa    AAADecoder
}

// Config bundles the service's dependencies.
type Config struct {
	Store     Store
	Publisher Publisher
	Vendor    VendorLookup
	AAA       AAADecoder
}

// NewService constructs the orchestrator. Store + AAA are required.
func NewService(cfg Config) (Service, error) {
	if cfg.Store == nil {
		return nil, errors.New("topomap service: store required")
	}
	if cfg.AAA == nil {
		return nil, errors.New("topomap service: AAA decoder required")
	}
	return &service{
		store:     cfg.Store,
		publisher: cfg.Publisher,
		vendor:    cfg.Vendor,
		aaa:       cfg.AAA,
	}, nil
}

// Process handles one cnc_res message: Decode → Flatten → Project →
// helper overwrite → online/offline upsert → diff → switch path.
func (s *service) Process(ctx context.Context, raw []byte) error {
	logger := logging.FromContext(ctx)

	msg, err := Decode(raw)
	if err != nil {
		if errors.Is(err, ErrIgnoredType) {
			return nil
		}
		return fmt.Errorf("topomap: decode: %w", err)
	}

	if len(msg.Nodes) == 0 {
		logger.Info("topomap snapshot is empty",
			"infra_group_id", msg.InfraGroupID,
			"sequence_number", msg.SequenceNumber,
		)
		return nil
	}

	// Refresh per-message: infra registration can change while we run.
	infraNames, err := s.store.GetInfraSnapshot(ctx)
	if err != nil {
		return fmt.Errorf("topomap: infra snapshot: %w", err)
	}

	parentType := s.parentTypeOverride
	if parentType == nil {
		parentType = BuildParentTypeIndex(msg)
	}

	rows := Flatten(msg, parentType, infraNames, s.vendor, s.aaa)
	if len(rows) == 0 {
		logger.Info("topomap snapshot produced no flat rows after enrichment",
			"infra_group_id", msg.InfraGroupID,
			"sequence_number", msg.SequenceNumber,
			"node_count", len(msg.Nodes),
		)
		return nil
	}

	onlineRows := Project(rows, int64(msg.SiteVenueID))

	if err := s.store.OverwriteHelperTable(ctx, onlineRows); err != nil {
		return fmt.Errorf("topomap: overwrite helper: %w", err)
	}

	// Parent serials from FlatRows (covers both AP and Switch parents).
	deviceSerials := collectParentSerials(rows)

	drcSnapshot, err := s.store.GetDRCSnapshot(ctx, deviceSerials)
	if err != nil {
		return fmt.Errorf("topomap: drc snapshot: %w", err)
	}

	if _, err := s.store.RunOnlineUpsert(ctx); err != nil {
		return fmt.Errorf("topomap: online upsert: %w", err)
	}
	if _, err := s.store.RunOfflineUpsert(ctx, deviceSerials); err != nil {
		return fmt.Errorf("topomap: offline upsert: %w", err)
	}

	newlyJoined, newlyLeft := diffForPublish(onlineRows, drcSnapshot)

	if s.publisher != nil {
		for _, e := range newlyJoined {
			if err := s.publisher.PublishClientJoin(ctx, e); err != nil {
				// DB state is authoritative; don't fail on publish errors.
				logger.Warn("topomap: publish client join failed",
					"err", err, "mac", e.MAC, "org_id", e.OrgID,
				)
			}
		}
		for _, e := range newlyLeft {
			if err := s.publisher.PublishClientLeave(ctx, e); err != nil {
				logger.Warn("topomap: publish client leave failed",
					"err", err, "mac", e.MAC, "org_id", e.OrgID,
				)
			}
		}
	}

	switchEdges := ProjectSwitchEdges(rows)
	if len(switchEdges) > 0 {
		if err := s.runSwitchPath(ctx, switchEdges); err != nil {
			// AP path already committed; don't roll back on switch failure.
			logger.Warn("topomap: switch path failed", "err", err)
		}
	}

	logger.Info("topomap snapshot processed",
		"infra_group_id", msg.InfraGroupID,
		"sequence_number", msg.SequenceNumber,
		"node_count", len(msg.Nodes),
		"flat_rows", len(rows),
		"online_rows", len(onlineRows),
		"drc_snapshot", len(drcSnapshot),
		"joined", len(newlyJoined),
		"left", len(newlyLeft),
		"switch_edges", len(switchEdges),
	)
	return nil
}

// runSwitchPath drives the four-stage switch reconciliation:
// UpsertSwitchClients → UpsertSwitchRealtime → CreateSwitchUEEvents
// (leaves) → GetActiveSwitchUEs (joins).
func (s *service) runSwitchPath(ctx context.Context, edges []SwitchEdge) error {
	if err := s.store.UpsertSwitchClients(ctx, edges); err != nil {
		return fmt.Errorf("switch clients upsert: %w", err)
	}

	deviceSerials := collectSwitchSerials(edges)
	if err := s.store.UpsertSwitchRealtime(ctx, deviceSerials); err != nil {
		return fmt.Errorf("switch realtime upsert: %w", err)
	}

	leavePayloads, err := s.store.CreateSwitchUEEvents(ctx, edges)
	if err != nil {
		return fmt.Errorf("switch ue events: %w", err)
	}
	joinPayloads, err := s.store.GetActiveSwitchUEs(ctx, edges)
	if err != nil {
		return fmt.Errorf("active switch ues: %w", err)
	}

	if s.publisher != nil {
		for _, payload := range joinPayloads {
			// org_id is embedded in the JSON payload; pass 0 here.
			if err := s.publisher.PublishSwitchJoin(ctx, 0, payload); err != nil {
				logging.FromContext(ctx).Warn("topomap: publish switch join failed", "err", err)
			}
		}
		for _, payload := range leavePayloads {
			if err := s.publisher.PublishSwitchLeave(ctx, 0, payload); err != nil {
				logging.FromContext(ctx).Warn("topomap: publish switch leave failed", "err", err)
			}
		}
	}
	return nil
}

// collectParentSerials returns the unique parent device_serials.
func collectParentSerials(rows []FlatRow) []string {
	seen := make(map[string]struct{}, len(rows))
	out := make([]string, 0, len(rows))
	for _, r := range rows {
		if r.DeviceSerial == "" {
			continue
		}
		if _, ok := seen[r.DeviceSerial]; ok {
			continue
		}
		seen[r.DeviceSerial] = struct{}{}
		out = append(out, r.DeviceSerial)
	}
	sort.Strings(out)
	return out
}

// collectSwitchSerials returns the unique parent device_serials.
func collectSwitchSerials(edges []SwitchEdge) []string {
	seen := make(map[string]struct{}, len(edges))
	out := make([]string, 0, len(edges))
	for _, e := range edges {
		if e.DeviceSerial == "" {
			continue
		}
		if _, ok := seen[e.DeviceSerial]; ok {
			continue
		}
		seen[e.DeviceSerial] = struct{}{}
		out = append(out, e.DeviceSerial)
	}
	sort.Strings(out)
	return out
}

// diffForPublish returns (newly-joined, newly-left) keyed by
// (org_id, mac). Output is sorted for repeatable retries.
func diffForPublish(online []OnlineRow, snapshot []DRCSnapshotRow) ([]ClientEvent, []ClientEvent) {
	type key struct {
		orgID int64
		mac   string
	}
	snapByKey := make(map[key]DRCSnapshotRow, len(snapshot))
	for _, r := range snapshot {
		snapByKey[key{r.OrgID, r.MAC}] = r
	}
	onlineByKey := make(map[key]OnlineRow, len(online))
	for _, r := range online {
		onlineByKey[key{r.OrgID, r.MAC}] = r
	}

	joined := make([]ClientEvent, 0)
	for k, r := range onlineByKey {
		if _, present := snapByKey[k]; present {
			continue
		}
		joined = append(joined, onlineRowToEvent(r, true))
	}
	left := make([]ClientEvent, 0)
	for k, r := range snapByKey {
		if _, present := onlineByKey[k]; present {
			continue
		}
		left = append(left, snapshotRowToEvent(r))
	}

	sort.Slice(joined, func(i, j int) bool {
		if joined[i].OrgID != joined[j].OrgID {
			return joined[i].OrgID < joined[j].OrgID
		}
		return joined[i].MAC < joined[j].MAC
	})
	sort.Slice(left, func(i, j int) bool {
		if left[i].OrgID != left[j].OrgID {
			return left[i].OrgID < left[j].OrgID
		}
		return left[i].MAC < left[j].MAC
	})
	return joined, left
}

func onlineRowToEvent(r OnlineRow, newlyConnected bool) ClientEvent {
	channel := ""
	if r.Channel != nil {
		channel = fmt.Sprintf("%d", *r.Channel)
	}
	return ClientEvent{
		NewlyConnected: newlyConnected,
		Timestamp:      r.Timestamp,
		OrgID:          r.OrgID,
		VenueID:        r.VenueID,
		InfraID:        r.InfraID,
		DeviceSerial:   r.DeviceSerial,
		MAC:            r.MAC,
		SSID:           r.SSID,
		Band:           r.Band,
		Channel:        channel,
		RSSI:           r.RSSI,
		ClientType:     r.ClientType,
		Vlan:           r.VlanID,
		Port:           r.Port,
		Vendor:         r.Vendor,
		InfraName:      r.InfraName,
	}
}

func snapshotRowToEvent(r DRCSnapshotRow) ClientEvent {
	return ClientEvent{
		NewlyConnected: false,
		OrgID:          r.OrgID,
		VenueID:        r.VenueID,
		InfraID:        r.InfraID,
		DeviceSerial:   r.DeviceSerial,
		MAC:            r.MAC,
		ClientName:     r.ClientName,
		SSID:           r.SSID,
		Band:           r.Band,
		Channel:        r.Channel,
		RSSI:           r.RSSI,
		ClientType:     r.ClientType,
		Vlan:           r.Vlan,
		Port:           r.Port,
	}
}
