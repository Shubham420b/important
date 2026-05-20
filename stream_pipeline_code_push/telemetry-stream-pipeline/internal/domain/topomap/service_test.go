package topomap

import (
	"context"
	"errors"
	"testing"
	"time"
)

// fakeStore records every store call and lets a test inject return
// values for the snapshot reads.
type fakeStore struct {
	infraSnapshot map[string]string
	drcSnapshot   []DRCSnapshotRow

	helperOverwritten [][]OnlineRow
	onlineUpsertCalls int
	offlineSerials    [][]string

	switchEdges       [][]SwitchEdge
	switchRealtimeArg [][]string
	switchEvents      [][]SwitchEdge
	switchActive      [][]SwitchEdge
}

func (f *fakeStore) GetInfraSnapshot(_ context.Context) (map[string]string, error) {
	return f.infraSnapshot, nil
}

func (f *fakeStore) GetDRCSnapshot(_ context.Context, _ []string) ([]DRCSnapshotRow, error) {
	return f.drcSnapshot, nil
}

func (f *fakeStore) OverwriteHelperTable(_ context.Context, rows []OnlineRow) error {
	f.helperOverwritten = append(f.helperOverwritten, rows)
	return nil
}

func (f *fakeStore) RunOnlineUpsert(_ context.Context) (int64, error) {
	f.onlineUpsertCalls++
	return 0, nil
}

func (f *fakeStore) RunOfflineUpsert(_ context.Context, serials []string) (int64, error) {
	f.offlineSerials = append(f.offlineSerials, serials)
	return 0, nil
}

func (f *fakeStore) UpsertSwitchClients(_ context.Context, e []SwitchEdge) error {
	f.switchEdges = append(f.switchEdges, e)
	return nil
}

func (f *fakeStore) UpsertSwitchRealtime(_ context.Context, s []string) error {
	f.switchRealtimeArg = append(f.switchRealtimeArg, s)
	return nil
}

func (f *fakeStore) CreateSwitchUEEvents(_ context.Context, e []SwitchEdge) ([]string, error) {
	f.switchEvents = append(f.switchEvents, e)
	return nil, nil
}

func (f *fakeStore) GetActiveSwitchUEs(_ context.Context, e []SwitchEdge) ([]string, error) {
	f.switchActive = append(f.switchActive, e)
	return nil, nil
}

// fakePublisher captures every emit.
type fakePublisher struct {
	joins  []ClientEvent
	leaves []ClientEvent

	switchJoins  []string
	switchLeaves []string
}

func (p *fakePublisher) PublishClientJoin(_ context.Context, e ClientEvent) error {
	p.joins = append(p.joins, e)
	return nil
}
func (p *fakePublisher) PublishClientLeave(_ context.Context, e ClientEvent) error {
	p.leaves = append(p.leaves, e)
	return nil
}
func (p *fakePublisher) PublishSwitchJoin(_ context.Context, _ int64, payload string) error {
	p.switchJoins = append(p.switchJoins, payload)
	return nil
}
func (p *fakePublisher) PublishSwitchLeave(_ context.Context, _ int64, payload string) error {
	p.switchLeaves = append(p.switchLeaves, payload)
	return nil
}

func TestNewService_Validation(t *testing.T) {
	if _, err := NewService(Config{}); err == nil {
		t.Error("NewService(empty) = nil error, want validation error")
	}
	if _, err := NewService(Config{Store: &fakeStore{}}); err == nil {
		t.Error("NewService(no AAA) = nil error, want validation error")
	}
}

func TestService_Process_IgnoresWrongType(t *testing.T) {
	fs := &fakeStore{}
	svc, err := NewService(Config{Store: fs, AAA: stubAAA{}})
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	if err := svc.Process(context.Background(), []byte(`{"type":"other"}`)); err != nil {
		t.Errorf("Process(wrong type) = %v, want nil", err)
	}
	if fs.onlineUpsertCalls != 0 {
		t.Errorf("upserts triggered for wrong-type message: %d", fs.onlineUpsertCalls)
	}
}

func TestService_Process_EmptyTopomap(t *testing.T) {
	fs := &fakeStore{}
	svc, _ := NewService(Config{Store: fs, AAA: stubAAA{}})
	const empty = `{
		"type":"infrastructure_group_topomap_generate_response",
		"cloud-header":"{\"shasta-org\":1}",
		"infrastructure_group_topomap_graph": {
			"type":"infrastructure_group_topomap_graph",
			"infra_group_id":1,"sequence_number":1,"timestamp":1,
			"nodes":{}
		}
	}`
	if err := svc.Process(context.Background(), []byte(empty)); err != nil {
		t.Fatalf("Process: %v", err)
	}
	if fs.onlineUpsertCalls != 0 {
		t.Errorf("upsert called for empty topomap")
	}
}

func TestService_Process_FullOrchestration(t *testing.T) {
	fs := &fakeStore{
		infraSnapshot: map[string]string{
			"aabbccddee01": "AP-1",
			"deadbeef0001": "Switch-1",
		},
		drcSnapshot: []DRCSnapshotRow{
			// One client present in DB but absent from the snapshot →
			// should produce a leave event.
			{
				MAC:          "99:99:99:99:99:99",
				DeviceSerial: "aabbccddee01",
				OrgID:        42,
				InfraID:      1001,
				ClientType:   "wireless",
				Band:         "2.4G",
				ClientName:   "alice-phone",
			},
		},
	}
	pub := &fakePublisher{}
	svc, err := NewService(Config{
		Store:     fs,
		Publisher: pub,
		Vendor:    stubVendor{},
		AAA:       stubAAA{},
	})
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}

	if err := svc.Process(context.Background(), []byte(sampleMessageJSON)); err != nil {
		t.Fatalf("Process: %v", err)
	}

	if fs.onlineUpsertCalls != 1 {
		t.Errorf("online upsert calls = %d, want 1", fs.onlineUpsertCalls)
	}
	if len(fs.helperOverwritten) != 1 {
		t.Fatalf("helper overwrite calls = %d, want 1", len(fs.helperOverwritten))
	}
	if got := len(fs.helperOverwritten[0]); got != 1 {
		t.Errorf("helper rows = %d, want 1", got)
	}
	if len(fs.offlineSerials) != 1 || len(fs.offlineSerials[0]) == 0 {
		t.Errorf("offline upsert not called with serials: %v", fs.offlineSerials)
	}

	// Joined: the wireless client from the snapshot (not in DB).
	if len(pub.joins) != 1 {
		t.Fatalf("joins = %d, want 1", len(pub.joins))
	}
	if pub.joins[0].MAC != "11:22:33:44:55:66" {
		t.Errorf("joined mac = %q", pub.joins[0].MAC)
	}
	if !pub.joins[0].NewlyConnected {
		t.Error("join event not marked NewlyConnected")
	}

	// Left: the DB client absent from the snapshot.
	if len(pub.leaves) != 1 {
		t.Fatalf("leaves = %d, want 1", len(pub.leaves))
	}
	if pub.leaves[0].MAC != "99:99:99:99:99:99" {
		t.Errorf("left mac = %q", pub.leaves[0].MAC)
	}
	if pub.leaves[0].ClientName != "alice-phone" {
		t.Errorf("client_name = %q, want alice-phone", pub.leaves[0].ClientName)
	}
	if pub.leaves[0].NewlyConnected {
		t.Error("leave event marked NewlyConnected")
	}
}

func TestDiffForPublish(t *testing.T) {
	online := []OnlineRow{
		{OrgID: 1, MAC: "aa", Timestamp: time.Unix(1, 0)},
		{OrgID: 1, MAC: "bb", Timestamp: time.Unix(2, 0)},
		{OrgID: 2, MAC: "cc", Timestamp: time.Unix(3, 0)},
	}
	snapshot := []DRCSnapshotRow{
		{OrgID: 1, MAC: "aa"}, // same → no event
		{OrgID: 1, MAC: "zz"}, // absent from online → leave
		{OrgID: 2, MAC: "cc"}, // same → no event
	}
	joined, left := diffForPublish(online, snapshot)
	if len(joined) != 1 || joined[0].MAC != "bb" {
		t.Errorf("joined = %+v, want [bb]", joined)
	}
	if len(left) != 1 || left[0].MAC != "zz" {
		t.Errorf("left = %+v, want [zz]", left)
	}
}

func TestCollectParentSerials_Dedupes(t *testing.T) {
	rows := []FlatRow{
		{DeviceSerial: "aabbcc"},
		{DeviceSerial: "aabbcc"},
		{DeviceSerial: ""},
		{DeviceSerial: "ddeeff"},
	}
	got := collectParentSerials(rows)
	if len(got) != 2 {
		t.Fatalf("got %v, want 2 unique non-empty serials", got)
	}
	if got[0] != "aabbcc" || got[1] != "ddeeff" {
		t.Errorf("got = %v, want [aabbcc ddeeff]", got)
	}
}

// Sanity: ensure errors.Is on ErrIgnoredType behaves as the service
// expects (the service uses errors.Is to short-circuit).
func TestErrIgnoredType_IsBehaviour(t *testing.T) {
	wrapped := errors.New("wrapping")
	if errors.Is(wrapped, ErrIgnoredType) {
		t.Fatal("non-ignored err wrongly classifies as ignored")
	}
	if !errors.Is(ErrIgnoredType, ErrIgnoredType) {
		t.Fatal("sentinel Is check broke")
	}
}
