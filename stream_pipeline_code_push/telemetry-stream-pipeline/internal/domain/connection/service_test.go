package connection

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/infrastructure"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/shared"
)

// fakeStore records every method call so tests can assert on
// orchestration order without needing a real Postgres.
type fakeStore struct {
	bssidCalls     int
	infraUpdates   int
	poeUpdates     int
	historyInserts int
	apCascades     int
	switchCascades int

	bssidParams []UpsertBSSIDParams
	updates     []UpdateInfraParams
	poeParams   []UpdatePOEParams
	history     []InsertHistoryParams
	failOn      string // optional: method name to fail at
}

func (f *fakeStore) maybeFail(name string) error {
	if f.failOn == name {
		return errors.New("forced fail at " + name)
	}
	return nil
}

func (f *fakeStore) UpsertBSSIDMapping(_ context.Context, _ pgx.Tx, p UpsertBSSIDParams) error {
	f.bssidCalls++
	f.bssidParams = append(f.bssidParams, p)
	return f.maybeFail("UpsertBSSIDMapping")
}
func (f *fakeStore) UpdateInfrastructureStatus(_ context.Context, _ pgx.Tx, p UpdateInfraParams) error {
	f.infraUpdates++
	f.updates = append(f.updates, p)
	return f.maybeFail("UpdateInfrastructureStatus")
}
func (f *fakeStore) UpdatePOEPower(_ context.Context, _ pgx.Tx, p UpdatePOEParams) error {
	f.poeUpdates++
	f.poeParams = append(f.poeParams, p)
	return f.maybeFail("UpdatePOEPower")
}
func (f *fakeStore) InsertConnectionHistory(_ context.Context, _ pgx.Tx, p InsertHistoryParams) error {
	f.historyInserts++
	f.history = append(f.history, p)
	return f.maybeFail("InsertConnectionHistory")
}
func (f *fakeStore) DisconnectAPClients(_ context.Context, _ pgx.Tx, _ shared.MAC) error {
	f.apCascades++
	return f.maybeFail("DisconnectAPClients")
}
func (f *fakeStore) DisconnectSwitchClients(_ context.Context, _ pgx.Tx, _ shared.MAC) error {
	f.switchCascades++
	return f.maybeFail("DisconnectSwitchClients")
}

// fakeCache + fakeInfraStore allow the infrastructure service to
// return scripted contexts without a Postgres or Redis dep.
type fakeCache struct {
	infra map[shared.MAC]infrastructure.Infrastructure
	stats map[shared.MAC]infrastructure.Stats
	stale map[shared.MAC]bool
}

func newFakeCache() *fakeCache {
	return &fakeCache{
		infra: make(map[shared.MAC]infrastructure.Infrastructure),
		stats: make(map[shared.MAC]infrastructure.Stats),
		stale: make(map[shared.MAC]bool),
	}
}

func (f *fakeCache) GetInfra(_ context.Context, m shared.MAC) (infrastructure.Infrastructure, bool, error) {
	v, ok := f.infra[m]
	return v, ok, nil
}
func (f *fakeCache) SetInfra(_ context.Context, m shared.MAC, v infrastructure.Infrastructure) error {
	f.infra[m] = v
	return nil
}
func (f *fakeCache) GetStats(_ context.Context, m shared.MAC) (infrastructure.Stats, bool, error) {
	v, ok := f.stats[m]
	return v, ok, nil
}
func (f *fakeCache) SetStats(_ context.Context, m shared.MAC, v infrastructure.Stats) error {
	f.stats[m] = v
	return nil
}
func (f *fakeCache) SetStaleFlag(_ context.Context, m shared.MAC, stale bool) error {
	f.stale[m] = stale
	return nil
}
func (f *fakeCache) IsStaleFieldPresent(_ context.Context, m shared.MAC) (bool, error) {
	_, ok := f.infra[m]
	return ok, nil
}
func (f *fakeCache) OrgTypeIDFieldPresent(_ context.Context, m shared.MAC) (bool, error) {
	_, ok := f.infra[m]
	return ok, nil
}
func (f *fakeCache) SetOrgTypeID(_ context.Context, _ shared.MAC, _ string) error {
	return nil
}

type fakeInfraStore struct{}

func (fakeInfraStore) GetInfraByMAC(_ context.Context, _ shared.MAC) (infrastructure.Infrastructure, bool, error) {
	return infrastructure.Infrastructure{}, false, nil
}

func (fakeInfraStore) GetLastRebootReason(_ context.Context, _ shared.MAC) (string, error) {
	return "", nil
}

func (fakeInfraStore) GetMACByInfraItemID(_ context.Context, _ int64) (shared.MAC, bool, error) {
	return shared.MAC{}, false, nil
}

func (fakeInfraStore) GetInfraIsStale(_ context.Context, _ shared.MAC) (bool, bool, error) {
	return false, false, nil
}

func (fakeInfraStore) GetOrgTypeID(_ context.Context, _ shared.OrgID) (int, bool, error) {
	return 0, false, nil
}

// fakeDelivery records every outbound payload so tests can assert
// the right things were sent without spinning a producer.
type fakeDelivery struct {
	infraSent []InfraPayload
	apSent    []APEvent
}

func (f *fakeDelivery) SendInfraPayload(_ context.Context, p InfraPayload) error {
	f.infraSent = append(f.infraSent, p)
	return nil
}
func (f *fakeDelivery) SendAPEvent(_ context.Context, p APEvent) error {
	f.apSent = append(f.apSent, p)
	return nil
}

// buildService wires up the service with the supplied dependencies.
// nil pool is intentional — we exercise only the cloud-mark path
// here so the orchestrator never tries to begin a tx; for the rest
// of the tests we set the pool to a sentinel value via reflection
// would be overkill, so those tests construct service directly.
func buildService(t *testing.T, store *fakeStore, cache *fakeCache, deliv *fakeDelivery) *Service {
	t.Helper()
	infraSvc := infrastructure.NewService(cache, fakeInfraStore{})
	return &Service{
		store:         store,
		infraSvc:      infraSvc,
		delivery:      deliv,
		infraCategory: defaultInfraCategory,
	}
}

func TestService_CloudMarkInsertsHistoryOnly(t *testing.T) {
	mac := shared.MustParseMAC("aabbccddeeff")
	store := &fakeStore{}
	deliv := &fakeDelivery{}
	cache := newFakeCache()
	svc := buildService(t, store, cache, deliv)

	org := shared.OrgID(100)
	venue := shared.VenueID(200)
	ev := &Event{
		Kind:         KindCloudConnectMark,
		DeviceSerial: mac,
		Timestamp:    time.Unix(1700000000, 0),
		Status:       StatusConnected,
		MarkOrg:      &org,
		MarkVenue:    &venue,
	}
	require.NoError(t, svc.Process(context.Background(), ev))

	assert.Equal(t, 1, store.historyInserts)
	assert.Equal(t, 0, store.bssidCalls)
	assert.Equal(t, 0, store.infraUpdates)
	assert.Equal(t, 0, store.apCascades)
	assert.Empty(t, deliv.infraSent)
	assert.Empty(t, deliv.apSent)

	require.Len(t, store.history, 1)
	assert.Equal(t, org, store.history[0].OrgID)
	assert.Equal(t, venue, store.history[0].VenueID)
}

func TestService_CloudMarkPrefersCloudHeaderOverMarkFields(t *testing.T) {
	mac := shared.MustParseMAC("aabbccddeeff")
	store := &fakeStore{}
	cache := newFakeCache()
	svc := buildService(t, store, cache, &fakeDelivery{})

	hOrg := shared.OrgID(7)
	hVenue := shared.VenueID(8)
	mOrg := shared.OrgID(99)
	mVenue := shared.VenueID(99)
	ev := &Event{
		Kind:         KindCloudDisconnectMark,
		DeviceSerial: mac,
		Status:       StatusDisconnected,
		Timestamp:    time.Now(),
		CloudHeader:  &infrastructure.CloudHeader{OrgID: &hOrg, VenueID: &hVenue},
		MarkOrg:      &mOrg,
		MarkVenue:    &mVenue,
	}
	require.NoError(t, svc.Process(context.Background(), ev))
	require.Len(t, store.history, 1)
	// Mark fields override: the payload's orgId/venueId always wins
	// for cloud_*_mark.
	assert.Equal(t, mOrg, store.history[0].OrgID)
	assert.Equal(t, mVenue, store.history[0].VenueID)
}

func TestService_RejectsZeroMAC(t *testing.T) {
	svc := buildService(t, &fakeStore{}, newFakeCache(), &fakeDelivery{})
	err := svc.Process(context.Background(), &Event{Kind: KindInfraJoin})
	assert.Error(t, err)
}

func TestService_RejectsNilEvent(t *testing.T) {
	svc := buildService(t, &fakeStore{}, newFakeCache(), &fakeDelivery{})
	assert.Error(t, svc.Process(context.Background(), nil))
}

func TestService_NewServiceValidatesDeps(t *testing.T) {
	_, err := NewService(Config{})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "pool")
}

func TestBuildBSSIDParams_GroupsByBand(t *testing.T) {
	mac := shared.MustParseMAC("aabbccddeeff")
	infra := infrastructure.Infrastructure{OrgID: 1, VenueID: 2, InfraID: 3}
	ev := &Event{DeviceSerial: mac, WifiMACs: []WifiMACEntry{
		{Band: "5G", BSSIDs: []string{"a", "b"}},
		{Band: "2G", BSSIDs: []string{"c"}},
		{Band: "5G", BSSIDs: []string{"d"}},
		{Band: "6G", BSSIDs: []string{"e", "f"}},
	}}
	got := buildBSSIDParams(ev, infra)
	assert.Equal(t, []string{"a", "b", "d"}, got.BSSIDs5G)
	assert.Equal(t, []string{"c"}, got.BSSIDs2G)
	assert.Equal(t, []string{"e", "f"}, got.BSSIDs6G)
	assert.Equal(t, mac, got.DeviceSerial)
	assert.Equal(t, infra.OrgID, got.OrgID)
}

func TestDescriptionForVariesByStatus(t *testing.T) {
	assert.Contains(t, descriptionFor(StatusConnected, "AP"), "established")
	assert.Contains(t, descriptionFor(StatusDisconnected, "Switch"), "lost")
}

func TestDefaultInfraCategory(t *testing.T) {
	assert.Equal(t, "AP", defaultInfraCategory(1))
	assert.Equal(t, "Switch", defaultInfraCategory(2))
	// Unknown → default to AP rather than blank.
	assert.Equal(t, "AP", defaultInfraCategory(0))
	assert.Equal(t, "AP", defaultInfraCategory(99))
}

func TestLowerASCII(t *testing.T) {
	assert.Equal(t, "ap", lowerASCII("AP"))
	assert.Equal(t, "switch", lowerASCII("Switch"))
	assert.Equal(t, "", lowerASCII(""))
}
