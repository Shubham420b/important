package infrastructure

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/shared"
)

// fakeCache and fakeStore are minimal in-memory impls used to exercise
// the service's branching logic without touching real infra.
type fakeCache struct {
	infra map[shared.MAC]Infrastructure
	stats map[shared.MAC]Stats
}

func newFakeCache() *fakeCache {
	return &fakeCache{infra: make(map[shared.MAC]Infrastructure), stats: make(map[shared.MAC]Stats)}
}

func (f *fakeCache) GetInfra(_ context.Context, mac shared.MAC) (Infrastructure, bool, error) {
	v, ok := f.infra[mac]
	return v, ok, nil
}
func (f *fakeCache) SetInfra(_ context.Context, mac shared.MAC, v Infrastructure) error {
	f.infra[mac] = v
	return nil
}
func (f *fakeCache) GetStats(_ context.Context, mac shared.MAC) (Stats, bool, error) {
	v, ok := f.stats[mac]
	return v, ok, nil
}
func (f *fakeCache) SetStats(_ context.Context, mac shared.MAC, v Stats) error {
	f.stats[mac] = v
	return nil
}
func (f *fakeCache) SetStaleFlag(_ context.Context, mac shared.MAC, stale bool) error {
	v := f.infra[mac]
	v.IsStale = stale
	f.infra[mac] = v
	return nil
}
func (f *fakeCache) IsStaleFieldPresent(_ context.Context, mac shared.MAC) (bool, error) {
	// Fake assumes the field is always present once GetInfra returned a hit.
	_, ok := f.infra[mac]
	return ok, nil
}
func (f *fakeCache) OrgTypeIDFieldPresent(_ context.Context, mac shared.MAC) (bool, error) {
	// Fake assumes the field is always present once GetInfra returned a hit.
	_, ok := f.infra[mac]
	return ok, nil
}
func (f *fakeCache) SetOrgTypeID(_ context.Context, mac shared.MAC, _ string) error {
	return nil
}

type fakeStore struct {
	rows map[shared.MAC]Infrastructure
}

func (s *fakeStore) GetInfraByMAC(_ context.Context, mac shared.MAC) (Infrastructure, bool, error) {
	v, ok := s.rows[mac]
	return v, ok, nil
}

func (s *fakeStore) GetLastRebootReason(_ context.Context, _ shared.MAC) (string, error) {
	return "", nil
}

func (s *fakeStore) GetMACByInfraItemID(_ context.Context, _ int64) (shared.MAC, bool, error) {
	return shared.MAC{}, false, nil
}

func (s *fakeStore) GetInfraIsStale(_ context.Context, mac shared.MAC) (bool, bool, error) {
	v, ok := s.rows[mac]
	if !ok {
		return false, false, nil
	}
	return v.IsStale, true, nil
}

func (s *fakeStore) GetOrgTypeID(_ context.Context, _ shared.OrgID) (int, bool, error) {
	return 0, false, nil
}

func TestService_CacheHit(t *testing.T) {
	mac := shared.MustParseMAC("aabbccddeeff")
	cache := newFakeCache()
	cache.infra[mac] = Infrastructure{OrgID: 1, VenueID: 2}
	store := &fakeStore{}
	svc := NewService(cache, store)

	got, err := svc.GetContext(context.Background(), mac, nil)
	require.NoError(t, err)
	assert.Equal(t, shared.OrgID(1), got.Infra.OrgID)
}

func TestService_CacheMissPopulates(t *testing.T) {
	mac := shared.MustParseMAC("aabbccddeeff")
	cache := newFakeCache()
	store := &fakeStore{rows: map[shared.MAC]Infrastructure{
		mac: {OrgID: 9, VenueID: 99, InfraID: 999},
	}}
	svc := NewService(cache, store)

	got, err := svc.GetContext(context.Background(), mac, nil)
	require.NoError(t, err)
	assert.Equal(t, shared.OrgID(9), got.Infra.OrgID)

	// Cache should now hold the row.
	cached, ok, _ := cache.GetInfra(context.Background(), mac)
	assert.True(t, ok)
	assert.Equal(t, shared.InfraID(999), cached.InfraID)
}

func TestService_NotFound(t *testing.T) {
	cache := newFakeCache()
	store := &fakeStore{rows: map[shared.MAC]Infrastructure{}}
	svc := NewService(cache, store)

	_, err := svc.GetContext(context.Background(), shared.MustParseMAC("aabbccddeeff"), nil)
	assert.ErrorIs(t, err, ErrNotFound)
}

func TestService_CloudHeaderOverlay(t *testing.T) {
	mac := shared.MustParseMAC("aabbccddeeff")
	cache := newFakeCache()
	cache.infra[mac] = Infrastructure{OrgID: 1, VenueID: 2, InfraCategory: 1}
	svc := NewService(cache, &fakeStore{})

	overrideOrg := shared.OrgID(42)
	overrideCat := 2
	got, err := svc.GetContext(context.Background(), mac, &CloudHeader{
		OrgID:         &overrideOrg,
		InfraCategory: &overrideCat,
	})
	require.NoError(t, err)
	assert.Equal(t, shared.OrgID(42), got.Infra.OrgID, "org_id should be overridden")
	assert.Equal(t, shared.VenueID(2), got.Infra.VenueID, "venue_id stays from cache")
	assert.Equal(t, 2, got.Infra.InfraCategory, "category overridden")
}

func TestService_CloudHeaderNilSafe(t *testing.T) {
	mac := shared.MustParseMAC("aabbccddeeff")
	cache := newFakeCache()
	cache.infra[mac] = Infrastructure{OrgID: 1}
	svc := NewService(cache, &fakeStore{})
	got, err := svc.GetContext(context.Background(), mac, nil)
	require.NoError(t, err)
	assert.Equal(t, shared.OrgID(1), got.Infra.OrgID)
}

func TestService_StatsMissReturnsEmpty(t *testing.T) {
	mac := shared.MustParseMAC("aabbccddeeff")
	cache := newFakeCache()
	cache.infra[mac] = Infrastructure{OrgID: 1}
	svc := NewService(cache, &fakeStore{})

	got, err := svc.GetContext(context.Background(), mac, nil)
	require.NoError(t, err)
	assert.Empty(t, got.Stats.InfraStatus)
}

func TestService_ClearStaleFlag(t *testing.T) {
	mac := shared.MustParseMAC("aabbccddeeff")
	cache := newFakeCache()
	cache.infra[mac] = Infrastructure{IsStale: true}
	svc := NewService(cache, &fakeStore{})

	require.NoError(t, svc.ClearStaleFlag(context.Background(), mac))
	v, _, _ := cache.GetInfra(context.Background(), mac)
	assert.False(t, v.IsStale)
}

func TestService_ZeroMACRejected(t *testing.T) {
	svc := NewService(newFakeCache(), &fakeStore{})
	_, err := svc.GetContext(context.Background(), shared.MAC{}, nil)
	assert.Error(t, err)
}
