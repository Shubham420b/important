package alerts

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/infrastructure"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/shared"
)

type fakeStore struct {
	raised        []RaiseParams
	acked         []AckParams
	disabledCodes map[Code]bool
}

func (f *fakeStore) Raise(_ context.Context, p RaiseParams) (int64, error) {
	f.raised = append(f.raised, p)
	return int64(len(f.raised)), nil
}
func (f *fakeStore) Acknowledge(_ context.Context, p AckParams) ([]int64, error) {
	f.acked = append(f.acked, p)
	return []int64{int64(len(f.acked))}, nil
}
func (f *fakeStore) IsAlarmDisabled(_ context.Context, _ shared.InfraID, _ shared.OrgID, c Code) (bool, error) {
	return f.disabledCodes[c], nil
}

type fakeHistory struct {
	members map[string]bool
	thresh  TemperatureThresholds
}

func newFakeHistory() *fakeHistory {
	return &fakeHistory{members: map[string]bool{}}
}
func (h *fakeHistory) key(c Code, infraID shared.InfraID, sub string) string {
	return string(c) + "/" + sub
}
func (h *fakeHistory) Member(_ context.Context, c Code, infraID shared.InfraID, _ shared.MAC, sub string) (bool, error) {
	return h.members[h.key(c, infraID, sub)], nil
}
func (h *fakeHistory) Add(_ context.Context, c Code, infraID shared.InfraID, _ shared.MAC, sub string) error {
	h.members[h.key(c, infraID, sub)] = true
	return nil
}
func (h *fakeHistory) Remove(_ context.Context, c Code, infraID shared.InfraID, _ shared.MAC, sub string) error {
	delete(h.members, h.key(c, infraID, sub))
	return nil
}
func (h *fakeHistory) Members(_ context.Context, c Code, infraID shared.InfraID, _ shared.MAC) ([]string, error) {
	prefix := string(c) + "/"
	var out []string
	for k := range h.members {
		if len(k) > len(prefix) && k[:len(prefix)] == prefix {
			out = append(out, k[len(prefix):])
		}
	}
	return out, nil
}
func (h *fakeHistory) TemperatureThresholds(_ context.Context, _ shared.InfraTypeID) (TemperatureThresholds, error) {
	return h.thresh, nil
}

type fakeNotifier struct {
	notes []Notification
}

func (n *fakeNotifier) NotifyAlert(_ context.Context, in Notification) error {
	n.notes = append(n.notes, in)
	return nil
}

func ctxWithInfra() StateInputs {
	return StateInputs{
		InfraCtx: infrastructure.Context{
			Infra: infrastructure.Infrastructure{
				OrgID:         1,
				VenueID:       2,
				InfraID:       77,
				DeviceSerial:  shared.MustParseMAC("aabbccddeeff"),
				InfraName:     "lobby-ap",
				InfraCategory: 1,
				InfraTypeID:   42,
				OrgTypeID:     1,
				VenueState:    4, // "live" — required for alert eval
			},
		},
		Timestamp: time.Now().UTC(),
	}
}

func TestEvaluateState_RaisesOnlyOnTransition(t *testing.T) {
	store := &fakeStore{}
	hist := newFakeHistory()
	notifier := &fakeNotifier{}
	svc, err := NewService(Config{Store: store, History: hist, Notifier: notifier})
	require.NoError(t, err)

	in := ctxWithInfra()
	in.CPULoad = []float64{90}
	require.NoError(t, svc.EvaluateState(context.Background(), in))
	assert.Len(t, store.raised, 1)
	assert.Equal(t, CodeCPU, store.raised[0].Code)

	// Same condition again — already in history, should not re-raise.
	require.NoError(t, svc.EvaluateState(context.Background(), in))
	assert.Len(t, store.raised, 1, "must not double-raise")
}

func TestEvaluateState_AcksOnRecovery(t *testing.T) {
	store := &fakeStore{}
	hist := newFakeHistory()
	hist.members[string(CodeMemory)+"/"] = true // pre-existing alarm
	svc, _ := NewService(Config{Store: store, History: hist, Notifier: &fakeNotifier{}})

	in := ctxWithInfra()
	in.MemTotal = 100
	in.MemFree = 90 // 10% utilized → below threshold
	require.NoError(t, svc.EvaluateState(context.Background(), in))
	assert.Len(t, store.acked, 1)
	assert.Equal(t, CodeMemory, store.acked[0].Code)
}

func TestEvaluateState_SpeedDisablement(t *testing.T) {
	store := &fakeStore{disabledCodes: map[Code]bool{CodeSpeed: true}}
	hist := newFakeHistory()
	svc, _ := NewService(Config{Store: store, History: hist, Notifier: &fakeNotifier{}})

	in := ctxWithInfra()
	in.Speed = 100 // would trip if not disabled
	require.NoError(t, svc.EvaluateState(context.Background(), in))
	assert.Empty(t, store.raised, "disabled speed alarm must not raise")
}

func TestEvaluateState_OrgType4Suppressed(t *testing.T) {
	store := &fakeStore{}
	svc, _ := NewService(Config{Store: store, History: newFakeHistory(), Notifier: &fakeNotifier{}})

	in := ctxWithInfra()
	in.InfraCtx.Infra.OrgTypeID = 4
	in.CPULoad = []float64{99}
	require.NoError(t, svc.EvaluateState(context.Background(), in))
	assert.Empty(t, store.raised)
}

func TestEvaluateState_NonLiveVenueSuppressed(t *testing.T) {
	for _, venueState := range []int{0, 1, 2, 3, 5} {
		t.Run(fmt.Sprintf("state=%d", venueState), func(t *testing.T) {
			store := &fakeStore{}
			svc, _ := NewService(Config{Store: store, History: newFakeHistory(), Notifier: &fakeNotifier{}})

			in := ctxWithInfra()
			in.InfraCtx.Infra.VenueState = venueState
			in.CPULoad = []float64{99}
			require.NoError(t, svc.EvaluateState(context.Background(), in))
			assert.Empty(t, store.raised, "alerts must not raise for venue state %d", venueState)
		})
	}
}

func TestEvaluateState_DNSRecovery(t *testing.T) {
	store := &fakeStore{}
	hist := newFakeHistory()
	hist.members[string(CodeDNSUnreachable)+"/1.1.1.1"] = true
	hist.members[string(CodeDNSUnreachable)+"/8.8.8.8"] = true
	svc, _ := NewService(Config{Store: store, History: hist, Notifier: &fakeNotifier{}})

	in := ctxWithInfra()
	in.DNSFails = []string{"8.8.8.8"} // 1.1.1.1 recovered
	require.NoError(t, svc.EvaluateState(context.Background(), in))

	// 1.1.1.1 should have been acked; 8.8.8.8 still active in history,
	// so re-raise should be suppressed.
	require.Len(t, store.acked, 1)
	assert.Empty(t, store.raised, "8.8.8.8 already in history; no re-raise")
}

func TestEvaluateState_NotifierReceivesActionAndSeverity(t *testing.T) {
	store := &fakeStore{}
	hist := newFakeHistory()
	notifier := &fakeNotifier{}
	svc, _ := NewService(Config{Store: store, History: hist, Notifier: notifier})

	in := ctxWithInfra()
	in.CPULoad = []float64{99}
	require.NoError(t, svc.EvaluateState(context.Background(), in))

	require.Len(t, notifier.notes, 1)
	n := notifier.notes[0]
	assert.Equal(t, ActionRaise, n.Alert.Action)
	assert.Equal(t, SeverityMajor, n.Alert.Severity)
	assert.Equal(t, "AP", n.InfraType)
}

func TestEncodeMetadata_StableOrder(t *testing.T) {
	a := encodeMetadata(map[string]any{"b": 2, "a": 1})
	b := encodeMetadata(map[string]any{"a": 1, "b": 2})
	assert.Equal(t, string(a), string(b), "key order must be stable")
}

func TestRenderTemplate_Substitutes(t *testing.T) {
	got := renderTemplate("server {aaa_server}:{aaa_port}", shared.MAC{}, map[string]any{
		"aaa_server": "10.0.0.5",
		"aaa_port":   1812,
	})
	assert.Equal(t, "server 10.0.0.5:1812", got)
}
