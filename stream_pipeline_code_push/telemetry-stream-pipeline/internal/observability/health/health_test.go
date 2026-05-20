package health

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/goccy/go-json"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// startServer binds to ":0" and returns a running server plus the
// fully-qualified URL for HTTP requests. The caller defers Shutdown.
func startServer(t *testing.T) *Server {
	t.Helper()
	s := NewServer(":0")
	require.NoError(t, s.Start())
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = s.Shutdown(ctx)
	})
	return s
}

func get(t *testing.T, url string) (int, []byte) {
	t.Helper()
	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, url, nil)
	require.NoError(t, err)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	return resp.StatusCode, body
}

func TestHealthz_503BeforeLive(t *testing.T) {
	s := startServer(t)
	url := "http://" + s.Addr() + "/healthz"
	code, body := get(t, url)
	assert.Equal(t, http.StatusServiceUnavailable, code)
	assert.Contains(t, string(body), "starting")
}

func TestHealthz_200AfterSetLive(t *testing.T) {
	s := startServer(t)
	s.SetLive(true)
	url := "http://" + s.Addr() + "/healthz"
	code, body := get(t, url)
	assert.Equal(t, http.StatusOK, code)
	assert.Contains(t, string(body), "alive")
}

func TestReadyz_NoProbesIsReady(t *testing.T) {
	s := startServer(t)
	url := "http://" + s.Addr() + "/readyz"
	code, body := get(t, url)
	assert.Equal(t, http.StatusOK, code)

	var rr readyResp
	require.NoError(t, json.Unmarshal(body, &rr))
	assert.Equal(t, "ready", rr.Status)
	assert.Empty(t, rr.Probes)
}

func TestReadyz_ReportsAllProbeResults(t *testing.T) {
	s := startServer(t)
	s.Registry().Register(ProbeFunc{N: "alpha", F: func(ctx context.Context) error { return nil }})
	s.Registry().Register(ProbeFunc{N: "beta", F: func(ctx context.Context) error { return errors.New("nope") }})

	url := "http://" + s.Addr() + "/readyz"
	code, body := get(t, url)
	assert.Equal(t, http.StatusServiceUnavailable, code)

	var rr readyResp
	require.NoError(t, json.Unmarshal(body, &rr))
	assert.Equal(t, "unready", rr.Status)
	require.Len(t, rr.Probes, 2)

	byName := map[string]Result{}
	for _, r := range rr.Probes {
		byName[r.Name] = r
	}
	assert.True(t, byName["alpha"].OK)
	assert.False(t, byName["beta"].OK)
	assert.Equal(t, "nope", byName["beta"].Err)
}

func TestReadyz_RespectsCheckTimeout(t *testing.T) {
	s := startServer(t)
	s.Registry().CheckTimeout = 50 * time.Millisecond
	s.Registry().Register(ProbeFunc{
		N: "slow",
		F: func(ctx context.Context) error {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(2 * time.Second):
				return nil
			}
		},
	})

	start := time.Now()
	url := "http://" + s.Addr() + "/readyz"
	code, body := get(t, url)
	elapsed := time.Since(start)
	assert.Equal(t, http.StatusServiceUnavailable, code)
	assert.Less(t, elapsed, time.Second, "probe should have been canceled")
	assert.Contains(t, string(body), "context deadline")
}

func TestPprofIndexAvailable(t *testing.T) {
	s := startServer(t)
	url := "http://" + s.Addr() + "/debug/pprof/"
	code, body := get(t, url)
	assert.Equal(t, http.StatusOK, code)
	assert.True(t, strings.Contains(string(body), "Profile") || strings.Contains(string(body), "goroutine"))
}

func TestShutdown_Idempotent(t *testing.T) {
	s := startServer(t)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	require.NoError(t, s.Shutdown(ctx))
	// Second shutdown returns nil (httpSrv is nil after first shutdown
	// completes; we just verify no panic).
	_ = s.Shutdown(ctx)
}

func TestRegistry_NilProbeIgnored(t *testing.T) {
	r := NewRegistry()
	r.Register(nil)
	results, err := r.Run(context.Background())
	assert.NoError(t, err)
	assert.Empty(t, results)
}
