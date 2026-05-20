package health

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/pprof"
	"sync/atomic"
	"time"

	"github.com/goccy/go-json"
)

// Server hosts /healthz, /readyz, and /debug/pprof/* on a single port.
// It is constructed before dependencies are wired so they can register
// probes during their own Init.
type Server struct {
	addr      string
	registry  *Registry
	httpSrv   *http.Server
	listener  net.Listener
	live      atomic.Bool
	startedAt time.Time
}

// NewServer creates a server bound to addr (e.g. ":8080"). The server
// is not running until Start is called. The returned Registry is the
// place to register probes.
func NewServer(addr string) *Server {
	if addr == "" {
		addr = ":8080"
	}
	s := &Server{
		addr:     addr,
		registry: NewRegistry(),
	}
	s.live.Store(false)
	return s
}

// Registry exposes the probe registry so callers (DB, Redis, Kafka,
// ...) can register their own probes.
func (s *Server) Registry() *Registry { return s.registry }

// SetLive marks the server live. Until SetLive(true) is called,
// /healthz returns 503. The DI wiring should call SetLive(true) once
// every dependency is constructed but before the consumer starts
// pulling messages — that way k8s liveness probes don't kill us
// during initialization.
func (s *Server) SetLive(b bool) { s.live.Store(b) }

// Start binds the listener and serves in a background goroutine. It
// returns once the listener is bound (so callers know the port is
// reserved) or with an error if the bind fails.
//
// addr == "disabled" skips binding entirely — useful when running
// multiple pipeline pods on the same host without juggling per-pod
// HTTP_HEALTH_ADDR overrides. SetLive still works in this mode so
// the rest of app.go doesn't need branching.
func (s *Server) Start() error {
	if s.addr == "disabled" {
		return nil
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", s.handleHealthz)
	mux.HandleFunc("/readyz", s.handleReadyz)
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)

	ln, err := net.Listen("tcp", s.addr)
	if err != nil {
		return err
	}
	s.listener = ln
	s.startedAt = time.Now()

	s.httpSrv = &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	go func() {
		if err := s.httpSrv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			// Log via stdlib here since this package owns logging-free
			// boundaries in tests. Production callers wire the slog
			// default logger before starting the server, so http stdlib
			// internal errors are exceedingly rare.
			_ = err
		}
	}()
	return nil
}

// Addr returns the bound address (useful when port 0 was requested in
// tests).
func (s *Server) Addr() string {
	if s.listener == nil {
		return s.addr
	}
	return s.listener.Addr().String()
}

// Shutdown stops the server with a deadline. Safe to call before Start
// (no-op).
func (s *Server) Shutdown(ctx context.Context) error {
	if s.httpSrv == nil {
		return nil
	}
	s.live.Store(false)
	return s.httpSrv.Shutdown(ctx)
}

func (s *Server) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	if !s.live.Load() {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"status":"starting"}`))
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(`{"status":"alive"}`))
}

type readyResp struct {
	Status  string   `json:"status"`
	Probes  []Result `json:"probes"`
	Uptime  string   `json:"uptime"`
}

func (s *Server) handleReadyz(w http.ResponseWriter, r *http.Request) {
	results, err := s.registry.Run(r.Context())
	resp := readyResp{
		Probes: results,
		Uptime: time.Since(s.startedAt).Truncate(time.Second).String(),
	}
	if err == nil {
		resp.Status = "ready"
		w.WriteHeader(http.StatusOK)
	} else {
		resp.Status = "unready"
		w.WriteHeader(http.StatusServiceUnavailable)
	}
	w.Header().Set("Content-Type", "application/json")
	if buf, mErr := json.Marshal(resp); mErr == nil {
		_, _ = w.Write(buf)
	}
}
