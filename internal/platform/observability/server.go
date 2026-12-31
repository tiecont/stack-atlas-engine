package observability

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

const (
	defaultReadHeaderTimeout = 5 * time.Second
	defaultShutdownTimeout   = 5 * time.Second
	defaultReadyCheckTimeout = 2 * time.Second
)

// ReadinessCheck evaluates a live dependency check for GET /readyz.
type ReadinessCheck func(ctx context.Context) error

// Server serves /healthz, /readyz, and /metrics over HTTP.
type Server struct {
	addr    string
	metrics *Metrics
	logger  *slog.Logger
	ready   atomic.Bool
	httpSrv *http.Server

	checksMu sync.RWMutex
	checks   map[string]ReadinessCheck
}

// NewServer creates an observability HTTP server bound to addr.
func NewServer(addr string, metrics *Metrics, logger *slog.Logger) (*Server, error) {
	if addr == "" {
		return nil, fmt.Errorf("observability server address is required")
	}
	if metrics == nil {
		metrics = NewMetrics()
	}
	if logger == nil {
		return nil, fmt.Errorf("observability logger must not be nil")
	}
	s := &Server{
		addr:    addr,
		metrics: metrics,
		logger:  logger,
		checks:  make(map[string]ReadinessCheck),
	}
	s.httpSrv = &http.Server{
		Addr:              addr,
		Handler:           s.Handler(),
		ReadHeaderTimeout: defaultReadHeaderTimeout,
	}
	return s, nil
}

// SetReady marks the worker as ready or not ready for /readyz checks.
func (s *Server) SetReady(ready bool) {
	if s == nil {
		return
	}
	s.ready.Store(ready)
}

// SetReadinessCheck registers or replaces a named readiness check gated by /readyz.
func (s *Server) SetReadinessCheck(name string, check ReadinessCheck) {
	if s == nil || name == "" {
		return
	}
	s.checksMu.Lock()
	defer s.checksMu.Unlock()
	if check == nil {
		delete(s.checks, name)
		return
	}
	s.checks[name] = check
}

// Handler returns the HTTP mux for /healthz, /readyz, and /metrics.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", s.handleHealthz)
	mux.HandleFunc("/readyz", s.handleReadyz)
	mux.HandleFunc("/metrics", s.handleMetrics)
	return mux
}

// Start binds the TCP listener synchronously and serves requests until ctx is
// canceled, then performs a bounded graceful shutdown.
func (s *Server) Start(ctx context.Context) (string, <-chan error, error) {
	ln, err := net.Listen("tcp", s.addr)
	if err != nil {
		return "", nil, fmt.Errorf("listen observability server on %s: %w", s.addr, err)
	}

	errCh := make(chan error, 1)
	go func() {
		serveErr := s.httpSrv.Serve(ln)
		if serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			errCh <- serveErr
			return
		}
		errCh <- nil
	}()

	go func() {
		<-ctx.Done()
		s.SetReady(false)
		shutdownCtx, cancel := context.WithTimeout(context.Background(), defaultShutdownTimeout)
		defer cancel()
		if err := s.httpSrv.Shutdown(shutdownCtx); err != nil && !errors.Is(err, context.Canceled) {
			s.logger.Warn("observability server shutdown failed", "error", err)
		}
	}()

	return ln.Addr().String(), errCh, nil
}

// Shutdown gracefully stops the HTTP server within the provided context.
func (s *Server) Shutdown(ctx context.Context) error {
	if s == nil || s.httpSrv == nil {
		return nil
	}
	s.SetReady(false)
	return s.httpSrv.Shutdown(ctx)
}

func (s *Server) handleHealthz(w http.ResponseWriter, r *http.Request) {
	if !requireReadMethod(w, r) {
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(`{"status":"ok"}` + "\n"))
}

func (s *Server) handleReadyz(w http.ResponseWriter, r *http.Request) {
	if !requireReadMethod(w, r) {
		return
	}
	w.Header().Set("Content-Type", "application/json")
	if !s.ready.Load() {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"status":"not_ready"}` + "\n"))
		return
	}

	s.checksMu.RLock()
	snapshot := make(map[string]ReadinessCheck, len(s.checks))
	for k, fn := range s.checks {
		snapshot[k] = fn
	}
	s.checksMu.RUnlock()

	if len(snapshot) == 0 {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ready"}` + "\n"))
		return
	}

	checkCtx, cancel := context.WithTimeout(r.Context(), defaultReadyCheckTimeout)
	defer cancel()

	results := make(map[string]string, len(snapshot))
	var resMu sync.Mutex
	var wg sync.WaitGroup
	allOK := true
	for name, fn := range snapshot {
		wg.Add(1)
		go func(checkName string, checkFn ReadinessCheck) {
			defer wg.Done()
			err := checkFn(checkCtx)
			resMu.Lock()
			if err != nil {
				results[checkName] = err.Error()
				allOK = false
			} else {
				results[checkName] = "ok"
			}
			resMu.Unlock()
		}(name, fn)
	}
	wg.Wait()

	payload := struct {
		Status string            `json:"status"`
		Checks map[string]string `json:"checks"`
	}{
		Status: "ready",
		Checks: results,
	}
	statusCode := http.StatusOK
	if !allOK {
		payload.Status = "not_ready"
		statusCode = http.StatusServiceUnavailable
	}
	encoded, _ := json.Marshal(payload)
	w.WriteHeader(statusCode)
	_, _ = w.Write(append(encoded, '\n'))
}

func (s *Server) handleMetrics(w http.ResponseWriter, r *http.Request) {
	if !requireReadMethod(w, r) {
		return
	}
	payload := s.metrics.FormatPrometheus()
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(payload))
}

func requireReadMethod(w http.ResponseWriter, r *http.Request) bool {
	if r.Method == http.MethodGet || r.Method == http.MethodHead {
		return true
	}
	w.Header().Set("Allow", "GET, HEAD")
	http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	return false
}
