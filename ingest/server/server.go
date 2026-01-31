// Package server implements the ingest HTTP API: POST /events validates
// playback events, drops duplicates through a Deduper, and hands fresh events
// to a Publisher. It also serves /healthz and /metrics.
package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/pprof"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/JavierSpark/PipelineMD/internal/events"
)

// Deduper remembers event IDs that have already been accepted.
type Deduper interface {
	// Reserve marks ids as seen and reports, per id, whether it was unseen
	// until now. The result has the same length and order as ids.
	Reserve(ctx context.Context, ids []string) (fresh []bool, err error)
	// Release forgets ids that were reserved by a request that then failed,
	// so that a client retry is not rejected as a duplicate.
	Release(ctx context.Context, ids []string) error
}

// Publisher delivers events downstream.
type Publisher interface {
	Publish(ctx context.Context, evs []events.Event) error
}

// Check is a dependency health probe used by /healthz.
type Check func(ctx context.Context) error

// Config tunes request handling. Zero values take the defaults below.
type Config struct {
	MaxBatch      int           // events per request (default 1000)
	MaxBodyBytes  int64         // request body limit (default 8 MiB)
	Timeout       time.Duration // budget for dedup plus publish (default 10s)
	HealthTimeout time.Duration // budget per /healthz check (default 2s)
	Pprof         bool          // serve /debug/pprof/ on the API port (default off)
}

func (c Config) withDefaults() Config {
	if c.MaxBatch <= 0 {
		c.MaxBatch = 1000
	}
	if c.MaxBodyBytes <= 0 {
		c.MaxBodyBytes = 8 << 20
	}
	if c.Timeout <= 0 {
		c.Timeout = 10 * time.Second
	}
	if c.HealthTimeout <= 0 {
		c.HealthTimeout = 2 * time.Second
	}
	return c
}

// Server is the ingest HTTP handler.
type Server struct {
	cfg    Config
	dedup  Deduper
	pub    Publisher
	checks map[string]Check
	m      *metrics
	mux    *http.ServeMux
	log    *slog.Logger
}

// New builds a Server. Metrics are registered on reg and served from it.
func New(cfg Config, d Deduper, p Publisher, reg *prometheus.Registry, checks map[string]Check, log *slog.Logger) *Server {
	if log == nil {
		log = slog.Default()
	}
	s := &Server{
		cfg:    cfg.withDefaults(),
		dedup:  d,
		pub:    p,
		checks: checks,
		m:      newMetrics(reg),
		mux:    http.NewServeMux(),
		log:    log,
	}
	s.mux.Handle("POST /events", s.instrument("/events", http.HandlerFunc(s.handleEvents)))
	s.mux.Handle("GET /healthz", s.instrument("/healthz", http.HandlerFunc(s.handleHealth)))
	s.mux.Handle("GET /metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{Registry: reg}))
	if s.cfg.Pprof {
		// Unauthenticated profiling on the API port; only for stacks where
		// the port is not reachable by untrusted clients.
		// go tool pprof http://host:port/debug/pprof/profile
		s.mux.HandleFunc("GET /debug/pprof/", pprof.Index)
		s.mux.HandleFunc("GET /debug/pprof/cmdline", pprof.Cmdline)
		s.mux.HandleFunc("GET /debug/pprof/profile", pprof.Profile)
		s.mux.HandleFunc("GET /debug/pprof/symbol", pprof.Symbol)
		s.mux.HandleFunc("GET /debug/pprof/trace", pprof.Trace)
	}
	return s
}

// ServeHTTP implements http.Handler.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) { s.mux.ServeHTTP(w, r) }

// Response is the body of a successful POST /events.
type Response struct {
	Accepted   int `json:"accepted"`
	Duplicates int `json:"duplicates"`
}

// Problem describes one invalid event in a rejected batch.
type Problem struct {
	Index int    `json:"index"`
	Error string `json:"error"`
}

type errorBody struct {
	Error   string    `json:"error"`
	Details []Problem `json:"details,omitempty"`
}

const maxProblems = 10

func (s *Server) handleEvents(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, s.cfg.MaxBodyBytes)
	body, err := readBody(r, s.cfg.MaxBodyBytes)
	if err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			s.fail(w, http.StatusRequestEntityTooLarge, "body_too_large", "request body exceeds limit", nil)
			return
		}
		s.fail(w, http.StatusBadRequest, "invalid_json", "could not read body", nil)
		return
	}

	raws, err := splitBatch(body)
	if err != nil {
		s.fail(w, http.StatusBadRequest, "invalid_json", err.Error(), nil)
		return
	}
	if len(raws) > s.cfg.MaxBatch {
		s.fail(w, http.StatusRequestEntityTooLarge, "batch_too_large",
			fmt.Sprintf("batch has %d events, limit is %d", len(raws), s.cfg.MaxBatch), nil)
		return
	}
	s.m.received.Add(float64(len(raws)))
	s.m.batchSize.Observe(float64(len(raws)))

	evs := make([]events.Event, 0, len(raws))
	var problems []Problem
	for i, raw := range raws {
		ev, err := events.Parse(raw)
		if err != nil {
			if len(problems) < maxProblems {
				problems = append(problems, Problem{Index: i, Error: err.Error()})
			}
			continue
		}
		evs = append(evs, ev)
	}
	if len(problems) > 0 {
		s.fail(w, http.StatusBadRequest, "validation", "one or more events failed schema validation", problems)
		return
	}

	// Collapse repeats inside the batch before asking Redis.
	unique := make([]events.Event, 0, len(evs))
	seen := make(map[string]struct{}, len(evs))
	for _, ev := range evs {
		if _, dup := seen[ev.EventID]; dup {
			continue
		}
		seen[ev.EventID] = struct{}{}
		unique = append(unique, ev)
	}
	batchDups := len(evs) - len(unique)
	if batchDups > 0 {
		s.m.duplicates.WithLabelValues("batch").Add(float64(batchDups))
	}

	ctx, cancel := context.WithTimeout(r.Context(), s.cfg.Timeout)
	defer cancel()

	ids := make([]string, len(unique))
	for i, ev := range unique {
		ids[i] = ev.EventID
	}
	started := time.Now()
	fresh, err := s.dedup.Reserve(ctx, ids)
	s.m.dedupDuration.Observe(time.Since(started).Seconds())
	if err != nil {
		s.log.Error("dedup failed", "err", err)
		s.fail(w, http.StatusServiceUnavailable, "dedup", "dedup store unavailable", nil)
		return
	}
	if len(fresh) != len(ids) {
		s.log.Error("dedup returned wrong length", "want", len(ids), "got", len(fresh))
		s.fail(w, http.StatusServiceUnavailable, "dedup", "dedup store misbehaved", nil)
		return
	}

	toPublish := make([]events.Event, 0, len(unique))
	freshIDs := make([]string, 0, len(unique))
	for i, ev := range unique {
		if fresh[i] {
			toPublish = append(toPublish, ev)
			freshIDs = append(freshIDs, ev.EventID)
		}
	}
	redisDups := len(unique) - len(toPublish)
	if redisDups > 0 {
		s.m.duplicates.WithLabelValues("redis").Add(float64(redisDups))
	}

	if len(toPublish) > 0 {
		started = time.Now()
		err = s.pub.Publish(ctx, toPublish)
		s.m.publishDuration.Observe(time.Since(started).Seconds())
		if err != nil {
			s.log.Error("publish failed", "err", err, "events", len(toPublish))
			s.release(freshIDs)
			s.fail(w, http.StatusServiceUnavailable, "publish", "could not publish events", nil)
			return
		}
		s.m.published.Add(float64(len(toPublish)))
	}

	writeJSON(w, http.StatusAccepted, Response{Accepted: len(toPublish), Duplicates: batchDups + redisDups})
}

// readBody reads the whole body into a buffer sized from Content-Length when
// the client sends one, so io.ReadAll does not grow the buffer piece by piece.
// The extra bytes.MinRead of capacity lets ReadFrom take the final EOF read
// without growing (it grows whenever fewer than MinRead bytes are free).
func readBody(r *http.Request, limit int64) ([]byte, error) {
	if n := r.ContentLength; n > 0 && n <= limit {
		buf := bytes.NewBuffer(make([]byte, 0, n+bytes.MinRead))
		if _, err := buf.ReadFrom(r.Body); err != nil {
			return nil, err
		}
		return buf.Bytes(), nil
	}
	return io.ReadAll(r.Body)
}

// release forgets reservations after a failed publish so the client can retry.
func (s *Server) release(ids []string) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := s.dedup.Release(ctx, ids); err != nil {
		s.log.Error("release after failed publish", "err", err, "ids", len(ids))
	}
}

func (s *Server) fail(w http.ResponseWriter, code int, kind, msg string, details []Problem) {
	s.m.errors.WithLabelValues(kind).Inc()
	writeJSON(w, code, errorBody{Error: msg, Details: details})
}

// splitBatch returns the JSON elements of body: the elements of an array, or
// the single object it contains.
func splitBatch(body []byte) ([]json.RawMessage, error) {
	trimmed := bytes.TrimLeft(body, " \t\r\n")
	if len(trimmed) == 0 {
		return nil, errors.New("empty body")
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	var raws []json.RawMessage
	switch trimmed[0] {
	case '[':
		if err := dec.Decode(&raws); err != nil {
			return nil, fmt.Errorf("invalid JSON array: %w", err)
		}
		if len(raws) == 0 {
			return nil, errors.New("empty batch")
		}
	case '{':
		var raw json.RawMessage
		if err := dec.Decode(&raw); err != nil {
			return nil, fmt.Errorf("invalid JSON object: %w", err)
		}
		raws = []json.RawMessage{raw}
	default:
		return nil, errors.New("expected a JSON object or an array of objects")
	}
	if dec.More() {
		return nil, errors.New("unexpected data after JSON value")
	}
	return raws, nil
}

type healthBody struct {
	Status string            `json:"status"`
	Checks map[string]string `json:"checks"`
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	out := healthBody{Status: "ok", Checks: make(map[string]string, len(s.checks))}
	code := http.StatusOK
	for name, check := range s.checks {
		ctx, cancel := context.WithTimeout(r.Context(), s.cfg.HealthTimeout)
		err := check(ctx)
		cancel()
		if err != nil {
			out.Checks[name] = err.Error()
			out.Status = "degraded"
			code = http.StatusServiceUnavailable
			continue
		}
		out.Checks[name] = "ok"
	}
	writeJSON(w, code, out)
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

// instrument records request latency per route, method and status code.
func (s *Server) instrument(route string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		started := time.Now()
		sw := &statusWriter{ResponseWriter: w, code: http.StatusOK}
		next.ServeHTTP(sw, r)
		s.m.reqDuration.WithLabelValues(route, r.Method, strconv.Itoa(sw.code)).
			Observe(time.Since(started).Seconds())
	})
}

type statusWriter struct {
	http.ResponseWriter
	code int
}

func (w *statusWriter) WriteHeader(code int) {
	w.code = code
	w.ResponseWriter.WriteHeader(code)
}
