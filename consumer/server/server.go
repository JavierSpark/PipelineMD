// Package server serves the consumer's read path: GET /stats/users/{id}
// over the rollup table, plus /healthz, /metrics and the fault-injection
// endpoint /admin/delay.
package server

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/pprof"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/JavierSpark/PipelineMD/consumer/store"
)

// StatsReader reads rollup rows for one user in [from, to).
type StatsReader interface {
	UserStats(ctx context.Context, userID string, from, to time.Time) ([]store.Minute, error)
}

// Check is a dependency health probe used by /healthz.
type Check func(ctx context.Context) error

// Admin exposes the consumer's fault-injection controls. When Config.Admin is
// set, GET and PUT /admin/delay read and change the per-batch delay.
type Admin interface {
	BatchDelay() time.Duration
	SetBatchDelay(time.Duration)
}

// MaxBatchDelay bounds PUT /admin/delay.
const MaxBatchDelay = time.Minute

// Config tunes the read path.
type Config struct {
	DefaultWindow time.Duration // used when from is omitted (default 1h)
	MaxWindow     time.Duration // longest allowed range (default 7d)
	QueryTimeout  time.Duration // per request (default 10s)
	HealthTimeout time.Duration // per check (default 2s)
	Pprof         bool          // serve /debug/pprof/ on the API port (default off)
	Admin         Admin         // enables /admin/delay when non-nil
}

func (c Config) withDefaults() Config {
	if c.DefaultWindow <= 0 {
		c.DefaultWindow = time.Hour
	}
	if c.MaxWindow <= 0 {
		c.MaxWindow = 7 * 24 * time.Hour
	}
	if c.QueryTimeout <= 0 {
		c.QueryTimeout = 10 * time.Second
	}
	if c.HealthTimeout <= 0 {
		c.HealthTimeout = 2 * time.Second
	}
	return c
}

// Server is the consumer HTTP handler.
type Server struct {
	cfg    Config
	stats  StatsReader
	checks map[string]Check
	m      *Metrics
	mux    *http.ServeMux
	log    *slog.Logger
	now    func() time.Time
}

// New builds the handler. Metrics must already be registered on reg.
func New(cfg Config, stats StatsReader, m *Metrics, reg *prometheus.Registry, checks map[string]Check, log *slog.Logger) *Server {
	if log == nil {
		log = slog.Default()
	}
	s := &Server{cfg: cfg.withDefaults(), stats: stats, checks: checks, m: m, mux: http.NewServeMux(), log: log, now: time.Now}
	s.mux.Handle("GET /stats/users/{id}", s.instrument("/stats/users/{id}", http.HandlerFunc(s.handleStats)))
	s.mux.Handle("GET /healthz", s.instrument("/healthz", http.HandlerFunc(s.handleHealth)))
	s.mux.Handle("GET /metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{Registry: reg}))
	if s.cfg.Admin != nil {
		s.mux.Handle("GET /admin/delay", s.instrument("/admin/delay", http.HandlerFunc(s.handleGetDelay)))
		s.mux.Handle("PUT /admin/delay", s.instrument("/admin/delay", http.HandlerFunc(s.handlePutDelay)))
	}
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

// StatsResponse is the body of GET /stats/users/{id}.
type StatsResponse struct {
	UserID  string         `json:"user_id"`
	From    time.Time      `json:"from"`
	To      time.Time      `json:"to"`
	Totals  Totals         `json:"totals"`
	Minutes []store.Minute `json:"minutes"`
}

// Totals sums the minutes in a StatsResponse.
type Totals struct {
	Events      int   `json:"events"`
	Plays       int   `json:"plays"`
	Pauses      int   `json:"pauses"`
	Heartbeats  int   `json:"heartbeats"`
	Stops       int   `json:"stops"`
	WatchTimeMS int64 `json:"watch_time_ms"`
}

type errorBody struct {
	Error string `json:"error"`
}

func (s *Server) handleStats(w http.ResponseWriter, r *http.Request) {
	userID := r.PathValue("id")
	if userID == "" || len(userID) > 64 {
		writeJSON(w, http.StatusBadRequest, errorBody{"user id must be 1 to 64 characters"})
		return
	}
	from, to, err := s.window(r.URL.Query().Get("from"), r.URL.Query().Get("to"))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, errorBody{err.Error()})
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), s.cfg.QueryTimeout)
	defer cancel()
	started := time.Now()
	minutes, err := s.stats.UserStats(ctx, userID, from, to)
	s.m.StatsDuration.Observe(time.Since(started).Seconds())
	if err != nil {
		s.log.Error("stats query failed", "user", userID, "err", err)
		writeJSON(w, http.StatusServiceUnavailable, errorBody{"stats unavailable"})
		return
	}
	s.m.StatsRows.Observe(float64(len(minutes)))
	if minutes == nil {
		minutes = []store.Minute{}
	}
	resp := StatsResponse{UserID: userID, From: from, To: to, Minutes: minutes}
	for _, m := range minutes {
		resp.Totals.Events += m.Events
		resp.Totals.Plays += m.Plays
		resp.Totals.Pauses += m.Pauses
		resp.Totals.Heartbeats += m.Heartbeats
		resp.Totals.Stops += m.Stops
		resp.Totals.WatchTimeMS += m.WatchTimeMS
	}
	writeJSON(w, http.StatusOK, resp)
}

// window parses the from/to query parameters (RFC 3339). to defaults to
// now, from to to minus DefaultWindow.
func (s *Server) window(fromS, toS string) (from, to time.Time, err error) {
	to = s.now()
	if toS != "" {
		if to, err = time.Parse(time.RFC3339, toS); err != nil {
			return from, to, errors.New("to must be RFC 3339, e.g. 2026-11-16T12:00:00Z")
		}
	}
	from = to.Add(-s.cfg.DefaultWindow)
	if fromS != "" {
		if from, err = time.Parse(time.RFC3339, fromS); err != nil {
			return from, to, errors.New("from must be RFC 3339, e.g. 2026-11-16T12:00:00Z")
		}
	}
	if !from.Before(to) {
		return from, to, errors.New("from must be before to")
	}
	if to.Sub(from) > s.cfg.MaxWindow {
		return from, to, errors.New("range exceeds the maximum window of " + s.cfg.MaxWindow.String())
	}
	return from.UTC(), to.UTC(), nil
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

// DelayBody is the body of GET and PUT /admin/delay.
type DelayBody struct {
	DelayMS int64 `json:"delay_ms"`
}

func (s *Server) handleGetDelay(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, DelayBody{DelayMS: s.cfg.Admin.BatchDelay().Milliseconds()})
}

func (s *Server) handlePutDelay(w http.ResponseWriter, r *http.Request) {
	var body DelayBody
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<10))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "body must be {\"delay_ms\": n}"})
		return
	}
	d := time.Duration(body.DelayMS) * time.Millisecond
	if d < 0 || d > MaxBatchDelay {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "delay_ms must be between 0 and " + strconv.FormatInt(MaxBatchDelay.Milliseconds(), 10)})
		return
	}
	s.cfg.Admin.SetBatchDelay(d)
	if s.m != nil && s.m.BatchDelay != nil {
		s.m.BatchDelay.Set(d.Seconds())
	}
	s.log.Warn("batch delay changed", "delay", d.String(), "remote", r.RemoteAddr)
	writeJSON(w, http.StatusOK, DelayBody{DelayMS: d.Milliseconds()})
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func (s *Server) instrument(route string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		started := time.Now()
		sw := &statusWriter{ResponseWriter: w, code: http.StatusOK}
		next.ServeHTTP(sw, r)
		s.m.ReqDuration.WithLabelValues(route, r.Method, strconv.Itoa(sw.code)).Observe(time.Since(started).Seconds())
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
