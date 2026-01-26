package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/JavierSpark/PipelineMD/internal/events"
)

type fakeDedup struct {
	mu       sync.Mutex
	seen     map[string]bool
	fail     bool
	released []string
}

func (f *fakeDedup) Reserve(_ context.Context, ids []string) ([]bool, error) {
	if f.fail {
		return nil, errors.New("redis down")
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.seen == nil {
		f.seen = map[string]bool{}
	}
	fresh := make([]bool, len(ids))
	for i, id := range ids {
		fresh[i] = !f.seen[id]
		f.seen[id] = true
	}
	return fresh, nil
}

func (f *fakeDedup) Release(_ context.Context, ids []string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, id := range ids {
		delete(f.seen, id)
	}
	f.released = append(f.released, ids...)
	return nil
}

type fakePub struct {
	mu   sync.Mutex
	got  []events.Event
	fail bool
}

func (p *fakePub) Publish(_ context.Context, evs []events.Event) error {
	if p.fail {
		return errors.New("broker down")
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.got = append(p.got, evs...)
	return nil
}

type fixture struct {
	srv   *httptest.Server
	dedup *fakeDedup
	pub   *fakePub
	reg   *prometheus.Registry
}

func newFixture(t *testing.T, cfg Config, checks map[string]Check) *fixture {
	t.Helper()
	f := &fixture{dedup: &fakeDedup{}, pub: &fakePub{}, reg: prometheus.NewRegistry()}
	f.srv = httptest.NewServer(New(cfg, f.dedup, f.pub, f.reg, checks, nil))
	t.Cleanup(f.srv.Close)
	return f
}

func event(id, user string) map[string]any {
	return map[string]any{
		"event_id": id, "user_id": user, "content_id": "c1",
		"type": "heartbeat", "position_ms": 1000, "ts": "2026-11-16T12:00:00Z",
	}
}

func uuidN(n int) string { return fmt.Sprintf("00000000-0000-4000-8000-%012d", n) }

func (f *fixture) post(t *testing.T, body any) (int, []byte) {
	t.Helper()
	var payload []byte
	switch b := body.(type) {
	case string:
		payload = []byte(b)
	case []byte:
		payload = b
	default:
		var err error
		if payload, err = json.Marshal(body); err != nil {
			t.Fatal(err)
		}
	}
	resp, err := http.Post(f.srv.URL+"/events", "application/json", strings.NewReader(string(payload)))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var out strings.Builder
	buf := make([]byte, 4096)
	for {
		n, err := resp.Body.Read(buf)
		out.Write(buf[:n])
		if err != nil {
			break
		}
	}
	return resp.StatusCode, []byte(out.String())
}

func decodeResponse(t *testing.T, b []byte) Response {
	t.Helper()
	var r Response
	if err := json.Unmarshal(b, &r); err != nil {
		t.Fatalf("bad response %s: %v", b, err)
	}
	return r
}

func TestSingleEvent(t *testing.T) {
	f := newFixture(t, Config{}, nil)
	code, body := f.post(t, event(uuidN(1), "u1"))
	if code != http.StatusAccepted {
		t.Fatalf("status %d: %s", code, body)
	}
	if r := decodeResponse(t, body); r.Accepted != 1 || r.Duplicates != 0 {
		t.Fatalf("response %+v", r)
	}
	if len(f.pub.got) != 1 || f.pub.got[0].EventID != uuidN(1) || f.pub.got[0].UserID != "u1" {
		t.Fatalf("published %+v", f.pub.got)
	}
}

func TestBatchWithDuplicatesInsideAndAcross(t *testing.T) {
	f := newFixture(t, Config{}, nil)
	// First batch: 3 unique plus one in-batch repeat.
	code, body := f.post(t, []any{event(uuidN(1), "u1"), event(uuidN(2), "u2"), event(uuidN(1), "u1"), event(uuidN(3), "u3")})
	if code != http.StatusAccepted {
		t.Fatalf("status %d: %s", code, body)
	}
	if r := decodeResponse(t, body); r.Accepted != 3 || r.Duplicates != 1 {
		t.Fatalf("first response %+v", r)
	}
	// Second batch: two already seen, one new.
	code, body = f.post(t, []any{event(uuidN(2), "u2"), event(uuidN(4), "u4"), event(uuidN(3), "u3")})
	if code != http.StatusAccepted {
		t.Fatalf("status %d: %s", code, body)
	}
	if r := decodeResponse(t, body); r.Accepted != 1 || r.Duplicates != 2 {
		t.Fatalf("second response %+v", r)
	}
	if len(f.pub.got) != 4 {
		t.Fatalf("published %d events, want 4", len(f.pub.got))
	}
	if got := f.counter("ingest_duplicates_dropped_total", "where", "batch"); got != 1 {
		t.Errorf("batch duplicates metric = %v, want 1", got)
	}
	if got := f.counter("ingest_duplicates_dropped_total", "where", "redis"); got != 2 {
		t.Errorf("redis duplicates metric = %v, want 2", got)
	}
	if got := f.counter("ingest_events_published_total"); got != 4 {
		t.Errorf("published metric = %v, want 4", got)
	}
	if got := f.counter("ingest_events_received_total"); got != 7 {
		t.Errorf("received metric = %v, want 7", got)
	}
}

// counter returns the value of a counter in the registry by name and an
// optional label pair, or -1 if it is not found.
func (f *fixture) counter(name string, kv ...string) float64 {
	families, err := f.reg.Gather()
	if err != nil {
		panic(err)
	}
	for _, fam := range families {
		if fam.GetName() != name {
			continue
		}
		for _, m := range fam.GetMetric() {
			if len(kv) == 0 {
				return m.GetCounter().GetValue()
			}
			for _, l := range m.GetLabel() {
				if l.GetName() == kv[0] && l.GetValue() == kv[1] {
					return m.GetCounter().GetValue()
				}
			}
		}
	}
	return -1
}

func TestDuplicateDetectionIgnoresUUIDCase(t *testing.T) {
	f := newFixture(t, Config{}, nil)
	upper := event("0B2B6E3E-5A0C-4F6D-9A2B-1C3D4E5F6A7B", "u1")
	lower := event("0b2b6e3e-5a0c-4f6d-9a2b-1c3d4e5f6a7b", "u1")
	code, body := f.post(t, []any{upper, lower})
	if code != http.StatusAccepted {
		t.Fatalf("status %d: %s", code, body)
	}
	if r := decodeResponse(t, body); r.Accepted != 1 || r.Duplicates != 1 {
		t.Fatalf("same uuid in two casings within a batch: %+v", r)
	}
	code, body = f.post(t, upper)
	if r := decodeResponse(t, body); code != http.StatusAccepted || r.Accepted != 0 || r.Duplicates != 1 {
		t.Fatalf("same uuid in another casing across requests: %d %+v", code, r)
	}
	if len(f.pub.got) != 1 || f.pub.got[0].EventID != "0b2b6e3e-5a0c-4f6d-9a2b-1c3d4e5f6a7b" {
		t.Fatalf("published %+v, want one lower-cased event", f.pub.got)
	}
}

func TestInvalidJSON(t *testing.T) {
	f := newFixture(t, Config{}, nil)
	for _, body := range []string{``, `   `, `{"event_id":`, `[{}`, `"text"`, `42`, `{} {}`, `[]`, `[1,2]x`} {
		code, _ := f.post(t, body)
		if code != http.StatusBadRequest {
			t.Errorf("body %q: status %d, want 400", body, code)
		}
	}
	if len(f.pub.got) != 0 {
		t.Fatal("nothing should be published")
	}
	if got := f.counter("ingest_errors_total", "type", "invalid_json"); got != 9 {
		t.Errorf("invalid_json errors = %v, want 9", got)
	}
}

func TestValidationRejectsWholeBatch(t *testing.T) {
	f := newFixture(t, Config{}, nil)
	bad := event(uuidN(2), "u2")
	bad["type"] = "seek"
	code, body := f.post(t, []any{event(uuidN(1), "u1"), bad, 7})
	if code != http.StatusBadRequest {
		t.Fatalf("status %d: %s", code, body)
	}
	var eb errorBody
	if err := json.Unmarshal(body, &eb); err != nil {
		t.Fatal(err)
	}
	if len(eb.Details) != 2 || eb.Details[0].Index != 1 || eb.Details[1].Index != 2 {
		t.Fatalf("details %+v", eb.Details)
	}
	if len(f.pub.got) != 0 || len(f.dedup.seen) != 0 {
		t.Fatal("invalid batch must not reach dedup or publish")
	}
}

func TestBatchTooLargeAndBodyTooLarge(t *testing.T) {
	f := newFixture(t, Config{MaxBatch: 2, MaxBodyBytes: 100_000}, nil)
	code, _ := f.post(t, []any{event(uuidN(1), "u1"), event(uuidN(2), "u2"), event(uuidN(3), "u3")})
	if code != http.StatusRequestEntityTooLarge {
		t.Fatalf("batch of 3 with limit 2: status %d", code)
	}
	code, _ = f.post(t, "["+strings.Repeat(" ", 200_000)+"]")
	if code != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized body: status %d", code)
	}
}

func TestDedupFailureIs503(t *testing.T) {
	f := newFixture(t, Config{}, nil)
	f.dedup.fail = true
	code, _ := f.post(t, event(uuidN(1), "u1"))
	if code != http.StatusServiceUnavailable {
		t.Fatalf("status %d, want 503", code)
	}
	if len(f.pub.got) != 0 {
		t.Fatal("must not publish when dedup fails")
	}
}

func TestPublishFailureReleasesReservations(t *testing.T) {
	f := newFixture(t, Config{}, nil)
	f.pub.fail = true
	code, _ := f.post(t, []any{event(uuidN(1), "u1"), event(uuidN(2), "u2")})
	if code != http.StatusServiceUnavailable {
		t.Fatalf("status %d, want 503", code)
	}
	if len(f.dedup.released) != 2 {
		t.Fatalf("released %v, want both ids", f.dedup.released)
	}
	// A retry after the broker recovers is accepted, not treated as duplicate.
	f.pub.fail = false
	code, body := f.post(t, []any{event(uuidN(1), "u1"), event(uuidN(2), "u2")})
	if code != http.StatusAccepted {
		t.Fatalf("retry status %d", code)
	}
	if r := decodeResponse(t, body); r.Accepted != 2 || r.Duplicates != 0 {
		t.Fatalf("retry response %+v", r)
	}
}

func TestAllDuplicatesSkipsPublish(t *testing.T) {
	f := newFixture(t, Config{}, nil)
	f.post(t, event(uuidN(1), "u1"))
	f.pub.fail = true // would 503 if publish were attempted
	code, body := f.post(t, event(uuidN(1), "u1"))
	if code != http.StatusAccepted {
		t.Fatalf("status %d", code)
	}
	if r := decodeResponse(t, body); r.Accepted != 0 || r.Duplicates != 1 {
		t.Fatalf("response %+v", r)
	}
}

func TestMethodNotAllowed(t *testing.T) {
	f := newFixture(t, Config{}, nil)
	resp, err := http.Get(f.srv.URL + "/events")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("GET /events status %d", resp.StatusCode)
	}
}

func TestHealthz(t *testing.T) {
	var kafkaErr error
	f := newFixture(t, Config{}, map[string]Check{
		"redis": func(context.Context) error { return nil },
		"kafka": func(context.Context) error { return kafkaErr },
	})
	resp, err := http.Get(f.srv.URL + "/healthz")
	if err != nil {
		t.Fatal(err)
	}
	var hb healthBody
	json.NewDecoder(resp.Body).Decode(&hb)
	resp.Body.Close()
	if resp.StatusCode != 200 || hb.Status != "ok" || hb.Checks["kafka"] != "ok" {
		t.Fatalf("healthy: %d %+v", resp.StatusCode, hb)
	}
	kafkaErr = errors.New("no brokers")
	resp, err = http.Get(f.srv.URL + "/healthz")
	if err != nil {
		t.Fatal(err)
	}
	json.NewDecoder(resp.Body).Decode(&hb)
	resp.Body.Close()
	if resp.StatusCode != 503 || hb.Status != "degraded" || hb.Checks["kafka"] != "no brokers" || hb.Checks["redis"] != "ok" {
		t.Fatalf("degraded: %d %+v", resp.StatusCode, hb)
	}
}

func TestHealthCheckTimeout(t *testing.T) {
	f := newFixture(t, Config{HealthTimeout: 50 * time.Millisecond}, map[string]Check{
		"slow": func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() },
	})
	started := time.Now()
	resp, err := http.Get(f.srv.URL + "/healthz")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 503 || time.Since(started) > time.Second {
		t.Fatalf("slow check: status %d after %s", resp.StatusCode, time.Since(started))
	}
}

func TestMetricsEndpoint(t *testing.T) {
	f := newFixture(t, Config{}, nil)
	f.post(t, event(uuidN(1), "u1"))
	f.post(t, `{bad`)
	resp, err := http.Get(f.srv.URL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var sb strings.Builder
	buf := make([]byte, 1<<16)
	for {
		n, err := resp.Body.Read(buf)
		sb.Write(buf[:n])
		if err != nil {
			break
		}
	}
	text := sb.String()
	for _, want := range []string{
		`ingest_http_request_duration_seconds_count{code="202",method="POST",route="/events"} 1`,
		`ingest_http_request_duration_seconds_count{code="400",method="POST",route="/events"} 1`,
		`ingest_errors_total{type="invalid_json"} 1`,
		`ingest_errors_total{type="publish"} 0`,
		`ingest_events_published_total 1`,
		`ingest_publish_duration_seconds_count 1`,
		`ingest_dedup_duration_seconds_count 1`,
		`ingest_batch_size_count 1`,
	} {
		if !strings.Contains(text, want) {
			t.Errorf("metrics missing %q", want)
		}
	}
}

func TestPprofOnlyWhenEnabled(t *testing.T) {
	for _, tc := range []struct {
		name string
		cfg  Config
		want int
	}{
		{"off by default", Config{}, http.StatusNotFound},
		{"on when configured", Config{Pprof: true}, http.StatusOK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t, tc.cfg, nil)
			resp, err := http.Get(f.srv.URL + "/debug/pprof/")
			if err != nil {
				t.Fatal(err)
			}
			resp.Body.Close()
			if resp.StatusCode != tc.want {
				t.Fatalf("GET /debug/pprof/ status %d, want %d", resp.StatusCode, tc.want)
			}
		})
	}
}
