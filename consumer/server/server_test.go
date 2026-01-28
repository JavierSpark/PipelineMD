package server

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/JavierSpark/PipelineMD/consumer/store"
)

type fakeStats struct {
	rows     []store.Minute
	err      error
	lastUser string
	lastFrom time.Time
	lastTo   time.Time
}

func (f *fakeStats) UserStats(_ context.Context, user string, from, to time.Time) ([]store.Minute, error) {
	f.lastUser, f.lastFrom, f.lastTo = user, from, to
	return f.rows, f.err
}

var now = time.Date(2026, 11, 16, 12, 0, 0, 0, time.UTC)

func newServer(t *testing.T, cfg Config, f *fakeStats, checks map[string]Check) *httptest.Server {
	t.Helper()
	reg := prometheus.NewRegistry()
	s := New(cfg, f, NewMetrics(reg), reg, checks, nil)
	s.now = func() time.Time { return now }
	ts := httptest.NewServer(s)
	t.Cleanup(ts.Close)
	return ts
}

func get(t *testing.T, url string) (int, []byte) {
	t.Helper()
	resp, err := http.Get(url)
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
	return resp.StatusCode, []byte(sb.String())
}

func TestStatsTotalsAndWindow(t *testing.T) {
	f := &fakeStats{rows: []store.Minute{
		{Minute: now.Add(-3 * time.Minute), Events: 5, Plays: 1, Heartbeats: 4, WatchTimeMS: 40_000},
		{Minute: now.Add(-2 * time.Minute), Events: 3, Heartbeats: 2, Pauses: 1, WatchTimeMS: 25_000},
		{Minute: now.Add(-1 * time.Minute), Events: 2, Plays: 1, Stops: 1, WatchTimeMS: 1_000},
	}}
	ts := newServer(t, Config{}, f, nil)
	code, body := get(t, ts.URL+"/stats/users/user-000042?from=2026-11-16T11:30:00Z&to=2026-11-16T12:00:00Z")
	if code != 200 {
		t.Fatalf("status %d: %s", code, body)
	}
	var r StatsResponse
	if err := json.Unmarshal(body, &r); err != nil {
		t.Fatal(err)
	}
	if r.UserID != "user-000042" || len(r.Minutes) != 3 {
		t.Fatalf("response %+v", r)
	}
	want := Totals{Events: 10, Plays: 2, Pauses: 1, Heartbeats: 6, Stops: 1, WatchTimeMS: 66_000}
	if r.Totals != want {
		t.Fatalf("totals %+v, want %+v", r.Totals, want)
	}
	if f.lastUser != "user-000042" || !f.lastFrom.Equal(now.Add(-30*time.Minute)) || !f.lastTo.Equal(now) {
		t.Fatalf("query args: %s %v %v", f.lastUser, f.lastFrom, f.lastTo)
	}
}

func TestStatsDefaultsToLastHour(t *testing.T) {
	f := &fakeStats{}
	ts := newServer(t, Config{}, f, nil)
	code, body := get(t, ts.URL+"/stats/users/u1")
	if code != 200 {
		t.Fatalf("status %d: %s", code, body)
	}
	if !f.lastFrom.Equal(now.Add(-time.Hour)) || !f.lastTo.Equal(now) {
		t.Fatalf("default window %v..%v", f.lastFrom, f.lastTo)
	}
	var r StatsResponse
	json.Unmarshal(body, &r)
	if r.Minutes == nil || len(r.Minutes) != 0 || r.Totals != (Totals{}) {
		t.Fatalf("empty result should be an empty list with zero totals: %s", body)
	}
}

func TestStatsBadRequests(t *testing.T) {
	ts := newServer(t, Config{MaxWindow: 2 * time.Hour}, &fakeStats{}, nil)
	for _, q := range []string{
		"?from=yesterday",
		"?to=12:00",
		"?from=2026-11-16T12:00:00Z&to=2026-11-16T11:00:00Z",
		"?from=2026-11-16T12:00:00Z&to=2026-11-16T12:00:00Z",
		"?from=2026-11-16T09:00:00Z&to=2026-11-16T12:00:00Z",
	} {
		code, _ := get(t, ts.URL+"/stats/users/u1"+q)
		if code != 400 {
			t.Errorf("%s: status %d, want 400", q, code)
		}
	}
	code, _ := get(t, ts.URL+"/stats/users/"+strings.Repeat("x", 65))
	if code != 400 {
		t.Errorf("long user id: status %d", code)
	}
	code, _ = get(t, ts.URL+"/stats/users/")
	if code != 404 {
		t.Errorf("missing user id: status %d", code)
	}
}

func TestStatsStoreErrorIs503(t *testing.T) {
	ts := newServer(t, Config{}, &fakeStats{err: errors.New("pool exhausted")}, nil)
	code, _ := get(t, ts.URL+"/stats/users/u1")
	if code != 503 {
		t.Fatalf("status %d, want 503", code)
	}
}

func TestHealthz(t *testing.T) {
	var pgErr error
	ts := newServer(t, Config{}, &fakeStats{}, map[string]Check{
		"postgres": func(context.Context) error { return pgErr },
		"kafka":    func(context.Context) error { return nil },
	})
	code, body := get(t, ts.URL+"/healthz")
	if code != 200 || !strings.Contains(string(body), `"status":"ok"`) {
		t.Fatalf("healthy: %d %s", code, body)
	}
	pgErr = errors.New("too many clients")
	code, body = get(t, ts.URL+"/healthz")
	if code != 503 || !strings.Contains(string(body), "too many clients") {
		t.Fatalf("degraded: %d %s", code, body)
	}
}

func TestMetricsEndpoint(t *testing.T) {
	ts := newServer(t, Config{}, &fakeStats{}, nil)
	get(t, ts.URL+"/stats/users/u1")
	get(t, ts.URL+"/stats/users/u1?from=bad")
	_, body := get(t, ts.URL+"/metrics")
	for _, want := range []string{
		`consumer_http_request_duration_seconds_count{code="200",method="GET",route="/stats/users/{id}"} 1`,
		`consumer_http_request_duration_seconds_count{code="400",method="GET",route="/stats/users/{id}"} 1`,
		`consumer_stats_query_duration_seconds_count 1`,
		`consumer_duplicates_total 0`,
	} {
		if !strings.Contains(string(body), want) {
			t.Errorf("metrics missing %q", want)
		}
	}
}

type fakeAdmin struct{ d time.Duration }

func (a *fakeAdmin) BatchDelay() time.Duration     { return a.d }
func (a *fakeAdmin) SetBatchDelay(d time.Duration) { a.d = d }

func TestAdminDelay(t *testing.T) {
	admin := &fakeAdmin{}
	srv := newServer(t, Config{Admin: admin}, &fakeStats{}, nil)
	client := srv.Client()

	put := func(body string) (int, DelayBody) {
		t.Helper()
		req, _ := http.NewRequest(http.MethodPut, srv.URL+"/admin/delay", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var out DelayBody
		_ = json.NewDecoder(resp.Body).Decode(&out)
		return resp.StatusCode, out
	}
	get := func() DelayBody {
		t.Helper()
		resp, err := client.Get(srv.URL + "/admin/delay")
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var out DelayBody
		_ = json.NewDecoder(resp.Body).Decode(&out)
		return out
	}

	if got := get(); got.DelayMS != 0 {
		t.Fatalf("initial delay %d, want 0", got.DelayMS)
	}
	if code, out := put(`{"delay_ms": 1500}`); code != http.StatusOK || out.DelayMS != 1500 {
		t.Fatalf("PUT 1500: code %d body %+v", code, out)
	}
	if admin.d != 1500*time.Millisecond {
		t.Fatalf("admin delay %s, want 1.5s", admin.d)
	}
	if got := get(); got.DelayMS != 1500 {
		t.Fatalf("GET after PUT: %d", got.DelayMS)
	}
	for _, bad := range []string{`{"delay_ms": -1}`, `{"delay_ms": 600000}`, `{"nope": 1}`, `garbage`} {
		if code, _ := put(bad); code != http.StatusBadRequest {
			t.Errorf("PUT %s: code %d, want 400", bad, code)
		}
	}
	if admin.d != 1500*time.Millisecond {
		t.Fatalf("bad requests changed the delay to %s", admin.d)
	}
	if code, out := put(`{"delay_ms": 0}`); code != http.StatusOK || out.DelayMS != 0 {
		t.Fatalf("PUT 0: code %d body %+v", code, out)
	}
}

func TestAdminRoutesAbsentWithoutAdmin(t *testing.T) {
	srv := newServer(t, Config{}, &fakeStats{}, nil)
	resp, err := srv.Client().Get(srv.URL + "/admin/delay")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("GET /admin/delay without Admin: %d, want 404", resp.StatusCode)
	}
}
