package sim

import (
	"math"
	"testing"
	"time"

	"github.com/JavierSpark/PipelineMD/internal/events"
)

var start = time.Date(2026, 11, 16, 12, 0, 0, 0, time.UTC)

// run drains a simulator and returns every event with its duplicate flag.
func run(t *testing.T, cfg Config) (*Simulator, []events.Event, []bool) {
	t.Helper()
	if cfg.Start.IsZero() {
		cfg.Start = start
	}
	if cfg.Seed == 0 {
		cfg.Seed = 1
	}
	s, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	var evs []events.Event
	var dups []bool
	for {
		ev, dup, ok := s.Next()
		if !ok {
			break
		}
		evs = append(evs, ev)
		dups = append(dups, dup)
	}
	return s, evs, dups
}

func TestConfigValidate(t *testing.T) {
	good := Config{Rate: 10, Users: 5}
	if err := good.Validate(); err != nil {
		t.Fatal(err)
	}
	bad := []Config{
		{Rate: 0, Users: 5},
		{Rate: 10, Users: 0},
		{Rate: 10, Users: 5, DuplicatePct: 100},
		{Rate: 10, Users: 5, DuplicatePct: -1},
		{Rate: 10, Users: 5, Duration: -time.Second},
		{Rate: 10, Users: 5, Spike: Spike{Length: time.Second, Multiplier: 0}},
		{Rate: 10, Users: 5, Spike: Spike{Length: -time.Second, Multiplier: 2}},
	}
	for i, c := range bad {
		if err := c.Validate(); err == nil {
			t.Errorf("config %d should be invalid: %+v", i, c)
		}
	}
}

func TestEveryEventIsSchemaValid(t *testing.T) {
	_, evs, _ := run(t, Config{Rate: 300, Users: 25, Contents: 10, Duration: 3 * time.Second, DuplicatePct: 20,
		Spike: Spike{Multiplier: 3, Start: time.Second, Length: time.Second}})
	if len(evs) == 0 {
		t.Fatal("no events")
	}
	seen := map[events.Type]bool{}
	for _, ev := range evs {
		b, err := events.Marshal(ev)
		if err != nil {
			t.Fatal(err)
		}
		if err := events.Validate(b); err != nil {
			t.Fatalf("event failed schema: %v\n%s", err, b)
		}
		seen[ev.Type] = true
	}
	for _, typ := range events.Types {
		if !seen[typ] {
			t.Errorf("type %q never emitted", typ)
		}
	}
}

func TestSteadyRate(t *testing.T) {
	cfg := Config{Rate: 50, Users: 10, Duration: 4 * time.Second}
	_, evs, _ := run(t, cfg)
	if want := 200; len(evs) != want {
		t.Fatalf("emitted %d events, want %d", len(evs), want)
	}
	if got := cfg.ExpectedCount(); got != len(evs) {
		t.Fatalf("ExpectedCount = %d, emitted %d", got, len(evs))
	}
	// Timestamps are evenly spaced 20ms apart and never exceed the duration.
	for i, ev := range evs {
		want := start.Add(time.Duration(i) * 20 * time.Millisecond)
		if !ev.TS.Equal(want) {
			t.Fatalf("event %d ts = %v, want %v", i, ev.TS, want)
		}
	}
}

func TestFractionalRate(t *testing.T) {
	_, evs, _ := run(t, Config{Rate: 2.5, Users: 3, Duration: 10 * time.Second})
	if want := 25; len(evs) != want {
		t.Fatalf("emitted %d events, want %d", len(evs), want)
	}
}

func TestSpikeShape(t *testing.T) {
	cfg := Config{
		Rate: 100, Users: 50, Duration: 10 * time.Second,
		Spike: Spike{Multiplier: 5, Start: 3 * time.Second, Length: 2 * time.Second},
	}
	_, evs, _ := run(t, cfg)

	perSecond := make([]int, 10)
	for _, ev := range evs {
		perSecond[int(ev.TS.Sub(start)/time.Second)]++
	}
	for sec, n := range perSecond {
		want := 100
		if sec >= 3 && sec < 5 {
			want = 500
		}
		if n < want-1 || n > want+1 {
			t.Errorf("second %d: %d events, want about %d", sec, n, want)
		}
	}
	if want := 100*8 + 500*2; math.Abs(float64(len(evs)-want)) > 2 {
		t.Errorf("total %d, want about %d", len(evs), want)
	}
	if !cfg.Spike.Active(3*time.Second) || cfg.Spike.Active(5*time.Second) || cfg.Spike.Active(0) {
		t.Error("spike window boundaries are wrong")
	}
}

func TestSpikeBelowOne(t *testing.T) {
	// A multiplier below 1 is a dip, which is also a valid shape.
	_, evs, _ := run(t, Config{Rate: 100, Users: 5, Duration: 4 * time.Second,
		Spike: Spike{Multiplier: 0.5, Start: time.Second, Length: 2 * time.Second}})
	if want := 100*2 + 50*2; len(evs) != want {
		t.Fatalf("emitted %d events, want %d", len(evs), want)
	}
}

func TestDuplicatePercentage(t *testing.T) {
	for _, pct := range []float64{1, 15, 50} {
		cfg := Config{Rate: 1000, Users: 100, Duration: 5 * time.Second, DuplicatePct: pct}
		s, evs, dups := run(t, cfg)

		var nDup int
		fresh := map[string]events.Event{}
		for i, ev := range evs {
			if dups[i] {
				nDup++
				orig, ok := fresh[ev.EventID]
				if !ok {
					t.Fatalf("pct %v: duplicate %s has no earlier original", pct, ev.EventID)
				}
				if orig != ev {
					t.Fatalf("pct %v: duplicate differs from original:\n%+v\n%+v", pct, orig, ev)
				}
				continue
			}
			if _, exists := fresh[ev.EventID]; exists {
				t.Fatalf("pct %v: fresh event id %s reused", pct, ev.EventID)
			}
			fresh[ev.EventID] = ev
		}

		got := 100 * float64(nDup) / float64(len(evs))
		if math.Abs(got-pct) > 0.1 {
			t.Errorf("pct %v: duplicate share %.3f%% (%d of %d)", pct, got, nDup, len(evs))
		}
		st := s.Stats()
		if st.Total != len(evs) || st.Duplicates != nDup || st.Fresh != len(evs)-nDup {
			t.Errorf("pct %v: stats %+v disagree with stream (%d events, %d dups)", pct, st, len(evs), nDup)
		}
		// The share must never exceed pct at any prefix of the stream.
		running := 0
		for i := range evs {
			if dups[i] {
				running++
			}
			if float64(running)*100 > pct*float64(i+1)+1e-9 {
				t.Fatalf("pct %v: duplicate share exceeded target at event %d", pct, i)
			}
		}
	}
}

func TestNoDuplicatesByDefault(t *testing.T) {
	_, evs, dups := run(t, Config{Rate: 500, Users: 10, Duration: 2 * time.Second})
	ids := map[string]bool{}
	for i, ev := range evs {
		if dups[i] {
			t.Fatal("duplicate emitted with DuplicatePct 0")
		}
		if ids[ev.EventID] {
			t.Fatalf("event id %s repeated", ev.EventID)
		}
		ids[ev.EventID] = true
	}
}

func TestSessionsAreCoherent(t *testing.T) {
	_, evs, dups := run(t, Config{Rate: 200, Users: 4, Contents: 3, Duration: 20 * time.Second})
	type state struct {
		playing bool
		content string
		pos     int64
		started bool
	}
	users := map[string]*state{}
	for i, ev := range evs {
		if dups[i] {
			continue
		}
		st := users[ev.UserID]
		if st == nil {
			st = &state{}
			users[ev.UserID] = st
		}
		switch ev.Type {
		case events.Play:
			if st.playing {
				t.Fatalf("event %d: play while already playing", i)
			}
			st.playing = true
			if ev.ContentID != st.content {
				// New content starts from zero.
				if ev.PositionMS != 0 {
					t.Fatalf("event %d: new content %s started at %d", i, ev.ContentID, ev.PositionMS)
				}
				st.content = ev.ContentID
				st.pos = 0
			}
		case events.Heartbeat, events.Pause, events.Stop:
			if !st.playing {
				t.Fatalf("event %d: %s while not playing", i, ev.Type)
			}
			if ev.ContentID != st.content {
				t.Fatalf("event %d: %s names %s, session is %s", i, ev.Type, ev.ContentID, st.content)
			}
			if ev.PositionMS < st.pos {
				t.Fatalf("event %d: position went backwards %d -> %d", i, st.pos, ev.PositionMS)
			}
			st.pos = ev.PositionMS
			if ev.Type != events.Heartbeat {
				st.playing = false
			}
			if ev.Type == events.Stop {
				st.content = ""
			}
		default:
			t.Fatalf("event %d: unknown type %q", i, ev.Type)
		}
	}
	if len(users) != 4 {
		t.Fatalf("saw %d users, want 4", len(users))
	}
}

func TestDeterministicWithSeed(t *testing.T) {
	cfg := Config{Rate: 100, Users: 10, Duration: 2 * time.Second, DuplicatePct: 10, Seed: 42}
	_, a, _ := run(t, cfg)
	_, b, _ := run(t, cfg)
	if len(a) != len(b) {
		t.Fatalf("lengths differ: %d vs %d", len(a), len(b))
	}
	for i := range a {
		if a[i] != b[i] {
			t.Fatalf("event %d differs with same seed", i)
		}
	}
	_, c, _ := run(t, Config{Rate: 100, Users: 10, Duration: 2 * time.Second, DuplicatePct: 10, Seed: 43})
	if a[0].EventID == c[0].EventID {
		t.Fatal("different seeds produced the same first event id")
	}
}

func TestUnboundedRunKeepsGoing(t *testing.T) {
	s, err := New(Config{Rate: 10, Users: 1, Start: start, Seed: 1})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 10_000; i++ {
		if _, _, ok := s.Next(); !ok {
			t.Fatalf("unbounded run stopped at event %d", i)
		}
	}
}

func TestUUIDFormat(t *testing.T) {
	s, _ := New(Config{Rate: 1, Users: 1, Seed: 7})
	for i := 0; i < 100; i++ {
		id := s.uuid()
		if len(id) != 36 || id[14] != '4' || (id[19] != '8' && id[19] != '9' && id[19] != 'a' && id[19] != 'b') {
			t.Fatalf("bad uuid v4: %s", id)
		}
	}
}
