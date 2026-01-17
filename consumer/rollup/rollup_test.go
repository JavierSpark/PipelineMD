package rollup

import (
	"testing"
	"time"

	"github.com/JavierSpark/PipelineMD/generator/sim"
	"github.com/JavierSpark/PipelineMD/internal/events"
)

var t0 = time.Date(2026, 11, 16, 12, 0, 30, 0, time.UTC)

func ev(user, content string, typ events.Type, pos int64, offset time.Duration) events.Event {
	return events.Event{EventID: "id", UserID: user, ContentID: content, Type: typ, PositionMS: pos, TS: t0.Add(offset)}
}

func TestWatchTimeFollowsPositionAdvances(t *testing.T) {
	evs := []events.Event{
		ev("u1", "c1", events.Play, 0, 0),
		ev("u1", "c1", events.Heartbeat, 10_000, 10*time.Second),
		ev("u1", "c1", events.Heartbeat, 20_000, 20*time.Second),
		ev("u1", "c1", events.Pause, 25_000, 25*time.Second),
		ev("u1", "c1", events.Play, 25_000, 40*time.Second),      // resume: no credit
		ev("u1", "c1", events.Heartbeat, 30_000, 45*time.Second), // crosses into the next minute
		ev("u1", "c1", events.Stop, 32_000, 47*time.Second),
		ev("u1", "c2", events.Play, 0, 50*time.Second), // new content
		ev("u1", "c2", events.Heartbeat, 5_000, 55*time.Second),
	}
	out, next := Apply(nil, evs)

	m0 := out[Key{"u1", MinuteOf(t0)}]
	m1 := out[Key{"u1", MinuteOf(t0.Add(time.Minute))}]
	if m0 == nil || m1 == nil {
		t.Fatalf("expected two minute buckets, got %d", len(out))
	}
	// Minute 0: play, hb, hb, pause → 10s + 10s + 5s watched.
	if m0.Events != 4 || m0.Plays != 1 || m0.Heartbeats != 2 || m0.Pauses != 1 || m0.WatchTimeMS != 25_000 {
		t.Errorf("minute 0 = %+v", *m0)
	}
	// Minute 1: play(resume), hb(+5s), stop(+2s), play(c2), hb(+5s).
	if m1.Events != 5 || m1.Plays != 2 || m1.Heartbeats != 2 || m1.Stops != 1 || m1.WatchTimeMS != 12_000 {
		t.Errorf("minute 1 = %+v", *m1)
	}
	if st := next["u1"]; st.ContentID != "c2" || st.PositionMS != 5_000 {
		t.Errorf("final state = %+v", st)
	}
}

func TestStateCarriesAcrossBatches(t *testing.T) {
	first := []events.Event{ev("u1", "c1", events.Play, 0, 0), ev("u1", "c1", events.Heartbeat, 10_000, 10*time.Second)}
	out1, st1 := Apply(nil, first)
	second := []events.Event{ev("u1", "c1", events.Heartbeat, 20_000, 20*time.Second)}
	out2, st2 := Apply(st1, second)

	if got := out1[Key{"u1", MinuteOf(t0)}].WatchTimeMS; got != 10_000 {
		t.Errorf("batch 1 watch = %d", got)
	}
	if got := out2[Key{"u1", MinuteOf(t0)}].WatchTimeMS; got != 10_000 {
		t.Errorf("batch 2 watch = %d, want 10000 (credited from carried state)", got)
	}
	if st2["u1"].PositionMS != 20_000 {
		t.Errorf("state = %+v", st2["u1"])
	}
	// Without the carried state, the lone heartbeat credits nothing.
	out3, _ := Apply(nil, second)
	if got := out3[Key{"u1", MinuteOf(t0)}].WatchTimeMS; got != 0 {
		t.Errorf("no-state watch = %d, want 0", got)
	}
	if _, touched := st1["u2"]; touched {
		t.Error("state for unseen user should not exist")
	}
}

func TestSeeksAndGarbageAreNotCredited(t *testing.T) {
	evs := []events.Event{
		ev("u1", "c1", events.Play, 0, 0),
		ev("u1", "c1", events.Heartbeat, MaxGapMS+1, 10*time.Second), // too large a jump
		ev("u1", "c1", events.Heartbeat, 1_000, 20*time.Second),      // backwards
		ev("u1", "c1", events.Heartbeat, 1_000, 30*time.Second),      // no advance
		ev("u1", "c9", events.Heartbeat, 50_000, 40*time.Second),     // different content than state
	}
	out, _ := Apply(nil, evs)
	if got := out[Key{"u1", MinuteOf(t0)}].WatchTimeMS; got != 0 {
		t.Errorf("watch = %d, want 0", got)
	}
}

func TestUsersAreIndependentAndOrderDoesNotMatter(t *testing.T) {
	evs := []events.Event{
		ev("b", "c1", events.Heartbeat, 10_000, 10*time.Second),
		ev("a", "c1", events.Play, 0, 0),
		ev("b", "c1", events.Play, 0, 0),
		ev("a", "c1", events.Heartbeat, 7_000, 7*time.Second),
	}
	out, next := Apply(nil, evs)
	if out[Key{"a", MinuteOf(t0)}].WatchTimeMS != 7_000 || out[Key{"b", MinuteOf(t0)}].WatchTimeMS != 10_000 {
		t.Errorf("per-user watch: a=%d b=%d", out[Key{"a", MinuteOf(t0)}].WatchTimeMS, out[Key{"b", MinuteOf(t0)}].WatchTimeMS)
	}
	if len(next) != 2 {
		t.Errorf("states = %v", next)
	}
	if evs[0].UserID != "b" {
		t.Error("input slice was reordered")
	}
}

// The generator advances position by exactly the elapsed time while playing,
// so total watch time for a user must equal the sum of elapsed time between
// consecutive heartbeat/pause/stop events and their predecessor.
func TestGeneratedStreamWatchTimeMatchesElapsedPlaying(t *testing.T) {
	s, err := sim.New(sim.Config{Rate: 200, Users: 5, Contents: 3, Duration: 30 * time.Second, Seed: 3, Start: t0})
	if err != nil {
		t.Fatal(err)
	}
	var evs []events.Event
	for {
		ev, _, ok := s.Next()
		if !ok {
			break
		}
		evs = append(evs, ev)
	}
	// Split into batches of 97 to exercise carried state.
	states := map[string]State{}
	total := map[string]int64{}
	for i := 0; i < len(evs); i += 97 {
		end := min(i+97, len(evs))
		out, next := Apply(states, evs[i:end])
		for k, r := range out {
			total[k.UserID] += r.WatchTimeMS
		}
		for u, st := range next {
			states[u] = st
		}
	}
	// Independent computation straight from the stream.
	want := map[string]int64{}
	last := map[string]events.Event{}
	for _, ev := range evs {
		if prev, ok := last[ev.UserID]; ok && ev.Type != events.Play && prev.ContentID == ev.ContentID {
			want[ev.UserID] += ev.TS.Sub(prev.TS).Milliseconds()
		}
		last[ev.UserID] = ev
	}
	for u, w := range want {
		if total[u] != w {
			t.Errorf("user %s: watch %d, want %d", u, total[u], w)
		}
		if w == 0 {
			t.Errorf("user %s: generated stream credited no watch time", u)
		}
	}
}
