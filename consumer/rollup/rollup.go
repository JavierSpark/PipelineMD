// Package rollup turns playback events into per-user, per-minute aggregates.
//
// Watch time is credited from position advances: when a heartbeat, pause or
// stop arrives for the same content the user was last seen on, the position
// delta since that last event counts as time watched and is credited to the
// minute of the new event. A play never credits time (it only establishes a
// position), so a seek backwards or a new content starts a fresh interval.
// The per-user State carries that "last seen" position across batches.
package rollup

import (
	"sort"
	"time"

	"github.com/JavierSpark/PipelineMD/internal/events"
)

// MaxGapMS caps a single credited position advance. Larger jumps are
// treated as seeks, not watching.
const MaxGapMS int64 = 10 * 60 * 1000

// Key identifies one rollup row.
type Key struct {
	UserID string
	Minute time.Time // UTC, truncated to the minute
}

// Rollup is the aggregate for one Key, as a delta to add to the stored row.
type Rollup struct {
	Events      int
	Plays       int
	Pauses      int
	Heartbeats  int
	Stops       int
	WatchTimeMS int64
}

// State is the last known playback position of a user.
type State struct {
	ContentID  string
	PositionMS int64
	TS         time.Time
}

// MinuteOf returns the UTC minute bucket of ts.
func MinuteOf(ts time.Time) time.Time { return ts.UTC().Truncate(time.Minute) }

// Apply folds evs into rollup deltas, starting from states. It returns the
// deltas keyed by user and minute, and the updated state of every user that
// appeared in evs. states itself is not modified. Events are processed in
// timestamp order per user; evs is not modified.
func Apply(states map[string]State, evs []events.Event) (map[Key]*Rollup, map[string]State) {
	sorted := make([]events.Event, len(evs))
	copy(sorted, evs)
	sort.SliceStable(sorted, func(i, j int) bool {
		if sorted[i].UserID != sorted[j].UserID {
			return sorted[i].UserID < sorted[j].UserID
		}
		return sorted[i].TS.Before(sorted[j].TS)
	})

	out := make(map[Key]*Rollup)
	next := make(map[string]State)
	for _, ev := range sorted {
		k := Key{UserID: ev.UserID, Minute: MinuteOf(ev.TS)}
		r := out[k]
		if r == nil {
			r = &Rollup{}
			out[k] = r
		}
		r.Events++
		switch ev.Type {
		case events.Play:
			r.Plays++
		case events.Pause:
			r.Pauses++
		case events.Heartbeat:
			r.Heartbeats++
		case events.Stop:
			r.Stops++
		}

		st, known := next[ev.UserID]
		if !known {
			st, known = states[ev.UserID]
		}
		if known && ev.Type != events.Play && st.ContentID == ev.ContentID && ev.PositionMS > st.PositionMS {
			if delta := ev.PositionMS - st.PositionMS; delta <= MaxGapMS {
				r.WatchTimeMS += delta
			}
		}
		next[ev.UserID] = State{ContentID: ev.ContentID, PositionMS: ev.PositionMS, TS: ev.TS}
	}
	return out, next
}
