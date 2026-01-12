// Package sim produces a deterministic stream of playback events.
//
// A Simulator models a population of users who play, pause, send heartbeats
// for, and stop pieces of content. Events are scheduled on a continuous
// timeline: the gap between consecutive events is 1/rate, where rate is the
// base rate or, inside the spike window, the base rate times the spike
// multiplier. Duplicates are interleaved so that, at any point in the stream,
// the share of duplicate events is as close as possible to the requested
// percentage without exceeding it.
//
// The simulator does not sleep or look at the wall clock; callers decide how
// to pace emission (see the generator main package).
package sim

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/JavierSpark/PipelineMD/internal/events"
)

// Spike describes a temporary rate increase.
type Spike struct {
	// Multiplier applied to the base rate while the spike is active. 1 means
	// no spike.
	Multiplier float64
	// Start is the offset from the beginning of the run at which the spike
	// begins.
	Start time.Duration
	// Length is how long the spike lasts. 0 means no spike.
	Length time.Duration
}

// Active reports whether the spike is in effect at the given offset.
func (s Spike) Active(offset time.Duration) bool {
	return s.Length > 0 && s.Multiplier != 1 && offset >= s.Start && offset < s.Start+s.Length
}

// Config controls a Simulator.
type Config struct {
	// Rate is the base number of events per second. Must be > 0.
	Rate float64
	// Users is the number of distinct users. Must be > 0.
	Users int
	// Contents is the number of distinct content IDs. Defaults to 100.
	Contents int
	// Duration is how long the run lasts in simulated time. 0 means unbounded.
	Duration time.Duration
	// DuplicatePct is the share of emitted events that are exact re-emissions
	// of an earlier event, in percent (0 to 99).
	DuplicatePct float64
	// Spike is an optional rate spike.
	Spike Spike
	// Start is the timestamp of offset zero. Defaults to time.Now().
	Start time.Time
	// Seed makes the run reproducible. 0 picks a seed from the clock.
	Seed uint64
}

// Validate reports the first configuration problem found.
func (c Config) Validate() error {
	switch {
	case c.Rate <= 0:
		return errors.New("rate must be greater than zero")
	case c.Users <= 0:
		return errors.New("users must be greater than zero")
	case c.Contents < 0:
		return errors.New("contents must not be negative")
	case c.Duration < 0:
		return errors.New("duration must not be negative")
	case c.DuplicatePct < 0 || c.DuplicatePct >= 100:
		return errors.New("duplicate percentage must be in [0, 100)")
	case c.Spike.Length < 0 || c.Spike.Start < 0:
		return errors.New("spike start and length must not be negative")
	case c.Spike.Length > 0 && c.Spike.Multiplier <= 0:
		return errors.New("spike multiplier must be greater than zero")
	}
	return nil
}

// RateAt returns the events-per-second rate in effect at the given offset.
func (c Config) RateAt(offset time.Duration) float64 {
	if c.Spike.Active(offset) {
		return c.Rate * c.Spike.Multiplier
	}
	return c.Rate
}

// ExpectedCount returns the number of events a run of this configuration
// emits, including duplicates. It is 0 for an unbounded run.
func (c Config) ExpectedCount() int {
	if c.Duration == 0 {
		return 0
	}
	n := 0
	for off := time.Duration(0); off < c.Duration; {
		n++
		off += gap(c.RateAt(off))
	}
	return n
}

func gap(rate float64) time.Duration {
	g := time.Duration(float64(time.Second) / rate)
	if g < 1 {
		g = 1
	}
	return g
}

// Stats counts what a Simulator has emitted so far.
type Stats struct {
	Total      int
	Fresh      int
	Duplicates int
}

type user struct {
	id       string
	content  string
	position int64
	playing  bool
	lastTS   time.Time
}

// recentSize bounds how far back a duplicate can reach.
const recentSize = 1024

// Simulator generates events. It is not safe for concurrent use.
type Simulator struct {
	cfg    Config
	rng    *rand.Rand
	users  []user
	offset time.Duration
	stats  Stats
	recent []events.Event
	next   int // next write index into recent
}

// New returns a Simulator for cfg, or an error if cfg is invalid.
func New(cfg Config) (*Simulator, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if cfg.Contents == 0 {
		cfg.Contents = 100
	}
	if cfg.Start.IsZero() {
		cfg.Start = time.Now()
	}
	if cfg.Seed == 0 {
		cfg.Seed = uint64(time.Now().UnixNano())
	}
	s := &Simulator{
		cfg:    cfg,
		rng:    rand.New(rand.NewPCG(cfg.Seed, cfg.Seed^0x9e3779b97f4a7c15)),
		users:  make([]user, cfg.Users),
		recent: make([]events.Event, 0, recentSize),
	}
	for i := range s.users {
		s.users[i].id = fmt.Sprintf("user-%06d", i+1)
	}
	return s, nil
}

// Config returns the effective configuration, with defaults and the chosen
// seed filled in.
func (s *Simulator) Config() Config { return s.cfg }

// Stats returns emission counts so far.
func (s *Simulator) Stats() Stats { return s.stats }

// Next returns the next event in the stream and whether it is a duplicate of
// an earlier event. ok is false once the run's duration has elapsed.
func (s *Simulator) Next() (ev events.Event, dup bool, ok bool) {
	if s.cfg.Duration > 0 && s.offset >= s.cfg.Duration {
		return events.Event{}, false, false
	}
	ts := s.cfg.Start.Add(s.offset)
	s.offset += gap(s.cfg.RateAt(s.offset))

	if s.wantDuplicate() {
		ev = s.recent[s.rng.IntN(len(s.recent))]
		s.stats.Total++
		s.stats.Duplicates++
		return ev, true, true
	}

	ev = s.fresh(ts)
	s.remember(ev)
	s.stats.Total++
	s.stats.Fresh++
	return ev, false, true
}

// wantDuplicate decides whether emitting a duplicate now keeps the duplicate
// share at or below the configured percentage.
func (s *Simulator) wantDuplicate() bool {
	if s.cfg.DuplicatePct == 0 || len(s.recent) == 0 {
		return false
	}
	afterTotal := float64(s.stats.Total + 1)
	afterDups := float64(s.stats.Duplicates + 1)
	return afterDups*100 <= s.cfg.DuplicatePct*afterTotal
}

func (s *Simulator) remember(ev events.Event) {
	if len(s.recent) < recentSize {
		s.recent = append(s.recent, ev)
		return
	}
	s.recent[s.next] = ev
	s.next = (s.next + 1) % recentSize
}

// fresh advances one user's session state machine and returns the event that
// transition produces.
func (s *Simulator) fresh(ts time.Time) events.Event {
	u := &s.users[s.rng.IntN(len(s.users))]
	var typ events.Type
	if !u.playing {
		if u.content == "" {
			u.content = fmt.Sprintf("content-%05d", s.rng.IntN(s.cfg.Contents)+1)
			u.position = 0
		}
		u.playing = true
		typ = events.Play
	} else {
		u.position += max(ts.Sub(u.lastTS).Milliseconds(), 0)
		switch r := s.rng.Float64(); {
		case r < 0.80:
			typ = events.Heartbeat
		case r < 0.92:
			typ = events.Pause
			u.playing = false
		default:
			typ = events.Stop
			u.playing = false
		}
	}
	u.lastTS = ts
	ev := events.Event{
		EventID:    s.uuid(),
		UserID:     u.id,
		ContentID:  u.content,
		Type:       typ,
		PositionMS: u.position,
		TS:         ts,
	}
	if typ == events.Stop {
		u.content = "" // the next play picks new content from position 0
	}
	return ev
}

// uuid returns a random RFC 4122 version 4 UUID drawn from the seeded RNG.
func (s *Simulator) uuid() string {
	var b [16]byte
	hi, lo := s.rng.Uint64(), s.rng.Uint64()
	for i := 0; i < 8; i++ {
		b[i] = byte(hi >> (8 * i))
		b[8+i] = byte(lo >> (8 * i))
	}
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}
