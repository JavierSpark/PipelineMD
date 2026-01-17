// Package store persists events and rollups in Postgres.
//
// InsertBatch is the only write path. It runs in one transaction: insert raw
// events with ON CONFLICT DO NOTHING, aggregate only the rows that were
// actually inserted, and upsert the rollups and per-user state. Because
// duplicates never reach the aggregation, a batch replayed after a crash
// leaves the rollups exactly as they would have been without the crash.
package store

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/JavierSpark/PipelineMD/consumer/rollup"
	"github.com/JavierSpark/PipelineMD/internal/events"
)

//go:embed schema.sql
var schemaSQL string

// Store wraps a pgx pool.
type Store struct {
	pool *pgxpool.Pool
}

// Open connects with a bounded pool and a fixed application_name, so the
// doctor can tell this client apart in pg_stat_activity.
func Open(ctx context.Context, url string, maxConns int32, appName string) (*Store, error) {
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, fmt.Errorf("PG_URL: %w", err)
	}
	if maxConns > 0 {
		cfg.MaxConns = maxConns
	}
	cfg.MinConns = 1
	if cfg.ConnConfig.RuntimeParams == nil {
		cfg.ConnConfig.RuntimeParams = map[string]string{}
	}
	if _, set := cfg.ConnConfig.RuntimeParams["application_name"]; !set && appName != "" {
		cfg.ConnConfig.RuntimeParams["application_name"] = appName
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("postgres pool: %w", err)
	}
	return &Store{pool: pool}, nil
}

// NewWithPool wraps an existing pool.
func NewWithPool(pool *pgxpool.Pool) *Store { return &Store{pool: pool} }

// Pool exposes the underlying pool, for metrics.
func (s *Store) Pool() *pgxpool.Pool { return s.pool }

// Close releases the pool.
func (s *Store) Close() { s.pool.Close() }

// Ping checks connectivity, for /healthz.
func (s *Store) Ping(ctx context.Context) error {
	if err := s.pool.Ping(ctx); err != nil {
		return fmt.Errorf("postgres: %w", err)
	}
	return nil
}

// Migrate applies schema.sql.
func (s *Store) Migrate(ctx context.Context) error {
	if _, err := s.pool.Exec(ctx, schemaSQL); err != nil {
		return fmt.Errorf("apply schema: %w", err)
	}
	return nil
}

// Result reports what InsertBatch did.
type Result struct {
	Inserted   int // new events written
	Duplicates int // events already present, or repeated within the batch
}

// InsertBatch writes evs and their rollups atomically.
func (s *Store) InsertBatch(ctx context.Context, evs []events.Event) (Result, error) {
	if len(evs) == 0 {
		return Result{}, nil
	}
	// Repeats inside the batch would make a multi-row insert ambiguous;
	// keep the first occurrence.
	unique := make([]events.Event, 0, len(evs))
	seen := make(map[string]struct{}, len(evs))
	for _, ev := range evs {
		if _, dup := seen[ev.EventID]; dup {
			continue
		}
		seen[ev.EventID] = struct{}{}
		unique = append(unique, ev)
	}
	res := Result{Duplicates: len(evs) - len(unique)}

	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return Result{}, fmt.Errorf("begin: %w", err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck // no-op after commit

	inserted, err := insertEvents(ctx, tx, unique)
	if err != nil {
		return Result{}, err
	}
	res.Inserted = len(inserted)
	res.Duplicates += len(unique) - len(inserted)

	if len(inserted) > 0 {
		states, err := loadStates(ctx, tx, inserted)
		if err != nil {
			return Result{}, err
		}
		rollups, next := rollup.Apply(states, inserted)
		if err := upsertRollups(ctx, tx, rollups); err != nil {
			return Result{}, err
		}
		if err := upsertStates(ctx, tx, next); err != nil {
			return Result{}, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return Result{}, fmt.Errorf("commit: %w", err)
	}
	return res, nil
}

// insertEvents writes evs in one statement and returns those actually
// inserted, in input order.
func insertEvents(ctx context.Context, tx pgx.Tx, evs []events.Event) ([]events.Event, error) {
	n := len(evs)
	ids := make([]string, n)
	users := make([]string, n)
	contents := make([]string, n)
	types := make([]string, n)
	positions := make([]int64, n)
	tss := make([]time.Time, n)
	byID := make(map[string]events.Event, n)
	for i, ev := range evs {
		ids[i], users[i], contents[i], types[i], positions[i], tss[i] =
			ev.EventID, ev.UserID, ev.ContentID, string(ev.Type), ev.PositionMS, ev.TS
		byID[strings.ToLower(ev.EventID)] = ev
	}
	rows, err := tx.Query(ctx, `
		INSERT INTO events (event_id, user_id, content_id, type, position_ms, ts)
		SELECT * FROM unnest($1::uuid[], $2::text[], $3::text[], $4::text[], $5::bigint[], $6::timestamptz[])
		ON CONFLICT (event_id) DO NOTHING
		RETURNING event_id::text`,
		ids, users, contents, types, positions, tss)
	if err != nil {
		return nil, fmt.Errorf("insert events: %w", err)
	}
	insertedIDs, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("insert events: %w", err)
	}
	keep := make(map[string]struct{}, len(insertedIDs))
	for _, id := range insertedIDs {
		keep[strings.ToLower(id)] = struct{}{}
	}
	out := make([]events.Event, 0, len(insertedIDs))
	for _, ev := range evs {
		if _, ok := keep[strings.ToLower(ev.EventID)]; ok {
			out = append(out, ev)
		}
	}
	return out, nil
}

func loadStates(ctx context.Context, tx pgx.Tx, evs []events.Event) (map[string]rollup.State, error) {
	userSet := make(map[string]struct{})
	for _, ev := range evs {
		userSet[ev.UserID] = struct{}{}
	}
	users := make([]string, 0, len(userSet))
	for u := range userSet {
		users = append(users, u)
	}
	rows, err := tx.Query(ctx, `
		SELECT user_id, content_id, position_ms, ts FROM user_state
		WHERE user_id = ANY($1) FOR UPDATE`, users)
	if err != nil {
		return nil, fmt.Errorf("load user state: %w", err)
	}
	defer rows.Close()
	states := make(map[string]rollup.State, len(users))
	for rows.Next() {
		var u string
		var st rollup.State
		if err := rows.Scan(&u, &st.ContentID, &st.PositionMS, &st.TS); err != nil {
			return nil, fmt.Errorf("scan user state: %w", err)
		}
		states[u] = st
	}
	return states, rows.Err()
}

func upsertRollups(ctx context.Context, tx pgx.Tx, rollups map[rollup.Key]*rollup.Rollup) error {
	n := len(rollups)
	minutes := make([]time.Time, 0, n)
	users := make([]string, 0, n)
	evs := make([]int32, 0, n)
	plays := make([]int32, 0, n)
	pauses := make([]int32, 0, n)
	hbs := make([]int32, 0, n)
	stops := make([]int32, 0, n)
	watch := make([]int64, 0, n)
	for k, r := range rollups {
		minutes = append(minutes, k.Minute)
		users = append(users, k.UserID)
		evs = append(evs, int32(r.Events))
		plays = append(plays, int32(r.Plays))
		pauses = append(pauses, int32(r.Pauses))
		hbs = append(hbs, int32(r.Heartbeats))
		stops = append(stops, int32(r.Stops))
		watch = append(watch, r.WatchTimeMS)
	}
	_, err := tx.Exec(ctx, `
		INSERT INTO user_minute_rollups (minute, user_id, events, plays, pauses, heartbeats, stops, watch_time_ms)
		SELECT * FROM unnest($1::timestamptz[], $2::text[], $3::int[], $4::int[], $5::int[], $6::int[], $7::int[], $8::bigint[])
		ON CONFLICT (minute, user_id) DO UPDATE SET
			events        = user_minute_rollups.events        + EXCLUDED.events,
			plays         = user_minute_rollups.plays         + EXCLUDED.plays,
			pauses        = user_minute_rollups.pauses        + EXCLUDED.pauses,
			heartbeats    = user_minute_rollups.heartbeats    + EXCLUDED.heartbeats,
			stops         = user_minute_rollups.stops         + EXCLUDED.stops,
			watch_time_ms = user_minute_rollups.watch_time_ms + EXCLUDED.watch_time_ms`,
		minutes, users, evs, plays, pauses, hbs, stops, watch)
	if err != nil {
		return fmt.Errorf("upsert rollups: %w", err)
	}
	return nil
}

func upsertStates(ctx context.Context, tx pgx.Tx, states map[string]rollup.State) error {
	n := len(states)
	users := make([]string, 0, n)
	contents := make([]string, 0, n)
	positions := make([]int64, 0, n)
	tss := make([]time.Time, 0, n)
	for u, st := range states {
		users = append(users, u)
		contents = append(contents, st.ContentID)
		positions = append(positions, st.PositionMS)
		tss = append(tss, st.TS)
	}
	_, err := tx.Exec(ctx, `
		INSERT INTO user_state (user_id, content_id, position_ms, ts)
		SELECT * FROM unnest($1::text[], $2::text[], $3::bigint[], $4::timestamptz[])
		ON CONFLICT (user_id) DO UPDATE SET
			content_id = EXCLUDED.content_id, position_ms = EXCLUDED.position_ms, ts = EXCLUDED.ts`,
		users, contents, positions, tss)
	if err != nil {
		return fmt.Errorf("upsert user state: %w", err)
	}
	return nil
}

// Minute is one rollup row as returned by UserStats.
type Minute struct {
	Minute      time.Time `json:"minute"`
	Events      int       `json:"events"`
	Plays       int       `json:"plays"`
	Pauses      int       `json:"pauses"`
	Heartbeats  int       `json:"heartbeats"`
	Stops       int       `json:"stops"`
	WatchTimeMS int64     `json:"watch_time_ms"`
}

// ErrBadRange is returned when from is not before to.
var ErrBadRange = errors.New("from must be before to")

// UserStats reads the rollup rows of one user in [from, to).
func (s *Store) UserStats(ctx context.Context, userID string, from, to time.Time) ([]Minute, error) {
	if !from.Before(to) {
		return nil, ErrBadRange
	}
	rows, err := s.pool.Query(ctx, `
		SELECT minute, events, plays, pauses, heartbeats, stops, watch_time_ms
		FROM user_minute_rollups
		WHERE user_id = $1 AND minute >= $2 AND minute < $3
		ORDER BY minute`, userID, from, to)
	if err != nil {
		return nil, fmt.Errorf("query rollups: %w", err)
	}
	out, err := pgx.CollectRows(rows, pgx.RowToStructByPos[Minute])
	if err != nil {
		return nil, fmt.Errorf("scan rollups: %w", err)
	}
	return out, nil
}
