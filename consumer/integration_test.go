//go:build integration

package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/JavierSpark/PipelineMD/consumer/consume"
	"github.com/JavierSpark/PipelineMD/consumer/server"
	"github.com/JavierSpark/PipelineMD/consumer/store"
	"github.com/JavierSpark/PipelineMD/generator/sim"
	"github.com/JavierSpark/PipelineMD/internal/events"
)

// TestCountsSurviveDuplicatesAndRestart produces a generated stream with 20%
// duplicates straight into a topic, runs the consume loop until it "crashes"
// after a database write but before the offset commit, restarts it, and then
// checks that Postgres holds exactly the fresh events with exact rollups.
//
//	make up && go test -tags integration -count=1 ./consumer/
func TestCountsSurviveDuplicatesAndRestart(t *testing.T) {
	brokers := []string{envOr("KAFKA_BOOTSTRAP", "localhost:9092")}
	pgURL := envOr("PG_URL", "postgres://pipeline:pipeline@localhost:5432/pipeline")
	runID := time.Now().UnixNano()
	topic := fmt.Sprintf("playback-events-it-%d", runID)
	group := fmt.Sprintf("consumer-it-%d", runID)
	userPrefix := fmt.Sprintf("it-%d-", runID)
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	st, err := store.Open(ctx, pgURL, 4, "consumer-it")
	if err != nil {
		t.Fatal(err)
	}
	// Cleanups run last-registered first, so register Close before the
	// row cleanup that needs the pool.
	t.Cleanup(st.Close)
	if err := st.Ping(ctx); err != nil {
		t.Fatalf("postgres not reachable (run make up): %v", err)
	}
	if err := st.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		c, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		like := userPrefix + "%"
		for _, table := range []string{"events", "user_minute_rollups", "user_state"} {
			if _, err := st.Pool().Exec(c, `DELETE FROM `+table+` WHERE user_id LIKE $1`, like); err != nil {
				t.Errorf("cleanup %s: %v", table, err)
			}
		}
		if cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...)); err == nil {
			adm := kadm.NewClient(cl)
			adm.DeleteGroups(c, group)
			adm.DeleteTopics(c, topic)
			cl.Close()
		}
	})

	// Produce the stream. User IDs get a per-run prefix so rows are isolated
	// from whatever else is in the shared database.
	s, err := sim.New(sim.Config{Rate: 1000, Users: 40, Contents: 5, Duration: 5 * time.Second, DuplicatePct: 20, Seed: 17,
		Start: time.Date(2026, 11, 16, 12, 0, 0, 0, time.UTC)})
	if err != nil {
		t.Fatal(err)
	}
	producer, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.DefaultProduceTopic(topic), kgo.AllowAutoTopicCreation())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := kadm.NewClient(producer).CreateTopic(ctx, 3, 1, nil, topic); err != nil {
		t.Fatal(err)
	}
	var fresh []events.Event
	typeCount := map[events.Type]int{}
	var records []*kgo.Record
	var sent int
	for {
		ev, dup, ok := s.Next()
		if !ok {
			break
		}
		ev.UserID = userPrefix + ev.UserID
		if !dup {
			fresh = append(fresh, ev)
			typeCount[ev.Type]++
		}
		b, _ := events.Marshal(ev)
		records = append(records, &kgo.Record{Key: []byte(ev.UserID), Value: b})
		sent++
		if len(records) == 500 {
			if err := producer.ProduceSync(ctx, records...).FirstErr(); err != nil {
				t.Fatal(err)
			}
			records = records[:0]
		}
	}
	if err := producer.ProduceSync(ctx, records...).FirstErr(); err != nil {
		t.Fatal(err)
	}
	producer.Close()
	dups := sent - len(fresh)
	t.Logf("produced %d records: %d fresh, %d duplicates", sent, len(fresh), dups)

	// Expected watch time per user, computed independently of the rollup
	// package: the generator advances position by exactly the elapsed time.
	wantWatch := map[string]int64{}
	last := map[string]events.Event{}
	for _, ev := range fresh { // fresh is in emission (timestamp) order
		if prev, ok := last[ev.UserID]; ok && ev.Type != events.Play && prev.ContentID == ev.ContentID {
			wantWatch[ev.UserID] += ev.TS.Sub(prev.TS).Milliseconds()
		}
		last[ev.UserID] = ev
	}

	reg := prometheus.NewRegistry()
	m := server.NewMetrics(reg)
	countRows := func() int {
		var n int
		if err := st.Pool().QueryRow(ctx, `SELECT count(*) FROM events WHERE user_id LIKE $1`, userPrefix+"%").Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}

	// Run 1: crash after the fifth successful write, before its offsets are
	// committed, so that batch is replayed by run 2.
	cl1, err := consume.NewClient(consume.Options{Brokers: brokers, Topic: topic, Group: group, ClientID: "consumer-it-1"})
	if err != nil {
		t.Fatal(err)
	}
	ctx1, cancel1 := context.WithCancel(ctx)
	writes := 0
	var lastBatch store.Result
	loop1 := &consume.Loop{Client: cl1, Store: st, Metrics: m, Log: log, BatchSize: 200,
		AfterWrite: func(res store.Result) {
			writes++
			lastBatch = res
			if writes == 5 {
				cancel1() // the commit that follows fails: ctx is cancelled
			}
		}}
	err = loop1.Run(ctx1)
	cancel1()
	cl1.Close()
	if err != context.Canceled {
		t.Fatalf("run 1 ended with %v", err)
	}
	afterCrash := countRows()
	t.Logf("run 1: %d writes, crashed with %d rows in postgres (last batch inserted %d)", writes, afterCrash, lastBatch.Inserted)
	if afterCrash == 0 || afterCrash >= len(fresh) {
		t.Fatalf("crash should happen mid-run, but %d of %d rows were present", afterCrash, len(fresh))
	}
	insertedBeforeCrash := testutil.ToFloat64(m.Inserted)

	// Run 2: same group, fresh client; must replay the uncommitted batch and
	// finish the stream.
	cl2, err := consume.NewClient(consume.Options{Brokers: brokers, Topic: topic, Group: group, ClientID: "consumer-it-2"})
	if err != nil {
		t.Fatal(err)
	}
	ctx2, cancel2 := context.WithCancel(ctx)
	done := make(chan error, 1)
	loop2 := &consume.Loop{Client: cl2, Store: st, Metrics: m, Log: log, BatchSize: 200}
	go func() { done <- loop2.Run(ctx2) }()
	deadline := time.Now().Add(90 * time.Second)
	for countRows() < len(fresh) && time.Now().Before(deadline) {
		time.Sleep(300 * time.Millisecond)
	}
	time.Sleep(2 * time.Second) // let any stragglers (which would be extra rows) arrive
	cancel2()
	<-done
	cl2.Close()

	// Counts in Postgres equal events sent minus duplicates.
	if got := countRows(); got != len(fresh) {
		t.Fatalf("postgres has %d events, want %d (sent %d, duplicates %d)", got, len(fresh), sent, dups)
	}
	consumed := testutil.ToFloat64(m.Records)
	inserted := testutil.ToFloat64(m.Inserted)
	dupMetric := testutil.ToFloat64(m.Duplicates)
	t.Logf("metrics: records=%v inserted=%v duplicates=%v (inserted before crash %v)", consumed, inserted, dupMetric, insertedBeforeCrash)
	if int(inserted) != len(fresh) {
		t.Fatalf("inserted metric %v, want %d", inserted, len(fresh))
	}
	if int(consumed-inserted) != int(dupMetric) {
		t.Fatalf("duplicates metric %v, want consumed-inserted = %v", dupMetric, consumed-inserted)
	}
	if int(dupMetric) < dups+lastBatch.Inserted {
		t.Fatalf("duplicates metric %v should cover the %d stream duplicates plus the %d replayed events", dupMetric, dups, lastBatch.Inserted)
	}

	// Rollups: exact per-type counts and watch time, no inflation from replay.
	rows, err := st.Pool().Query(ctx, `
		SELECT user_id, sum(events), sum(plays), sum(pauses), sum(heartbeats), sum(stops), sum(watch_time_ms)
		FROM user_minute_rollups WHERE user_id LIKE $1 GROUP BY user_id`, userPrefix+"%")
	if err != nil {
		t.Fatal(err)
	}
	var totalEvents, totalPlays, totalPauses, totalHB, totalStops int64
	users := 0
	for rows.Next() {
		var u string
		var ev, pl, pa, hb, stp, watch int64
		if err := rows.Scan(&u, &ev, &pl, &pa, &hb, &stp, &watch); err != nil {
			t.Fatal(err)
		}
		users++
		totalEvents += ev
		totalPlays += pl
		totalPauses += pa
		totalHB += hb
		totalStops += stp
		if watch != wantWatch[u] {
			t.Errorf("user %s: watch_time_ms %d, want %d", u, watch, wantWatch[u])
		}
	}
	rows.Close()
	if users != 40 {
		t.Errorf("rollups cover %d users, want 40", users)
	}
	if int(totalEvents) != len(fresh) || int(totalPlays) != typeCount[events.Play] || int(totalPauses) != typeCount[events.Pause] ||
		int(totalHB) != typeCount[events.Heartbeat] || int(totalStops) != typeCount[events.Stop] {
		t.Fatalf("rollup totals events=%d plays=%d pauses=%d heartbeats=%d stops=%d, want %d %v",
			totalEvents, totalPlays, totalPauses, totalHB, totalStops, len(fresh), typeCount)
	}

	// Read path: UserStats for one user agrees with the stream.
	u := fresh[0].UserID
	wantEvents := 0
	for _, ev := range fresh {
		if ev.UserID == u {
			wantEvents++
		}
	}
	minutes, err := st.UserStats(ctx, u, time.Date(2026, 11, 16, 11, 0, 0, 0, time.UTC), time.Date(2026, 11, 16, 13, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	gotEvents := 0
	var gotWatch int64
	for _, mi := range minutes {
		gotEvents += mi.Events
		gotWatch += mi.WatchTimeMS
	}
	if gotEvents != wantEvents || gotWatch != wantWatch[u] {
		t.Fatalf("UserStats(%s): events %d watch %d, want %d %d", u, gotEvents, gotWatch, wantEvents, wantWatch[u])
	}
}
