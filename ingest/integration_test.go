//go:build integration

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/JavierSpark/PipelineMD/generator/sim"
	"github.com/JavierSpark/PipelineMD/ingest/dedup"
	"github.com/JavierSpark/PipelineMD/ingest/publish"
	"github.com/JavierSpark/PipelineMD/ingest/server"
	"github.com/JavierSpark/PipelineMD/internal/events"
)

// TestGeneratedEventsReachTopicWithoutDuplicates runs the ingest handler
// in-process against the real Redis and Kafka from docker compose, pushes a
// generated stream with 20% duplicates through it, and checks that exactly
// the fresh events, and only those, land in the topic.
//
//	make up && go test -tags integration -count=1 ./ingest/
func TestGeneratedEventsReachTopicWithoutDuplicates(t *testing.T) {
	brokers := []string{envOr("KAFKA_BOOTSTRAP", "localhost:9092")}
	redisURL := envOr("REDIS_URL", "redis://localhost:6379/0")
	runID := time.Now().UnixNano()
	topic := fmt.Sprintf("playback-events-it-%d", runID)
	prefix := fmt.Sprintf("dedup-it-%d:", runID)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	opts, err := redis.ParseURL(redisURL)
	if err != nil {
		t.Fatal(err)
	}
	rdb := redis.NewClient(opts)
	t.Cleanup(func() { rdb.Close() }) // registered first, so it runs after the key cleanup below
	deduper := dedup.New(rdb, time.Hour, prefix)
	if err := deduper.Ping(ctx); err != nil {
		t.Fatalf("redis not reachable (run make up): %v", err)
	}
	t.Cleanup(func() {
		c, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		iter := rdb.Scan(c, 0, prefix+"*", 1000).Iterator()
		var keys []string
		for iter.Next(c) {
			keys = append(keys, iter.Val())
		}
		if err := iter.Err(); err != nil {
			t.Errorf("cleanup scan: %v", err)
		}
		if len(keys) > 0 {
			if err := rdb.Del(c, keys...).Err(); err != nil {
				t.Errorf("cleanup del: %v", err)
			}
		}
	})

	producer, err := publish.New(ctx, publish.Options{Brokers: brokers, Topic: topic, Partitions: 3, ClientID: "ingest-it"})
	if err != nil {
		t.Fatalf("kafka not reachable (run make up): %v", err)
	}
	defer producer.Close()
	t.Cleanup(func() {
		cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
		if err == nil {
			kadm.NewClient(cl).DeleteTopics(context.Background(), topic)
			cl.Close()
		}
	})

	reg := prometheus.NewRegistry()
	h := server.New(server.Config{}, deduper, producer, reg, map[string]server.Check{
		"redis": deduper.Ping, "kafka": producer.Ping,
	}, slog.New(slog.NewTextHandler(os.Stderr, nil)))
	srv := httptest.NewServer(h)
	defer srv.Close()

	resp, err := http.Get(srv.URL + "/healthz")
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("healthz: %v %v", err, resp)
	}
	resp.Body.Close()

	// Generate 5 s at 1000/s with 20% duplicates: 5000 events, 4000 fresh.
	const dupPct = 20
	s, err := sim.New(sim.Config{Rate: 1000, Users: 50, Duration: 5 * time.Second, DuplicatePct: dupPct, Seed: 11,
		Start: time.Date(2026, 11, 16, 12, 0, 0, 0, time.UTC)})
	if err != nil {
		t.Fatal(err)
	}
	freshIDs := map[string]string{} // event_id -> user_id
	var batch []events.Event
	var accepted, duplicates, sent int
	flush := func() {
		if len(batch) == 0 {
			return
		}
		body, _ := json.Marshal(batch)
		resp, err := http.Post(srv.URL+"/events", "application/json", bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		var r server.Response
		if err := json.NewDecoder(resp.Body).Decode(&r); err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusAccepted {
			t.Fatalf("POST /events: %d", resp.StatusCode)
		}
		accepted += r.Accepted
		duplicates += r.Duplicates
		batch = batch[:0]
	}
	for {
		ev, dup, ok := s.Next()
		if !ok {
			break
		}
		if !dup {
			freshIDs[ev.EventID] = ev.UserID
		}
		sent++
		batch = append(batch, ev)
		if len(batch) == 100 {
			flush()
		}
	}
	flush()
	st := s.Stats()
	t.Logf("sent=%d fresh=%d dup=%d accepted=%d duplicates=%d", sent, st.Fresh, st.Duplicates, accepted, duplicates)
	if accepted != st.Fresh || duplicates != st.Duplicates {
		t.Fatalf("ingest accepted %d / dropped %d, generator sent %d fresh / %d duplicates",
			accepted, duplicates, st.Fresh, st.Duplicates)
	}

	// Read the whole topic back.
	consumer, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()

	got := map[string]int{}
	var badKey, invalid int
	deadline := time.Now().Add(30 * time.Second)
	quietUntil := time.Time{}
	for time.Now().Before(deadline) {
		pctx, pcancel := context.WithTimeout(ctx, 2*time.Second)
		fetches := consumer.PollFetches(pctx)
		pcancel()
		if errs := fetches.Errors(); len(errs) > 0 && !isTimeout(errs) {
			t.Fatalf("fetch errors: %v", errs)
		}
		n := 0
		fetches.EachRecord(func(r *kgo.Record) {
			n++
			ev, err := events.Parse(r.Value)
			if err != nil {
				invalid++
				return
			}
			if string(r.Key) != ev.UserID {
				badKey++
			}
			got[ev.EventID]++
		})
		if len(got) >= len(freshIDs) {
			// Keep polling briefly to be sure nothing extra arrives.
			if quietUntil.IsZero() {
				quietUntil = time.Now().Add(3 * time.Second)
			} else if n == 0 && time.Now().After(quietUntil) {
				break
			}
		}
	}

	var repeated int
	for _, c := range got {
		if c > 1 {
			repeated++
		}
	}
	t.Logf("topic has %d distinct events, %d repeated, %d invalid, %d bad keys", len(got), repeated, invalid, badKey)
	if invalid != 0 || badKey != 0 || repeated != 0 {
		t.Fatalf("topic contents wrong: invalid=%d badKey=%d repeated=%d", invalid, badKey, repeated)
	}
	if len(got) != len(freshIDs) {
		t.Fatalf("topic has %d events, want %d (sent %d including %d duplicates)", len(got), len(freshIDs), sent, st.Duplicates)
	}
	for id := range freshIDs {
		if got[id] != 1 {
			t.Fatalf("fresh event %s missing from topic", id)
		}
	}
}

func isTimeout(errs []kgo.FetchError) bool {
	for _, e := range errs {
		if e.Err != context.DeadlineExceeded {
			return false
		}
	}
	return true
}
