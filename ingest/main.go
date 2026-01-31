// Command ingest serves the playback event ingest API.
//
//	POST /events   one event object or an array of them; 202 with
//	               {"accepted": n, "duplicates": d}
//	GET  /healthz  200 when Redis and Kafka answer, 503 otherwise
//	GET  /metrics  Prometheus metrics
//
// Configuration is by environment variable:
//
//	ADDR             listen address            (default :8080)
//	REDIS_URL        redis://host:port/db      (default redis://localhost:6379/0)
//	KAFKA_BOOTSTRAP  comma-separated brokers   (default localhost:9092)
//	KAFKA_TOPIC      destination topic         (default playback-events)
//	KAFKA_PARTITIONS partitions if the topic has to be created (default 6)
//	DEDUP_TTL        how long an event_id is remembered (default 24h)
//	MAX_BATCH        events per request        (default 1000)
//	MAX_BODY_BYTES   request body limit        (default 8388608)
//	REQUEST_TIMEOUT  dedup plus publish budget (default 10s)
//	PRODUCER_LINGER  producer batch wait        (default 0s; adds to every POST)
//	PPROF            serve /debug/pprof/ on ADDR (default false)
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/redis/go-redis/v9"

	"github.com/JavierSpark/PipelineMD/ingest/dedup"
	"github.com/JavierSpark/PipelineMD/ingest/publish"
	"github.com/JavierSpark/PipelineMD/ingest/server"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	if err := run(log); err != nil {
		log.Error("ingest exiting", "err", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	addr := envOr("ADDR", ":8080")
	redisURL := envOr("REDIS_URL", "redis://localhost:6379/0")
	brokers := strings.Split(envOr("KAFKA_BOOTSTRAP", "localhost:9092"), ",")
	topic := envOr("KAFKA_TOPIC", "playback-events")
	partitions, err := envInt("KAFKA_PARTITIONS", 6)
	if err != nil {
		return err
	}
	ttl, err := envDuration("DEDUP_TTL", 24*time.Hour)
	if err != nil {
		return err
	}
	maxBatch, err := envInt("MAX_BATCH", 1000)
	if err != nil {
		return err
	}
	maxBody, err := envInt("MAX_BODY_BYTES", 8<<20)
	if err != nil {
		return err
	}
	timeout, err := envDuration("REQUEST_TIMEOUT", 10*time.Second)
	if err != nil {
		return err
	}
	linger, err := envDuration("PRODUCER_LINGER", 0)
	if err != nil {
		return err
	}
	pprofOn, err := envBool("PPROF", false)
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	opts, err := redis.ParseURL(redisURL)
	if err != nil {
		return fmt.Errorf("REDIS_URL: %w", err)
	}
	if opts.ClientName == "" {
		// Shows up in CLIENT LIST, so the doctor can tell ingest from unknown clients.
		opts.ClientName = "ingest"
	}
	rdb := redis.NewClient(opts)
	defer rdb.Close()
	deduper := dedup.New(rdb, ttl, "")
	if err := waitFor(ctx, "redis", deduper.Ping, log); err != nil {
		return err
	}

	startCtx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	producer, err := publish.New(startCtx, publish.Options{
		Brokers: brokers, Topic: topic, Partitions: int32(partitions), Linger: linger,
	})
	if err != nil {
		return err
	}
	defer producer.Close()

	reg := prometheus.NewRegistry()
	reg.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	handler := server.New(server.Config{
		MaxBatch: maxBatch, MaxBodyBytes: int64(maxBody), Timeout: timeout, Pprof: pprofOn,
	}, deduper, producer, reg, map[string]server.Check{
		"redis": deduper.Ping,
		"kafka": producer.Ping,
	}, log)

	srv := &http.Server{
		Addr:              addr,
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       120 * time.Second,
	}
	errc := make(chan error, 1)
	go func() { errc <- srv.ListenAndServe() }()
	log.Info("ingest listening", "addr", addr, "topic", topic, "brokers", brokers, "dedup_ttl", ttl.String())

	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
	}
	log.Info("shutting down")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

// waitFor retries a dependency check until it passes or ctx ends.
func waitFor(ctx context.Context, name string, check server.Check, log *slog.Logger) error {
	deadline := time.Now().Add(60 * time.Second)
	for {
		cctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		err := check(cctx)
		cancel()
		if err == nil {
			return nil
		}
		if time.Now().After(deadline) || ctx.Err() != nil {
			return fmt.Errorf("%s not reachable: %w", name, err)
		}
		log.Warn("waiting for dependency", "name", name, "err", err)
		time.Sleep(time.Second)
	}
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func envInt(key string, def int) (int, error) {
	v := os.Getenv(key)
	if v == "" {
		return def, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", key, err)
	}
	return n, nil
}

func envDuration(key string, def time.Duration) (time.Duration, error) {
	v := os.Getenv(key)
	if v == "" {
		return def, nil
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", key, err)
	}
	return d, nil
}

func envBool(key string, def bool) (bool, error) {
	v := os.Getenv(key)
	if v == "" {
		return def, nil
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		return false, fmt.Errorf("%s: %w", key, err)
	}
	return b, nil
}
