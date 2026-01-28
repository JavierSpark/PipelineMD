// Command consumer reads playback events from Kafka into Postgres and serves
// per-user statistics.
//
//	GET /stats/users/{id}?from=&to=  rollups for one user (RFC 3339 range,
//	                                 default: the last hour)
//	GET /healthz                     200 when Postgres and Kafka answer
//	GET /metrics                     Prometheus metrics
//	GET/PUT /admin/delay             {"delay_ms": n}: artificial pause before each
//	                                 batch write, for fault injection
//
// Configuration is by environment variable:
//
//	ADDR             listen address              (default :8081)
//	PG_URL           postgres://user:pass@host/db (default postgres://pipeline:pipeline@localhost:5432/pipeline)
//	PG_MAX_CONNS     connection pool size        (default 8)
//	KAFKA_BOOTSTRAP  comma-separated brokers     (default localhost:9092)
//	KAFKA_TOPIC      topic to consume            (default playback-events)
//	KAFKA_GROUP      consumer group              (default consumer)
//	BATCH_SIZE       max records per batch       (default 500)
//	FETCH_MIN_BYTES  broker waits for this much   (default 65536; 0 = reply at once)
//	FETCH_MAX_WAIT   ...or this long per fetch    (default 500ms)
//	PPROF            serve /debug/pprof/ on ADDR  (default false)
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"

	"github.com/JavierSpark/PipelineMD/consumer/consume"
	"github.com/JavierSpark/PipelineMD/consumer/server"
	"github.com/JavierSpark/PipelineMD/consumer/store"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	if err := run(log); err != nil && !errors.Is(err, context.Canceled) {
		log.Error("consumer exiting", "err", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	addr := envOr("ADDR", ":8081")
	pgURL := envOr("PG_URL", "postgres://pipeline:pipeline@localhost:5432/pipeline")
	maxConns, err := envInt("PG_MAX_CONNS", 8)
	if err != nil {
		return err
	}
	brokers := strings.Split(envOr("KAFKA_BOOTSTRAP", "localhost:9092"), ",")
	topic := envOr("KAFKA_TOPIC", "playback-events")
	group := envOr("KAFKA_GROUP", "consumer")
	batchSize, err := envInt("BATCH_SIZE", 500)
	if err != nil {
		return err
	}
	fetchMin, err := envInt("FETCH_MIN_BYTES", 64<<10)
	if err != nil {
		return err
	}
	if fetchMin < 0 || fetchMin > math.MaxInt32 {
		return fmt.Errorf("FETCH_MIN_BYTES: %d is outside 0..%d", fetchMin, math.MaxInt32)
	}
	fetchWait, err := envDuration("FETCH_MAX_WAIT", 500*time.Millisecond)
	if err != nil {
		return err
	}
	if fetchWait <= 0 {
		return fmt.Errorf("FETCH_MAX_WAIT: %s must be positive", fetchWait)
	}
	pprofOn, err := envBool("PPROF", false)
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	st, err := store.Open(ctx, pgURL, int32(maxConns), "consumer")
	if err != nil {
		return err
	}
	defer st.Close()
	if err := waitFor(ctx, "postgres", st.Ping, log); err != nil {
		return err
	}
	if err := st.Migrate(ctx); err != nil {
		return err
	}

	cl, err := consume.NewClient(consume.Options{
		Brokers: brokers, Topic: topic, Group: group, BatchSize: batchSize,
		FetchMinBytes: int32(fetchMin), FetchMaxWait: fetchWait,
	})
	if err != nil {
		return fmt.Errorf("kafka client: %w", err)
	}
	defer cl.Close()
	kafkaPing := func(ctx context.Context) error {
		if err := cl.Ping(ctx); err != nil {
			return fmt.Errorf("kafka: %w", err)
		}
		return nil
	}
	if err := waitFor(ctx, "kafka", kafkaPing, log); err != nil {
		return err
	}

	reg := prometheus.NewRegistry()
	reg.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
		server.NewPoolCollector(st.Pool()))
	m := server.NewMetrics(reg)
	delay := &consume.Delay{}
	handler := server.New(server.Config{Pprof: pprofOn, Admin: delay}, st, m, reg, map[string]server.Check{
		"postgres": st.Ping,
		"kafka":    kafkaPing,
	}, log)

	srv := &http.Server{
		Addr: addr, Handler: handler,
		ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 30 * time.Second,
		WriteTimeout: 30 * time.Second, IdleTimeout: 120 * time.Second,
	}
	errc := make(chan error, 2)
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errc <- err
		}
	}()
	loop := &consume.Loop{Client: cl, Store: st, Metrics: m, Log: log, BatchSize: batchSize, Delay: delay}
	go func() { errc <- loop.Run(ctx) }()
	log.Info("consumer running", "addr", addr, "topic", topic, "group", group, "batch_size", batchSize,
		"fetch_min_bytes", fetchMin, "fetch_max_wait", fetchWait.String(), "pg_max_conns", maxConns)

	var runErr error
	select {
	case runErr = <-errc:
		stop()
	case <-ctx.Done():
	}
	log.Info("shutting down")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
	if runErr != nil && !errors.Is(runErr, context.Canceled) {
		return runErr
	}
	return nil
}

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
