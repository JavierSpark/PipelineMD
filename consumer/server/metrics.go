package server

import (
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
)

// Metrics holds the consumer's Prometheus series. The consume loop and the
// HTTP server share one instance so everything is served from /metrics.
type Metrics struct {
	// consume loop
	Batches        prometheus.Counter
	BatchSize      prometheus.Histogram
	BatchDuration  prometheus.Histogram
	Records        prometheus.Counter
	Inserted       prometheus.Counter
	Duplicates     prometheus.Counter
	InvalidRecords prometheus.Counter
	DBErrors       prometheus.Counter
	CommitErrors   prometheus.Counter
	BatchDelay     prometheus.Gauge // artificial per-batch delay set via /admin/delay
	// read path
	ReqDuration   *prometheus.HistogramVec
	StatsDuration prometheus.Histogram
	StatsRows     prometheus.Histogram
}

// NewMetrics registers the consumer metrics on reg.
func NewMetrics(reg prometheus.Registerer) *Metrics {
	m := &Metrics{
		Batches: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "consumer_batches_total", Help: "Batches written to Postgres."}),
		BatchDelay: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "consumer_batch_delay_seconds", Help: "Artificial delay added before each batch write (fault injection via PUT /admin/delay)."}),
		BatchSize: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "consumer_batch_size", Help: "Records per batch.",
			Buckets: prometheus.ExponentialBuckets(1, 2, 12)}),
		BatchDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "consumer_batch_duration_seconds", Help: "Time to write one batch to Postgres.",
			Buckets: prometheus.ExponentialBucketsRange(0.001, 30, 20)}),
		Records: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "consumer_records_total", Help: "Kafka records consumed."}),
		Inserted: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "consumer_events_inserted_total", Help: "Events newly inserted into Postgres."}),
		Duplicates: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "consumer_duplicates_total", Help: "Events that reached the consumer but were already in Postgres (missed by ingest dedup, or replayed after a restart)."}),
		InvalidRecords: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "consumer_invalid_records_total", Help: "Records whose value failed schema validation and were skipped."}),
		DBErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "consumer_db_errors_total", Help: "Failed batch writes (each is retried)."}),
		CommitErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "consumer_commit_errors_total", Help: "Failed offset commits after a successful write."}),
		ReqDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "consumer_http_request_duration_seconds", Help: "HTTP request latency by route, method and status code.",
			Buckets: prometheus.ExponentialBucketsRange(0.0005, 10, 20)}, []string{"route", "method", "code"}),
		StatsDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "consumer_stats_query_duration_seconds", Help: "Latency of the rollup query behind GET /stats/users/{id}.",
			Buckets: prometheus.ExponentialBucketsRange(0.0005, 10, 20)}),
		StatsRows: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "consumer_stats_rows", Help: "Rollup rows returned per stats request.",
			Buckets: prometheus.ExponentialBuckets(1, 2, 12)}),
	}
	reg.MustRegister(m.Batches, m.BatchDelay, m.BatchSize, m.BatchDuration, m.Records, m.Inserted, m.Duplicates,
		m.InvalidRecords, m.DBErrors, m.CommitErrors, m.ReqDuration, m.StatsDuration, m.StatsRows)
	return m
}

// PoolCollector exposes pgxpool statistics.
type PoolCollector struct {
	pool                                              *pgxpool.Pool
	total, idle, acquired, constructing, maxConns     *prometheus.Desc
	acquires, emptyAcquires, acquireSeconds, canceled *prometheus.Desc
}

// NewPoolCollector returns a collector for pool.
func NewPoolCollector(pool *pgxpool.Pool) *PoolCollector {
	d := func(name, help string) *prometheus.Desc {
		return prometheus.NewDesc("consumer_db_pool_"+name, help, nil, nil)
	}
	return &PoolCollector{
		pool:           pool,
		total:          d("total_conns", "Connections currently in the pool (idle plus acquired plus constructing)."),
		idle:           d("idle_conns", "Idle connections."),
		acquired:       d("acquired_conns", "Connections currently checked out."),
		constructing:   d("constructing_conns", "Connections being opened."),
		maxConns:       d("max_conns", "Pool size limit."),
		acquires:       d("acquires_total", "Successful acquires."),
		emptyAcquires:  d("empty_acquires_total", "Acquires that had to wait because the pool was empty."),
		acquireSeconds: d("acquire_wait_seconds_total", "Total time spent waiting to acquire a connection."),
		canceled:       d("canceled_acquires_total", "Acquires canceled by context before a connection was available."),
	}
}

// Describe implements prometheus.Collector.
func (c *PoolCollector) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range []*prometheus.Desc{c.total, c.idle, c.acquired, c.constructing, c.maxConns,
		c.acquires, c.emptyAcquires, c.acquireSeconds, c.canceled} {
		ch <- d
	}
}

// Collect implements prometheus.Collector.
func (c *PoolCollector) Collect(ch chan<- prometheus.Metric) {
	s := c.pool.Stat()
	g := func(d *prometheus.Desc, v float64) { ch <- prometheus.MustNewConstMetric(d, prometheus.GaugeValue, v) }
	k := func(d *prometheus.Desc, v float64) {
		ch <- prometheus.MustNewConstMetric(d, prometheus.CounterValue, v)
	}
	g(c.total, float64(s.TotalConns()))
	g(c.idle, float64(s.IdleConns()))
	g(c.acquired, float64(s.AcquiredConns()))
	g(c.constructing, float64(s.ConstructingConns()))
	g(c.maxConns, float64(s.MaxConns()))
	k(c.acquires, float64(s.AcquireCount()))
	k(c.emptyAcquires, float64(s.EmptyAcquireCount()))
	k(c.acquireSeconds, s.AcquireDuration().Seconds())
	k(c.canceled, float64(s.CanceledAcquireCount()))
}
