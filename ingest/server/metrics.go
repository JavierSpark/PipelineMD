package server

import "github.com/prometheus/client_golang/prometheus"

// metrics holds every Prometheus series the ingest API exposes.
type metrics struct {
	reqDuration     *prometheus.HistogramVec
	errors          *prometheus.CounterVec
	received        prometheus.Counter
	published       prometheus.Counter
	duplicates      *prometheus.CounterVec
	batchSize       prometheus.Histogram
	dedupDuration   prometheus.Histogram
	publishDuration prometheus.Histogram
}

func newMetrics(reg prometheus.Registerer) *metrics {
	m := &metrics{
		reqDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "ingest_http_request_duration_seconds",
			Help:    "HTTP request latency by route, method and status code.",
			Buckets: prometheus.ExponentialBucketsRange(0.0005, 10, 20),
		}, []string{"route", "method", "code"}),
		errors: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "ingest_errors_total",
			Help: "Failed requests by cause: invalid_json, validation, body_too_large, batch_too_large, dedup, publish.",
		}, []string{"type"}),
		received: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "ingest_events_received_total",
			Help: "Events received in request bodies, before validation and dedup.",
		}),
		published: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "ingest_events_published_total",
			Help: "Events successfully published to Kafka.",
		}),
		duplicates: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "ingest_duplicates_dropped_total",
			Help: "Events dropped as duplicates, by where the duplicate was detected (batch or redis).",
		}, []string{"where"}),
		batchSize: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "ingest_batch_size",
			Help:    "Events per POST /events request.",
			Buckets: prometheus.ExponentialBuckets(1, 2, 12),
		}),
		dedupDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "ingest_dedup_duration_seconds",
			Help:    "Latency of the Redis SET NX round trip per request.",
			Buckets: prometheus.ExponentialBucketsRange(0.0001, 5, 20),
		}),
		publishDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "ingest_publish_duration_seconds",
			Help:    "Latency of the Kafka produce call per request.",
			Buckets: prometheus.ExponentialBucketsRange(0.0005, 10, 20),
		}),
	}
	reg.MustRegister(m.reqDuration, m.errors, m.received, m.published, m.duplicates,
		m.batchSize, m.dedupDuration, m.publishDuration)
	// Pre-create the error series so dashboards see zeros instead of gaps.
	for _, t := range []string{"invalid_json", "validation", "body_too_large", "batch_too_large", "dedup", "publish"} {
		m.errors.WithLabelValues(t)
	}
	m.duplicates.WithLabelValues("batch")
	m.duplicates.WithLabelValues("redis")
	return m
}
