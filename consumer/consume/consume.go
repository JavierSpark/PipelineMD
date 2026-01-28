// Package consume runs the Kafka to Postgres loop.
//
// Each poll yields up to BatchSize records. The batch is written to Postgres
// in one transaction, retried with backoff until it succeeds, and only then
// are the offsets committed. A crash between the write and the commit replays
// the batch, which the store absorbs as duplicates.
package consume

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/JavierSpark/PipelineMD/consumer/server"
	"github.com/JavierSpark/PipelineMD/consumer/store"
	"github.com/JavierSpark/PipelineMD/internal/events"
)

// Store is the write side of the loop.
type Store interface {
	InsertBatch(ctx context.Context, evs []events.Event) (store.Result, error)
}

// Options configures the Kafka client.
type Options struct {
	Brokers   []string
	Topic     string
	Group     string
	ClientID  string
	BatchSize int // max records per poll (default 500)
	// FetchMinBytes is the smallest fetch the broker should answer with
	// before FetchMaxWait expires. Zero means the broker replies as soon as
	// any record is available, which under steady load produces one tiny
	// transaction per producer batch; a few tens of KiB lets the broker
	// accumulate a batch worth of records per round trip instead.
	FetchMinBytes int32
	// FetchMaxWait bounds how long the broker holds a fetch waiting for
	// FetchMinBytes (default 500ms).
	FetchMaxWait time.Duration
}

// NewClient creates a group consumer with manual commits.
func NewClient(o Options) (*kgo.Client, error) {
	if o.ClientID == "" {
		o.ClientID = "consumer"
	}
	if o.FetchMaxWait <= 0 {
		o.FetchMaxWait = 500 * time.Millisecond
	}
	opts := []kgo.Opt{
		kgo.SeedBrokers(o.Brokers...),
		kgo.ClientID(o.ClientID),
		kgo.ConsumerGroup(o.Group),
		kgo.ConsumeTopics(o.Topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
		kgo.FetchMaxWait(o.FetchMaxWait),
	}
	if o.FetchMinBytes > 0 {
		opts = append(opts, kgo.FetchMinBytes(o.FetchMinBytes))
	}
	return kgo.NewClient(opts...)
}

// Delay is an artificial pause applied before every batch write. It exists
// for fault injection: the consumer's PUT /admin/delay sets it, and the loop
// reads it on each batch, so consumer group lag grows while it is non-zero.
type Delay struct{ ns atomic.Int64 }

// BatchDelay returns the current delay.
func (d *Delay) BatchDelay() time.Duration { return time.Duration(d.ns.Load()) }

// SetBatchDelay replaces the delay; values below zero are treated as zero.
func (d *Delay) SetBatchDelay(v time.Duration) { d.ns.Store(int64(max(v, 0))) }

// Loop drives polling and writing.
type Loop struct {
	Client    *kgo.Client
	Store     Store
	Metrics   *server.Metrics
	Log       *slog.Logger
	BatchSize int
	// Delay, if set, is waited before each batch write (fault injection).
	Delay *Delay
	// AfterWrite, if set, runs after each successful write and before the
	// offset commit. Tests use it to simulate a crash at that point.
	AfterWrite func(res store.Result)
}

// Run polls until ctx is cancelled or the client is closed.
func (l *Loop) Run(ctx context.Context) error {
	if l.BatchSize <= 0 {
		l.BatchSize = 500
	}
	if l.Log == nil {
		l.Log = slog.Default()
	}
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		fetches := l.Client.PollRecords(ctx, l.BatchSize)
		if fetches.IsClientClosed() {
			return errors.New("kafka client closed")
		}
		if ctx.Err() != nil {
			l.Client.AllowRebalance()
			return ctx.Err()
		}
		fetches.EachError(func(topic string, partition int32, err error) {
			l.Log.Error("fetch error", "topic", topic, "partition", partition, "err", err)
		})

		records := fetches.Records()
		if len(records) == 0 {
			l.Client.AllowRebalance()
			continue
		}
		if err := l.process(ctx, records); err != nil {
			l.Client.AllowRebalance()
			return err
		}
		l.Client.AllowRebalance()
	}
}

func (l *Loop) process(ctx context.Context, records []*kgo.Record) error {
	l.Metrics.Records.Add(float64(len(records)))
	l.Metrics.BatchSize.Observe(float64(len(records)))

	evs := make([]events.Event, 0, len(records))
	for _, r := range records {
		ev, err := events.Parse(r.Value)
		if err != nil {
			l.Metrics.InvalidRecords.Inc()
			l.Log.Warn("skipping invalid record", "partition", r.Partition, "offset", r.Offset, "err", err)
			continue
		}
		evs = append(evs, ev)
	}

	if l.Delay != nil {
		if d := l.Delay.BatchDelay(); d > 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(d):
			}
		}
	}
	res, err := l.writeWithRetry(ctx, evs)
	if err != nil {
		return err
	}
	if l.AfterWrite != nil {
		l.AfterWrite(res)
	}
	if err := l.Client.CommitRecords(ctx, records...); err != nil {
		l.Metrics.CommitErrors.Inc()
		l.Log.Error("offset commit failed; batch will be replayed", "err", err)
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
	return nil
}

// writeWithRetry keeps trying the batch until it is stored or ctx ends.
func (l *Loop) writeWithRetry(ctx context.Context, evs []events.Event) (store.Result, error) {
	backoff := 500 * time.Millisecond
	for {
		started := time.Now()
		res, err := l.Store.InsertBatch(ctx, evs)
		l.Metrics.BatchDuration.Observe(time.Since(started).Seconds())
		if err == nil {
			l.Metrics.Batches.Inc()
			l.Metrics.Inserted.Add(float64(res.Inserted))
			l.Metrics.Duplicates.Add(float64(res.Duplicates))
			return res, nil
		}
		l.Metrics.DBErrors.Inc()
		l.Log.Error("batch write failed; retrying", "events", len(evs), "backoff", backoff.String(), "err", err)
		select {
		case <-ctx.Done():
			return store.Result{}, ctx.Err()
		case <-time.After(backoff):
		}
		if backoff < 10*time.Second {
			backoff *= 2
		}
	}
}
