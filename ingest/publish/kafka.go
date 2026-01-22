// Package publish writes playback events to Kafka with franz-go. Records are
// keyed by user_id so that one user's events stay ordered on one partition.
package publish

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/JavierSpark/PipelineMD/internal/events"
)

// Kafka is a Publisher backed by a franz-go producer.
type Kafka struct {
	cl    *kgo.Client
	topic string
}

// Options configures the producer.
type Options struct {
	Brokers    []string
	Topic      string
	Partitions int32 // used when the topic has to be created
	ClientID   string
	// Linger is how long the producer waits to fill a batch before sending.
	// Every POST waits for its records to be acknowledged, so linger adds
	// directly to request latency; zero is right for this sync path (records
	// from concurrent requests still coalesce while a produce request is in
	// flight).
	Linger time.Duration
}

// New creates the producer and makes sure the topic exists, retrying broker
// contact until ctx expires.
func New(ctx context.Context, o Options) (*Kafka, error) {
	if o.Partitions <= 0 {
		o.Partitions = 6
	}
	if o.ClientID == "" {
		o.ClientID = "ingest"
	}
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(o.Brokers...),
		kgo.ClientID(o.ClientID),
		kgo.DefaultProduceTopic(o.Topic),
		kgo.ProducerBatchCompression(kgo.SnappyCompression()),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProducerLinger(o.Linger),
	)
	if err != nil {
		return nil, fmt.Errorf("kafka client: %w", err)
	}
	k := &Kafka{cl: cl, topic: o.Topic}
	if err := k.ensureTopic(ctx, o.Partitions); err != nil {
		cl.Close()
		return nil, err
	}
	return k, nil
}

func (k *Kafka) ensureTopic(ctx context.Context, partitions int32) error {
	adm := kadm.NewClient(k.cl)
	for {
		res, err := adm.CreateTopic(ctx, partitions, 1, nil, k.topic)
		if err == nil {
			err = res.Err
		}
		if err == nil || errors.Is(err, kerr.TopicAlreadyExists) {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("create topic %q: %w (last error: %v)", k.topic, ctx.Err(), err)
		case <-time.After(time.Second):
		}
	}
}

// Publish produces every event and waits for broker acknowledgement.
func (k *Kafka) Publish(ctx context.Context, evs []events.Event) error {
	// One timestamp for the batch: franz-go otherwise reads the clock once
	// per record, which showed up as the single largest CPU cost of the
	// handler under profile (the clock is expensive on virtualised hosts).
	now := time.Now()
	records := make([]*kgo.Record, 0, len(evs))
	for _, ev := range evs {
		value, err := events.Marshal(ev)
		if err != nil {
			return fmt.Errorf("encode event %s: %w", ev.EventID, err)
		}
		records = append(records, &kgo.Record{
			Topic:     k.topic,
			Key:       []byte(ev.UserID),
			Value:     value,
			Timestamp: now,
		})
	}
	if err := k.cl.ProduceSync(ctx, records...).FirstErr(); err != nil {
		return fmt.Errorf("produce to %s: %w", k.topic, err)
	}
	return nil
}

// Ping checks broker connectivity, for /healthz.
func (k *Kafka) Ping(ctx context.Context) error {
	if err := k.cl.Ping(ctx); err != nil {
		return fmt.Errorf("kafka: %w", err)
	}
	return nil
}

// Close flushes buffered records and closes the client.
func (k *Kafka) Close() { k.cl.Close() }

// Topic returns the destination topic.
func (k *Kafka) Topic() string { return k.topic }
