// Command generator emits synthetic video playback events, either as
// newline-delimited JSON on stdout or as POST requests to an HTTP endpoint
// such as the ingest API's /events.
//
// Events are paced in real time at the requested rate. A spike multiplies the
// rate for a window of the run, and a duplicate percentage re-sends earlier
// events byte-for-byte so that downstream deduplication can be exercised.
//
// Usage:
//
//	go run ./generator -rate 200 -users 1000 -duration 30s -dup-pct 5 \
//	    -spike-mult 4 -spike-start 10s -spike-len 5s \
//	    -target http://localhost:8080/events -batch 100
//
// Omit -target to write one event per line to stdout.
package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/JavierSpark/PipelineMD/generator/sim"
	"github.com/JavierSpark/PipelineMD/internal/events"
)

func main() {
	if err := run(os.Args[1:], os.Stdout, os.Stderr); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			os.Exit(2)
		}
		fmt.Fprintln(os.Stderr, "generator:", err)
		os.Exit(1)
	}
}

type options struct {
	sim      sim.Config
	target   string
	batch    int
	timeout  time.Duration
	realtime bool
}

func parseFlags(args []string, stderr io.Writer) (options, error) {
	var o options
	fs := flag.NewFlagSet("generator", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.Float64Var(&o.sim.Rate, "rate", 10, "base events per second")
	fs.IntVar(&o.sim.Users, "users", 100, "number of distinct users")
	fs.IntVar(&o.sim.Contents, "contents", 100, "number of distinct content ids")
	fs.DurationVar(&o.sim.Duration, "duration", 10*time.Second, "how long to run (0 = until interrupted)")
	fs.Float64Var(&o.sim.DuplicatePct, "dup-pct", 0, "percentage of events that are duplicates of earlier events")
	fs.Float64Var(&o.sim.Spike.Multiplier, "spike-mult", 1, "rate multiplier during the spike")
	fs.DurationVar(&o.sim.Spike.Start, "spike-start", 0, "offset at which the spike starts")
	fs.DurationVar(&o.sim.Spike.Length, "spike-len", 0, "length of the spike (0 = no spike)")
	fs.Uint64Var(&o.sim.Seed, "seed", 0, "random seed for a reproducible run (0 = pick from clock)")
	fs.StringVar(&o.target, "target", "", "HTTP URL to POST events to; empty writes NDJSON to stdout")
	fs.IntVar(&o.batch, "batch", 100, "events per POST when -target is set (1 sends single objects)")
	fs.DurationVar(&o.timeout, "timeout", 5*time.Second, "HTTP request timeout")
	fs.BoolVar(&o.realtime, "realtime", true, "pace events in real time; false emits as fast as possible")
	if err := fs.Parse(args); err != nil {
		return o, err
	}
	if fs.NArg() > 0 {
		return o, fmt.Errorf("unexpected argument %q", fs.Arg(0))
	}
	if o.batch < 1 {
		return o, errors.New("batch must be at least 1")
	}
	return o, o.sim.Validate()
}

func run(args []string, stdout, stderr io.Writer) error {
	o, err := parseFlags(args, stderr)
	if err != nil {
		return err
	}
	o.sim.Start = time.Now()
	s, err := sim.New(o.sim)
	if err != nil {
		return err
	}
	cfg := s.Config()
	fmt.Fprintf(stderr, "generator: rate=%g/s users=%d duration=%s dup=%g%% spike=x%g@%s+%s seed=%d target=%s\n",
		cfg.Rate, cfg.Users, cfg.Duration, cfg.DuplicatePct, cfg.Spike.Multiplier, cfg.Spike.Start, cfg.Spike.Length,
		cfg.Seed, orStdout(o.target))

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var sink sink
	if o.target == "" {
		sink = &ndjsonSink{w: stdout}
	} else {
		sink = &httpSink{
			url:    o.target,
			batch:  o.batch,
			client: &http.Client{Timeout: o.timeout},
			stderr: stderr,
		}
	}

	began := time.Now()
	err = emit(ctx, s, sink, o.realtime)
	if ferr := sink.Flush(ctx); err == nil {
		err = ferr
	}
	elapsed := time.Since(began)
	st := s.Stats()
	fmt.Fprintf(stderr, "generator: sent %d events (%d fresh, %d duplicates) in %s, %.1f/s",
		st.Total, st.Fresh, st.Duplicates, elapsed.Round(time.Millisecond), float64(st.Total)/elapsed.Seconds())
	if hs, ok := sink.(*httpSink); ok {
		fmt.Fprintf(stderr, ", %d requests, %d failed", hs.requests, hs.failures)
	}
	fmt.Fprintln(stderr)
	if errors.Is(err, context.Canceled) {
		return nil
	}
	return err
}

func orStdout(target string) string {
	if target == "" {
		return "stdout"
	}
	return target
}

// emit drains the simulator into the sink, sleeping until each event's
// timestamp when realtime is set.
func emit(ctx context.Context, s *sim.Simulator, sink sink, realtime bool) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		ev, _, ok := s.Next()
		if !ok {
			return nil
		}
		if realtime {
			if wait := time.Until(ev.TS); wait > 0 {
				timer := time.NewTimer(wait)
				select {
				case <-ctx.Done():
					timer.Stop()
					return ctx.Err()
				case <-timer.C:
				}
			}
		}
		if err := sink.Send(ctx, ev); err != nil {
			return err
		}
	}
}

type sink interface {
	Send(ctx context.Context, ev events.Event) error
	Flush(ctx context.Context) error
}

// ndjsonSink writes one JSON object per line.
type ndjsonSink struct {
	w io.Writer
}

func (n *ndjsonSink) Send(_ context.Context, ev events.Event) error {
	b, err := events.Marshal(ev)
	if err != nil {
		return err
	}
	_, err = n.w.Write(append(b, '\n'))
	return err
}

func (n *ndjsonSink) Flush(context.Context) error { return nil }

// httpSink POSTs events to a URL, as a JSON array of up to batch events, or as
// a single object when batch is 1. Failed requests are counted and logged,
// not retried, so that a struggling ingest endpoint does not stall the load.
type httpSink struct {
	url    string
	batch  int
	client *http.Client
	stderr io.Writer

	pending   []events.Event
	requests  int
	failures  int
	lastError string
}

func (h *httpSink) Send(ctx context.Context, ev events.Event) error {
	h.pending = append(h.pending, ev)
	if len(h.pending) >= h.batch {
		return h.Flush(ctx)
	}
	return nil
}

func (h *httpSink) Flush(ctx context.Context) error {
	if len(h.pending) == 0 {
		return nil
	}
	body, err := encodeBatch(h.pending, h.batch == 1)
	h.pending = h.pending[:0]
	if err != nil {
		return err
	}
	h.requests++
	if err := h.post(ctx, body); err != nil {
		h.failures++
		if msg := err.Error(); msg != h.lastError {
			h.lastError = msg
			fmt.Fprintln(h.stderr, "generator: post failed:", msg)
		}
	}
	return nil
}

func (h *httpSink) post(ctx context.Context, body []byte) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, h.url, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := h.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<16))
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return fmt.Errorf("%s from %s", resp.Status, h.url)
	}
	return nil
}

// encodeBatch encodes events as a JSON array, or as a bare object when single
// is set and there is exactly one event.
func encodeBatch(evs []events.Event, single bool) ([]byte, error) {
	if single && len(evs) == 1 {
		return events.Marshal(evs[0])
	}
	var buf bytes.Buffer
	buf.WriteByte('[')
	for i, ev := range evs {
		if i > 0 {
			buf.WriteByte(',')
		}
		b, err := events.Marshal(ev)
		if err != nil {
			return nil, err
		}
		buf.Write(b)
	}
	buf.WriteByte(']')
	return buf.Bytes(), nil
}
