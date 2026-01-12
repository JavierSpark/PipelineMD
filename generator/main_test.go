package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/JavierSpark/PipelineMD/internal/events"
)

func TestStdoutNDJSON(t *testing.T) {
	var out, errb bytes.Buffer
	err := run([]string{"-rate", "100", "-users", "5", "-duration", "2s", "-dup-pct", "10", "-seed", "3", "-realtime=false"}, &out, &errb)
	if err != nil {
		t.Fatalf("run: %v\n%s", err, errb.String())
	}
	sc := bufio.NewScanner(&out)
	n := 0
	for sc.Scan() {
		n++
		if err := events.Validate(sc.Bytes()); err != nil {
			t.Fatalf("line %d invalid: %v\n%s", n, err, sc.Text())
		}
	}
	if n != 200 {
		t.Fatalf("got %d lines, want 200", n)
	}
	if !strings.Contains(errb.String(), "sent 200 events (180 fresh, 20 duplicates)") {
		t.Fatalf("unexpected summary: %s", errb.String())
	}
}

func TestHTTPBatches(t *testing.T) {
	var mu sync.Mutex
	var requests int
	var received [][]byte
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.Header.Get("Content-Type") != "application/json" {
			t.Errorf("bad request: %s %s", r.Method, r.Header.Get("Content-Type"))
		}
		body, _ := io.ReadAll(r.Body)
		var batch []json.RawMessage
		if err := json.Unmarshal(body, &batch); err != nil {
			t.Errorf("body is not a JSON array: %v", err)
		}
		mu.Lock()
		requests++
		for _, ev := range batch {
			received = append(received, ev)
		}
		mu.Unlock()
		w.WriteHeader(http.StatusAccepted)
	}))
	defer srv.Close()

	var errb bytes.Buffer
	err := run([]string{"-rate", "250", "-users", "20", "-duration", "2s", "-seed", "9", "-realtime=false",
		"-target", srv.URL + "/events", "-batch", "64"}, io.Discard, &errb)
	if err != nil {
		t.Fatalf("run: %v\n%s", err, errb.String())
	}
	mu.Lock()
	defer mu.Unlock()
	if len(received) != 500 {
		t.Fatalf("received %d events, want 500", len(received))
	}
	if want := 8; requests != want { // 7 full batches of 64 plus a final flush of 52
		t.Fatalf("got %d requests, want %d", requests, want)
	}
	for i, ev := range received {
		if err := events.Validate(ev); err != nil {
			t.Fatalf("event %d invalid: %v", i, err)
		}
	}
	if !strings.Contains(errb.String(), "8 requests, 0 failed") {
		t.Fatalf("unexpected summary: %s", errb.String())
	}
}

func TestHTTPSingleObjects(t *testing.T) {
	var mu sync.Mutex
	var n int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if err := events.Validate(body); err != nil {
			t.Errorf("single object invalid: %v\n%s", err, body)
		}
		mu.Lock()
		n++
		mu.Unlock()
	}))
	defer srv.Close()
	err := run([]string{"-rate", "20", "-users", "2", "-duration", "1s", "-realtime=false",
		"-target", srv.URL, "-batch", "1"}, io.Discard, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if n != 20 {
		t.Fatalf("got %d requests, want 20", n)
	}
}

func TestHTTPFailuresAreCountedNotFatal(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "nope", http.StatusServiceUnavailable)
	}))
	defer srv.Close()
	var errb bytes.Buffer
	err := run([]string{"-rate", "100", "-users", "2", "-duration", "1s", "-realtime=false",
		"-target", srv.URL, "-batch", "50"}, io.Discard, &errb)
	if err != nil {
		t.Fatalf("failures should not abort the run: %v", err)
	}
	if !strings.Contains(errb.String(), "2 requests, 2 failed") || !strings.Contains(errb.String(), "503") {
		t.Fatalf("unexpected output: %s", errb.String())
	}
}

func TestBadFlags(t *testing.T) {
	for _, args := range [][]string{
		{"-rate", "0"},
		{"-users", "0"},
		{"-dup-pct", "100"},
		{"-batch", "0"},
		{"-spike-len", "1s", "-spike-mult", "0"},
		{"extra"},
	} {
		if err := run(args, io.Discard, io.Discard); err == nil {
			t.Errorf("args %v should fail", args)
		}
	}
}

func TestRealtimePacing(t *testing.T) {
	// 20 events at 10/s should take close to two seconds, not finish instantly.
	var out bytes.Buffer
	began := time.Now()
	if err := run([]string{"-rate", "10", "-users", "1", "-duration", "2s"}, &out, io.Discard); err != nil {
		t.Fatal(err)
	}
	if elapsed := time.Since(began); elapsed < 1800*time.Millisecond || elapsed > 4*time.Second {
		t.Fatalf("run took %s, want about 2s", elapsed)
	}
	if n := bytes.Count(out.Bytes(), []byte{'\n'}); n != 20 {
		t.Fatalf("got %d events, want 20", n)
	}
}
