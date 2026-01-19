package events

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func validDoc(t *testing.T, mutate func(m map[string]any)) []byte {
	t.Helper()
	m := map[string]any{
		"event_id":    "0b2b6e3e-5a0c-4f6d-9a2b-1c3d4e5f6a7b",
		"user_id":     "user-42",
		"content_id":  "content-7",
		"type":        "heartbeat",
		"position_ms": 15000,
		"ts":          "2026-11-16T15:04:05.123Z",
	}
	if mutate != nil {
		mutate(m)
	}
	b, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestValidEvent(t *testing.T) {
	doc := validDoc(t, nil)
	if err := Validate(doc); err != nil {
		t.Fatalf("expected valid, got %v", err)
	}
	e, err := Parse(doc)
	if err != nil {
		t.Fatal(err)
	}
	if e.Type != Heartbeat || e.PositionMS != 15000 || e.UserID != "user-42" {
		t.Fatalf("unexpected decode: %+v", e)
	}
	want := time.Date(2026, 11, 16, 15, 4, 5, 123_000_000, time.UTC)
	if !e.TS.Equal(want) {
		t.Fatalf("ts = %v, want %v", e.TS, want)
	}
}

func TestParseNormalisesEventIDCase(t *testing.T) {
	doc := validDoc(t, func(m map[string]any) { m["event_id"] = "0B2B6E3E-5A0C-4F6D-9A2B-1C3D4E5F6A7B" })
	e, err := Parse(doc)
	if err != nil {
		t.Fatal(err)
	}
	if e.EventID != "0b2b6e3e-5a0c-4f6d-9a2b-1c3d4e5f6a7b" {
		t.Fatalf("event_id = %q, want lower case", e.EventID)
	}
}

func TestEveryTypeIsValid(t *testing.T) {
	for _, typ := range Types {
		doc := validDoc(t, func(m map[string]any) { m["type"] = string(typ) })
		if err := Validate(doc); err != nil {
			t.Errorf("type %q rejected: %v", typ, err)
		}
	}
}

func TestMarshalRoundTrip(t *testing.T) {
	e := Event{
		EventID:    "0b2b6e3e-5a0c-4f6d-9a2b-1c3d4e5f6a7b",
		UserID:     "u1",
		ContentID:  "c1",
		Type:       Play,
		PositionMS: 0,
		TS:         time.Date(2026, 1, 2, 3, 4, 5, 6000, time.FixedZone("x", 3600)),
	}
	b, err := Marshal(e)
	if err != nil {
		t.Fatal(err)
	}
	if err := Validate(b); err != nil {
		t.Fatalf("marshalled event failed schema: %v\n%s", err, b)
	}
	got, err := Parse(b)
	if err != nil {
		t.Fatal(err)
	}
	if got.EventID != e.EventID || got.Type != e.Type || !got.TS.Equal(e.TS) {
		t.Fatalf("round trip mismatch: %+v vs %+v", got, e)
	}
}

func TestInvalidEvents(t *testing.T) {
	cases := map[string]func(m map[string]any){
		"missing event_id":    func(m map[string]any) { delete(m, "event_id") },
		"missing ts":          func(m map[string]any) { delete(m, "ts") },
		"bad uuid":            func(m map[string]any) { m["event_id"] = "not-a-uuid" },
		"unknown type":        func(m map[string]any) { m["type"] = "seek" },
		"negative position":   func(m map[string]any) { m["position_ms"] = -1 },
		"fractional position": func(m map[string]any) { m["position_ms"] = 1.5 },
		"string position":     func(m map[string]any) { m["position_ms"] = "100" },
		"empty user":          func(m map[string]any) { m["user_id"] = "" },
		"long content":        func(m map[string]any) { m["content_id"] = strings.Repeat("x", 65) },
		"bad timestamp":       func(m map[string]any) { m["ts"] = "yesterday" },
		"timestamp no offset": func(m map[string]any) { m["ts"] = "2026-11-16T15:04:05" },
		"extra property":      func(m map[string]any) { m["extra"] = true },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			if err := Validate(validDoc(t, mutate)); err == nil {
				t.Fatalf("expected %s to be rejected", name)
			}
		})
	}
	if err := Validate([]byte(`{"event_id":`)); err == nil {
		t.Fatal("expected malformed JSON to be rejected")
	}
	if err := Validate([]byte(`[]`)); err == nil {
		t.Fatal("expected non-object to be rejected")
	}
}
