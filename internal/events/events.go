// Package events defines the playback event schema shared by the generator,
// the ingest API and the consumer.
//
// The JSON Schema in playback-event.schema.json is the source of truth; the
// Go type Event mirrors it so that producers can build events in code and
// consumers can decode them after validation.
package events

import (
	"bytes"
	_ "embed"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/santhosh-tekuri/jsonschema/v6"
)

// SchemaJSON is the raw JSON Schema (draft 2020-12) for a playback event.
//
//go:embed playback-event.schema.json
var SchemaJSON []byte

// Type is the kind of playback event.
type Type string

// The four playback event types.
const (
	Play      Type = "play"
	Pause     Type = "pause"
	Heartbeat Type = "heartbeat"
	Stop      Type = "stop"
)

// Types lists every valid event type in schema order.
var Types = []Type{Play, Pause, Heartbeat, Stop}

// Event is a playback event. Field tags match the JSON Schema property names.
type Event struct {
	EventID    string    `json:"event_id"`
	UserID     string    `json:"user_id"`
	ContentID  string    `json:"content_id"`
	Type       Type      `json:"type"`
	PositionMS int64     `json:"position_ms"`
	TS         time.Time `json:"ts"`
}

var schema = mustCompile()

func mustCompile() *jsonschema.Schema {
	doc, err := jsonschema.UnmarshalJSON(bytes.NewReader(SchemaJSON))
	if err != nil {
		panic(fmt.Sprintf("events: schema is not valid JSON: %v", err))
	}
	const url = "playback-event.schema.json"
	c := jsonschema.NewCompiler()
	c.AssertFormat()
	if err := c.AddResource(url, doc); err != nil {
		panic(fmt.Sprintf("events: add schema resource: %v", err))
	}
	s, err := c.Compile(url)
	if err != nil {
		panic(fmt.Sprintf("events: compile schema: %v", err))
	}
	return s
}

// Validate checks that doc is a JSON document conforming to the playback
// event schema. It returns nil on success.
func Validate(doc []byte) error {
	v, err := jsonschema.UnmarshalJSON(bytes.NewReader(doc))
	if err != nil {
		return fmt.Errorf("invalid JSON: %w", err)
	}
	return schema.Validate(v)
}

// Parse validates doc against the schema and decodes it into an Event. The
// event_id is normalised to lower case, so that every dedup path (ingest,
// Redis keys, consumer batches) agrees with Postgres, where uuid values are
// case-insensitive.
func Parse(doc []byte) (Event, error) {
	if err := Validate(doc); err != nil {
		return Event{}, err
	}
	var e Event
	if err := json.Unmarshal(doc, &e); err != nil {
		return Event{}, err
	}
	e.EventID = strings.ToLower(e.EventID)
	return e, nil
}

// Marshal encodes e as compact JSON.
func Marshal(e Event) ([]byte, error) {
	return json.Marshal(e)
}
