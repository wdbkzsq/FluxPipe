package sdk

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
)

// Event carries source identity separately from the business key.
type Event struct {
	ID            string
	Source        string
	Table         string
	Op            string
	Key           string
	Position      json.RawMessage
	Before, After json.RawMessage
	Topic         string
	Partition     int
	Offset        int64
}

type Record struct {
	Table          string
	Op             string
	Key            string
	Payload        json.RawMessage
	Deleted        bool
	EventID, Topic string
	Partition      int
	Offset         int64
}

type DataHandler interface {
	Handle(context.Context, Event) ([]Record, error)
}
type Sink interface {
	Write(context.Context, []Record) error
}
type HandlerFunc func(context.Context, Event) ([]Record, error)

func (f HandlerFunc) Handle(ctx context.Context, e Event) ([]Record, error) { return f(ctx, e) }

type permanentError struct{ error }

func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return permanentError{err}
}
func IsPermanent(err error) bool       { var p permanentError; return errors.As(err, &p) }
func (p permanentError) Unwrap() error { return p.error }

type PassThrough struct{}

func (PassThrough) Handle(ctx context.Context, e Event) ([]Record, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if e.Key == "" {
		return nil, Permanent(errors.New("missing business key"))
	}
	p := e.After
	if e.Op == "d" {
		p = e.Before
	}
	if len(p) == 0 || string(p) == "null" {
		return nil, Permanent(errors.New("missing row image"))
	}
	return []Record{{Table: "fluxpipe_records", Op: e.Op, Key: e.Key, Payload: p, Deleted: e.Op == "d"}}, nil
}

// Decode accepts schema-less Debezium envelopes. Kafka tombstones are ignored.
func Decode(key, value []byte, topic string, partition int, offset int64) (Event, bool, error) {
	if value == nil {
		return Event{}, true, nil
	}
	var v struct {
		Op     string          `json:"op"`
		Before json.RawMessage `json:"before"`
		After  json.RawMessage `json:"after"`
		Source struct {
			Name     string      `json:"name"`
			DB       string      `json:"db"`
			Table    string      `json:"table"`
			File     string      `json:"file"`
			Pos      json.Number `json:"pos"`
			Row      json.Number `json:"row"`
			Snapshot any         `json:"snapshot"`
		} `json:"source"`
	}
	if err := json.Unmarshal(value, &v); err != nil {
		return Event{}, false, Permanent(fmt.Errorf("decode CDC: %w", err))
	}
	if v.Op != "c" && v.Op != "u" && v.Op != "d" && v.Op != "r" {
		return Event{}, false, Permanent(fmt.Errorf("unknown operation %q", v.Op))
	}
	if len(key) == 0 {
		return Event{}, false, Permanent(errors.New("missing CDC key"))
	}
	pos, _ := json.Marshal(v.Source)
	source := v.Source.Name
	table := v.Source.DB + "." + v.Source.Table
	// Source coordinates survive Kafka redelivery. Include the key for snapshot rows.
	if source == "" || v.Source.File == "" || v.Source.Pos == "" {
		return Event{}, false, Permanent(errors.New("missing source coordinates"))
	}
	sum := sha256.Sum256([]byte(source + "\x00" + table + "\x00" + v.Source.File + "\x00" + string(v.Source.Pos) + "\x00" + string(v.Source.Row) + "\x00" + v.Op + "\x00" + string(key)))
	return Event{ID: hex.EncodeToString(sum[:]), Source: source, Table: table, Op: v.Op, Key: string(key), Position: pos, Before: v.Before, After: v.After, Topic: topic, Partition: partition, Offset: offset}, false, nil
}

func Logger(base *slog.Logger, task string, e Event) *slog.Logger {
	return base.With("task_id", task, "event_id", e.ID, "partition", e.Partition, "offset", e.Offset)
}
