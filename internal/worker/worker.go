package worker

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/fluxpipe/fluxpipe/internal/store"
	"github.com/segmentio/kafka-go"
)

type Event struct {
	Key    []byte
	Op     string
	After  json.RawMessage
	Before json.RawMessage
}

type Record struct {
	Key     string
	Payload json.RawMessage
	Deleted bool
}

type DataHandler interface {
	Handle(context.Context, Event) (Record, error)
}

type PassThroughHandler struct{}

func (PassThroughHandler) Handle(_ context.Context, event Event) (Record, error) {
	if len(event.Key) == 0 {
		return Record{}, errors.New("event has no key; idempotent sink write is not possible")
	}
	payload := event.After
	if event.Op == "d" {
		payload = event.Before
	}
	if len(payload) == 0 || string(payload) == "null" {
		return Record{}, errors.New("event has no row payload")
	}
	return Record{Key: string(event.Key), Payload: payload, Deleted: event.Op == "d"}, nil
}

type Sink interface {
	Write(context.Context, []Record) error
}

type Worker struct {
	Repo       *store.Store
	Sink       Sink
	Brokers    []string
	TaskID     string
	MaxRetries int
	Logger     *slog.Logger
}

func (w Worker) Run(ctx context.Context) error {
	task, err := w.Repo.GetTask(ctx, w.TaskID)
	if err != nil {
		return fmt.Errorf("load task: %w", err)
	}
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: w.Brokers, GroupID: "fluxpipe-" + task.ID, Topic: task.Topic,
		MinBytes: 1, MaxBytes: 10e6, MaxWait: time.Second,
		CommitInterval: 0, StartOffset: kafka.FirstOffset,
	})
	defer reader.Close()

	dlq := &kafka.Writer{Addr: kafka.TCP(w.Brokers...), Topic: task.Topic + ".dlq",
		Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll}
	defer dlq.Close()

	if w.MaxRetries < 1 {
		w.MaxRetries = 5
	}
	handler := PassThroughHandler{}
	w.Logger.Info("worker started", "task_id", task.ID, "topic", task.Topic)
	for {
		if ctx.Err() != nil {
			return nil
		}
		status, err := w.Repo.TaskStatus(ctx, task.ID)
		if err != nil {
			return fmt.Errorf("read task state: %w", err)
		}
		if status == "STOPPED" {
			return nil
		}
		if status != "RUNNING" {
			if err := sleep(ctx, 500*time.Millisecond); err != nil {
				return nil
			}
			continue
		}

		fetchCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		msg, err := reader.FetchMessage(fetchCtx)
		cancel()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			if errors.Is(err, context.DeadlineExceeded) {
				continue
			}
			return fmt.Errorf("fetch Kafka message: %w", err)
		}
		if err := w.processWithRetry(ctx, handler, msg); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			w.Logger.Error("message retries exhausted", "task_id", task.ID, "partition", msg.Partition, "offset", msg.Offset, "error", err)
			if writeErr := dlq.WriteMessages(ctx, kafka.Message{
				Key: msg.Key, Value: msg.Value,
				Headers: []kafka.Header{{Key: "x-fluxpipe-error", Value: []byte(err.Error())}},
			}); writeErr != nil {
				return fmt.Errorf("publish DLQ message: %w", writeErr)
			}
		}
		if err := reader.CommitMessages(ctx, msg); err != nil {
			return fmt.Errorf("commit Kafka offset: %w", err)
		}
	}
}

func (w Worker) processWithRetry(ctx context.Context, handler DataHandler, msg kafka.Message) error {
	var last error
	for attempt := 0; attempt < w.MaxRetries; attempt++ {
		last = process(ctx, handler, w.Sink, msg)
		if last == nil {
			return nil
		}
		if attempt+1 < w.MaxRetries {
			w.Logger.Warn("message processing retry", "attempt", attempt+1, "error", last)
			if err := sleep(ctx, time.Duration(1<<min(attempt, 5))*200*time.Millisecond); err != nil {
				return err
			}
		}
	}
	return last
}

func process(ctx context.Context, handler DataHandler, sink Sink, msg kafka.Message) error {
	var envelope struct {
		Before json.RawMessage `json:"before"`
		After  json.RawMessage `json:"after"`
		Op     string          `json:"op"`
	}
	if err := json.Unmarshal(msg.Value, &envelope); err != nil {
		return fmt.Errorf("decode CDC event: %w", err)
	}
	event := Event{Key: msg.Key, Op: envelope.Op, Before: envelope.Before, After: envelope.After}
	record, err := handler.Handle(ctx, event)
	if err != nil {
		return err
	}
	if err := sink.Write(ctx, []Record{record}); err != nil {
		return fmt.Errorf("write target: %w", err)
	}
	return nil
}

func sleep(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

type MySQLSink struct{ DB *sql.DB }

func (s MySQLSink) Write(ctx context.Context, records []Record) error {
	if len(records) == 0 {
		return nil
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin target transaction: %w", err)
	}
	defer tx.Rollback()
	for _, record := range records {
		if _, err := tx.ExecContext(ctx, `INSERT INTO fluxpipe_records(event_key, payload, deleted)
VALUES(?, ?, ?)
ON DUPLICATE KEY UPDATE payload=VALUES(payload), deleted=VALUES(deleted), updated_at=CURRENT_TIMESTAMP`,
			record.Key, nullablePayload(record.Payload), record.Deleted); err != nil {
			return fmt.Errorf("upsert target record: %w", err)
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit target transaction: %w", err)
	}
	return nil
}

func nullablePayload(payload json.RawMessage) any {
	if len(payload) == 0 || string(payload) == "null" {
		return nil
	}
	return string(payload)
}
