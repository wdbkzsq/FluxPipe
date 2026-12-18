package worker

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/fluxpipe/fluxpipe/internal/bounded"
	"github.com/fluxpipe/fluxpipe/internal/store"
	"github.com/fluxpipe/fluxpipe/sdk"
	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
)

type Worker struct {
	Repo       *store.Store
	Sink       sdk.Sink
	Handler    sdk.DataHandler
	Brokers    []string
	TaskID     string
	MaxRetries int
	BatchSize  int
	Logger     *slog.Logger
	Metrics    *Metrics
	SourceDB   *sql.DB
}

func (w Worker) Run(ctx context.Context) error {
	task, err := w.Repo.GetTask(ctx, w.TaskID)
	if err != nil {
		return err
	}
	instance, err := store.NewID()
	if err != nil {
		return err
	}
	ctx, cancelRun := context.WithCancel(ctx)
	defer cancelRun()
	var state atomic.Value
	state.Store("ACTIVE")
	if err = w.Repo.WorkerHeartbeat(ctx, instance, task.ID, "ACTIVE"); err != nil {
		return err
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		w.Repo.RemoveWorker(cleanup, instance)
		_ = w.Repo.FinishStop(cleanup, task.ID)
	}()
	go func() {
		ticker := time.NewTicker(2 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if err := w.Repo.WorkerHeartbeat(ctx, instance, task.ID, state.Load().(string)); err != nil {
					w.Logger.Error("heartbeat failed", "error", err)
					cancelRun()
					return
				}
				status, err := w.Repo.TaskStatus(ctx, task.ID)
				if err != nil {
					cancelRun()
					return
				}
				if status == "STOPPING" || status == "STOPPED" {
					cancelRun()
					return
				}
			}
		}
	}()
	_ = w.Repo.SetRuntime(ctx, task.ID, "STARTING", "RUNNING")
	_ = w.Repo.SetRuntime(ctx, task.ID, "RESUMING", "RUNNING")
	boundedErr := make(chan error, 1)
	if task.Mode == "bounded" {
		go func() { boundedErr <- bounded.Run(ctx, w.Repo, w.SourceDB, w.Brokers, task) }()
	}
	if err := checkRetainedOffsets(ctx, w.Brokers, task.Topic, "fluxpipe-"+task.ID); err != nil {
		_ = w.Repo.FailTask(ctx, task.ID, err.Error())
		return err
	}
	reader := kafka.NewReader(kafka.ReaderConfig{Brokers: w.Brokers, GroupID: "fluxpipe-" + task.ID, Topic: task.Topic, MinBytes: 1, MaxBytes: 10e6, MaxWait: time.Second, CommitInterval: 0, StartOffset: kafka.FirstOffset, OffsetOutOfRangeError: true})
	defer reader.Close()
	dlqTransport := &kafka.Transport{MetadataTTL: time.Second}
	defer dlqTransport.CloseIdleConnections()
	dlq := &kafka.Writer{Addr: kafka.TCP(w.Brokers...), Topic: task.Topic + ".dlq", Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll, AllowAutoTopicCreation: true, Transport: dlqTransport}
	defer dlq.Close()
	if w.Handler == nil {
		w.Handler = sdk.PassThrough{}
	}
	if w.MaxRetries < 1 {
		w.MaxRetries = 5
	}
	if w.BatchSize < 1 {
		w.BatchSize = 32
	}
	w.Logger.Info("worker started", "task_id", task.ID)
	for ctx.Err() == nil {
		select {
		case err := <-boundedErr:
			if err != nil {
				_ = w.Repo.FailTask(ctx, task.ID, err.Error())
				return err
			}
		default:
		}
		status, err := w.Repo.TaskStatus(ctx, task.ID)
		if err != nil {
			return err
		}
		if status == "RESUMING" {
			if err := w.Repo.SetRuntime(ctx, task.ID, "RESUMING", "RUNNING"); err != nil {
				return err
			}
		}
		if status == "STOPPED" || status == "STOPPING" || status == "COMPLETED" || status == "FAILED" {
			return nil
		}
		if status != "RUNNING" && status != "STARTING" && status != "RESUMING" {
			state.Store("DRAINED")
			if err := w.Repo.WorkerHeartbeat(ctx, instance, task.ID, "DRAINED"); err != nil {
				return err
			}
			if status == "PAUSING" {
				if err := w.Repo.AcknowledgePause(ctx, task.ID); err != nil {
					return err
				}
			}
			if err := sleep(ctx, 500*time.Millisecond); err != nil {
				return nil
			}
			continue
		}
		state.Store("ACTIVE")
		if err := w.Repo.WorkerHeartbeat(ctx, instance, task.ID, "ACTIVE"); err != nil {
			return err
		}
		batch := make([]kafka.Message, 0, w.BatchSize)
		for len(batch) < w.BatchSize {
			timeout := 2 * time.Second
			if len(batch) > 0 {
				timeout = 30 * time.Millisecond
			}
			fetch, cancel := context.WithTimeout(ctx, timeout)
			msg, err := reader.FetchMessage(fetch)
			cancel()
			if errors.Is(err, context.DeadlineExceeded) {
				break
			}
			if err != nil {
				if ctx.Err() != nil {
					return nil
				}
				_ = w.Repo.FailTask(ctx, task.ID, err.Error())
				return fmt.Errorf("fetch: %w", err)
			}
			batch = append(batch, msg)
		}
		if len(batch) == 0 {
			continue
		}
		// A fetched batch is drained even if a pause was requested while fetching.
		// Cancellation leaves its offsets uncommitted.
		if err := w.processBatch(ctx, batch, dlq, task.Version); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			w.Logger.Error("batch failed; offsets retained", "task_id", task.ID, "error", err)
			_ = w.Repo.FailTask(ctx, task.ID, err.Error())
			return err
		}
		for _, msg := range batch {
			for _, h := range msg.Headers {
				if h.Key == "x-fluxpipe-end" && string(h.Value) == task.ID {
					_ = w.Repo.CompleteBounded(ctx, task.ID)
				}
			}
		}
		if err := reader.CommitMessages(ctx, batch...); err != nil {
			return fmt.Errorf("commit offsets: %w", err)
		}
		if w.Metrics != nil {
			w.Metrics.Processed.Add(uint64(len(batch)))
		}
	}
	return nil
}

type deadLetter struct {
	msg      kafka.Message
	cause    error
	attempts int
}

func (w Worker) processBatch(ctx context.Context, msgs []kafka.Message, dlq *kafka.Writer, version int64) error {
	ctx, span := otel.Tracer("fluxpipe/worker").Start(ctx, "process batch")
	defer span.End()
	span.SetAttributes(attribute.String("task.id", w.TaskID), attribute.Int("batch.size", len(msgs)))
	records := make([]sdk.Record, 0, len(msgs))
	dead := make([]deadLetter, 0)
	for _, msg := range msgs {
		marker := false
		for _, h := range msg.Headers {
			if h.Key == "x-fluxpipe-end" && string(h.Value) == w.TaskID {
				marker = true
			}
		}
		if marker {
			continue
		}
		event, skip, err := sdk.Decode(msg.Key, msg.Value, msg.Topic, msg.Partition, msg.Offset)
		if skip {
			continue
		}
		var out []sdk.Record
		attempts := 0
		if err == nil {
			for attempts = 1; attempts <= w.MaxRetries; attempts++ {
				out, err = w.Handler.Handle(ctx, event)
				if err == nil || sdk.IsPermanent(err) {
					break
				}
				if w.Metrics != nil {
					w.Metrics.Retries.Add(1)
				}
				if attempts < w.MaxRetries {
					if e := sleep(ctx, backoff(attempts-1)); e != nil {
						return e
					}
				}
			}
		}
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			dead = append(dead, deadLetter{msg, err, min(attempts, w.MaxRetries)})
			continue
		}
		for i, r := range out {
			r.EventID = fmt.Sprintf("%s:%d", event.ID, i)
			r.Topic = msg.Topic
			r.Partition = msg.Partition
			r.Offset = msg.Offset
			records = append(records, r)
		}
	}
	for _, d := range dead {
		headers := []kafka.Header{{Key: "x-fluxpipe-error", Value: []byte(d.cause.Error())}, {Key: "x-fluxpipe-task", Value: []byte(w.TaskID)}, {Key: "x-fluxpipe-version", Value: []byte(fmt.Sprint(version))}, {Key: "x-fluxpipe-attempts", Value: []byte(fmt.Sprint(d.attempts))}, {Key: "x-fluxpipe-origin", Value: []byte(fmt.Sprintf("%s/%d/%d", d.msg.Topic, d.msg.Partition, d.msg.Offset))}}
		var publishErr error
		for attempt := 0; attempt < w.MaxRetries; attempt++ {
			publishErr = dlq.WriteMessages(ctx, kafka.Message{Key: d.msg.Key, Value: d.msg.Value, Headers: headers})
			if publishErr == nil {
				break
			}
			if attempt+1 < w.MaxRetries {
				if err := sleep(ctx, backoff(attempt)); err != nil {
					return err
				}
			}
		}
		if publishErr != nil {
			return fmt.Errorf("publish DLQ: %w", publishErr)
		}
		if w.Metrics != nil {
			w.Metrics.Errors.Add(1)
		}
	}
	if len(records) == 0 {
		return nil
	}
	var err error
	start := time.Now()
	for attempt := 0; attempt < w.MaxRetries; attempt++ {
		err = w.Sink.Write(ctx, records)
		if err == nil {
			break
		}
		if sdk.IsPermanent(err) {
			break
		}
		if w.Metrics != nil {
			w.Metrics.Retries.Add(1)
		}
		if attempt+1 < w.MaxRetries {
			if e := sleep(ctx, backoff(attempt)); e != nil {
				return e
			}
		}
	}
	if w.Metrics != nil {
		w.Metrics.SinkNanos.Add(uint64(time.Since(start)))
		w.Metrics.SinkBatches.Add(1)
	}
	if err != nil {
		return fmt.Errorf("sink batch failed: %w", err)
	}
	return nil
}

func backoff(attempt int) time.Duration {
	return time.Duration(1<<min(attempt, 5)) * 200 * time.Millisecond
}
func sleep(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// MySQLSink uses one transaction for deduplication, order checks and projection.
type MySQLSink struct {
	DB     *sql.DB
	TaskID string
}

func (s MySQLSink) Ensure(ctx context.Context) error {
	for _, q := range []string{
		"CREATE TABLE IF NOT EXISTS fluxpipe_applied (task_id VARCHAR(64) NOT NULL, event_id VARCHAR(80) NOT NULL, PRIMARY KEY(task_id,event_id)) ENGINE=InnoDB",
		"CREATE TABLE IF NOT EXISTS fluxpipe_key_progress (task_id VARCHAR(64) NOT NULL, key_hash CHAR(64) NOT NULL, topic VARCHAR(249) NOT NULL, partition_id INT NOT NULL, last_offset BIGINT NOT NULL, PRIMARY KEY(task_id,key_hash)) ENGINE=InnoDB",
	} {
		if _, err := s.DB.ExecContext(ctx, q); err != nil {
			return err
		}
	}
	return nil
}
func (s MySQLSink) Write(ctx context.Context, records []sdk.Record) error {
	if len(records) == 0 {
		return nil
	}
	if s.TaskID == "" {
		return errors.New("sink task ID required")
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, r := range records {
		if r.Table != "" && r.Table != "fluxpipe_records" {
			return sdk.Permanent(errors.New("unsupported target table"))
		}
		if r.EventID == "" || r.Key == "" {
			return sdk.Permanent(errors.New("missing event identity"))
		}
		res, err := tx.ExecContext(ctx, "INSERT IGNORE INTO fluxpipe_applied(task_id,event_id) VALUES(?,?)", s.TaskID, r.EventID)
		if err != nil {
			return err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if n == 0 {
			continue
		}
		key := hashKey(r.Key)
		_, err = tx.ExecContext(ctx, "INSERT IGNORE INTO fluxpipe_key_progress(task_id,key_hash,topic,partition_id,last_offset) VALUES(?,?,?,?,-1)", s.TaskID, key, r.Topic, r.Partition)
		if err != nil {
			return err
		}
		var topic string
		var part int
		var offset int64
		err = tx.QueryRowContext(ctx, "SELECT topic,partition_id,last_offset FROM fluxpipe_key_progress WHERE task_id=? AND key_hash=? FOR UPDATE", s.TaskID, key).Scan(&topic, &part, &offset)
		if err != nil {
			return err
		}
		if topic != r.Topic || part != r.Partition {
			return fmt.Errorf("key moved partitions; explicit migration required")
		}
		if r.Offset <= offset {
			continue
		}
		_, err = tx.ExecContext(ctx, "INSERT INTO fluxpipe_records(event_key,payload,deleted) VALUES(?,?,?) ON DUPLICATE KEY UPDATE payload=VALUES(payload),deleted=VALUES(deleted),updated_at=CURRENT_TIMESTAMP", r.Key, string(r.Payload), r.Deleted)
		if err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, "UPDATE fluxpipe_key_progress SET last_offset=? WHERE task_id=? AND key_hash=?", r.Offset, s.TaskID, key)
		if err != nil {
			return err
		}
	}
	return tx.Commit()
}
