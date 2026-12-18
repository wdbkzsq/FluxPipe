package store

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/fluxpipe/fluxpipe/internal/model"
	_ "github.com/jackc/pgx/v5/stdlib"
)

var ErrNotFound = errors.New("task not found")
var ErrConflict = errors.New("conflicting task state or request ID")

type Store struct{ db *sql.DB }

func Open(ctx context.Context, dsn string) (*Store, error) {
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(20)
	db.SetMaxIdleConns(5)
	db.SetConnMaxLifetime(30 * time.Minute)
	s := &Store{db}
	if err = db.PingContext(ctx); err == nil {
		err = s.migrate(ctx)
	}
	if err != nil {
		db.Close()
		return nil, err
	}
	return s, nil
}
func (s *Store) Close() error { return s.db.Close() }
func (s *Store) migrate(ctx context.Context) error {
	_, err := s.db.ExecContext(ctx, `
 CREATE TABLE IF NOT EXISTS tasks(id TEXT PRIMARY KEY,name TEXT NOT NULL,topic TEXT NOT NULL,status TEXT NOT NULL,created_at TIMESTAMPTZ NOT NULL DEFAULT now(),updated_at TIMESTAMPTZ NOT NULL DEFAULT now());
 DO $$ BEGIN
 IF NOT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_name='tasks' AND column_name='desired') THEN
  ALTER TABLE tasks ADD COLUMN desired TEXT NOT NULL DEFAULT 'STOPPED';
  UPDATE tasks SET desired=CASE WHEN status='RUNNING' THEN 'RUNNING' WHEN status='PAUSED' THEN 'PAUSED' ELSE 'STOPPED' END;
 END IF;
 END $$;
 ALTER TABLE tasks DROP CONSTRAINT IF EXISTS tasks_status_check;
 ALTER TABLE tasks ADD COLUMN IF NOT EXISTS version BIGINT NOT NULL DEFAULT 1;
 ALTER TABLE tasks ADD COLUMN IF NOT EXISTS mode TEXT NOT NULL DEFAULT 'cdc';
 ALTER TABLE tasks ADD COLUMN IF NOT EXISTS replicas INTEGER NOT NULL DEFAULT 1;
 ALTER TABLE tasks ADD COLUMN IF NOT EXISTS image TEXT NOT NULL DEFAULT '';
 ALTER TABLE tasks ADD COLUMN IF NOT EXISTS row_limit BIGINT NOT NULL DEFAULT 0;
 ALTER TABLE tasks ADD COLUMN IF NOT EXISTS source_table TEXT NOT NULL DEFAULT '';
 ALTER TABLE tasks ADD COLUMN IF NOT EXISTS read_count BIGINT NOT NULL DEFAULT 0;
 ALTER TABLE tasks ADD COLUMN IF NOT EXISTS last_error TEXT NOT NULL DEFAULT '';
 CREATE TABLE IF NOT EXISTS operations(request_id TEXT PRIMARY KEY,task_id TEXT NOT NULL,action TEXT NOT NULL,actor TEXT NOT NULL,version BIGINT NOT NULL,response JSONB NOT NULL,created_at TIMESTAMPTZ NOT NULL DEFAULT now());
 CREATE TABLE IF NOT EXISTS worker_instances(id TEXT PRIMARY KEY,task_id TEXT NOT NULL,state TEXT NOT NULL,heartbeat TIMESTAMPTZ NOT NULL DEFAULT now());
 CREATE TABLE IF NOT EXISTS alert_events(id BIGSERIAL PRIMARY KEY,task_id TEXT NOT NULL,kind TEXT NOT NULL,message TEXT NOT NULL,created_at TIMESTAMPTZ NOT NULL DEFAULT now());
 CREATE TABLE IF NOT EXISTS task_shards(task_id TEXT NOT NULL,shard INTEGER NOT NULL,keys JSONB NOT NULL,cursor INTEGER NOT NULL DEFAULT 0,done BOOLEAN NOT NULL DEFAULT false,PRIMARY KEY(task_id,shard));
 CREATE TABLE IF NOT EXISTS scheduler_fence(id INTEGER PRIMARY KEY CHECK(id=1),holder TEXT NOT NULL,epoch BIGINT NOT NULL);
 INSERT INTO scheduler_fence VALUES(1,'',0) ON CONFLICT DO NOTHING;
 `)
	return err
}

const columns = "id,name,topic,status,desired,version,mode,replicas,image,row_limit,source_table,read_count,last_error,created_at,updated_at"

type scanner interface{ Scan(...any) error }

func scan(r scanner) (t model.Task, err error) {
	err = r.Scan(&t.ID, &t.Name, &t.Topic, &t.Status, &t.Desired, &t.Version, &t.Mode, &t.Replicas, &t.Image, &t.Limit, &t.SourceTable, &t.ReadCount, &t.LastError, &t.CreatedAt, &t.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		err = ErrNotFound
	}
	return
}
func (s *Store) CreateTask(ctx context.Context, req model.CreateTaskRequest) (model.Task, error) {
	return s.Create(ctx, req, "", "api")
}
func (s *Store) Create(ctx context.Context, req model.CreateTaskRequest, request, actor string) (model.Task, error) {
	if req.Mode == "" {
		req.Mode = "cdc"
	}
	if req.Replicas == 0 {
		req.Replicas = 1
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.Task{}, err
	}
	defer tx.Rollback()
	if t, found, err := replay(ctx, tx, request, "create", req.Name+"\x00"+req.Topic); found || err != nil {
		return t, err
	}
	id, err := newID()
	if err != nil {
		return model.Task{}, err
	}
	t, err := scan(tx.QueryRowContext(ctx, "INSERT INTO tasks(id,name,topic,status,desired,mode,replicas,image,row_limit,source_table) VALUES($1,$2,$3,'CREATED','STOPPED',$4,$5,$6,$7,$8) RETURNING "+columns, id, req.Name, req.Topic, req.Mode, req.Replicas, req.Image, req.Limit, req.SourceTable))
	if err != nil {
		return t, err
	}
	if request == "" {
		request, _ = newID()
	}
	if err = record(ctx, tx, request, t.ID, "create", actor, t); err != nil {
		return t, err
	}
	return t, tx.Commit()
}
func replay(ctx context.Context, tx *sql.Tx, request, action, subject string) (model.Task, bool, error) {
	var t model.Task
	if request == "" {
		return t, false, nil
	}
	if _, err := tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock(hashtext($1))", request); err != nil {
		return t, false, err
	}
	var a, id string
	var data []byte
	err := tx.QueryRowContext(ctx, "SELECT action,task_id,response FROM operations WHERE request_id=$1", request).Scan(&a, &id, &data)
	if errors.Is(err, sql.ErrNoRows) {
		return t, false, nil
	}
	if err != nil {
		return t, false, err
	}
	if a != action || (action != "create" && id != subject) {
		return t, true, ErrConflict
	}
	err = json.Unmarshal(data, &t)
	return t, true, err
}
func record(ctx context.Context, tx *sql.Tx, request, id, action, actor string, t model.Task) error {
	data, err := json.Marshal(t)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, "INSERT INTO operations(request_id,task_id,action,actor,version,response) VALUES($1,$2,$3,$4,$5,$6)", request, id, action, actor, t.Version, string(data))
	return err
}
func (s *Store) GetTask(ctx context.Context, id string) (model.Task, error) {
	return scan(s.db.QueryRowContext(ctx, "SELECT "+columns+" FROM tasks WHERE id=$1", id))
}
func (s *Store) ListTasks(ctx context.Context) ([]model.Task, error) {
	rows, err := s.db.QueryContext(ctx, "SELECT "+columns+" FROM tasks ORDER BY created_at DESC")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []model.Task{}
	for rows.Next() {
		t, err := scan(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, t)
	}
	return out, rows.Err()
}
func (s *Store) TaskStatus(ctx context.Context, id string) (string, error) {
	t, e := s.GetTask(ctx, id)
	return t.Status, e
}
func (s *Store) SetStatus(ctx context.Context, id, status string) (model.Task, error) {
	action := map[string]string{"RUNNING": "start", "PAUSED": "pause", "STOPPED": "stop"}[status]
	return s.Transition(ctx, id, action, "", "api")
}
func (s *Store) Transition(ctx context.Context, id, action, request, actor string) (model.Task, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.Task{}, err
	}
	defer tx.Rollback()
	if t, found, err := replay(ctx, tx, request, action, id); found || err != nil {
		return t, err
	}
	t, err := scan(tx.QueryRowContext(ctx, "SELECT "+columns+" FROM tasks WHERE id=$1 FOR UPDATE", id))
	if err != nil {
		return t, err
	}
	next, desired := "", ""
	switch action {
	case "start":
		if t.Status == "CREATED" || t.Status == "STOPPED" || t.Status == "FAILED" {
			next, desired = "STARTING", "RUNNING"
		}
	case "pause":
		if t.Status == "RUNNING" || t.Status == "STARTING" {
			next, desired = "PAUSING", "PAUSED"
		}
	case "resume":
		if t.Status == "PAUSED" {
			next, desired = "RESUMING", "RUNNING"
		}
	case "stop":
		if t.Status != "STOPPED" {
			next, desired = "STOPPING", "STOPPED"
		}
	default:
		return t, ErrConflict
	}
	if next == "" {
		return t, ErrConflict
	}
	t, err = scan(tx.QueryRowContext(ctx, "UPDATE tasks SET status=$2,desired=$3,last_error='',updated_at=now() WHERE id=$1 RETURNING "+columns, id, next, desired))
	if err != nil {
		return t, err
	}
	if request == "" {
		request, _ = newID()
	}
	if err = record(ctx, tx, request, id, action, actor, t); err != nil {
		return t, err
	}
	return t, tx.Commit()
}
func (s *Store) SetRuntime(ctx context.Context, id, from, to string) error {
	_, err := s.db.ExecContext(ctx, "UPDATE tasks SET status=$3,updated_at=now() WHERE id=$1 AND status=$2", id, from, to)
	return err
}
func (s *Store) FailTask(ctx context.Context, id, reason string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	res, err := tx.ExecContext(ctx, "UPDATE tasks SET status='FAILED',last_error=$2,updated_at=now() WHERE id=$1 AND desired='RUNNING' AND status<>'FAILED'", id, reason)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n > 0 {
		if _, err = tx.ExecContext(ctx, "INSERT INTO alert_events(task_id,kind,message) VALUES($1,'task_failed',$2)", id, reason); err != nil {
			return err
		}
	}
	return tx.Commit()
}
func (s *Store) FinishStop(ctx context.Context, id string) error {
	_, err := s.db.ExecContext(ctx, "UPDATE tasks SET status='STOPPED',updated_at=now() WHERE id=$1 AND status='STOPPING' AND NOT EXISTS(SELECT 1 FROM worker_instances WHERE task_id=$1 AND heartbeat>now()-interval '15 seconds')", id)
	return err
}
func (s *Store) WorkerHeartbeat(ctx context.Context, instance, task, state string) error {
	_, err := s.db.ExecContext(ctx, "INSERT INTO worker_instances(id,task_id,state) VALUES($1,$2,$3) ON CONFLICT(id) DO UPDATE SET state=EXCLUDED.state,heartbeat=now()", instance, task, state)
	return err
}
func (s *Store) RemoveWorker(ctx context.Context, instance string) {
	_, _ = s.db.ExecContext(ctx, "DELETE FROM worker_instances WHERE id=$1", instance)
}
func (s *Store) AcknowledgePause(ctx context.Context, id string) error {
	_, err := s.db.ExecContext(ctx, "UPDATE tasks SET status='PAUSED',updated_at=now() WHERE id=$1 AND status='PAUSING' AND NOT EXISTS (SELECT 1 FROM worker_instances WHERE task_id=$1 AND state<>'DRAINED' AND heartbeat>now()-interval '15 seconds')", id)
	return err
}
func (s *Store) Fence(ctx context.Context, holder string) (int64, error) {
	var epoch int64
	err := s.db.QueryRowContext(ctx, "UPDATE scheduler_fence SET holder=$1,epoch=epoch+1 WHERE id=1 RETURNING epoch", holder).Scan(&epoch)
	return epoch, err
}
func (s *Store) IsFence(ctx context.Context, holder string, epoch int64) bool {
	var ok bool
	return s.db.QueryRowContext(ctx, "SELECT holder=$1 AND epoch=$2 FROM scheduler_fence WHERE id=1", holder, epoch).Scan(&ok) == nil && ok
}
func (s *Store) SetReplicas(ctx context.Context, id string, n int) error {
	res, err := s.db.ExecContext(ctx, "UPDATE tasks SET replicas=$2,version=version+1,updated_at=now() WHERE id=$1", id, n)
	if err != nil {
		return err
	}
	k, _ := res.RowsAffected()
	if k == 0 {
		return ErrNotFound
	}
	return nil
}

// WithPlan serializes creation of the immutable list of bounded source keys.
func (s *Store) WithPlan(ctx context.Context, id string, plan func() ([]int64, error)) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock(hashtext($1))", "plan:"+id); err != nil {
		return err
	}
	var exists bool
	if err = tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM task_shards WHERE task_id=$1)", id).Scan(&exists); err != nil {
		return err
	}
	if exists {
		return tx.Commit()
	}
	keys, err := plan()
	if err != nil {
		return err
	}
	// A single empty shard also records a completed empty plan.
	if len(keys) == 0 {
		keys = []int64{}
		_, err = tx.ExecContext(ctx, "INSERT INTO task_shards(task_id,shard,keys,done) VALUES($1,0,'[]',true)", id)
	} else {
		for i, start := 0, 0; start < len(keys); i, start = i+1, start+1000 {
			end := min(start+1000, len(keys))
			data, _ := json.Marshal(keys[start:end])
			if _, err = tx.ExecContext(ctx, "INSERT INTO task_shards(task_id,shard,keys) VALUES($1,$2,$3)", id, i, string(data)); err != nil {
				return err
			}
		}
	}
	if err != nil {
		return err
	}
	return tx.Commit()
}

// ReadShard keeps a row locked until publication has been acknowledged.
func (s *Store) ReadShard(ctx context.Context, id string, publish func(shard int, key int64) error) (bool, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	var shard, cursor int
	var data []byte
	err = tx.QueryRowContext(ctx, "SELECT shard,keys,cursor FROM task_shards WHERE task_id=$1 AND NOT done ORDER BY shard FOR UPDATE SKIP LOCKED LIMIT 1", id).Scan(&shard, &data, &cursor)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	var keys []int64
	if err = json.Unmarshal(data, &keys); err != nil {
		return false, err
	}
	end := min(cursor+100, len(keys))
	for ; cursor < end; cursor++ {
		if err = publish(shard, keys[cursor]); err != nil {
			return false, err
		}
	}
	_, err = tx.ExecContext(ctx, "UPDATE task_shards SET cursor=$3,done=$4 WHERE task_id=$1 AND shard=$2", id, shard, cursor, cursor == len(keys))
	if err != nil {
		return false, err
	}
	if err = tx.Commit(); err != nil {
		return false, err
	}
	return true, nil
}
func (s *Store) BoundedReady(ctx context.Context, id string) (bool, error) {
	var ready bool
	err := s.db.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM task_shards WHERE task_id=$1) AND NOT EXISTS(SELECT 1 FROM task_shards WHERE task_id=$1 AND NOT done)", id).Scan(&ready)
	return ready, err
}
func (s *Store) CompleteBounded(ctx context.Context, id string) error {
	_, err := s.db.ExecContext(ctx, "UPDATE tasks SET status='COMPLETED',desired='STOPPED',read_count=(SELECT COALESCE(sum(cursor),0) FROM task_shards WHERE task_id=$1),updated_at=now() WHERE id=$1 AND mode='bounded' AND status='RUNNING'", id)
	return err
}
func NewID() (string, error) { return newID() }
func newID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	b[6] = (b[6] & 15) | 64
	b[8] = (b[8] & 63) | 128
	h := hex.EncodeToString(b[:])
	return fmt.Sprintf("%s-%s-%s-%s-%s", h[:8], h[8:12], h[12:16], h[16:20], h[20:]), nil
}
