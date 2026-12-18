//go:build integration

package acceptance

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/fluxpipe/fluxpipe/internal/api"
	"github.com/fluxpipe/fluxpipe/internal/model"
	"github.com/fluxpipe/fluxpipe/internal/store"
	"github.com/fluxpipe/fluxpipe/internal/worker"
	"github.com/fluxpipe/fluxpipe/sdk"
	_ "github.com/go-sql-driver/mysql"
	"github.com/segmentio/kafka-go"
)

type fixture struct {
	repo           *store.Store
	source, target *sql.DB
	ctx            context.Context
}

func setup(t *testing.T) *fixture {
	t.Helper()
	if os.Getenv("FLUXPIPE_INTEGRATION") != "1" {
		t.Skip("isolated integration environment required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancel)
	repo, err := store.Open(ctx, "postgres://fluxpipe:fluxpipe_dev@127.0.0.1:5432/fluxpipe?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { repo.Close() })
	open := func(port int, db string) *sql.DB {
		d, e := sql.Open("mysql", fmt.Sprintf("fluxpipe:fluxpipe_dev@tcp(127.0.0.1:%d)/%s?parseTime=true", port, db))
		if e != nil {
			t.Fatal(e)
		}
		if e = d.PingContext(ctx); e != nil {
			t.Fatal(e)
		}
		t.Cleanup(func() { d.Close() })
		return d
	}
	f := &fixture{repo, open(3307, "fluxpipe_source"), open(3308, "fluxpipe_target"), ctx}
	if err = (worker.MySQLSink{DB: f.target, TaskID: "setup"}).Ensure(ctx); err != nil {
		t.Fatal(err)
	}
	return f
}
func unique() string { return fmt.Sprintf("fp-test-%d", time.Now().UnixNano()) }
func topic(t *testing.T) string {
	t.Helper()
	name := unique()
	c, e := kafka.Dial("tcp", "127.0.0.1:9092")
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	if e = c.CreateTopics(kafka.TopicConfig{Topic: name, NumPartitions: 3, ReplicationFactor: 1}); e != nil {
		t.Fatal(e)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for partition := 0; partition < 3; partition++ {
		for {
			conn, err := kafka.DialLeader(ctx, "tcp", "127.0.0.1:9092", name, partition)
			if err == nil {
				conn.Close()
				break
			}
			select {
			case <-ctx.Done():
				t.Fatalf("topic leader not ready: %s partition %d: %v", name, partition, err)
			case <-time.After(200 * time.Millisecond):
			}
		}
	}
	return name
}
func (f *fixture) task(t *testing.T, topic string, req model.CreateTaskRequest) model.Task {
	t.Helper()
	req.Name = unique()
	req.Topic = topic
	task, e := f.repo.Create(f.ctx, req, "", "test")
	if e != nil {
		t.Fatal(e)
	}
	task, e = f.repo.Transition(f.ctx, task.ID, "start", "", "test")
	if e != nil {
		t.Fatal(e)
	}
	return task
}
func (f *fixture) run(t *testing.T, task model.Task, sink sdk.Sink, h sdk.DataHandler) (context.CancelFunc, <-chan error) {
	t.Helper()
	ctx, cancel := context.WithCancel(f.ctx)
	done := make(chan error, 1)
	w := worker.Worker{Repo: f.repo, Sink: sink, Handler: h, Brokers: []string{"127.0.0.1:9092"}, TaskID: task.ID, MaxRetries: 2, BatchSize: 8, SourceDB: f.source, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	go func() { done <- w.Run(ctx) }()
	t.Cleanup(cancel)
	return cancel, done
}
func wait(t *testing.T, ctx context.Context, fn func() bool) {
	t.Helper()
	for !fn() {
		select {
		case <-ctx.Done():
			t.Fatal("condition timed out", ctx.Err())
		case <-time.After(200 * time.Millisecond):
		}
	}
}
func (f *fixture) status(id string) string { v, _ := f.repo.TaskStatus(f.ctx, id); return v }
func (f *fixture) count(id string) int {
	var n int
	_ = f.target.QueryRowContext(f.ctx, "SELECT COUNT(*) FROM fluxpipe_applied WHERE task_id=?", id).Scan(&n)
	return n
}
func send(t *testing.T, topic, key string, pos int, op string) {
	t.Helper()
	v := map[string]any{"op": op, "source": map[string]any{"name": "test", "db": "db", "table": "t", "file": "bin.000001", "pos": pos, "row": 0}, "after": map[string]any{"id": key, "v": pos}, "before": map[string]any{"id": key, "v": pos}}
	data, _ := json.Marshal(v)
	transport := &kafka.Transport{}
	defer transport.CloseIdleConnections()
	w := &kafka.Writer{Addr: kafka.TCP("127.0.0.1:9092"), Topic: topic, Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll, Transport: transport}
	defer w.Close()
	if err := w.WriteMessages(context.Background(), kafka.Message{Key: []byte(key), Value: data}); err != nil {
		t.Fatal(err)
	}
}
func sinkFor(f *fixture, id string) worker.MySQLSink {
	return worker.MySQLSink{DB: f.target, TaskID: id}
}
func TestT01CDC(t *testing.T) {
	f := setup(t)
	client := &http.Client{Timeout: 5 * time.Second}
	root := os.Getenv("FLUXPIPE_ROOT")
	if root == "" {
		t.Fatal("FLUXPIPE_ROOT required")
	}
	config, err := os.ReadFile(filepath.Join(root, "deploy/debezium/mysql-connector.json"))
	if err != nil {
		t.Fatal(err)
	}
	res, err := client.Post("http://127.0.0.1:8083/connectors", "application/json", strings.NewReader(string(config)))
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != 201 && res.StatusCode != 409 {
		t.Fatal("connector registration", res.Status)
	}
	wait(t, f.ctx, func() bool {
		r, e := client.Get("http://127.0.0.1:8083/connectors/fluxpipe-mysql-source/status")
		if e != nil {
			return false
		}
		defer r.Body.Close()
		b, _ := io.ReadAll(r.Body)
		return strings.Count(string(b), `"state":"RUNNING"`) >= 2
	})
	r := kafka.NewReader(kafka.ReaderConfig{Brokers: []string{"127.0.0.1:9092"}, GroupID: unique(), Topic: "fluxpipe.fluxpipe_source.events", StartOffset: kafka.FirstOffset})
	defer r.Close()
	readOp := func(id int64, wanted ...string) string {
		for {
			m, e := r.ReadMessage(f.ctx)
			if e != nil {
				t.Fatal(e)
			}
			var key map[string]any
			var value map[string]any
			if json.Unmarshal(m.Key, &key) != nil || json.Unmarshal(m.Value, &value) != nil {
				continue
			}
			if key["id"] != float64(id) {
				continue
			}
			op, _ := value["op"].(string)
			for _, w := range wanted {
				if op == w {
					return op
				}
			}
		}
	}
	// RUNNING can precede snapshot completion. Require an actual insert event
	// before testing the subsequent streaming changes.
	var id int64
	for {
		resSQL, e := f.source.ExecContext(f.ctx, "INSERT INTO events(payload) VALUES(?)", "{\"test\":\"T01\"}")
		if e != nil {
			t.Fatal(e)
		}
		id, e = resSQL.LastInsertId()
		if e != nil {
			t.Fatal(e)
		}
		if readOp(id, "c", "r") == "c" {
			break
		}
		if _, e = f.source.ExecContext(f.ctx, "DELETE FROM events WHERE id=?", id); e != nil {
			t.Fatal(e)
		}
	}
	if _, err = f.source.ExecContext(f.ctx, "UPDATE events SET payload=? WHERE id=?", "{\"test\":\"T01-update\"}", id); err != nil {
		t.Fatal(err)
	}
	// Disconnect the test source's binlog connection and verify recovery.
	cmd := exec.Command("docker", "exec", "fluxpipe-acceptance-mysql-source-1", "mysql", "-uroot", "-proot_dev", "-N", "-e", "SELECT ID FROM information_schema.PROCESSLIST WHERE COMMAND LIKE 'Binlog Dump%'")
	ids, err := cmd.Output()
	if err != nil {
		t.Fatal(err)
	}
	for _, thread := range strings.Fields(string(ids)) {
		if _, err = exec.Command("docker", "exec", "fluxpipe-acceptance-mysql-source-1", "mysql", "-uroot", "-proot_dev", "-e", "KILL "+thread).CombinedOutput(); err != nil {
			t.Fatal(err)
		}
	}
	if _, err = f.source.ExecContext(f.ctx, "DELETE FROM events WHERE id=?", id); err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for !seen["u"] || !seen["d"] {
		seen[readOp(id, "u", "d")] = true
	}
}
func TestT02Bounded(t *testing.T) {
	f := setup(t)
	table := fmt.Sprintf("fp_test_%d", time.Now().UnixNano())
	if _, e := f.source.ExecContext(f.ctx, "CREATE TABLE `"+table+"` (id BIGINT PRIMARY KEY, payload VARCHAR(20)) ENGINE=InnoDB"); e != nil {
		t.Fatal(e)
	}
	defer f.source.ExecContext(context.Background(), "DROP TABLE `"+table+"`")
	for i := 1; i <= 20; i++ {
		if _, e := f.source.ExecContext(f.ctx, "INSERT INTO `"+table+"` VALUES(?,?)", i, "row"); e != nil {
			t.Fatal(e)
		}
	}
	for _, limit := range []int64{7, 30} {
		task := f.task(t, topic(t), model.CreateTaskRequest{Mode: "bounded", Limit: limit, SourceTable: table, Replicas: 2})
		f.run(t, task, sinkFor(f, task.ID), nil)
		f.run(t, task, sinkFor(f, task.ID), nil)
		wait(t, f.ctx, func() bool { return f.status(task.ID) == "COMPLETED" })
		got, e := f.repo.GetTask(f.ctx, task.ID)
		if e != nil {
			t.Fatal(e)
		}
		want := int(min(limit, 20))
		if int(got.ReadCount) != want || f.count(task.ID) != want {
			t.Fatalf("limit=%d read=%d applied=%d", limit, got.ReadCount, f.count(task.ID))
		}
	}
}

type afterCommit struct {
	sink   sdk.Sink
	once   sync.Once
	cancel context.CancelFunc
}

func (s *afterCommit) Write(ctx context.Context, r []sdk.Record) error {
	e := s.sink.Write(ctx, r)
	if e == nil {
		s.once.Do(s.cancel)
	}
	return e
}
func TestT03CrashReplay(t *testing.T) {
	f := setup(t)
	top := topic(t)
	task := f.task(t, top, model.CreateTaskRequest{})
	ctx, cancel := context.WithCancel(f.ctx)
	defer cancel()
	s := &afterCommit{sink: sinkFor(f, task.ID), cancel: cancel}
	w := worker.Worker{Repo: f.repo, Sink: s, Brokers: []string{"127.0.0.1:9092"}, TaskID: task.ID, MaxRetries: 1, BatchSize: 1, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()
	send(t, top, unique(), 1, "c")
	select {
	case <-done:
	case <-f.ctx.Done():
		t.Fatal("worker did not stop")
	}
	f.run(t, task, sinkFor(f, task.ID), nil)
	wait(t, f.ctx, func() bool { return f.count(task.ID) == 1 })
	time.Sleep(3 * time.Second)
	if f.count(task.ID) != 1 {
		t.Fatal("duplicate applied")
	}
}
func TestT04RetryDLQ(t *testing.T) {
	f := setup(t)
	top := topic(t)
	task := f.task(t, top, model.CreateTaskRequest{})
	h := sdk.HandlerFunc(func(context.Context, sdk.Event) ([]sdk.Record, error) {
		return nil, sdk.Permanent(fmt.Errorf("invalid test data"))
	})
	f.run(t, task, sinkFor(f, task.ID), h)
	send(t, top, unique(), 1, "c")
	r := kafka.NewReader(kafka.ReaderConfig{Brokers: []string{"127.0.0.1:9092"}, GroupID: unique(), Topic: top + ".dlq", StartOffset: kafka.FirstOffset})
	defer r.Close()
	m, e := r.ReadMessage(f.ctx)
	if e != nil {
		t.Fatal(e)
	}
	if len(m.Headers) < 4 {
		t.Fatal("missing DLQ metadata")
	}
}
func TestT05AtomicBatch(t *testing.T) {
	f := setup(t)
	id := unique()
	s := sinkFor(f, id)
	key := unique()
	rec := []sdk.Record{{Key: key, EventID: "a", Topic: "t", Partition: 0, Offset: 1, Payload: []byte(`{"ok":1}`)}, {Key: key + "b", EventID: "b", Topic: "t", Partition: 0, Offset: 2, Payload: []byte("invalid-json")}}
	if e := s.Write(f.ctx, rec); e == nil {
		t.Fatal("expected SQL error")
	}
	if f.count(id) != 0 {
		t.Fatal("partial transaction committed")
	}
	var n int
	_ = f.target.QueryRowContext(f.ctx, "SELECT COUNT(*) FROM fluxpipe_records WHERE event_key=?", key).Scan(&n)
	if n != 0 {
		t.Fatal("partial projection")
	}
}
func TestT06DuplicateUpdateDelete(t *testing.T) {
	f := setup(t)
	id := unique()
	s := sinkFor(f, id)
	key := unique()
	for _, r := range []sdk.Record{{Key: key, EventID: "1", Topic: "t", Offset: 1, Payload: []byte(`{"v":1}`)}, {Key: key, EventID: "2", Topic: "t", Offset: 2, Payload: []byte(`{"v":2}`)}, {Key: key, EventID: "3", Topic: "t", Offset: 3, Payload: []byte(`{"v":2}`), Deleted: true}, {Key: key, EventID: "1", Topic: "t", Offset: 1, Payload: []byte(`{"v":1}`)}, {Key: key, EventID: "late", Topic: "t", Offset: 1, Payload: []byte(`{"v":1}`)}} {
		if e := s.Write(f.ctx, []sdk.Record{r}); e != nil {
			t.Fatal(e)
		}
	}
	var deleted bool
	if e := f.target.QueryRowContext(f.ctx, "SELECT deleted FROM fluxpipe_records WHERE event_key=?", key).Scan(&deleted); e != nil || !deleted {
		t.Fatal(e, deleted)
	}
}

type gate struct {
	sink             sdk.Sink
	entered, release chan struct{}
	once             sync.Once
}

func (g *gate) Write(ctx context.Context, r []sdk.Record) error {
	g.once.Do(func() { close(g.entered) })
	select {
	case <-g.release:
		return g.sink.Write(ctx, r)
	case <-ctx.Done():
		return ctx.Err()
	}
}
func TestT07PauseResumeStop(t *testing.T) {
	f := setup(t)
	top := topic(t)
	task := f.task(t, top, model.CreateTaskRequest{})
	g := &gate{sink: sinkFor(f, task.ID), entered: make(chan struct{}), release: make(chan struct{})}
	_, done := f.run(t, task, g, nil)
	send(t, top, unique(), 1, "c")
	select {
	case <-g.entered:
	case <-f.ctx.Done():
		t.Fatal("sink not entered")
	}
	if _, e := f.repo.Transition(f.ctx, task.ID, "pause", "", "test"); e != nil {
		t.Fatal(e)
	}
	if f.status(task.ID) != "PAUSING" {
		t.Fatal("paused before drain")
	}
	close(g.release)
	wait(t, f.ctx, func() bool { return f.status(task.ID) == "PAUSED" })
	if _, e := f.repo.Transition(f.ctx, task.ID, "resume", "", "test"); e != nil {
		t.Fatal(e)
	}
	wait(t, f.ctx, func() bool { return f.status(task.ID) == "RUNNING" })
	if _, e := f.repo.Transition(f.ctx, task.ID, "stop", "", "test"); e != nil {
		t.Fatal(e)
	}
	select {
	case <-done:
	case <-f.ctx.Done():
		t.Fatal("stop timed out")
	}
	wait(t, f.ctx, func() bool { return f.status(task.ID) == "STOPPED" })
}

type trackSink struct {
	sink  sdk.Sink
	mu    sync.Mutex
	parts map[int]bool
}

func (s *trackSink) Write(ctx context.Context, r []sdk.Record) error {
	if e := s.sink.Write(ctx, r); e != nil {
		return e
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, v := range r {
		s.parts[v.Partition] = true
	}
	return nil
}
func (s *trackSink) seen() bool { s.mu.Lock(); defer s.mu.Unlock(); return len(s.parts) > 0 }
func TestT09WorkerReassignment(t *testing.T) {
	f := setup(t)
	top := topic(t)
	task := f.task(t, top, model.CreateTaskRequest{Replicas: 2})
	a := &trackSink{sink: sinkFor(f, task.ID), parts: map[int]bool{}}
	b := &trackSink{sink: sinkFor(f, task.ID), parts: map[int]bool{}}
	cancelA, doneA := f.run(t, task, a, nil)
	_, _ = f.run(t, task, b, nil)
	for i := 0; i < 30; i++ {
		send(t, top, unique(), i+1, "c")
	}
	wait(t, f.ctx, func() bool { return a.seen() && b.seen() && f.count(task.ID) == 30 })
	cancelA()
	select {
	case <-doneA:
	case <-f.ctx.Done():
		t.Fatal("worker did not exit")
	}
	for i := 0; i < 5; i++ {
		send(t, top, unique(), 100+i, "c")
	}
	wait(t, f.ctx, func() bool { return f.count(task.ID) == 35 })
}
func TestT10MetricsAndHealth(t *testing.T) {
	f := setup(t)
	m := &worker.Metrics{}
	m.Processed.Add(3)
	m.Retries.Add(1)
	rec := httptest.NewRecorder()
	m.ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	if !strings.Contains(rec.Body.String(), "fluxpipe_messages_total 3") || !strings.Contains(rec.Body.String(), "fluxpipe_retries_total 1") {
		t.Fatal(rec.Body.String())
	}
	srv := httptest.NewServer(api.New(f.repo, slog.New(slog.NewTextHandler(io.Discard, nil))))
	defer srv.Close()
	r, e := http.Get(srv.URL + "/healthz")
	if e != nil {
		t.Fatal(e)
	}
	defer r.Body.Close()
	if r.StatusCode != 200 {
		t.Fatal(r.Status)
	}
}
func TestT11Idempotency(t *testing.T) {
	f := setup(t)
	req := model.CreateTaskRequest{Name: unique(), Topic: topic(t)}
	key := unique()
	a, e := f.repo.Create(f.ctx, req, key, "test")
	if e != nil {
		t.Fatal(e)
	}
	b, e := f.repo.Create(f.ctx, req, key, "test")
	if e != nil || a.ID != b.ID {
		t.Fatal(e, a.ID, b.ID)
	}
	op := unique()
	a, e = f.repo.Transition(f.ctx, a.ID, "start", op, "test")
	if e != nil {
		t.Fatal(e)
	}
	b, e = f.repo.Transition(f.ctx, a.ID, "start", op, "test")
	if e != nil || a.ID != b.ID || !a.UpdatedAt.Equal(b.UpdatedAt) {
		t.Fatal(e, a, b)
	}
	if _, e = f.repo.Transition(f.ctx, a.ID, "pause", op, "test"); e == nil {
		t.Fatal("request ID reused for different action")
	}
}

type partitionZero struct{}

func (partitionZero) Balance(_ kafka.Message, parts ...int) int {
	for _, p := range parts {
		if p == 0 {
			return p
		}
	}
	return parts[0]
}
func TestT12ExpiredOffset(t *testing.T) {
	f := setup(t)
	top := topic(t)
	task := f.task(t, top, model.CreateTaskRequest{})
	transport := &kafka.Transport{}
	defer transport.CloseIdleConnections()
	writer := &kafka.Writer{Addr: kafka.TCP("127.0.0.1:9092"), Topic: top, Balancer: partitionZero{}, RequiredAcks: kafka.RequireAll, Transport: transport}
	for i := 0; i < 3; i++ {
		v := []byte(`{"op":"c","after":{"id":1},"source":{"name":"s","db":"d","table":"t","file":"b","pos":1,"row":0}}`)
		if e := writer.WriteMessages(f.ctx, kafka.Message{Key: []byte(unique()), Value: v}); e != nil {
			t.Fatal(e)
		}
	}
	writer.Close()
	r := kafka.NewReader(kafka.ReaderConfig{Brokers: []string{"127.0.0.1:9092"}, GroupID: "fluxpipe-" + task.ID, Topic: top, StartOffset: kafka.FirstOffset})
	msg, e := r.FetchMessage(f.ctx)
	if e != nil {
		t.Fatal(e)
	}
	if e = r.CommitMessages(f.ctx, msg); e != nil {
		t.Fatal(e)
	}
	r.Close()
	spec := fmt.Sprintf(`{"version":1,"partitions":[{"topic":%q,"partition":0,"offset":2}]}`, top)
	cmd := exec.Command("docker", "exec", "-i", "fluxpipe-acceptance-kafka-1", "/opt/kafka/bin/kafka-delete-records.sh", "--bootstrap-server", "kafka:9092", "--offset-json-file", "/dev/stdin")
	cmd.Stdin = strings.NewReader(spec)
	if out, e := cmd.CombinedOutput(); e != nil {
		t.Fatalf("%v %s", e, out)
	}
	f.run(t, task, sinkFor(f, task.ID), nil)
	wait(t, f.ctx, func() bool { return f.status(task.ID) == "FAILED" })
}
func TestT13TargetUnavailable(t *testing.T) {
	f := setup(t)
	top := topic(t)
	task := f.task(t, top, model.CreateTaskRequest{})
	bad, e := sql.Open("mysql", "fluxpipe:bad@tcp(127.0.0.1:1)/fluxpipe_target?timeout=1s")
	if e != nil {
		t.Fatal(e)
	}
	defer bad.Close()
	f.run(t, task, worker.MySQLSink{DB: bad, TaskID: task.ID}, nil)
	send(t, top, unique(), 1, "c")
	wait(t, f.ctx, func() bool { return f.status(task.ID) == "FAILED" })
	if f.count(task.ID) != 0 {
		t.Fatal("failed batch applied")
	}
	task, e = f.repo.Transition(f.ctx, task.ID, "start", "", "test")
	if e != nil {
		t.Fatal(e)
	}
	f.run(t, task, sinkFor(f, task.ID), nil)
	wait(t, f.ctx, func() bool { return f.count(task.ID) == 1 })
}
