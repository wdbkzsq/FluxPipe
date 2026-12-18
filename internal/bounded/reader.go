package bounded

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"regexp"
	"time"

	"github.com/fluxpipe/fluxpipe/internal/model"
	"github.com/fluxpipe/fluxpipe/internal/store"
	"github.com/segmentio/kafka-go"
)

var identifier = regexp.MustCompile("^[A-Za-z_][A-Za-z0-9_]*$")

type firstPartition struct{}

func (firstPartition) Balance(_ kafka.Message, partitions ...int) int { return partitions[0] }

// Run plans a fixed set of BIGINT primary keys. Multiple readers claim shards
// using PostgreSQL SKIP LOCKED. Publication is acknowledged before cursor advance.
func Run(ctx context.Context, repo *store.Store, db *sql.DB, brokers []string, task model.Task) error {
	if db == nil || !identifier.MatchString(task.SourceTable) || task.Limit < 1 {
		return fmt.Errorf("invalid bounded source configuration")
	}
	writer := &kafka.Writer{Addr: kafka.TCP(brokers...), Topic: task.Topic, Balancer: firstPartition{}, RequiredAcks: kafka.RequireAll, AllowAutoTopicCreation: true}
	defer writer.Close()
	err := repo.WithPlan(ctx, task.ID, func() ([]int64, error) {
		rows, err := db.QueryContext(ctx, "SELECT id FROM `"+task.SourceTable+"` ORDER BY id LIMIT ?", task.Limit)
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		keys := []int64{}
		for rows.Next() {
			var k int64
			if err := rows.Scan(&k); err != nil {
				return nil, err
			}
			keys = append(keys, k)
		}
		return keys, rows.Err()
	})
	if err != nil {
		return err
	}
	for ctx.Err() == nil {
		status, err := repo.TaskStatus(ctx, task.ID)
		if err != nil {
			return err
		}
		if status == "COMPLETED" || status == "STOPPING" || status == "STOPPED" || status == "FAILED" {
			return nil
		}
		if status != "RUNNING" && status != "STARTING" && status != "RESUMING" {
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(500 * time.Millisecond):
				continue
			}
		}
		worked, err := repo.ReadShard(ctx, task.ID, func(shard int, key int64) error {
			rows, err := db.QueryContext(ctx, "SELECT * FROM `"+task.SourceTable+"` WHERE id=?", key)
			if err != nil {
				return err
			}
			defer rows.Close()
			cols, err := rows.Columns()
			if err != nil {
				return err
			}
			if !rows.Next() {
				return fmt.Errorf("planned source key %d disappeared", key)
			}
			vals := make([]any, len(cols))
			ptr := make([]any, len(cols))
			for i := range vals {
				ptr[i] = &vals[i]
			}
			if err = rows.Scan(ptr...); err != nil {
				return err
			}
			row := map[string]any{}
			for i, c := range cols {
				v := vals[i]
				if b, ok := v.([]byte); ok {
					v = string(b)
				}
				row[c] = v
			}
			keyJSON, _ := json.Marshal(map[string]int64{"id": key})
			value, err := json.Marshal(map[string]any{"op": "r", "after": row, "before": nil, "source": map[string]any{"name": "bounded-" + task.ID, "db": "bounded", "table": task.SourceTable, "file": "bounded", "pos": key, "row": shard, "snapshot": true}})
			if err != nil {
				return err
			}
			return writer.WriteMessages(ctx, kafka.Message{Key: keyJSON, Value: value})
		})
		if err != nil {
			return err
		}
		if worked {
			continue
		}
		ready, err := repo.BoundedReady(ctx, task.ID)
		if err != nil {
			return err
		}
		if ready {
			// All records and the marker share partition 0, so the marker follows them.
			return writer.WriteMessages(ctx, kafka.Message{Key: []byte("end-" + task.ID), Value: []byte("{}"), Headers: []kafka.Header{{Key: "x-fluxpipe-end", Value: []byte(task.ID)}}})
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(250 * time.Millisecond):
		}
	}
	return nil
}
