package worker

import (
	"context"
	"fmt"
	"time"

	"github.com/segmentio/kafka-go"
)

// kafka-go may silently seek to the beginning when a committed offset has
// fallen behind retention. Detect that condition before starting the reader.
func checkRetainedOffsets(ctx context.Context, brokers []string, topic, group string) error {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	client := &kafka.Client{Addr: kafka.TCP(brokers...)}
	offsets, err := client.OffsetFetch(ctx, &kafka.OffsetFetchRequest{GroupID: group})
	if err != nil {
		return fmt.Errorf("fetch committed offsets: %w", err)
	}
	if offsets.Error != nil {
		return fmt.Errorf("fetch committed offsets: %w", offsets.Error)
	}
	for _, p := range offsets.Topics[topic] {
		if p.Error != nil {
			return fmt.Errorf("fetch partition %d offset: %w", p.Partition, p.Error)
		}
		if p.CommittedOffset < 0 {
			continue
		}
		var first int64
		var lastErr error
		for _, broker := range brokers {
			conn, err := kafka.DialLeader(ctx, "tcp", broker, topic, p.Partition)
			if err != nil {
				lastErr = err
				continue
			}
			_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
			first, _, err = conn.ReadOffsets()
			conn.Close()
			lastErr = err
			if err == nil {
				break
			}
		}
		if lastErr != nil {
			return fmt.Errorf("read partition %d retention: %w", p.Partition, lastErr)
		}
		if p.CommittedOffset < first {
			return fmt.Errorf("committed offset expired: topic=%s partition=%d committed=%d earliest=%d", topic, p.Partition, p.CommittedOffset, first)
		}
	}
	return nil
}
