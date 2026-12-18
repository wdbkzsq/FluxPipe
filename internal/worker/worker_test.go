package worker

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/fluxpipe/fluxpipe/sdk"
	"github.com/segmentio/kafka-go"
)

type testSink struct {
	calls   int
	err     error
	records []sdk.Record
}

func (s *testSink) Write(_ context.Context, r []sdk.Record) error {
	s.calls++
	s.records = append(s.records, r...)
	return s.err
}
func TestBatchPreservesIdentityAndStopsOnSinkFailure(t *testing.T) {
	sink := &testSink{err: sdk.Permanent(errors.New("invalid sink"))}
	w := Worker{TaskID: "task", Sink: sink, Handler: sdk.PassThrough{}, MaxRetries: 3, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	m := kafka.Message{Topic: "t", Partition: 0, Offset: 3, Key: []byte("1"), Value: []byte(`{"op":"c","after":{"id":1},"source":{"name":"s","db":"d","table":"t","file":"b","pos":4,"row":0}}`)}
	if err := w.processBatch(context.Background(), []kafka.Message{m}, nil, 1); err == nil {
		t.Fatal("expected sink error")
	}
	if sink.calls != 1 || len(sink.records) != 1 || sink.records[0].EventID == "" || sink.records[0].Offset != 3 {
		t.Fatalf("%+v", sink)
	}
}
func TestCancellationAndBackoff(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if !errors.Is(sleep(ctx, time.Hour), context.Canceled) {
		t.Fatal("sleep ignored cancellation")
	}
	if backoff(1) != 400*time.Millisecond || backoff(99) != backoff(5) {
		t.Fatal("invalid backoff")
	}
}
