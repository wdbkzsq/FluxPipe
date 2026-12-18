package worker

import (
	"crypto/sha256"
	"fmt"
	"net/http"
	"sync/atomic"
)

func hashKey(key string) string { return fmt.Sprintf("%x", sha256.Sum256([]byte(key))) }

type Metrics struct {
	Processed, Retries, Errors, SinkNanos, SinkBatches, Lag atomic.Uint64
}

func (m *Metrics) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	fmt.Fprintf(w, "# TYPE fluxpipe_messages_total counter\nfluxpipe_messages_total %d\n# TYPE fluxpipe_retries_total counter\nfluxpipe_retries_total %d\n# TYPE fluxpipe_errors_total counter\nfluxpipe_errors_total %d\n# TYPE fluxpipe_sink_seconds summary\nfluxpipe_sink_seconds_sum %f\nfluxpipe_sink_seconds_count %d\n# TYPE fluxpipe_consumer_lag gauge\nfluxpipe_consumer_lag %d\n", m.Processed.Load(), m.Retries.Load(), m.Errors.Load(), float64(m.SinkNanos.Load())/1e9, m.SinkBatches.Load(), m.Lag.Load())
}
