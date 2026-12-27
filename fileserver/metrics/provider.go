package metrics

import (
	"sync/atomic"
	"time"
)

// No URL, library, account, token or filename labels. Consumers compute rates
// and mean latency from deltas; process restarts reset all counters together.
var requests, failures, serverFailures, elapsedMicros atomic.Int64

func RecordHandler(code int, elapsed time.Duration) {
	requests.Add(1)
	elapsedMicros.Add(elapsed.Microseconds())
	if code >= 400 {
		failures.Add(1)
	}
	if code >= 500 {
		serverFailures.Add(1)
	}
}

func handlerTotals() map[string]int64 {
	return map[string]int64{
		"handler_requests_total":              requests.Load(),
		"handler_errors_total":                failures.Load(),
		"handler_server_errors_total":         serverFailures.Load(),
		"handler_duration_microseconds_total": elapsedMicros.Load(),
	}
}
