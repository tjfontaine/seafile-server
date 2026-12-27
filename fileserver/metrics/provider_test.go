package metrics

import (
	"testing"
	"time"
)

func TestHandlerTotals(t *testing.T) {
	before := handlerTotals()
	RecordHandler(200, 2*time.Millisecond)
	RecordHandler(422, 3*time.Millisecond)
	RecordHandler(500, 4*time.Millisecond)
	after := handlerTotals()
	for name, delta := range map[string]int64{"handler_requests_total": 3, "handler_errors_total": 2, "handler_server_errors_total": 1, "handler_duration_microseconds_total": 9000} {
		if after[name]-before[name] != delta {
			t.Fatal(name, after)
		}
	}
}
