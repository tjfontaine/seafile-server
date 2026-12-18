package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

// Upload errors are sent as {"error": "..."}; that must be valid JSON whatever the message holds.
func TestFormatJSONErrorIsValidJSON(t *testing.T) {
	for _, msg := range []string{"Invalid file size.\n", `name "a\b" bad`, "file changed on the server; current_file_id=abc"} {
		e := &appError{nil, msg, http.StatusBadRequest}
		w := httptest.NewRecorder()
		formatJSONError(w, e)
		var v map[string]string
		if err := json.Unmarshal([]byte(e.Message), &v); err != nil {
			t.Fatalf("%q -> %q is not JSON: %v", msg, e.Message, err)
		}
		if v["error"] != msg {
			t.Fatalf("%q round-tripped to %q", msg, v["error"])
		}
	}
}
