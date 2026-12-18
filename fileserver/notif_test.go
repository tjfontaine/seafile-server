package main

import (
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/haiwen/seafile-server/fileserver/option"
)

// A notification server that accepts the connection and never answers must not hold a commit
// (onBranchUpdated runs inside the upload/sync request) for long: upstream waited up to 45 s.
func TestRepoUpdateNotificationIsBounded(t *testing.T) {
	var got atomic.Int32
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got.Add(1)
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	defer srv.Close()
	defer close(release)
	option.NotificationURL = srv.URL
	option.JWTPrivateKey = "test-key"

	done := make(chan struct{})
	start := time.Now()
	go func() {
		sendRepoUpdateNotification("b1f2a3c4-0000-4000-8000-000000000001", "0123456789abcdef0123456789abcdef01234567")
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(8 * time.Second):
		t.Fatal("notification to a hung server blocked the caller for over 8 s")
	}
	if d := time.Since(start); d > notifSendTimeout+2*time.Second {
		t.Fatalf("caller blocked %v", d)
	}
}
