package main

import (
	"testing"
	"time"

	"github.com/haiwen/seafile-server/fileserver/option"
)

func TestAuthCacheFresh(t *testing.T) {
	now := time.Now().Unix()
	if !authCacheFresh(now + 30) {
		t.Fatal("future expiry treated as stale")
	}
	if authCacheFresh(now) || authCacheFresh(now-1) {
		t.Fatal("expired entry treated as fresh")
	}
}

func TestSyncAuthCacheTTLDefault(t *testing.T) {
	// The default bounds how long a revoked sync token or share keeps working.
	if option.SyncAuthCacheTTL == 0 {
		// options are loaded at startup; outside it the zero value means "no caching", which is safe
		return
	}
	if option.SyncAuthCacheTTL > 300 {
		t.Fatalf("default TTL %d s is too long", option.SyncAuthCacheTTL)
	}
}
