package main

import (
	"context"
	"errors"
	"sync"
	"testing"
)

func TestUploadGate(t *testing.T) {
	var g uploadGate
	release, err := g.acquire(context.Background(), "one")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	other, err := g.acquire(ctx, "two")
	if err != nil {
		t.Fatal(err)
	}
	other()
	cancel()
	if _, err := g.acquire(ctx, "one"); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	release()
	var wg sync.WaitGroup
	var count int
	for i := 0; i < 128; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			unlock, err := g.acquire(context.Background(), "one")
			if err != nil {
				t.Error(err)
				return
			}
			defer unlock()
			count++ // protected only by the per-library gate; run with -race
		}()
	}
	wg.Wait()
	if count != 128 || len(g.active) != 0 {
		t.Fatalf("count=%d active=%d", count, len(g.active))
	}
}
