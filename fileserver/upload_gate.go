package main

import (
	"context"
	"sync"
)

// Serialize local head changes, not indexing or transfer. A writer in another
// process can still win: the repository CAS and file preconditions stay mandatory.
var uploadCommits uploadGate

type uploadGate struct {
	mu     sync.Mutex
	active map[string]*uploadSlot
}

type uploadSlot struct {
	busy chan struct{}
	refs int // holder and all waiters, under uploadGate.mu
}

func (g *uploadGate) acquire(ctx context.Context, repo string) (func(), error) {
	g.mu.Lock()
	if g.active == nil {
		g.active = make(map[string]*uploadSlot)
	}
	slot := g.active[repo]
	if slot == nil {
		slot = &uploadSlot{busy: make(chan struct{}, 1)}
		g.active[repo] = slot
	}
	slot.refs++
	g.mu.Unlock()
	unref := func() {
		g.mu.Lock()
		slot.refs--
		if slot.refs == 0 {
			delete(g.active, repo)
		}
		g.mu.Unlock()
	}
	select {
	case <-ctx.Done():
		unref()
		return nil, ctx.Err()
	case slot.busy <- struct{}{}:
		release := func() { <-slot.busy; unref() }
		if err := ctx.Err(); err != nil {
			release()
			return nil, err
		}
		return release, nil
	}
}
