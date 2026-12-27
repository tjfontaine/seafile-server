package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"hash"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// Optional acceleration only. No cache state on disk, no change to the wire
// format, digest binding, fsync policy, acknowledged cursor or GC barrier.
// Only complete, checkpointed, immutable parts are eligible. A miss falls
// through to the original full readback. Never retain buffers between PUTs.
type verifiedPrefix struct {
	done    chan struct{}
	h       hash.Hash
	ids     []string
	stamps  []os.FileInfo
	bytes   int64
	touched time.Time
	cancel  context.CancelFunc
}

const maxPrefixSessions = 4
const maxPrefixBlocks = 32768

var prefixMu sync.Mutex
var prefixes = map[string]*verifiedPrefix{}
var readbackSlots = make(chan struct{}, maxPrefixSessions)

func prefixFor(id string) *verifiedPrefix {
	prefixMu.Lock()
	defer prefixMu.Unlock()
	return prefixes[id]
}
func forgetPrefix(id string) {
	prefixMu.Lock()
	defer prefixMu.Unlock()
	if p := prefixes[id]; p != nil {
		delete(prefixes, id)
		p.cancel()
	}
}

// Called with the session lock held. There is never a queue of goroutines:
// if readback falls behind, the next PUT or commit picks up the suffix.
func scheduleReadback(s *uploadSession) {
	if os.Getenv("SEAF_STREAM_VERIFY") != "1" || s.Size > int64(maxPrefixBlocks)*directSize {
		return
	}
	end := s.Direct.Offset
	if end != s.Size {
		end -= end % directSize
	}
	if end == 0 {
		return
	}
	prefixMu.Lock()
	defer prefixMu.Unlock()
	now := time.Now()
	for id, p := range prefixes {
		if now.Sub(p.touched) > time.Minute {
			delete(prefixes, id)
			p.cancel()
		}
	}
	old := prefixes[s.ID]
	if old == nil && (len(prefixes) >= maxPrefixSessions || end > 64<<20) {
		return
	}
	if old != nil {
		select {
		case <-old.done:
		default:
			return
		}
		if old.bytes >= end {
			return
		}
	}
	select {
	case readbackSlots <- struct{}{}:
	default:
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	p := &verifiedPrefix{done: make(chan struct{}), h: sha256.New(), touched: now, cancel: cancel}
	if old != nil {
		old.cancel()
		p.h, p.ids, p.stamps, p.bytes = old.h, old.ids, old.stamps, old.bytes
	}
	prefixes[s.ID] = p
	dir := directDir(s)
	go func() { defer func() { <-readbackSlots; close(p.done) }(); p.extend(ctx, dir, end) }()
}
func (p *verifiedPrefix) extend(ctx context.Context, dir string, end int64) {
	buf := make([]byte, directSize)
	for p.bytes < end && ctx.Err() == nil {
		b := buf[:min(int64(directSize), end-p.bytes)]
		f, err := os.Open(filepath.Join(dir, partName(int64(len(p.ids)))))
		if err != nil {
			return
		}
		a, err := f.Stat()
		if err != nil || !a.Mode().IsRegular() || readExactPart(f, b) != nil {
			f.Close()
			return
		}
		z, err := f.Stat()
		f.Close()
		if err != nil || !samePart(a, z) {
			return
		}
		sum := sha1Chunked(b)
		p.h.Write(b)
		p.ids = append(p.ids, hex.EncodeToString(sum[:]))
		p.stamps = append(p.stamps, z)
		p.bytes += int64(len(b))
	}
}
func takePrefix(ctx context.Context, s *uploadSession) *verifiedPrefix {
	prefixMu.Lock()
	p := prefixes[s.ID]
	delete(prefixes, s.ID)
	prefixMu.Unlock()
	if p == nil {
		return nil
	}
	defer p.cancel()
	select {
	case <-ctx.Done():
		return nil
	case <-p.done:
	}
	if p.bytes > s.Size || (p.bytes != s.Size && p.bytes%directSize != 0) {
		return nil
	}
	for i, st := range p.stamps {
		if ctx.Err() != nil {
			return nil
		}
		now, err := os.Lstat(partPath(s, int64(i)))
		if err != nil || !samePart(st, now) {
			return nil
		}
	}
	return p
}
