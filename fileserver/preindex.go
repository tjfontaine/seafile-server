package main

// Background indexing of resumable (Content-Range) uploads.
//
// A resumable upload arrives as sequential chunks that are appended to a temp file in httptemp
// (writeBlockDataToTmpFile only accepts a chunk that starts exactly at the file's current size, so
// bytes once written are never rewritten). Upstream indexes the whole file only after the last chunk,
// while the client waits: it reads the file back, SHA-1s each fixed-size block and writes it to the
// block store, by default one block at a time.
//
// Here, after each chunk is written, the blocks that are now complete are indexed in the background
// (same chunkFile as upstream, same block boundaries, so the same block ids), while the client sends
// the next chunk. When the last chunk arrives, only the remaining blocks are indexed. The temp file is
// still written in full, so if anything about the background state is doubtful (fileserver restarted
// mid-upload, an indexing error, a GC ran, size mismatch, encrypted library), the upload falls back to
// upstream's full indexBlocks of the temp file.

import (
	"context"
	"fmt"
	"io"
	"os"
	"sync"
	"time"

	"github.com/haiwen/seafile-server/fileserver/option"
	"github.com/haiwen/seafile-server/fileserver/repomgr"
	log "github.com/sirupsen/logrus"
)

type preIndex struct {
	mu        sync.Mutex
	storeID   string
	gcID      string
	fsize     int64
	ids       []string
	scheduled int64 // bytes [0, scheduled) have a job queued or done; always a multiple of the block size
	err       error
	wg        sync.WaitGroup
	lastUsed  time.Time
	busy      bool // a chunk is being teed
}

// Indirections for tests (no database there).
var (
	preIndexGCID      = repomgr.GetCurrentGCID
	preIndexWriteFile = writeSeafile
)

var (
	preIndexes   sync.Map // temp file path -> *preIndex
	preIndexSem  chan struct{}
	preIndexOnce sync.Once
)

func preIndexInit() {
	n := int(option.MaxIndexingThreads)
	if n < 2 {
		n = 2
	}
	preIndexSem = make(chan struct{}, n)
	go func() {
		for range time.Tick(10 * time.Minute) {
			preIndexes.Range(func(k, v any) bool {
				p := v.(*preIndex)
				p.mu.Lock()
				idle := time.Since(p.lastUsed) > 2*time.Hour
				p.mu.Unlock()
				if idle {
					preIndexes.Delete(k)
				}
				return true
			})
		}
	}()
}

func newPreIndex(storeID, gcID string, fsize int64) *preIndex {
	bs := int64(option.FixedBlockSize)
	return &preIndex{storeID: storeID, gcID: gcID, fsize: fsize, ids: make([]string, (fsize+bs-1)/bs)}
}

// getPreIndex returns the background index state of tmpFile, creating it on first use; nil when the
// upload is not eligible (encrypted library, unknown total size).
func getPreIndex(repoID, tmpFile string, fsm *recvData) *preIndex {
	preIndexOnce.Do(preIndexInit)
	if fsm.fsize <= 0 || option.FixedBlockSize == 0 {
		return nil
	}
	if v, ok := preIndexes.Load(tmpFile); ok {
		return v.(*preIndex)
	}
	repo := repomgr.Get(repoID)
	if repo == nil || repo.IsEncrypted {
		return nil
	}
	gcID, err := preIndexGCID(repo.StoreID)
	if err != nil {
		return nil
	}
	p := newPreIndex(repo.StoreID, gcID, fsm.fsize)
	if v, loaded := preIndexes.LoadOrStore(tmpFile, p); loaded {
		p = v.(*preIndex)
	}
	return p
}

// blockTee writes a chunk to the temp file and, on the way, cuts the bytes into the upload's fixed
// blocks and indexes each complete block from memory (no read-back). Bytes of an incomplete block at
// the end of a chunk stay only in the temp file; the next chunk reads them back (at most one block).
type blockTee struct {
	w        io.Writer
	p        *preIndex
	tmpFile  string
	bufStart int64 // absolute offset of buf[0]; a multiple of the block size
	bp       *[]byte
	n        int
}

func preIndexTee(repoID, tmpFile string, fsm *recvData, w io.Writer) *blockTee {
	t := &blockTee{w: w}
	p := getPreIndex(repoID, tmpFile, fsm)
	if p == nil {
		return t
	}
	bs := int64(option.FixedBlockSize)
	p.mu.Lock()
	if p.busy || p.err != nil || fsm.rstart < p.scheduled {
		p.mu.Unlock()
		return t
	}
	p.busy = true
	p.lastUsed = time.Now()
	p.mu.Unlock()
	// Blocks already complete in the file but not yet indexed (e.g. state created mid-upload): read them back.
	full := fsm.rstart / bs * bs
	if full > p.scheduled {
		p.schedule(tmpFile, full, false)
	}
	t.p, t.tmpFile, t.bufStart = p, tmpFile, full
	t.bp = getBlockBuf(bs)
	if tail := fsm.rstart - full; tail > 0 {
		f, err := os.Open(tmpFile)
		if err == nil {
			var n int
			n, err = f.ReadAt((*t.bp)[:tail], full)
			f.Close()
			if int64(n) != tail && err == nil {
				err = io.ErrUnexpectedEOF
			}
		}
		if err != nil {
			t.fail(err)
			return t
		}
		t.n = int(tail)
	}
	return t
}

func (t *blockTee) fail(err error) {
	p := t.p
	p.mu.Lock()
	if p.err == nil {
		p.err = err
	}
	p.busy = false
	p.mu.Unlock()
	if t.bp != nil {
		putBlockBuf(t.bp)
	}
	t.p, t.bp = nil, nil
}

func (t *blockTee) Write(b []byte) (int, error) {
	n, err := t.w.Write(b)
	if t.p == nil {
		return n, err
	}
	data := b[:n]
	buf := *t.bp
	for len(data) > 0 {
		c := copy(buf[t.n:], data)
		t.n += c
		data = data[c:]
		if t.n == len(buf) {
			t.dispatch()
			if t.p == nil {
				break
			}
			buf = *t.bp
		}
	}
	return n, err
}

// dispatch indexes the full buffer in the background and starts a new one.
func (t *blockTee) dispatch() {
	p, bs := t.p, int64(option.FixedBlockSize)
	idx := t.bufStart / bs
	if idx >= int64(len(p.ids)) {
		t.fail(fmt.Errorf("chunk data beyond the declared file size"))
		return
	}
	bp := t.bp
	p.wg.Add(1)
	preIndexSem <- struct{}{} // back-pressure: at most cap(preIndexSem) blocks in flight
	go func() {
		defer p.wg.Done()
		defer func() { <-preIndexSem }()
		defer putBlockBuf(bp)
		id, err := writeChunk(p.storeID, *bp, bs, nil)
		p.mu.Lock()
		defer p.mu.Unlock()
		if err != nil {
			if p.err == nil {
				p.err = err
			}
			return
		}
		p.ids[idx] = id
	}()
	t.bufStart += bs
	t.n = 0
	t.bp = getBlockBuf(bs)
}

// abort and done end the chunk: blocks completed so far stay indexed; the incomplete tail is left
// to the next chunk (or to preIndexFinish).
func (t *blockTee) abort() { t.done() }

func (t *blockTee) done() {
	if t.p == nil {
		return
	}
	p := t.p
	p.mu.Lock()
	if t.bufStart > p.scheduled {
		p.scheduled = t.bufStart
	}
	p.busy = false
	p.lastUsed = time.Now()
	p.mu.Unlock()
	putBlockBuf(t.bp)
	t.p, t.bp = nil, nil
}

// schedule queues block jobs for the complete blocks in [p.scheduled, written); with final, also the
// last partial block.
func (p *preIndex) schedule(tmpFile string, written int64, final bool) {
	bs := int64(option.FixedBlockSize)
	p.mu.Lock()
	defer p.mu.Unlock()
	p.lastUsed = time.Now()
	if written > p.fsize {
		written = p.fsize
	}
	end := written / bs * bs
	if final {
		end = written
	}
	for off := p.scheduled; off < end; off += bs {
		off := off
		p.wg.Add(1)
		go func() {
			defer p.wg.Done()
			preIndexSem <- struct{}{}
			defer func() { <-preIndexSem }()
			id, err := chunkFile(chunkingData{repoID: p.storeID, filePath: tmpFile, offset: off})
			p.mu.Lock()
			defer p.mu.Unlock()
			if err != nil {
				if p.err == nil {
					p.err = err
				}
				return
			}
			p.ids[off/bs] = id
		}()
	}
	if end > p.scheduled {
		p.scheduled = (end + bs - 1) / bs * bs
	}
}

// preIndexFinish completes the background index of tmpFile after its last chunk. ok is false when
// the caller must index the file itself (no usable background state).
func preIndexFinish(ctx context.Context, tmpFile string, version int) (fileID string, size int64, ok bool) {
	v, found := preIndexes.LoadAndDelete(tmpFile)
	if !found {
		return "", 0, false
	}
	p := v.(*preIndex)
	fi, err := os.Stat(tmpFile)
	if err != nil || fi.Size() != p.fsize {
		p.wg.Wait()
		return "", 0, false
	}
	p.schedule(tmpFile, fi.Size(), true)
	done := make(chan struct{})
	go func() { p.wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-ctx.Done():
		return "", 0, false
	}
	gcID, err := preIndexGCID(p.storeID)
	if err != nil || gcID != p.gcID {
		log.Infof("pre-index of %s discarded: gc id changed", tmpFile)
		return "", 0, false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.err != nil {
		log.Warnf("pre-index of %s failed, indexing again: %v", tmpFile, p.err)
		return "", 0, false
	}
	for _, id := range p.ids {
		if id == "" {
			return "", 0, false
		}
	}
	if p.fsize == 0 {
		return "", 0, false
	}
	id, err := preIndexWriteFile(p.storeID, version, p.fsize, p.ids)
	if err != nil {
		log.Warnf("pre-index of %s: %v", tmpFile, fmt.Errorf("failed to write seafile: %w", err))
		return "", 0, false
	}
	return id, p.fsize, true
}
