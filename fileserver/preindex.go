package main

// Indexing resumable (Content-Range) uploads as their chunks arrive.
//
// A resumable upload arrives as sequential chunks; writeChunkToTmpFile only accepts a chunk that
// starts exactly at the temp file's current size. Upstream appends every chunk to a temp file in
// httptemp and, after the last chunk and while the client waits, reads the whole file back, SHA-1s
// each fixed-size block and writes it to the block store, by default one block at a time.
//
// Here each chunk is cut into the upload's fixed blocks on the way in (same boundaries, so the same
// block ids as upstream), and each complete block is SHA-1'd and written to the block store from
// memory, in the background, while the rest of the chunk streams in. Complete blocks are not written
// to the temp file at all: the temp file keeps its size (which is how clients learn where to resume)
// but those ranges are holes. Their block ids are appended to a sidecar file, <temp file>.blocks, so
// a restarted fileserver can pick the upload up again. Only the bytes of the incomplete block at the
// end of a chunk are written to the temp file; the next chunk (or the last one) reads them back.
//
// Each byte is therefore written once (to the block store) instead of three times (multipart spill,
// temp file, block store) and read zero times instead of twice.
//
// Ordering: a chunk's blocks are written and their sidecar lines appended before the temp file is
// extended to the chunk's end. ZFS commits writes in transaction-group order, so after a crash every
// hole below the temp file's size has its sidecar line.
//
// A temp file with a sidecar must never be indexed by upstream's indexBlocks (it would read the
// holes as zeros): every failure on such an upload resets it (temp file, sidecar and database record
// removed; the client gets an error and must start the upload again).

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/haiwen/seafile-server/fileserver/blockmgr"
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
	scheduled int64 // blocks in [0, scheduled) have a job queued or done; a multiple of the block size
	err       error
	wg        sync.WaitGroup
	lastUsed  time.Time
	busy      bool     // a chunk is being received
	sidecar   *os.File // <temp file>.blocks, opened for append
}

// Indirections for tests (no database there).
var (
	preIndexGCID      = repomgr.GetCurrentGCID
	preIndexWriteFile = writeSeafile
	preIndexGetRepo   = func(repoID string) (storeID string, eligible bool) {
		repo := repomgr.Get(repoID)
		if repo == nil || repo.IsEncrypted {
			return "", false
		}
		return repo.StoreID, true
	}
)

var (
	preIndexes   sync.Map // temp file path -> *preIndex
	preIndexSem  chan struct{}
	preIndexOnce sync.Once
)

func sidecarPath(tmpFile string) string { return tmpFile + ".blocks" }

// hasSidecar reports whether tmpFile has holes (must not be indexed by upstream code).
func hasSidecar(tmpFile string) bool {
	_, err := os.Stat(sidecarPath(tmpFile))
	return err == nil
}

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
				idle := !p.busy && time.Since(p.lastUsed) > 2*time.Hour
				p.mu.Unlock()
				if idle {
					// state is rebuilt from the sidecar if the upload continues
					preIndexes.Delete(k)
					p.wg.Wait()
					p.closeSidecar()
				}
				return true
			})
		}
	}()
}

func newPreIndex(storeID, gcID string, fsize int64) *preIndex {
	bs := int64(option.FixedBlockSize)
	return &preIndex{storeID: storeID, gcID: gcID, fsize: fsize, ids: make([]string, (fsize+bs-1)/bs),
		lastUsed: time.Now()}
}

func (p *preIndex) closeSidecar() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.sidecar != nil {
		p.sidecar.Close()
		p.sidecar = nil
	}
}

func (p *preIndex) setErr(err error) {
	if p.err == nil {
		p.err = err
	}
}

// record stores a finished block's id and, when the upload has a sidecar, appends it there.
// Called with p.mu held.
func (p *preIndex) record(idx int64, id string) {
	p.ids[idx] = id
	if p.sidecar != nil {
		if _, err := fmt.Fprintf(p.sidecar, "%d %s\n", idx, id); err != nil {
			p.setErr(fmt.Errorf("failed to append to block list: %w", err))
		}
	}
}

// errUploadBroken: the upload's temp file has holes that can no longer be filled; it must be reset.
type errUploadBroken struct{ err error }

func (e errUploadBroken) Error() string { return "resumable upload state lost: " + e.err.Error() }

// loadSidecar rebuilds the state of an upload with holes after a fileserver restart (or after the
// idle state was dropped). Every listed block must still exist in the block store.
func loadSidecar(storeID, tmpFile string, fsize int64) (*preIndex, error) {
	f, err := os.OpenFile(sidecarPath(tmpFile), os.O_RDWR|os.O_APPEND, 0600)
	if err != nil {
		return nil, err
	}
	gcID, err := preIndexGCID(storeID)
	if err != nil {
		f.Close()
		return nil, err
	}
	p := newPreIndex(storeID, gcID, fsize)
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		fields := strings.Fields(sc.Text())
		if len(fields) != 2 || len(fields[1]) != 40 {
			continue // a torn last line
		}
		idx, err := strconv.ParseInt(fields[0], 10, 64)
		if err != nil || idx < 0 || idx >= int64(len(p.ids)) {
			continue
		}
		p.ids[idx] = fields[1]
	}
	if err := sc.Err(); err != nil {
		f.Close()
		return nil, err
	}
	bs := int64(option.FixedBlockSize)
	for _, id := range p.ids {
		if id == "" {
			break
		}
		if ok, err := blockmgr.Exists(storeID, id); err != nil || !ok {
			f.Close()
			return nil, fmt.Errorf("block %s of the upload is gone", id)
		}
		p.scheduled += bs
	}
	// ids past the contiguous prefix belong to a chunk that never completed; they are indexed again.
	for i := p.scheduled / bs; i < int64(len(p.ids)); i++ {
		p.ids[i] = ""
	}
	p.sidecar = f
	return p, nil
}

// getPreIndex returns the indexing state of tmpFile, creating or rebuilding it; nil when the upload
// is not eligible (encrypted library, unknown total size). An error means the upload must be reset.
func getPreIndex(repoID, tmpFile string, fsm *recvData) (*preIndex, error) {
	preIndexOnce.Do(preIndexInit)
	if v, ok := preIndexes.Load(tmpFile); ok {
		return v.(*preIndex), nil
	}
	sparse := hasSidecar(tmpFile)
	if !sparse && (fsm.fsize <= 0 || option.FixedBlockSize == 0) {
		return nil, nil
	}
	storeID, eligible := preIndexGetRepo(repoID)
	if storeID == "" || (!eligible && !sparse) {
		if sparse {
			return nil, errUploadBroken{fmt.Errorf("library not found")}
		}
		return nil, nil
	}
	var p *preIndex
	if sparse {
		var err error
		if p, err = loadSidecar(storeID, tmpFile, fsm.fsize); err != nil {
			return nil, errUploadBroken{err}
		}
	} else {
		gcID, err := preIndexGCID(storeID)
		if err != nil {
			return nil, nil
		}
		p = newPreIndex(storeID, gcID, fsm.fsize)
	}
	if v, loaded := preIndexes.LoadOrStore(tmpFile, p); loaded {
		p.closeSidecar()
		p = v.(*preIndex)
	}
	return p, nil
}

// preIndexReset removes a broken upload: temp file, sidecar, database record, state.
func preIndexReset(repoID, filePath, tmpFile string) {
	if v, ok := preIndexes.LoadAndDelete(tmpFile); ok {
		p := v.(*preIndex)
		p.wg.Wait()
		p.closeSidecar()
	}
	os.Remove(tmpFile)
	os.Remove(sidecarPath(tmpFile))
	repomgr.DelUploadTmpFile(repoID, filePath)
}

// chunkReceiver takes one chunk's bytes. With an indexing state, complete blocks go to the block store
// (not to the temp file); otherwise every byte goes to the temp file, as upstream.
type chunkReceiver struct {
	f        *os.File
	p        *preIndex
	tmpFile  string
	bufStart int64 // absolute offset of buf[0]; a multiple of the block size
	bp       *[]byte
	n        int
}

// newChunkReceiver starts receiving a chunk at fsm.rstart into tmpFile (f is open for writing).
func newChunkReceiver(repoID, tmpFile string, fsm *recvData, f *os.File) (*chunkReceiver, *appError) {
	t := &chunkReceiver{f: f, tmpFile: tmpFile}
	p, err := getPreIndex(repoID, tmpFile, fsm)
	if err != nil {
		return nil, &appError{err, "Internal error.\n", http.StatusInternalServerError}
	}
	if p == nil {
		if _, err := f.Seek(fsm.rstart, io.SeekStart); err != nil {
			return nil, &appError{err, "Internal error.\n", http.StatusInternalServerError}
		}
		return t, nil
	}
	bs := int64(option.FixedBlockSize)
	p.mu.Lock()
	if p.busy {
		p.mu.Unlock()
		return nil, &appError{nil, "Upload offset is invalid.\n", http.StatusBadRequest}
	}
	if p.err != nil || fsm.rstart < p.scheduled || fsm.fsize != p.fsize {
		err := p.err
		if err == nil {
			err = fmt.Errorf("chunk at %d does not match the upload state (indexed %d, size %d/%d)",
				fsm.rstart, p.scheduled, fsm.fsize, p.fsize)
		}
		p.mu.Unlock()
		return nil, &appError{errUploadBroken{err}, "Internal error.\n", http.StatusInternalServerError}
	}
	p.busy = true
	p.lastUsed = time.Now()
	if p.sidecar == nil {
		sc, err := os.OpenFile(sidecarPath(tmpFile), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0600)
		if err != nil {
			p.busy = false
			p.mu.Unlock()
			return nil, &appError{err, "Internal error.\n", http.StatusInternalServerError}
		}
		p.sidecar = sc
		// blocks already indexed in memory (none, or read back before this patch's first chunk)
		for i, id := range p.ids {
			if id != "" {
				fmt.Fprintf(sc, "%d %s\n", i, id)
			}
		}
	}
	p.mu.Unlock()
	// Complete blocks already in the file (written in full before this state existed): read back.
	full := fsm.rstart / bs * bs
	if full > p.scheduled {
		p.schedule(tmpFile, full, false)
	}
	t.p, t.bufStart = p, full
	t.bp = getBlockBuf(bs)
	if tail := fsm.rstart - full; tail > 0 {
		n, err := f.ReadAt((*t.bp)[:tail], full)
		if int64(n) != tail {
			if err == nil {
				err = io.ErrUnexpectedEOF
			}
			t.release()
			return nil, &appError{errUploadBroken{err}, "Internal error.\n", http.StatusInternalServerError}
		}
		t.n = int(tail)
	}
	return t, nil
}

func (t *chunkReceiver) Write(b []byte) (int, error) {
	if t.p == nil {
		return t.f.Write(b)
	}
	buf := *t.bp
	data := b
	for len(data) > 0 {
		c := copy(buf[t.n:], data)
		t.n += c
		data = data[c:]
		if t.n == len(buf) {
			if err := t.dispatch(); err != nil {
				return len(b) - len(data), err
			}
			buf = *t.bp
		}
	}
	return len(b), nil
}

// dispatch hashes and stores the full buffer in the background and starts a new one.
func (t *chunkReceiver) dispatch() error {
	p, bs := t.p, int64(option.FixedBlockSize)
	idx := t.bufStart / bs
	if idx >= int64(len(p.ids)) {
		return fmt.Errorf("chunk data beyond the declared file size")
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
			p.setErr(err)
			return
		}
		p.record(idx, id)
	}()
	t.bufStart += bs
	t.n = 0
	t.bp = getBlockBuf(bs)
	return nil
}

func (t *chunkReceiver) release() {
	if t.p != nil {
		t.p.mu.Lock()
		t.p.busy = false
		t.p.lastUsed = time.Now()
		t.p.mu.Unlock()
	}
	if t.bp != nil {
		putBlockBuf(t.bp)
	}
	t.p, t.bp = nil, nil
}

// end finishes the chunk, also after a failed or cut-off request: the blocks received so far are
// waited for, then the incomplete tail is written and the temp file extended to cover all bytes
// received, so the client resumes where the data stops. An errUploadBroken means: reset the upload.
func (t *chunkReceiver) end() error {
	if t.p == nil {
		return nil
	}
	p := t.p
	defer t.release()
	p.wg.Wait()
	p.mu.Lock()
	err := p.err
	p.mu.Unlock()
	if err != nil {
		return errUploadBroken{err}
	}
	if t.n > 0 {
		if _, err := t.f.WriteAt((*t.bp)[:t.n], t.bufStart); err != nil {
			return errUploadBroken{err}
		}
	} else if err := t.f.Truncate(t.bufStart); err != nil {
		return errUploadBroken{err}
	}
	p.mu.Lock()
	if t.bufStart > p.scheduled {
		p.scheduled = t.bufStart
	}
	p.mu.Unlock()
	return nil
}

// schedule queues jobs that read complete blocks in [p.scheduled, written) back from the temp file
// (real data there, never holes); with final, also the last partial block.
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
				p.setErr(err)
				return
			}
			p.record(off/bs, id)
		}()
	}
	if end > p.scheduled {
		p.scheduled = (end + bs - 1) / bs * bs
	}
}

// preIndexFinish completes the index of tmpFile after its last chunk and writes the seafile object.
// ok false and err nil: no state, the caller indexes the file itself (only allowed without a
// sidecar). err non-nil: the upload must be reset.
func preIndexFinish(ctx context.Context, tmpFile string, version int) (fileID string, size int64, ok bool, err error) {
	v, found := preIndexes.LoadAndDelete(tmpFile)
	if !found {
		if hasSidecar(tmpFile) {
			return "", 0, false, errUploadBroken{fmt.Errorf("no state for an upload with holes")}
		}
		return "", 0, false, nil
	}
	p := v.(*preIndex)
	defer p.closeSidecar()
	sparse := hasSidecar(tmpFile)
	fail := func(e error) (string, int64, bool, error) {
		p.wg.Wait()
		if sparse {
			return "", 0, false, errUploadBroken{e}
		}
		log.Infof("background index of %s not used: %v", tmpFile, e)
		return "", 0, false, nil
	}
	fi, err := os.Stat(tmpFile)
	if err != nil {
		return fail(err)
	}
	if fi.Size() != p.fsize || p.fsize == 0 {
		return fail(fmt.Errorf("temp file size %d, declared %d", fi.Size(), p.fsize))
	}
	p.schedule(tmpFile, fi.Size(), true)
	done := make(chan struct{})
	go func() { p.wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-ctx.Done():
		return fail(ctx.Err())
	}
	p.mu.Lock()
	perr := p.err
	ids := append([]string(nil), p.ids...)
	p.mu.Unlock()
	if perr != nil {
		return fail(perr)
	}
	for i, id := range ids {
		if id == "" {
			return fail(fmt.Errorf("block %d missing", i))
		}
	}
	// A GC run since the upload started may have removed blocks nothing referenced yet.
	if gcID, err := preIndexGCID(p.storeID); err != nil {
		return fail(err)
	} else if gcID != p.gcID {
		for _, id := range ids {
			if ok, err := blockmgr.Exists(p.storeID, id); err != nil || !ok {
				return fail(fmt.Errorf("block %s removed by a GC run during the upload", id))
			}
		}
	}
	id, err := preIndexWriteFile(p.storeID, version, p.fsize, ids)
	if err != nil {
		return fail(fmt.Errorf("failed to write seafile: %w", err))
	}
	return id, p.fsize, true, nil
}
