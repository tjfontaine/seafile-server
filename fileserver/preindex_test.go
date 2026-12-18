package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha1"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/haiwen/seafile-server/fileserver/blockmgr"
)

const tbs = 1 << 23

type upTest struct {
	t       *testing.T
	data    []byte
	tmp     string
	gotIDs  []string
	gc      string
	elig    bool
	dataDir string
}

func newUpTest(t *testing.T, size int) *upTest {
	blkbufSetup(t)
	preIndexOnce.Do(preIndexInit)
	u := &upTest{t: t, data: make([]byte, size), gc: "gc-1", elig: true}
	rand.Read(u.data)
	u.tmp = filepath.Join(t.TempDir(), "upload")
	if err := os.WriteFile(u.tmp, nil, 0600); err != nil {
		t.Fatal(err)
	}
	preIndexGCID = func(string) (string, error) { return u.gc, nil }
	preIndexGetRepo = func(string) (string, bool) { return blkbufTestRepo, u.elig }
	preIndexWriteFile = func(store string, ver int, size int64, ids []string) (string, error) {
		u.gotIDs = ids
		return "seafile-id", nil
	}
	t.Cleanup(func() { preIndexes.Delete(u.tmp) })
	return u
}

// chunk sends data[off:end] as one Content-Range chunk, in odd-sized writes, through a chunkReceiver.
// cut > 0 stops after that many bytes (a request cut off mid-chunk).
func (u *upTest) chunk(off, end, cut int) error {
	fsm := &recvData{rstart: int64(off), rend: int64(end - 1), fsize: int64(len(u.data))}
	f, err := os.OpenFile(u.tmp, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	defer f.Close()
	if fi, _ := f.Stat(); fi.Size() != int64(off) {
		u.t.Fatalf("chunk at %d but temp file size %d", off, fi.Size())
	}
	rcv, appErr := newChunkReceiver("repo", u.tmp, fsm, f)
	if appErr != nil {
		return appErr.Error
	}
	stop := end
	if cut > 0 {
		stop = off + cut
	}
	for p := off; p < stop; {
		q := p + 100003
		if q > stop {
			q = stop
		}
		if _, err := rcv.Write(u.data[p:q]); err != nil {
			rcv.end()
			return err
		}
		p = q
	}
	return rcv.end()
}

func (u *upTest) send(chunk int) {
	for off := 0; off < len(u.data); off += chunk {
		end := off + chunk
		if end > len(u.data) {
			end = len(u.data)
		}
		if err := u.chunk(off, end, 0); err != nil {
			u.t.Fatalf("chunk at %d: %v", off, err)
		}
	}
}

func (u *upTest) checkFinish() {
	fi, err := os.Stat(u.tmp)
	if err != nil || fi.Size() != int64(len(u.data)) {
		u.t.Fatalf("temp file size: %v %v", fi, err)
	}
	id, size, ok, err := preIndexFinish(context.Background(), u.tmp, 1)
	if err != nil || !ok || id != "seafile-id" || size != int64(len(u.data)) {
		u.t.Fatalf("finish: ok=%v err=%v size=%d", ok, err, size)
	}
	var got bytes.Buffer
	for i, bid := range u.gotIDs {
		end := (i + 1) * tbs
		if end > len(u.data) {
			end = len(u.data)
		}
		sum := sha1.Sum(u.data[i*tbs : end])
		if bid != hex.EncodeToString(sum[:]) {
			u.t.Fatalf("block %d id %s", i, bid)
		}
		if err := blockmgr.Read(blkbufTestRepo, bid, &got); err != nil {
			u.t.Fatal(err)
		}
	}
	if !bytes.Equal(got.Bytes(), u.data) {
		u.t.Fatal("content differs")
	}
}

func dropState(tmp string) {
	if v, ok := preIndexes.LoadAndDelete(tmp); ok {
		p := v.(*preIndex)
		p.wg.Wait()
		p.closeSidecar()
	}
}

func TestChunkReceiverUnaligned(t *testing.T) {
	u := newUpTest(t, 6*tbs+5<<20+3)
	u.send(9<<20 + 77)
	if !hasSidecar(u.tmp) {
		t.Fatal("no sidecar")
	}
	u.checkFinish()
}

func TestChunkReceiverAligned64MiB(t *testing.T) {
	u := newUpTest(t, 20*tbs+1234)
	u.send(64 << 20)
	u.checkFinish()
}

func TestChunkReceiverSingleChunk(t *testing.T) {
	u := newUpTest(t, 3<<20)
	u.send(64 << 20)
	u.checkFinish()
}

// The fileserver restarts between chunks (state gone): rebuilt from the sidecar, with a torn line.
func TestChunkReceiverRecovers(t *testing.T) {
	u := newUpTest(t, 7*tbs+999)
	chunk := 10 << 20
	for off, n := 0, 0; off < len(u.data); off, n = off+chunk, n+1 {
		end := off + chunk
		if end > len(u.data) {
			end = len(u.data)
		}
		if n == 2 || n == 4 {
			dropState(u.tmp)
			if n == 4 {
				f, _ := os.OpenFile(sidecarPath(u.tmp), os.O_WRONLY|os.O_APPEND, 0)
				f.WriteString("17 deadbe") // torn line
				f.Close()
			}
		}
		if err := u.chunk(off, end, 0); err != nil {
			t.Fatalf("chunk %d: %v", n, err)
		}
	}
	u.gc = "gc-2" // a GC ran, blocks still there: accepted
	u.checkFinish()
}

// A request cut off mid-chunk: the client resumes at the temp file's new size.
func TestChunkReceiverCutOff(t *testing.T) {
	u := newUpTest(t, 5*tbs+77)
	if err := u.chunk(0, 24<<20, 0); err != nil {
		t.Fatal(err)
	}
	if err := u.chunk(24<<20, 48<<20, 13<<20+5); err != nil {
		t.Fatal(err)
	}
	fi, _ := os.Stat(u.tmp)
	resume := int(fi.Size())
	if resume != 24<<20+13<<20+5 {
		t.Fatalf("resume at %d", resume)
	}
	if err := u.chunk(resume, len(u.data), 0); err != nil {
		t.Fatal(err)
	}
	u.checkFinish()
}

// A block removed (e.g. by GC) while the state was dropped: the upload must be reset, never indexed
// from the temp file.
func TestChunkReceiverBrokenAfterGC(t *testing.T) {
	u := newUpTest(t, 4*tbs+5)
	if err := u.chunk(0, 2*tbs+100, 0); err != nil {
		t.Fatal(err)
	}
	dropState(u.tmp)
	sum := sha1.Sum(u.data[:tbs])
	id := hex.EncodeToString(sum[:])
	removeBlockForTest(t, id)
	err := u.chunk(2*tbs+100, len(u.data), 0)
	var broken errUploadBroken
	if !errors.As(err, &broken) {
		t.Fatalf("want errUploadBroken, got %v", err)
	}
	if _, _, ok, err := preIndexFinish(context.Background(), u.tmp, 1); ok || err == nil {
		t.Fatal("finish on a sparse upload without state must fail")
	}
}

// GC ran and removed a block while the state stayed in memory: finish fails (reset), not falls back.
func TestChunkReceiverFinishGCMissing(t *testing.T) {
	u := newUpTest(t, 3*tbs+5)
	u.send(16 << 20)
	sum := sha1.Sum(u.data[:tbs])
	id := hex.EncodeToString(sum[:])
	removeBlockForTest(t, id)
	u.gc = "gc-2"
	if _, _, ok, err := preIndexFinish(context.Background(), u.tmp, 1); ok || err == nil {
		t.Fatalf("want failure, ok=%v err=%v", ok, err)
	}
}

// Encrypted library (not eligible): every byte goes to the temp file, the caller indexes it.
func TestChunkReceiverIneligible(t *testing.T) {
	u := newUpTest(t, 2*tbs+9)
	u.elig = false
	u.send(5 << 20)
	got, _ := os.ReadFile(u.tmp)
	if !bytes.Equal(got, u.data) || hasSidecar(u.tmp) {
		t.Fatal("temp file must hold all data, no sidecar")
	}
	if _, _, ok, err := preIndexFinish(context.Background(), u.tmp, 1); ok || err != nil {
		t.Fatalf("ok=%v err=%v", ok, err)
	}
}

// An upload begun before this code (full data in the temp file, no state): continued sparse.
func TestChunkReceiverMidUploadUpgrade(t *testing.T) {
	u := newUpTest(t, 5*tbs+321)
	first := 2*tbs + 4096
	if err := os.WriteFile(u.tmp, u.data[:first], 0600); err != nil {
		t.Fatal(err)
	}
	for off := first; off < len(u.data); off += 7 << 20 {
		end := off + 7<<20
		if end > len(u.data) {
			end = len(u.data)
		}
		if err := u.chunk(off, end, 0); err != nil {
			t.Fatal(err)
		}
	}
	u.checkFinish()
}

func TestChunkReceiverRejectsOverlong(t *testing.T) {
	u := newUpTest(t, tbs+5)
	big := append(append([]byte(nil), u.data...), make([]byte, 2*tbs)...)
	u.data = big
	fsm := &recvData{rstart: 0, rend: int64(tbs + 4), fsize: int64(tbs + 5)}
	f, _ := os.OpenFile(u.tmp, os.O_RDWR, 0)
	defer f.Close()
	rcv, appErr := newChunkReceiver("repo", u.tmp, fsm, f)
	if appErr != nil {
		t.Fatal(appErr.Error)
	}
	_, err := io.Copy(rcv, bytes.NewReader(big))
	endErr := rcv.end()
	if err == nil || !strings.Contains(err.Error(), "beyond") {
		t.Fatalf("want an error for data beyond the declared size, got %v (end %v)", err, endErr)
	}
}

// removeBlockForTest deletes a block file from the test block store (as a GC run would).
func removeBlockForTest(t *testing.T, id string) {
	t.Helper()
	removed := false
	filepath.Walk(os.TempDir(), func(p string, info os.FileInfo, err error) error {
		if err == nil && !info.IsDir() && strings.Contains(p, blkbufTestRepo) &&
			(filepath.Base(p) == id[2:] || filepath.Base(p) == id) {
			if os.Remove(p) == nil {
				removed = true
			}
		}
		return nil
	})
	if !removed {
		t.Fatalf("block %s not found", id)
	}
	if ok, _ := blockmgr.Exists(blkbufTestRepo, id); ok {
		t.Fatalf("block %s still exists", id)
	}
}
