package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha1"
	"encoding/hex"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/haiwen/seafile-server/fileserver/blockmgr"
)

// Simulates a resumable upload in uneven chunks: background ids must equal upstream's fixed blocks.
func TestPreIndexMatchesFixedBlocks(t *testing.T) {
	blkbufSetup(t)
	preIndexOnce.Do(preIndexInit)
	bs := 1 << 23
	data := make([]byte, 5*bs+3<<20+11)
	rand.Read(data)
	tmp := filepath.Join(t.TempDir(), "upload")
	f, err := os.Create(tmp)
	if err != nil {
		t.Fatal(err)
	}
	gc := "gc-1"
	preIndexGCID = func(string) (string, error) { return gc, nil }
	var gotIDs []string
	preIndexWriteFile = func(store string, ver int, size int64, ids []string) (string, error) {
		gotIDs = ids
		return "seafile-id", nil
	}
	p := newPreIndex(blkbufTestRepo, gc, int64(len(data)))
	preIndexes.Store(tmp, p)
	// chunks not aligned to blocks
	for off := 0; off < len(data); {
		end := off + 5<<20 + 333
		if end > len(data) {
			end = len(data)
		}
		f.Write(data[off:end])
		if end < len(data) {
			p.schedule(tmp, int64(end), false)
		}
		off = end
	}
	f.Close()
	id, size, ok := preIndexFinish(context.Background(), tmp, 1)
	if !ok || id != "seafile-id" || size != int64(len(data)) {
		t.Fatalf("finish: ok=%v id=%s size=%d", ok, id, size)
	}
	var got bytes.Buffer
	for i, bid := range gotIDs {
		end := (i + 1) * bs
		if end > len(data) {
			end = len(data)
		}
		sum := sha1.Sum(data[i*bs : end])
		if bid != hex.EncodeToString(sum[:]) {
			t.Fatalf("block %d id %s", i, bid)
		}
		if err := blockmgr.Read(blkbufTestRepo, bid, &got); err != nil {
			t.Fatal(err)
		}
	}
	if !bytes.Equal(got.Bytes(), data) {
		t.Fatal("content differs")
	}
	if _, ok := preIndexes.Load(tmp); ok {
		t.Fatal("state not removed")
	}
}

func TestPreIndexFallsBack(t *testing.T) {
	blkbufSetup(t)
	preIndexOnce.Do(preIndexInit)
	preIndexWriteFile = func(string, int, int64, []string) (string, error) { return "x", nil }
	data := make([]byte, 3<<23)
	rand.Read(data)
	tmp := filepath.Join(t.TempDir(), "u")
	os.WriteFile(tmp, data, 0600)
	// GC ran in between
	preIndexGCID = func(string) (string, error) { return "gc-2", nil }
	p := newPreIndex(blkbufTestRepo, "gc-1", int64(len(data)))
	preIndexes.Store(tmp, p)
	p.schedule(tmp, int64(len(data)), false)
	if _, _, ok := preIndexFinish(context.Background(), tmp, 1); ok {
		t.Fatal("gc change must fall back")
	}
	// size mismatch (client declared a different total)
	preIndexGCID = func(string) (string, error) { return "gc-1", nil }
	p = newPreIndex(blkbufTestRepo, "gc-1", int64(len(data))+1)
	preIndexes.Store(tmp, p)
	if _, _, ok := preIndexFinish(context.Background(), tmp, 1); ok {
		t.Fatal("size mismatch must fall back")
	}
	// no state (fileserver restarted mid-upload)
	if _, _, ok := preIndexFinish(context.Background(), tmp, 1); ok {
		t.Fatal("missing state must fall back")
	}
	// read error (temp file vanished)
	p = newPreIndex(blkbufTestRepo, "gc-1", int64(len(data)))
	preIndexes.Store(tmp+"-gone", p)
	p.schedule(tmp+"-gone", int64(len(data)), false)
	if _, _, ok := preIndexFinish(context.Background(), tmp+"-gone", 1); ok {
		t.Fatal("index error must fall back")
	}
}

// Chunks written through blockTee (in-memory indexing), including a state created mid-upload
// (blocks already in the file are read back) and odd write sizes.
func TestBlockTee(t *testing.T) {
	blkbufSetup(t)
	preIndexOnce.Do(preIndexInit)
	bs := 1 << 23
	data := make([]byte, 6*bs+5<<20+3)
	rand.Read(data)
	tmp := filepath.Join(t.TempDir(), "upload")
	f, err := os.Create(tmp)
	if err != nil {
		t.Fatal(err)
	}
	preIndexGCID = func(string) (string, error) { return "g", nil }
	var gotIDs []string
	preIndexWriteFile = func(store string, ver int, size int64, ids []string) (string, error) {
		gotIDs = ids
		return "sf", nil
	}
	chunk := 9<<20 + 77
	first := true
	for off := 0; off < len(data); {
		end := off + chunk
		if end > len(data) {
			end = len(data)
		}
		fsm := &recvData{rstart: int64(off), rend: int64(end - 1), fsize: int64(len(data))}
		// state appears only at the second chunk: the first chunk's full block must be read back
		if off > 0 && first {
			preIndexes.Store(tmp, newPreIndex(blkbufTestRepo, "g", int64(len(data))))
			first = false
		}
		var w io.Writer = f
		var tee *blockTee
		if !first {
			tee = preIndexTee("repo", tmp, fsm, f)
			w = tee
		}
		// odd-sized writes
		for p := off; p < end; {
			q := p + 100003
			if q > end {
				q = end
			}
			if _, err := w.Write(data[p:q]); err != nil {
				t.Fatal(err)
			}
			p = q
		}
		if tee != nil {
			tee.done()
		}
		off = end
	}
	f.Close()
	id, size, ok := preIndexFinish(context.Background(), tmp, 1)
	if !ok || id != "sf" || size != int64(len(data)) {
		t.Fatalf("finish: ok=%v size=%d", ok, size)
	}
	for i, bid := range gotIDs {
		end := (i + 1) * bs
		if end > len(data) {
			end = len(data)
		}
		sum := sha1.Sum(data[i*bs : end])
		if bid != hex.EncodeToString(sum[:]) {
			t.Fatalf("block %d id %s", i, bid)
		}
		var got bytes.Buffer
		if err := blockmgr.Read(blkbufTestRepo, bid, &got); err != nil || !bytes.Equal(got.Bytes(), data[i*bs:end]) {
			t.Fatalf("block %d content: %v", i, err)
		}
	}
}
