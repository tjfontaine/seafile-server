package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha1"
	"encoding/hex"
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
