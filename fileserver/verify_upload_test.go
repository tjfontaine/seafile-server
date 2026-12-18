package main

import (
	"bytes"
	"compress/zlib"
	"crypto/rand"
	"crypto/sha1"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/haiwen/seafile-server/fileserver/blockmgr"
)

func sha1hex(b []byte) string { s := sha1.Sum(b); return hex.EncodeToString(s[:]) }

func randBytes(t *testing.T, n int) []byte {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		t.Fatal(err)
	}
	return b
}

func readBlock(t *testing.T, id string) []byte {
	var buf bytes.Buffer
	if err := blockmgr.Read(blkbufTestRepo, id, &buf); err != nil {
		t.Fatalf("read %s: %v", id, err)
	}
	return buf.Bytes()
}

func TestVerifiedBlockWriteGood(t *testing.T) {
	blkbufSetup(t)
	d := randBytes(t, 3<<20+17)
	id := sha1hex(d)
	if err := writeVerifiedBlock(blkbufTestRepo, id, bytes.NewReader(d)); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(readBlock(t, id), d) {
		t.Fatal("stored block differs")
	}
	if ok, err := storedBlockIntact(blkbufTestRepo, id); err != nil || !ok {
		t.Fatalf("intact=%v err=%v", ok, err)
	}
}

func TestVerifiedBlockWriteMismatchStoresNothing(t *testing.T) {
	blkbufSetup(t)
	good := randBytes(t, 1<<20)
	id := sha1hex(good)
	bad := make([]byte, 1<<20)
	err := writeVerifiedBlock(blkbufTestRepo, id, bytes.NewReader(bad))
	if !errors.Is(err, errBlockMismatch) {
		t.Fatalf("want errBlockMismatch, got %v", err)
	}
	if ok, _ := blockmgr.Exists(blkbufTestRepo, id); ok {
		t.Fatal("mismatched block was stored")
	}
	// the right content still goes in afterwards
	if err := writeVerifiedBlock(blkbufTestRepo, id, bytes.NewReader(good)); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(readBlock(t, id), good) {
		t.Fatal("stored block differs")
	}
}

func TestVerifiedBlockWriteTruncatedBody(t *testing.T) {
	blkbufSetup(t)
	d := randBytes(t, 1<<20)
	id := sha1hex(d)
	err := writeVerifiedBlock(blkbufTestRepo, id, bytes.NewReader(d[:len(d)-1]))
	if !errors.Is(err, errBlockMismatch) {
		t.Fatalf("want errBlockMismatch, got %v", err)
	}
	if ok, _ := blockmgr.Exists(blkbufTestRepo, id); ok {
		t.Fatal("truncated block was stored")
	}
}

func TestVerifiedBlockWriteTooLarge(t *testing.T) {
	blkbufSetup(t)
	r := io.LimitReader(zeroReader{}, maxSyncBlockSize+1)
	err := writeVerifiedBlock(blkbufTestRepo, "0123456789012345678901234567890123456789", r)
	if !errors.Is(err, errSyncBlockTooLarge) {
		t.Fatalf("want errSyncBlockTooLarge, got %v", err)
	}
}

type zeroReader struct{}

func (zeroReader) Read(p []byte) (int, error) {
	for i := range p {
		p[i] = 0
	}
	return len(p), nil
}

func TestEmptyBlockVerifies(t *testing.T) {
	blkbufSetup(t)
	id := sha1hex(nil)
	if err := writeVerifiedBlock(blkbufTestRepo, id, bytes.NewReader(nil)); err != nil {
		t.Fatal(err)
	}
}

func TestStoredBlockDamageDetectedAndHealed(t *testing.T) {
	blkbufSetup(t)
	d := randBytes(t, 2<<20)
	id := sha1hex(d)
	// Simulate a block poisoned before this patch: wrong bytes under the id.
	if err := blockmgr.Write(blkbufTestRepo, id, bytes.NewReader(make([]byte, 2<<20))); err != nil {
		t.Fatal(err)
	}
	if ok, err := storedBlockIntact(blkbufTestRepo, id); err != nil || ok {
		t.Fatalf("damage not detected: intact=%v err=%v", ok, err)
	}
	if err := writeVerifiedBlock(blkbufTestRepo, id, bytes.NewReader(d)); err != nil {
		t.Fatal(err)
	}
	if ok, err := storedBlockIntact(blkbufTestRepo, id); err != nil || !ok {
		t.Fatalf("not healed: intact=%v err=%v", ok, err)
	}
}

func TestVerifiedBlockLeavesNoTempFiles(t *testing.T) {
	dir := t.TempDir()
	blockmgr.Init(dir, dir)
	d := randBytes(t, 1<<20)
	_ = writeVerifiedBlock(blkbufTestRepo, sha1hex(d), bytes.NewReader(make([]byte, 10)))
	left, _ := os.ReadDir(filepath.Join(dir, "tmpfiles"))
	if len(left) != 0 {
		t.Fatalf("temp files left behind: %d", len(left))
	}
}

func zlibOf(t *testing.T, b []byte) []byte {
	var out bytes.Buffer
	w := zlib.NewWriter(&out)
	w.Write(b)
	w.Close()
	return out.Bytes()
}

func TestVerifyFSObject(t *testing.T) {
	js := []byte(`{"dirents":[],"type":3,"version":1}`)
	id := sha1hex(js)
	if err := verifyFSObject(id, zlibOf(t, js)); err != nil {
		t.Fatalf("good object rejected: %v", err)
	}
	if err := verifyFSObject(sha1hex([]byte("other")), zlibOf(t, js)); err == nil {
		t.Fatal("object under the wrong id accepted")
	}
	if err := verifyFSObject(id, js); err == nil {
		t.Fatal("uncompressed object accepted")
	}
	if err := verifyFSObject(id, []byte("not a real fs object")); err == nil {
		t.Fatal("garbage accepted")
	}
}

func TestCheckCommitID(t *testing.T) {
	id := sha1hex([]byte("c"))
	if err := checkCommitID(id, id); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{"", "..", "../../../../tmp/x", sha1hex([]byte("d")), id[:39]} {
		if err := checkCommitID(id, bad); err == nil {
			t.Fatalf("accepted body id %q", bad)
		}
	}
}
