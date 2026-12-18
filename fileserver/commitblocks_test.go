package main

import (
	"bytes"
	"net/http"
	"testing"

	"github.com/haiwen/seafile-server/fileserver/blockmgr"
	"github.com/haiwen/seafile-server/fileserver/fsmgr"
	"github.com/haiwen/seafile-server/fileserver/option"
)

func commitBlocksSetup(t *testing.T) {
	option.FixedBlockSize = 1 << 23
	dir := t.TempDir()
	blockmgr.Init(dir, dir)
	fsmgr.Init(dir, dir, 1<<20)
}

func putTestBlocks(t *testing.T, sizes ...int) []string {
	var ids []string
	for _, n := range sizes {
		d := randBytes(t, n)
		id := sha1hex(d)
		if err := blockmgr.Write(blkbufTestRepo, id, bytes.NewReader(d)); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	return ids
}

// commit-blocks must not create a file whose recorded size differs from its content: such a file
// is listed with the wrong size and every download of it ends short (or claims bytes it lacks).
func TestCommitBlocksRejectsWrongFileSize(t *testing.T) {
	commitBlocksSetup(t)
	ids := putTestBlocks(t, 1<<20, 3000)
	for _, size := range []int64{0, 1<<20 + 2999, 1<<20 + 3001, 5 << 20} {
		if _, appErr := indexExistedFileBlocks(blkbufTestRepo, 1, ids, size); appErr == nil || appErr.Code != http.StatusBadRequest {
			t.Fatalf("file_size %d for %d bytes of blocks: want 400, got %+v", size, 1<<20+3000, appErr)
		}
	}
	id, appErr := indexExistedFileBlocks(blkbufTestRepo, 1, ids, 1<<20+3000)
	if appErr != nil || len(id) != 40 {
		t.Fatalf("right size refused: %v %q", appErr, id)
	}
}

func TestCommitBlocksEmptyFileMustHaveSizeZero(t *testing.T) {
	commitBlocksSetup(t)
	if _, appErr := indexExistedFileBlocks(blkbufTestRepo, 1, nil, 10); appErr == nil || appErr.Code != http.StatusBadRequest {
		t.Fatalf("no blocks with file_size 10: want 400, got %+v", appErr)
	}
	if id, appErr := indexExistedFileBlocks(blkbufTestRepo, 1, nil, 0); appErr != nil || id != fsmgr.EmptySha1 {
		t.Fatalf("empty file refused: %v %q", appErr, id)
	}
}

func TestCommitBlocksMissingBlock(t *testing.T) {
	commitBlocksSetup(t)
	ids := putTestBlocks(t, 100)
	ids = append(ids, "0123456789012345678901234567890123456789")
	if _, appErr := indexExistedFileBlocks(blkbufTestRepo, 1, ids, 200); appErr == nil || appErr.Code != seafHTTPResBlockMissing {
		t.Fatalf("missing block: want %d, got %+v", seafHTTPResBlockMissing, appErr)
	}
}
