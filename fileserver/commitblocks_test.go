package main

import (
	"bytes"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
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
		if _, appErr := indexExistedFileBlocks(blkbufTestRepo, 1, ids, size, false); appErr == nil || appErr.Code != http.StatusBadRequest {
			t.Fatalf("file_size %d for %d bytes of blocks: want 400, got %+v", size, 1<<20+3000, appErr)
		}
	}
	id, appErr := indexExistedFileBlocks(blkbufTestRepo, 1, ids, 1<<20+3000, false)
	if appErr != nil || len(id) != 40 {
		t.Fatalf("right size refused: %v %q", appErr, id)
	}
}

func TestCommitBlocksEncryptedAllowsPKCS7Padding(t *testing.T) {
	commitBlocksSetup(t)
	ids := putTestBlocks(t, 80) // e.g. 75-byte plaintext + 5-byte PKCS7 padding
	if id, appErr := indexExistedFileBlocks(blkbufTestRepo, 1, ids, 75, true); appErr != nil || len(id) != 40 {
		t.Fatalf("valid encrypted size refused: %v %q", appErr, id)
	}
	if _, appErr := indexExistedFileBlocks(blkbufTestRepo, 1, ids, 81, true); appErr == nil || appErr.Code != http.StatusBadRequest {
		t.Fatalf("plaintext > cipher size: want 400, got %+v", appErr)
	}
	if _, appErr := indexExistedFileBlocks(blkbufTestRepo, 1, ids, 60, true); appErr == nil || appErr.Code != http.StatusBadRequest {
		t.Fatalf("excessive padding (>16/block): want 400, got %+v", appErr)
	}
	bad := putTestBlocks(t, 75) // not a multiple of 16
	if _, appErr := indexExistedFileBlocks(blkbufTestRepo, 1, bad, 75, true); appErr == nil || appErr.Code != http.StatusBadRequest {
		t.Fatalf("unaligned encrypted block: want 400, got %+v", appErr)
	}
}

func TestCommitBlocksEmptyFileMustHaveSizeZero(t *testing.T) {
	commitBlocksSetup(t)
	if _, appErr := indexExistedFileBlocks(blkbufTestRepo, 1, nil, 10, false); appErr == nil || appErr.Code != http.StatusBadRequest {
		t.Fatalf("no blocks with file_size 10: want 400, got %+v", appErr)
	}
	if id, appErr := indexExistedFileBlocks(blkbufTestRepo, 1, nil, 0, false); appErr != nil || id != fsmgr.EmptySha1 {
		t.Fatalf("empty file refused: %v %q", appErr, id)
	}
}

func TestCommitBlocksMissingBlock(t *testing.T) {
	commitBlocksSetup(t)
	ids := putTestBlocks(t, 100)
	ids = append(ids, "0123456789012345678901234567890123456789")
	if _, appErr := indexExistedFileBlocks(blkbufTestRepo, 1, ids, 200, false); appErr == nil || appErr.Code != seafHTTPResBlockMissing {
		t.Fatalf("missing block: want %d, got %+v", seafHTTPResBlockMissing, appErr)
	}
}

// commit-blocks with expected_file_id: the commit only goes ahead while the file has that id.
func TestCommitBlocksExpectedFileID(t *testing.T) {
	commitBlocksSetup(t)
	ids := putTestBlocks(t, 4096)
	fileID, appErr := indexExistedFileBlocks(blkbufTestRepo, 1, ids, 4096, false)
	if appErr != nil {
		t.Fatal(appErr)
	}
	sub, err := fsmgr.NewSeafdir(1, []*fsmgr.SeafDirent{fsmgr.NewDirent(fileID, "a.txt", 0100644, 1, "u", 4096)})
	if err != nil {
		t.Fatal(err)
	}
	if err := fsmgr.SaveSeafdir(blkbufTestRepo, sub); err != nil {
		t.Fatal(err)
	}
	root, err := fsmgr.NewSeafdir(1, []*fsmgr.SeafDirent{fsmgr.NewDirent(sub.DirID, "docs", 040000, 1, "u", 0)})
	if err != nil {
		t.Fatal(err)
	}
	if err := fsmgr.SaveSeafdir(blkbufTestRepo, root); err != nil {
		t.Fatal(err)
	}

	if cur, ok := expectedFileMatches(blkbufTestRepo, root.DirID, "/docs/a.txt", fileID); !ok || cur != fileID {
		t.Fatalf("right id: got %q %v", cur, ok)
	}
	other := "0123456789abcdef0123456789abcdef01234567"
	if cur, ok := expectedFileMatches(blkbufTestRepo, root.DirID, "/docs/a.txt", other); ok || cur != fileID {
		t.Fatalf("stale id: got %q %v, want current %q and a conflict", cur, ok, fileID)
	}
	if cur, ok := expectedFileMatches(blkbufTestRepo, root.DirID, "/docs/gone.txt", fileID); ok || cur != "" {
		t.Fatalf("missing file: got %q %v", cur, ok)
	}
}

func TestCommitBlocksInvalidExpectedFileID(t *testing.T) {
	var body bytes.Buffer
	w := multipart.NewWriter(&body)
	for k, v := range map[string]string{"parent_dir": "/", "file_name": "a.txt", "file_size": "1",
		"commitonly": "true", "blockids": "[]", "expected_file_id": "not-an-id"} {
		w.WriteField(k, v)
	}
	w.Close()
	r := httptest.NewRequest("POST", "/upload-blks-api/x", &body)
	r.Header.Set("Content-Type", w.FormDataContentType())
	appErr := doUploadBlks(httptest.NewRecorder(), r, &recvData{repoID: blkbufTestRepo, parentDir: "/", user: "u"})
	if appErr == nil || appErr.Code != http.StatusBadRequest {
		t.Fatalf("invalid expected_file_id: want 400, got %+v", appErr)
	}
}
