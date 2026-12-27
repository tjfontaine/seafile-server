package main

import (
	"context"
	"crypto/sha256"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/haiwen/seafile-server/fileserver/fsmgr"
	"github.com/haiwen/seafile-server/fileserver/option"
	"github.com/haiwen/seafile-server/fileserver/repomgr"
)

func TestUploadReceipt(t *testing.T) {
	sum := strings.Repeat("b", 64)
	for _, tc := range []struct {
		asked, actual  string
		encrypted, ack bool
	}{
		{sum, sum, false, true}, {sum, sum, true, false}, {"", sum, false, false}, {sum, "", false, false}, {sum, strings.Repeat("a", 64), false, false},
	} {
		w := httptest.NewRecorder()
		uploadReceipt(w, tc.asked, tc.encrypted, []indexedUpload{{digest: tc.actual}})
		if (w.Header().Get(uploadDigestHeader) == sum) != tc.ack {
			t.Fatal(tc)
		}
	}
}

func TestUploadDigestRejectAmbiguous(t *testing.T) {
	for _, values := range [][]string{{""}, {strings.Repeat("x", 64)}, {strings.Repeat("0", 65)}, {strings.Repeat("a", 64), strings.Repeat("a", 64)}, {strings.Repeat("a", 64)}} {
		for _, handler := range []func(http.ResponseWriter, *http.Request, *recvData, bool) *appError{doUpload, doUpdate} {
			r, _, _ := makeRawBlksRequest(t, []int{1, 2})
			for _, v := range values {
				r.Header.Add("X-Seafile-Content-SHA256", v)
			}
			e := handler(httptest.NewRecorder(), r, &recvData{rstart: -1}, false)
			if e == nil || e.Code != 400 || !strings.Contains(e.Message, "SHA256") {
				t.Fatalf("expected header rejection, got %+v", e)
			}
		}
	}
}

func TestUploadDigestResumeAfterBadLength(t *testing.T) {
	e := newSessionTestEnv(t)
	_, b := e.create(sessTokA, map[string]any{"parent_dir": "/docs", "file_name": "x", "size": 3, "sha256": "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"})
	sid := b["session_id"].(string)
	e.put(sessTokA, sid, 0, []byte("a"))
	for _, length := range []int64{2, 0, math.MaxInt64, -1} {
		body := "b"
		if length == -1 {
			body = "bcd"
		}
		r := httptest.NewRequest("PUT", "/upload-session/"+sessTokA, strings.NewReader(body))
		r.ContentLength = length
		r.Header.Set(sessionHeader, sid)
		r.Header.Set(sessionOffsetHeader, "1")
		w := httptest.NewRecorder()
		err := uploadSessionCB(w, r)
		if err == nil && w.Code < 400 {
			t.Fatalf("accepted length %d", length)
		}
		s, _ := loadSession(sid)
		if sessionOffset(s) != 1 {
			t.Fatal("advanced on bad length")
		}
	}
	e.put(sessTokA, sid, 1, []byte("bc"))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	r := httptest.NewRequest("POST", "/upload-session/"+sessTokA+"/commit", nil).WithContext(ctx)
	r.Header.Set(sessionHeader, sid)
	uploadSessionCB(httptest.NewRecorder(), r)
	if e.commits != 0 {
		t.Fatal("committed after cancellation")
	}
	if code, b := e.do("POST", sessTokA, "/commit", sid, nil, nil); code != 200 || e.commits != 1 {
		t.Fatalf("resume: %d %v", code, b)
	}
}

func TestUploadDigestChecksActualLength(t *testing.T) {
	commitBlocksSetup(t)
	old := option.MaxIndexingThreads
	option.MaxIndexingThreads = 2
	t.Cleanup(func() { option.MaxIndexingThreads = old })
	r, _, _ := makeRawBlksRequest(t, []int{3})
	if err := r.ParseMultipartForm(1024); err != nil {
		t.Fatal(err)
	}
	defer r.MultipartForm.RemoveAll()
	h := r.MultipartForm.File["file"][0]
	for _, size := range []int64{0, 2, 4, -1, math.MaxInt64} {
		h.Size = size
		if _, err := indexBlocks(r.Context(), blkbufTestRepo, 1, "", h, nil, ""); err == nil {
			t.Fatalf("accepted size %d", size)
		}
	}
}
func TestUploadDigestStreamsOrderedBlocks(t *testing.T) {
	oldDir, oldThreads, oldSize := absDataDir, option.MaxIndexingThreads, option.FixedBlockSize
	t.Cleanup(func() { absDataDir, option.MaxIndexingThreads, option.FixedBlockSize = oldDir, oldThreads, oldSize })
	commitBlocksSetup(t)
	absDataDir = t.TempDir()
	option.MaxIndexingThreads = 3
	option.FixedBlockSize = hashChunk + 13
	repo := &repomgr.Repo{ID: sessTokB, StoreID: blkbufTestRepo, Version: 1}
	for _, size := range []int{0, 17, 5 * int(option.FixedBlockSize), 6*int(option.FixedBlockSize) + 31} {
		r, data, _ := makeRawBlksRequest(t, []int{size})
		if err := r.ParseMultipartForm(1024); err != nil {
			t.Fatal(err)
		}
		defer r.MultipartForm.RemoveAll()
		part := r.MultipartForm.File["file"][0]
		want := fmt.Sprintf("%x", sha256.Sum256(data[0]))
		r.Header.Set(uploadDigestHeader, strings.ToUpper(want))
		fsm := recvData{rstart: -1}
		if err := fsm.parseUploadDigest(r); err != nil {
			t.Fatal(err)
		}
		if _, e := indexUpload(r.Context(), repo, "", part, nil, strings.Repeat("0", 64)); e == nil || e.Code != 422 {
			t.Fatalf("mismatch: %+v", e)
		}
		ctx, cancel := context.WithCancel(r.Context())
		cancel()
		if _, e := indexUpload(ctx, repo, "", part, nil, ""); e == nil {
			t.Fatal("ignored cancellation")
		}
		u, e := indexUpload(r.Context(), repo, "", part, nil, fsm.expectedDigest)
		if e != nil || u.size != int64(size) || u.digest != want {
			t.Fatalf("indexed: %+v %+v", u, e)
		}
		if size != 0 {
			obj, err := fsmgr.GetSeafile(repo.StoreID, u.id)
			if err != nil {
				t.Fatal(err)
			}
			var expectedIDs []string
			for off := 0; off < size; off += int(option.FixedBlockSize) {
				expectedIDs = append(expectedIDs, sha1hex(data[0][off:min(size, off+int(option.FixedBlockSize))]))
			}
			if !slices.Equal(obj.BlkIDs, expectedIDs) {
				t.Fatal("wrong stored block order")
			}
		}
		legacy, e := indexUpload(r.Context(), repo, "", part, nil, "")
		if e != nil || legacy != u {
			t.Fatalf("headerless index: %+v %+v", legacy, e)
		}
		repo.IsEncrypted = true
		u.remember(repo)
		if cachedFileDigest(repo.StoreID, u.id, u.size) != "" {
			t.Fatal("premature or encrypted cache write")
		}
		repo.IsEncrypted = false
		u.remember(repo)
		if cachedFileDigest(repo.StoreID, u.id, u.size) != want || cachedFileDigest(repo.ID, u.id, u.size) != "" {
			t.Fatal("wrong digest cache scope")
		}
	}
}

func TestUploadDigestEncryptedSession(t *testing.T) {
	e := newSessionTestEnv(t)
	sessionGetRepo = func(string) *repomgr.Repo { return &repomgr.Repo{IsEncrypted: true} }
	code, _ := e.create(sessTokA, map[string]any{"parent_dir": "/docs", "file_name": "x", "size": 1, "sha256": strings.Repeat("a", 64)})
	if code != 400 || countUserSessions("alice") != 0 {
		t.Fatalf("encrypted session persisted: %d", code)
	}
}

func TestUploadDigestEncryptedVerifyOnly(t *testing.T) {
	commitBlocksSetup(t)
	repo := &repomgr.Repo{IsEncrypted: true, StoreID: blkbufTestRepo, Version: 1}
	key := &seafileCrypt{key: make([]byte, 32), iv: make([]byte, 16), version: 2}
	r, data, _ := makeRawBlksRequest(t, []int{10})
	if err := r.ParseMultipartForm(1024); err != nil {
		t.Fatal(err)
	}
	defer r.MultipartForm.RemoveAll()
	part := r.MultipartForm.File["file"][0]
	want := fmt.Sprintf("%x", sha256.Sum256(data[0]))
	if _, e := indexUpload(r.Context(), repo, "", part, key, strings.Repeat("0", 64)); e == nil || e.Code != 422 {
		t.Fatalf("mismatch: %+v", e)
	}
	u, e := indexUpload(r.Context(), repo, "", part, key, want)
	if e != nil || u.digest != "" {
		t.Fatalf("encrypted: %+v %+v", u, e)
	}
}
