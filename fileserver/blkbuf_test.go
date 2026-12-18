package main

import (
	"bytes"
	"crypto/rand"
	"crypto/sha1"
	"encoding/hex"
	"io"
	"mime/multipart"
	"net/http"
	"os"
	"path/filepath"
	"testing"

	"github.com/haiwen/seafile-server/fileserver/blockmgr"
	"github.com/haiwen/seafile-server/fileserver/option"
)

const blkbufTestRepo = "b1f2a3c4-0000-4000-8000-000000000001"

func blkbufSetup(t testing.TB) {
	option.FixedBlockSize = 1 << 23
	dir := t.TempDir()
	blockmgr.Init(dir, dir)
}

// makeRawBlksRequest builds an upload-raw-blks style multipart request whose
// "file" parts are named by their sha1.
func makeRawBlksRequest(t testing.TB, sizes []int) (*http.Request, [][]byte, []string) {
	var body bytes.Buffer
	mw := multipart.NewWriter(&body)
	var datas [][]byte
	var ids []string
	for _, n := range sizes {
		d := make([]byte, n)
		rand.Read(d)
		sum := sha1.Sum(d)
		id := hex.EncodeToString(sum[:])
		w, err := mw.CreateFormFile("file", id)
		if err != nil {
			t.Fatal(err)
		}
		w.Write(d)
		datas = append(datas, d)
		ids = append(ids, id)
	}
	mw.Close()
	r, _ := http.NewRequest("POST", "/upload-raw-blks-api/x", &body)
	r.Header.Set("Content-Type", mw.FormDataContentType())
	return r, datas, ids
}

func TestSha1Chunked(t *testing.T) {
	for _, n := range []int{0, 1, hashChunk - 1, hashChunk, hashChunk + 1, 3*hashChunk + 7, 1 << 23} {
		d := make([]byte, n)
		rand.Read(d)
		if sha1Chunked(d) != sha1.Sum(d) {
			t.Fatalf("sha1Chunked differs for size %d", n)
		}
	}
}

func TestStoreRawBlockParts(t *testing.T) {
	blkbufSetup(t)
	r, datas, ids := makeRawBlksRequest(t, []int{1 << 23, 1 << 23, 3<<20 + 5, 10 << 20, 1})
	mr, err := r.MultipartReader()
	if err != nil {
		t.Fatal(err)
	}
	if appErr := storeRawBlockParts(blkbufTestRepo, mr); appErr != nil {
		t.Fatal(appErr.Error, appErr.Message)
	}
	for i, id := range ids {
		var got bytes.Buffer
		if err := blockmgr.Read(blkbufTestRepo, id, &got); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got.Bytes(), datas[i]) {
			t.Fatalf("block %d content differs", i)
		}
	}
}

func TestStoreRawBlockPartsMismatch(t *testing.T) {
	blkbufSetup(t)
	var body bytes.Buffer
	mw := multipart.NewWriter(&body)
	bad := "0000000000000000000000000000000000000000"
	w, _ := mw.CreateFormFile("file", bad)
	w.Write([]byte("not the block you named"))
	mw.Close()
	mr := multipart.NewReader(&body, mw.Boundary())
	appErr := storeRawBlockParts(blkbufTestRepo, mr)
	if appErr == nil || appErr.Code != http.StatusInternalServerError {
		t.Fatalf("expected 500 for id mismatch, got %+v", appErr)
	}
	if ok, _ := blockmgr.Exists(blkbufTestRepo, bad); ok {
		t.Fatal("mismatched block was written")
	}
}

func TestStoreRawBlockPartsTooLarge(t *testing.T) {
	blkbufSetup(t)
	r, _, _ := makeRawBlksRequest(t, []int{maxRawBlockSize + 1})
	mr, _ := r.MultipartReader()
	appErr := storeRawBlockParts(blkbufTestRepo, mr)
	if appErr == nil || appErr.Code != seafHTTPResTooLarge {
		t.Fatalf("expected too-large error, got %+v", appErr)
	}
}

func TestStoreRawBlockPartsEmpty(t *testing.T) {
	blkbufSetup(t)
	var body bytes.Buffer
	mw := multipart.NewWriter(&body)
	mw.WriteField("file", "a value, not a file")
	mw.Close()
	appErr := storeRawBlockParts(blkbufTestRepo, multipart.NewReader(&body, mw.Boundary()))
	if appErr == nil || appErr.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for no file parts, got %+v", appErr)
	}
}

// oldRawBlks is the v13.0.32 upload-raw-blks body handling (ParseMultipartForm
// spill + bytes.Buffer per block + sha1.Sum), kept only to compare.
func oldRawBlks(r *http.Request) {
	r.ParseMultipartForm(1 << 20)
	defer r.MultipartForm.RemoveAll()
	for _, fh := range r.MultipartForm.File["file"] {
		var buf bytes.Buffer
		f, _ := fh.Open()
		buf.ReadFrom(f)
		f.Close()
		sha1.Sum(buf.Bytes())
	}
}

func newRawBlks(r *http.Request) {
	mr, _ := r.MultipartReader()
	for {
		part, err := mr.NextPart()
		if err != nil {
			return
		}
		data, bp, _ := readBlockPart(part)
		sha1Chunked(data)
		putBlockBuf(bp)
	}
}

// benchRawBlks measures one 4 x 8 MiB request per iteration, without the
// final block write (common to both).
func benchRawBlks(b *testing.B, fn func(*http.Request)) {
	option.FixedBlockSize = 1 << 23
	tmpl, _, _ := makeRawBlksRequest(b, []int{1 << 23, 1 << 23, 1 << 23, 1 << 23})
	body, _ := io.ReadAll(tmpl.Body)
	b.SetBytes(int64(len(body)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		r, _ := http.NewRequest("POST", "/upload-raw-blks-api/x", bytes.NewReader(body))
		r.Header.Set("Content-Type", tmpl.Header.Get("Content-Type"))
		fn(r)
	}
}

func BenchmarkRawBlksOld(b *testing.B) { benchRawBlks(b, oldRawBlks) }
func BenchmarkRawBlksNew(b *testing.B) { benchRawBlks(b, newRawBlks) }

func TestChunkFile(t *testing.T) {
	blkbufSetup(t)
	dir := t.TempDir()

	data := make([]byte, 2*(1<<23)+3<<20+7)
	rand.Read(data)
	path := filepath.Join(dir, "upload")
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	var got bytes.Buffer
	for off := 0; off < len(data); off += 1 << 23 {
		end := off + 1<<23
		if end > len(data) {
			end = len(data)
		}
		sum := sha1.Sum(data[off:end])
		want := hex.EncodeToString(sum[:])
		id, err := chunkFile(chunkingData{repoID: blkbufTestRepo, filePath: path, offset: int64(off)})
		if err != nil {
			t.Fatal(err)
		}
		if id != want {
			t.Fatalf("block at %d: id %s, want %s", off, id, want)
		}
		if err := blockmgr.Read(blkbufTestRepo, id, &got); err != nil {
			t.Fatal(err)
		}
	}
	if !bytes.Equal(got.Bytes(), data) {
		t.Fatal("reassembled content differs")
	}
}
