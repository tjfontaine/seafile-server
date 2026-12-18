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

func TestIndexRawBlocks(t *testing.T) {
	blkbufSetup(t)
	r, datas, ids := makeRawBlksRequest(t, []int{1 << 23, 1 << 23, 3<<20 + 5, 10 << 20, 1})
	if err := r.ParseMultipartForm(1 << 20); err != nil {
		t.Fatal(err)
	}
	defer r.MultipartForm.RemoveAll()
	if err := indexRawBlocks(blkbufTestRepo, ids, r.MultipartForm.File["file"]); err != nil {
		t.Fatal(err)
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

func TestIndexRawBlocksMismatch(t *testing.T) {
	blkbufSetup(t)
	r, _, _ := makeRawBlksRequest(t, []int{4096})
	if err := r.ParseMultipartForm(1 << 20); err != nil {
		t.Fatal(err)
	}
	defer r.MultipartForm.RemoveAll()
	bad := "0000000000000000000000000000000000000000"
	if err := indexRawBlocks(blkbufTestRepo, []string{bad}, r.MultipartForm.File["file"]); err == nil {
		t.Fatal("expected id mismatch error")
	}
	if ok, _ := blockmgr.Exists(blkbufTestRepo, bad); ok {
		t.Fatal("mismatched block was written")
	}
}

// oldIndexRawBlock is the v13.0.32 per-block body of indexRawBlocks, kept
// here only to compare allocations.
func oldIndexRawBlock(handler *multipart.FileHeader) [sha1.Size]byte {
	var buf bytes.Buffer
	f, _ := handler.Open()
	buf.ReadFrom(f)
	f.Close()
	return sha1.Sum(buf.Bytes())
}

func newIndexRawBlock(handler *multipart.FileHeader) [sha1.Size]byte {
	bp := getBlockBuf(handler.Size)
	defer putBlockBuf(bp)
	f, _ := handler.Open()
	defer f.Close()
	if _, err := io.ReadFull(f, *bp); err != nil {
		panic(err)
	}
	return sha1Chunked(*bp)
}

func benchRead(b *testing.B, fn func(*multipart.FileHeader) [sha1.Size]byte) {
	option.FixedBlockSize = 1 << 23
	r, _, _ := makeRawBlksRequest(b, []int{1 << 23, 1 << 23, 1 << 23, 1 << 23})
	if err := r.ParseMultipartForm(1 << 20); err != nil {
		b.Fatal(err)
	}
	defer r.MultipartForm.RemoveAll()
	fhs := r.MultipartForm.File["file"]
	b.SetBytes(4 << 23)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for _, fh := range fhs {
			fn(fh)
		}
	}
}

func BenchmarkRawBlockReadOld(b *testing.B) { benchRead(b, oldIndexRawBlock) }
func BenchmarkRawBlockReadNew(b *testing.B) { benchRead(b, newIndexRawBlock) }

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
