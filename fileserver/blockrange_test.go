package main

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"testing"
)

// A client resuming an interrupted block download asks for the rest with Range.
func TestServeBlockRange(t *testing.T) {
	commitBlocksSetup(t)
	ids := putTestBlocks(t, 100000)
	var whole bytes.Buffer
	w := httptest.NewRecorder()
	serveBlock(w, httptest.NewRequest("GET", "/", nil), blkbufTestRepo, ids[0], 100000)
	if w.Code != http.StatusOK || w.Body.Len() != 100000 {
		t.Fatalf("whole block: %d, %d bytes", w.Code, w.Body.Len())
	}
	whole.Write(w.Body.Bytes())

	r := httptest.NewRequest("GET", "/", nil)
	r.Header.Set("Range", "bytes=60000-")
	w = httptest.NewRecorder()
	serveBlock(w, r, blkbufTestRepo, ids[0], 100000)
	if w.Code != http.StatusPartialContent {
		t.Fatalf("range: want 206, got %d", w.Code)
	}
	if !bytes.Equal(w.Body.Bytes(), whole.Bytes()[60000:]) {
		t.Fatalf("range body: %d bytes, wrong content", w.Body.Len())
	}
	if got := w.Header().Get("Content-Range"); got != "bytes 60000-99999/100000" {
		t.Fatalf("Content-Range %q", got)
	}

	r.Header.Set("Range", "bytes=200000-")
	w = httptest.NewRecorder()
	serveBlock(w, r, blkbufTestRepo, ids[0], 100000)
	if w.Code != http.StatusRequestedRangeNotSatisfiable {
		t.Fatalf("range past the end: want 416, got %d", w.Code)
	}
}
