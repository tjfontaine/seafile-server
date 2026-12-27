package main

import (
	"bytes"
	"context"
	"crypto/sha1"
	"crypto/sha256"
	"fmt"
	"io"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
)

func TestDigestCache(t *testing.T) {
	old := absDataDir
	absDataDir = t.TempDir()
	t.Cleanup(func() { absDataDir = old })
	id := strings.Repeat("a", 40)
	sum := fmt.Sprintf("%x", sha256.Sum256([]byte("hello")))
	rememberFileDigest(sessTokA, id, 5, sum)
	if got := cachedFileDigest(sessTokA, id, 5); got != sum {
		t.Fatal(got)
	}
	for _, got := range []string{cachedFileDigest(sessTokA, id, 6), cachedFileDigest(sessTokB, id, 5), cachedFileDigest("../", id, 5), cachedFileDigest(sessTokA, "x", 5)} {
		if got != "" {
			t.Fatal(got)
		}
	}
	rememberFileDigest(sessTokA, id, 5, "bad")
	if cachedFileDigest(sessTokA, id, 5) != sum {
		t.Fatal("invalid digest accepted")
	}
	if err := os.WriteFile(digestPath(sessTokA, id), []byte("broken"), 0600); err != nil {
		t.Fatal(err)
	}
	if cachedFileDigest(sessTokA, id, 5) != "" {
		t.Fatal("corrupt cache accepted")
	}
}

func TestDigestRequest(t *testing.T) {
	for _, s := range []string{`{}`, `{"paths":["/"]}`, `{"paths":["a"]}`, `{"paths":["/a/../b"]}`, `{"paths":["/a//b"]}`, `{"paths":["/a","/a"]}`, `{"paths":["/a"]}[]`, `{"paths":[` + strings.Repeat(`"/a",`, 100) + `"/b"]}`, strings.Repeat(" ", 1<<17) + `{"paths":["/x"]}`} {
		if _, err := digestPaths(strings.NewReader(s)); err == nil {
			t.Fatal("accepted malformed request")
		}
	}
	if paths, err := digestPaths(strings.NewReader(`{"paths":["/a","/folder/📷"]}`)); err != nil || len(paths) != 2 {
		t.Fatal(paths, err)
	}
	for _, m := range []string{"GET", "POST"} {
		r := httptest.NewRequest(m, "/", nil)
		if e := fileDigestCB(httptest.NewRecorder(), r); e == nil {
			t.Fatal("anonymous access")
		}
	}
}

func TestDigestBlocks(t *testing.T) {
	key := func(s string) string { return fmt.Sprintf("%x", sha1.Sum([]byte(s))) }
	ids := []string{key("ab"), key("c"), key("ab")}
	parts := map[string]string{ids[0]: "ab", ids[1]: "c"}
	read := func(_ string, id string, w io.Writer) error {
		_, e := io.Copy(w, bytes.NewBufferString(parts[id]))
		return e
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	run := func(size int64) string { return digestBlocks(ctx, sessTokA, ids, size, read) }
	if got := run(5); got != fmt.Sprintf("%x", sha256.Sum256([]byte("abcab"))) {
		t.Fatal(got)
	}
	if run(6) != "" || run(4) != "" {
		t.Fatal("bad length accepted")
	}
	parts[ids[1]] = "x"
	if run(5) != "" {
		t.Fatal("corrupt block accepted")
	}
	parts[ids[1]] = "c"
	cancel()
	if run(5) != "" {
		t.Fatal("cancelled read")
	}
}
