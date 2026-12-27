package main

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"github.com/haiwen/seafile-server/fileserver/blockmgr"
	"github.com/haiwen/seafile-server/fileserver/option"
	"os"
	"path/filepath"
	"testing"
)

func TestDirectResume(t *testing.T) {
	e := newSessionTestEnv(t)
	t.Setenv("SEAF_DIRECT_BLOCKS", "1")
	blockmgr.Init(absDataDir, absDataDir)
	option.UploadSessionMaxChunk = 32 << 20
	data := randBytes(t, 17<<20+123)
	sum := fmt.Sprintf("%x", sha256.Sum256(data))
	_, v := e.create(sessTokA, map[string]interface{}{"parent_dir": "/docs", "file_name": "movie.bin", "size": len(data), "sha256": sum})
	id := v["session_id"].(string)
	off := 0
	for _, end := range []int{9 << 20, 10 << 20, len(data)} {
		if code, b := e.put(sessTokA, id, off, data[off:end]); code != 200 {
			t.Fatal(code, b)
		}
		if _, err := os.Stat(filepath.Join(sessionDir(id), "data")); !os.IsNotExist(err) {
			t.Fatal("monolithic spool still exists")
		}
		t.Setenv("SEAF_DIRECT_BLOCKS", "0")
		if code, b := e.do("GET", sessTokA, "", id, nil, nil); code != 200 || b["offset"] != float64(end) {
			t.Fatal(code, b)
		}
		if code, _ := e.put(sessTokA, id, off, data[off:end]); code != 409 {
			t.Fatal(code)
		}
		off = end
	}
	for i := 0; i < 2; i++ {
		if code, b := e.do("POST", sessTokA, "/commit", id, nil, nil); code != 200 || b["already_committed"] != (i == 1) {
			t.Fatal(code, b)
		}
	}
	if e.commits != 1 {
		t.Fatal(e.commits)
	}
	for len(data) > 0 {
		n := min(len(data), 8<<20)
		var got bytes.Buffer
		if err := blockmgr.Read(blkbufTestRepo, sha1hex(data[:n]), &got); err != nil || !bytes.Equal(got.Bytes(), data[:n]) {
			t.Fatal(err)
		}
		data = data[n:]
	}
}
