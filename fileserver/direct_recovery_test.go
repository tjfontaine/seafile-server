package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"github.com/haiwen/seafile-server/fileserver/blockmgr"
	"github.com/haiwen/seafile-server/fileserver/option"
	"math/rand"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

func fixture(t *testing.T, data []byte, mode string) (*sessionTestEnv, string) {
	e := newSessionTestEnv(t)
	t.Setenv("SEAF_DIRECT_BLOCKS", mode)
	blockmgr.Init(absDataDir, absDataDir)
	option.UploadSessionMaxChunk = 64 << 20
	c, v := e.create(sessTokA, map[string]interface{}{"parent_dir": "/docs", "file_name": "a.bin", "size": len(data), "sha256": fmt.Sprintf("%x", sha256.Sum256(data))})
	if c != 201 {
		t.Fatal(c, v)
	}
	return e, v["session_id"].(string)
}
func TestDirectCorrupt(t *testing.T) {
	data := randBytes(t, 8<<20+3)
	e, id := fixture(t, data, "1")
	if c, _ := e.put(sessTokA, id, 0, data); c != 200 {
		t.Fatal(c)
	}
	s, _ := loadSession(id)
	data[0] ^= 1
	if err := os.WriteFile(partPath(s, 0), data[:directSize], 0600); err != nil {
		t.Fatal(err)
	}
	if c, b := e.do("POST", sessTokA, "/commit", id, nil, nil); c != 422 || b["error_code"] != "hash_mismatch" || e.commits != 0 {
		t.Fatal(c, b)
	}
}
func TestDirectCrash(t *testing.T) {
	if id := os.Getenv("DIRECT_CHILD_ID"); id != "" {
		absDataDir = os.Getenv("DIRECT_CHILD_DIR")
		s, err := loadSession(id)
		if err != nil {
			t.Fatal(err)
		}
		// Simulate death after durable writes but before publishing the new checkpoint.
		if _, err := receiveParts(context.Background(), s, bytes.NewReader(make([]byte, 9<<20)), 9<<20); err != nil {
			t.Fatal(err)
		}
		os.Exit(77)
	}
	data := randBytes(t, 18<<20)
	e, id := fixture(t, data, "1")
	if c, _ := e.put(sessTokA, id, 0, data[:123]); c != 200 {
		t.Fatal(c)
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestDirectCrash$")
	cmd.Env = append(os.Environ(), "DIRECT_CHILD_ID="+id, "DIRECT_CHILD_DIR="+absDataDir)
	if err := cmd.Run(); err == nil || cmd.ProcessState.ExitCode() != 77 {
		t.Fatal(err)
	}
	if c, b := e.do("GET", sessTokA, "", id, nil, nil); c != 200 || b["offset"] != float64(123) {
		t.Fatal(c, b)
	}
	if c, _ := e.put(sessTokA, id, 123, data[123:]); c != 200 {
		t.Fatal(c)
	}
	if c, b := e.do("POST", sessTokA, "/commit", id, nil, nil); c != 200 {
		t.Fatal(c, b)
	}
}
func TestDirectConflict(t *testing.T) {
	data := randBytes(t, 4096)
	e, id := fixture(t, data, "1")
	if c, _ := e.put(sessTokA, id, 0, data); c != 200 {
		t.Fatal(c)
	}
	key := sha1hex(data)
	dst := filepath.Join(absDataDir, "storage", "blocks", blkbufTestRepo, key[:2], key[2:])
	if err := os.MkdirAll(filepath.Dir(dst), 0700); err != nil {
		t.Fatal(err)
	}
	bad := make([]byte, len(data))
	if err := os.WriteFile(dst, bad, 0600); err != nil {
		t.Fatal(err)
	}
	if c, _ := e.do("POST", sessTokA, "/commit", id, nil, nil); c != 500 || e.commits != 0 {
		t.Fatal(c)
	}
	if got, _ := os.ReadFile(dst); !bytes.Equal(got, bad) {
		t.Fatal("clobbered existing object")
	}
}
func TestDirectTiming(t *testing.T) {
	if os.Getenv("DIRECT_TIMING") == "" {
		t.Skip()
	}
	data := make([]byte, 256<<20)
	if _, err := rand.New(rand.NewSource(214)).Read(data); err != nil {
		t.Fatal(err)
	}
	var want string
	for _, mode := range []string{"0", "1", "1", "0", "0", "1"} {
		t.Run(mode, func(t *testing.T) {
			if os.Getenv("STREAM_TIMING") == "1" {
				t.Setenv("SEAF_STREAM_VERIFY", mode)
			}
			direct := mode
			if os.Getenv("STREAM_TIMING") == "1" {
				direct = "1"
			}
			e, id := fixture(t, data, direct)
			start := time.Now()
			for off := 0; off < len(data); off += 64 << 20 {
				if c, _ := e.put(sessTokA, id, off, data[off:off+64<<20]); c != 200 {
					t.Fatal(c)
				}
			}
			put := time.Since(start)
			c, v := e.do("POST", sessTokA, "/commit", id, nil, nil)
			total := time.Since(start)
			if c != 200 {
				t.Fatal(c, v)
			}
			if want == "" {
				want = v["id"].(string)
			}
			if v["id"] != want {
				t.Fatal("different file ID")
			}
			fmt.Println("timing", mode, put.Milliseconds(), total.Milliseconds())
		})
	}
}
