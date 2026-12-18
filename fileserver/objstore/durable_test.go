package objstore

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
)

// A written object must be durable before anything can refer to it: its content is fsynced
// before the rename that publishes it, and the directory holding the new name is fsynced after.
func TestWriteSyncsFileBeforeRenameAndDirAfter(t *testing.T) {
	for _, objType := range []string{"blocks", "fs", "commits"} {
		t.Run(objType, func(t *testing.T) {
			dir := t.TempDir()
			b, err := newFSBackend(dir, objType)
			if err != nil {
				t.Fatal(err)
			}
			const repo = "b1f2a3c4-0000-4000-8000-000000000001"
			const id = "0123456789abcdef0123456789abcdef01234567"
			final := filepath.Join(dir, "storage", objType, repo, id[:2], id[2:])
			var events []string
			oldFile, oldDir := syncFile, syncDir
			defer func() { syncFile, syncDir = oldFile, oldDir }()
			syncFile = func(f *os.File) error {
				if _, err := os.Stat(final); err == nil {
					events = append(events, "file-synced-after-publish")
				} else {
					events = append(events, "file")
				}
				return nil
			}
			syncDir = func(p string) error {
				if _, err := os.Stat(final); err != nil {
					events = append(events, "dir-synced-before-publish")
				} else {
					events = append(events, "dir:"+p)
				}
				return nil
			}
			SetDurable(true)
			if err := b.write(repo, id, bytes.NewReader([]byte("x")), false); err != nil {
				t.Fatal(err)
			}
			if len(events) < 2 || events[0] != "file" || events[1] != "dir:"+filepath.Dir(final) {
				t.Fatalf("sync order: %v", events)
			}
			for _, e := range events {
				if e == "file-synced-after-publish" || e == "dir-synced-before-publish" {
					t.Fatalf("sync order: %v", events)
				}
			}
		})
	}
}

func TestWriteNotDurableWhenDisabled(t *testing.T) {
	dir := t.TempDir()
	b, _ := newFSBackend(dir, "blocks")
	calls := 0
	oldFile, oldDir := syncFile, syncDir
	defer func() { syncFile, syncDir = oldFile, oldDir; SetDurable(true) }()
	syncFile = func(*os.File) error { calls++; return nil }
	syncDir = func(string) error { calls++; return nil }
	SetDurable(false)
	if err := b.write("b1f2a3c4-0000-4000-8000-000000000001", "0123456789abcdef0123456789abcdef01234567", bytes.NewReader([]byte("x")), false); err != nil {
		t.Fatal(err)
	}
	if calls != 0 {
		t.Fatalf("%d syncs with durability off", calls)
	}
}

func TestWriteFailsWhenSyncFails(t *testing.T) {
	dir := t.TempDir()
	b, _ := newFSBackend(dir, "fs")
	oldFile := syncFile
	defer func() { syncFile = oldFile }()
	syncFile = func(*os.File) error { return os.ErrInvalid }
	SetDurable(true)
	err := b.write("b1f2a3c4-0000-4000-8000-000000000001", "0123456789abcdef0123456789abcdef01234567", bytes.NewReader([]byte("x")), false)
	if err == nil {
		t.Fatal("write succeeded although fsync failed")
	}
	if ok, _ := b.exists("b1f2a3c4-0000-4000-8000-000000000001", "0123456789abcdef0123456789abcdef01234567"); ok {
		t.Fatal("object published although fsync failed")
	}
}
