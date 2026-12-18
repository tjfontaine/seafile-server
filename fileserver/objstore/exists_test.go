package objstore

import (
	"os"
	"path/filepath"
	"testing"
)

// An object that cannot be checked (EACCES, EIO) must not be reported as present: callers use
// exists to skip storing an upload and to tell clients a block is already on the server.
func TestExistsIsFalseOnError(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root ignores directory permissions")
	}
	dir := t.TempDir()
	b, _ := newFSBackend(dir, "blocks")
	const repo = "b1f2a3c4-0000-4000-8000-000000000001"
	const id = "0123456789abcdef0123456789abcdef01234567"
	prefix := filepath.Join(dir, "storage", "blocks", repo, id[:2])
	if err := os.MkdirAll(prefix, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(prefix, 0); err != nil {
		t.Fatal(err)
	}
	defer os.Chmod(prefix, 0o755)
	ok, err := b.exists(repo, id)
	if ok {
		t.Fatalf("exists = true with error %v", err)
	}
	if err == nil {
		t.Fatal("no error reported for an unreadable directory")
	}
}
