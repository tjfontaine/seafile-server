package objstore

import (
	"bytes"
	"crypto/rand"
	"io"
	"os"
	"path/filepath"
	"testing"
	"testing/iotest"
)

func TestCopyCoalesced(t *testing.T) {
	data := make([]byte, 8<<20+12345)
	rand.Read(data)
	dir := t.TempDir()
	readers := map[string]func() io.Reader{
		"bytes.Reader": func() io.Reader { return bytes.NewReader(data) },
		"half":         func() io.Reader { return iotest.HalfReader(bytes.NewReader(data)) },
		"data+EOF":     func() io.Reader { return iotest.DataErrReader(bytes.NewReader(data)) },
		"empty":        func() io.Reader { return bytes.NewReader(nil) },
	}
	for name, mk := range readers {
		want := data
		if name == "empty" {
			want = nil
		}
		p := filepath.Join(dir, name)
		f, err := os.Create(p)
		if err != nil {
			t.Fatal(err)
		}
		if err := copyCoalesced(f, mk()); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		f.Close()
		got, _ := os.ReadFile(p)
		if !bytes.Equal(got, want) {
			t.Fatalf("%s: content differs", name)
		}
	}
}

func TestCopyCoalescedReadError(t *testing.T) {
	f, err := os.Create(filepath.Join(t.TempDir(), "x"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	r := io.MultiReader(bytes.NewReader(make([]byte, 3<<20)), iotest.ErrReader(io.ErrUnexpectedEOF))
	if err := copyCoalesced(f, r); err == nil {
		t.Fatal("expected the read error")
	}
}
