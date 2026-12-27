package fsmgr

import (
	"crypto/sha256"
	"fmt"
	"testing"
)

func importDirectory(n int) *SeafDir {
	d := &SeafDir{Version: 1}
	for i := range n {
		mode := uint32(0100644)
		if i%8 == 0 {
			mode = 0040755
		}
		d.Entries = append(d.Entries, NewDirent(fmt.Sprintf("%040x", i), fmt.Sprintf("item-%d.bin", i), mode, 1700000000, "test@example.invalid", int64(i)))
	}
	return d
}

func TestDirectoryWireBytes(t *testing.T) {
	d := importDirectory(4096)
	for i := range 256 {
		d.Entries[i].Name = string([]byte{byte(i)}) + "<>&\u2028\u2029🦊\n\"\\"
		d.Entries[i].Modifier = "\t\r<>&é"
	}
	d.Entries[1].Mtime = -1 << 63
	d.Entries[1].Size = 1<<63 - 1
	d.Entries[2].ID = "<&>"
	for _, n := range []int{4096, 2, 0} {
		d.Entries = d.Entries[:n]
		data, err := d.toJSON()
		if err != nil {
			t.Fatal(err)
		}
		// Golden bytes from the pre-streaming encoder.
		want := map[int]string{
			4096: "97cfc830e44738823998319a1d58db2ba56de97a6e0d0f3faa9bb0833a930ca7",
			2:    "ca85d2f293694f871f953daec5d229b4be093c868aa45d91e753977327c010e3",
			0:    "8356b447ce6b4f083f40d25e5f092ec18a9862b111f858f6011491c9d3d14e4a",
		}
		if fmt.Sprintf("%x", sha256.Sum256(data)) != want[n] {
			t.Errorf("directory encoding changed at %d entries", n)
		}
	}
}

func TestDirectoryAllocationBudget(t *testing.T) {
	d := importDirectory(4096)
	if n := testing.AllocsPerRun(3, func() {
		if _, err := d.toJSON(); err != nil {
			t.Fatal(err)
		}
	}); n > 16 {
		t.Fatalf("%.0f allocations for one directory", n)
	}
}

func BenchmarkImportDirectory(b *testing.B) {
	d := importDirectory(4096)
	b.ReportAllocs()
	for b.Loop() {
		if _, err := d.toJSON(); err != nil {
			b.Fatal(err)
		}
	}
}
