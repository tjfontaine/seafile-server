package fsmgr

import (
	"bytes"
	"compress/zlib"
	"fmt"
	"testing"
)

func TestMetadataCompressionReuse(t *testing.T) {
	payload := bytes.Repeat([]byte(`{"version":1,"type":1}`), 12)
	allocs := testing.AllocsPerRun(40, func() {
		if _, err := compress(payload); err != nil {
			t.Fatal(err)
		}
	})
	if allocs > 8 {
		t.Errorf("%.0f allocations per warm metadata write; want <=8", allocs)
	}
	for i := 0; i < 12; i++ {
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			t.Parallel()
			data := bytes.Repeat([]byte{byte(i), 1, 2}, i*10000)
			var ref bytes.Buffer
			w := zlib.NewWriter(&ref)
			if _, err := w.Write(data); err != nil {
				t.Fatal(err)
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			got, err := compress(data)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := compress(payload); err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got, ref.Bytes()) {
				t.Fatal("metadata output changed or overwritten")
			}
		})
	}
}

func BenchmarkMetadataWrite(b *testing.B) {
	for _, count := range []int{1, 4096} {
		b.Run(fmt.Sprint(count), func(b *testing.B) {
			var data bytes.Buffer
			for i := range count {
				fmt.Fprintf(&data, `{"name":"item-%06d","size":4096,"type":1},`, i)
			}
			b.ReportAllocs()
			for b.Loop() {
				if _, err := compress(data.Bytes()); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
