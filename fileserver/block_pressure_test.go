package main

import (
	"bytes"
	"io"
	"testing"

	"github.com/haiwen/seafile-server/fileserver/option"
)

func TestSmallBlockBudget(t *testing.T) {
	blkbufSetup(t)
	for _, n := range []int{1, 4096, 4097, 65536, 65537, 1 << 20, 8 << 20} {
		bp := getBlockBuf(int64(n))
		if len(*bp) != n || cap(*bp) > max(4096, n*16) {
			t.Errorf("%d bytes used capacity %d", n, cap(*bp))
		}
		putBlockBuf(bp)
	}
}

func TestRawPartBudget(t *testing.T) {
	old := option.FixedBlockSize
	t.Cleanup(func() { option.FixedBlockSize = old })
	blkbufSetup(t)
	for _, n := range []int{0, 1, 65535, 65536, 65537, 8 << 20, 8<<20 + 1, 10 << 20} {
		src := bytes.Repeat([]byte{0xa5}, n)
		got, bp, err := readBlockPart(bytes.NewReader(src))
		if err != nil || !bytes.Equal(got, src) {
			t.Fatalf("size %d: %v", n, err)
		}
		if n <= 65536 && cap(got) > 65536 {
			t.Errorf("raw %d held %d", n, cap(got))
		}
		putBlockBuf(bp)
	}
	option.FixedBlockSize = 128 << 20
	got, bp, err := readBlockPart(io.LimitReader(zeroStream{}, maxRawBlockSize+1))
	defer putBlockBuf(bp)
	if err != errBlockTooLarge || got != nil {
		t.Errorf("raw cap not enforced: %d, %v", len(got), err)
	}
}

type zeroStream struct{}

func (zeroStream) Read(p []byte) (int, error) { clear(p); return len(p), nil }

func BenchmarkRawOverflow(b *testing.B) {
	blkbufSetup(b)
	b.ReportAllocs()
	for b.Loop() {
		_, bp, err := readBlockPart(io.LimitReader(zeroStream{}, 10<<20))
		putBlockBuf(bp)
		if err != nil {
			b.Fatal(err)
		}
	}
}
