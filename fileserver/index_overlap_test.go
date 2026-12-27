package main

import (
	"context"
	"crypto/sha256"
	"fmt"
	"github.com/haiwen/seafile-server/fileserver/blockmgr"
	"github.com/haiwen/seafile-server/fileserver/fsmgr"
	"github.com/haiwen/seafile-server/fileserver/option"
	"io"
	"math/rand"
	"os"
	"runtime"
	"sync"
	"testing"
)

// Flush idle sync.Pool buffers between blocks to simulate memory pressure.
type pressureContext struct{ context.Context }

func (c pressureContext) Err() error { runtime.GC(); runtime.GC(); return c.Context.Err() }
func setupIndexTest(t testing.TB, threads uint32) {
	old, bs := option.MaxIndexingThreads, option.FixedBlockSize
	t.Cleanup(func() { option.MaxIndexingThreads, option.FixedBlockSize = old, bs })
	option.MaxIndexingThreads = threads
	option.FixedBlockSize = 8 << 20
	dir := t.TempDir()
	blockmgr.Init(dir, dir)
	fsmgr.Init(dir, dir, 1<<20)
}
func sampleIndexFile(t testing.TB, n int64, seed int64) (string, string) {
	f, e := os.CreateTemp(t.TempDir(), "input")
	if e != nil {
		t.Fatal(e)
	}
	h := sha256.New()
	_, e = io.CopyN(io.MultiWriter(f, h), rand.New(rand.NewSource(seed)), n)
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	if e != nil {
		t.Fatal(e)
	}
	return f.Name(), fmt.Sprintf("%x", h.Sum(nil))
}
func TestIndexBufferPressure(t *testing.T) {
	setupIndexTest(t, 1)
	path, sum := sampleIndexFile(t, 48<<20, 1)
	var a, b runtime.MemStats
	runtime.ReadMemStats(&a)
	_, err := indexBlocks(pressureContext{context.Background()}, blkbufTestRepo, 1, path, nil, nil, sum)
	if err != nil {
		t.Fatal(err)
	}
	runtime.ReadMemStats(&b)
	if n := b.TotalAlloc - a.TotalAlloc; n > 20<<20 {
		t.Fatalf("one writer allocated %d bytes", n)
	}
}
func TestIndexConcurrentPlain(t *testing.T) {
	setupIndexTest(t, 3)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range 3 {
		path, sum := sampleIndexFile(t, 24<<20+37, int64(i))
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			u, e := indexBlocks(context.Background(), blkbufTestRepo, 1, path, nil, nil, sum)
			if e != nil {
				t.Error(e)
				return
			}
			o, e := fsmgr.GetSeafile(blkbufTestRepo, u.id)
			if e != nil {
				t.Error(e)
				return
			}
			h := sha256.New()
			for _, id := range o.BlkIDs {
				if e := blockmgr.Read(blkbufTestRepo, id, h); e != nil {
					t.Error(e)
					return
				}
			}
			if fmt.Sprintf("%x", h.Sum(nil)) != sum {
				t.Error("stored bytes differ")
			}
		}()
	}
	close(start)
	wg.Wait()
}
func BenchmarkIndexPlain256(b *testing.B) {
	for _, threads := range []uint32{1, 3} {
		b.Run(fmt.Sprint(threads), func(b *testing.B) {
			path, sum := sampleIndexFile(b, 256<<20, 42)
			b.SetBytes(256 << 20)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				setupIndexTest(b, threads)
				b.StartTimer()
				if _, err := indexBlocks(context.Background(), blkbufTestRepo, 1, path, nil, nil, sum); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
