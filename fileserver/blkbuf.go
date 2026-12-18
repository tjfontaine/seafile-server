package main

// Reusable block buffers and preemption-friendly hashing for the upload paths.
//
// Before this, every uploaded block was read into a fresh buffer (a zero-sized
// bytes.Buffer growing by doubling in indexRawBlocks, a fresh make([]byte, 8 MiB)
// in chunkFile). On a 4-core ARM NAS that allocation rate kept the GC running
// continuously, and the GC's stack scans then spun sending SIGURG to goroutines
// stuck in long non-preemptible assembly (memclr/memmove of multi-MiB buffers,
// sha1 over a whole 8 MiB block).

import (
	"crypto/sha1"
	"sync"

	"github.com/haiwen/seafile-server/fileserver/option"
)

// hashChunk bounds how long one sha1 assembly call runs (about 0.3 ms at
// ~800 MB/s), so the goroutine reaches a preemption point often.
const hashChunk = 256 << 10

var blockBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, 0, int(option.FixedBlockSize))
		return &b
	},
}

// getBlockBuf returns a buffer of length size. Buffers up to FixedBlockSize
// come from the pool; larger ones are allocated and not pooled.
func getBlockBuf(size int64) *[]byte {
	if size <= int64(option.FixedBlockSize) {
		bp := blockBufPool.Get().(*[]byte)
		if int64(cap(*bp)) >= size {
			*bp = (*bp)[:size]
			return bp
		}
		// FixedBlockSize changed since the buffer was made; drop it.
	}
	b := make([]byte, size)
	return &b
}

// putBlockBuf returns a buffer to the pool. The caller must not keep any
// reference to its contents.
func putBlockBuf(bp *[]byte) {
	if bp == nil || cap(*bp) != int(option.FixedBlockSize) {
		return
	}
	*bp = (*bp)[:0]
	blockBufPool.Put(bp)
}

// sha1Chunked is sha1.Sum(p), fed in hashChunk pieces.
func sha1Chunked(p []byte) [sha1.Size]byte {
	h := sha1.New()
	for len(p) > 0 {
		n := len(p)
		if n > hashChunk {
			n = hashChunk
		}
		h.Write(p[:n])
		p = p[n:]
	}
	var sum [sha1.Size]byte
	h.Sum(sum[:0])
	return sum
}
