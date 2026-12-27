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
	"errors"
	"io"
	"sync"

	"github.com/haiwen/seafile-server/fileserver/option"
)

// hashChunk bounds how long one sha1 assembly call runs (about 0.3 ms at
// ~800 MB/s), so the goroutine reaches a preemption point often.
const hashChunk = 256 << 10

// maxRawBlockSize caps one block part read into memory by the streaming
// upload-raw-blks path. Seafile blocks are at most ~10 MiB (CDC max).
const maxRawBlockSize = 64 << 20

var blockPools [4]sync.Pool

// Small files and final blocks should not pin a full indexing block per writer.
func blockClass(size int64) (*sync.Pool, int64) {
	fixed := int64(option.FixedBlockSize)
	if size > fixed {
		return nil, size
	}
	for i, capacity := range [...]int64{4 << 10, 64 << 10, 1 << 20, fixed} {
		if size <= capacity && capacity <= fixed {
			return &blockPools[i], capacity
		}
	}
	return nil, size
}

// getBlockBuf returns a buffer of length size. Buffers up to FixedBlockSize
// come from the pool; larger ones are allocated and not pooled.
func getBlockBuf(size int64) *[]byte {
	pool, capacity := blockClass(size)
	if pool != nil {
		if bp, ok := pool.Get().(*[]byte); ok && int64(cap(*bp)) == capacity {
			*bp = (*bp)[:size]
			return bp
		}
	}
	b := make([]byte, size, capacity)
	return &b
}

// putBlockBuf returns a buffer to the pool. The caller must not keep any
// reference to its contents.
func putBlockBuf(bp *[]byte) {
	if bp == nil {
		return
	}
	if pool, capacity := blockClass(int64(cap(*bp))); pool != nil && int64(cap(*bp)) == capacity {
		*bp = (*bp)[:0]
		pool.Put(bp)
	}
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

// readBlockPart reads all of r (one multipart part) into a pooled buffer when
// it fits, else into a new buffer, up to maxRawBlockSize. The returned slice
// aliases *bp when it fits; call putBlockBuf(bp) when done with it.
func readBlockPart(r io.Reader) (data []byte, bp *[]byte, err error) {
	bp = getBlockBuf(64 << 10)
	n := 0
	var probe [1]byte
	for {
		buf := *bp
		k, err := io.ReadFull(r, buf[n:])
		n += k
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			return buf[:n], bp, nil
		}
		if err != nil {
			return nil, bp, err
		}
		// Probe first: exact-size blocks must not trigger another allocation.
		if _, err = io.ReadFull(r, probe[:]); err == io.EOF {
			return buf, bp, nil
		} else if err != nil {
			return nil, bp, err
		}
		if n == maxRawBlockSize {
			return nil, bp, errBlockTooLarge
		}
		// Grow through the fixed and CDC sizes, then geometrically. Never
		// keep both an unbounded tail and a second assembled copy.
		next := min(2*n, maxRawBlockSize)
		if fixed := int(option.FixedBlockSize); n < fixed && fixed <= 10<<20 {
			next = fixed
		} else if n < 10<<20 {
			next = 10 << 20
		}
		larger := getBlockBuf(int64(next))
		copy(*larger, buf)
		putBlockBuf(bp)
		bp = larger
		(*bp)[n] = probe[0]
		n++
	}
}

var errBlockTooLarge = errors.New("block part is too large")
