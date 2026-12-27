package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sync"
)

// Direct sessions are isolated until the normal GC-fenced commit. The only
// authoritative cursor is the atomically replaced, synced meta.json. Files
// beyond it may survive a killed PUT and are replaced, never modified in place.
const directSize = 8 << 20

type directCheckpoint struct {
	Offset int64
	Tail   bool
}

func directDir(s *uploadSession) string { return filepath.Join(sessionDir(s.ID), "parts") }
func partPath(s *uploadSession, i int64) string {
	return filepath.Join(directDir(s), partName(i))
}
func partName(i int64) string {
	return fmt.Sprintf("part-%016x", i)
}
func tailPath(s *uploadSession, b bool) string {
	return filepath.Join(directDir(s), fmt.Sprintf("tail-%t", b))
}
func syncDirectDir(p string) error {
	d, e := os.Open(p)
	if e != nil {
		return e
	}
	defer d.Close()
	return d.Sync()
}
func initDirect(s *uploadSession) error {
	if err := os.Mkdir(directDir(s), 0700); err != nil {
		return err
	}
	for _, p := range []string{sessionsRoot(), filepath.Dir(sessionsRoot()), absDataDir} {
		if err := syncDirectDir(p); err != nil {
			return err
		}
	}
	return nil
}
func writePart(path string, data []byte) (*os.File, error) {
	// Under the exclusive session lock only uncheckpointed destinations are replaced.
	if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return nil, err
	}
	_, err = f.Write(data)
	if err != nil {
		f.Close()
		return nil, err
	}
	return f, nil
}
func readPart(path string, n int64) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	b := make([]byte, n)
	return b, readExactPart(f, b)
}

func readExactPart(f *os.File, b []byte) error {
	if _, err := io.ReadFull(f, b); err != nil {
		return err
	}
	var x [1]byte
	if _, err := io.ReadFull(f, x[:]); err != io.EOF {
		return errors.New("unexpected block suffix")
	}
	return nil
}

// Limit writeback across sessions. Each request has at most two writes in
// flight plus the buffer currently being received. Always join before unlock.
var directSlots = make(chan struct{}, 4)

// A slow sync holds a descriptor, not an upload buffer or a write lane.
var directFlushes = make(chan struct{}, 8)

func receiveParts(ctx context.Context, s *uploadSession, in io.Reader, length int64) (directCheckpoint, error) {
	cp := *s.Direct
	start := cp.Offset
	if start < 0 || start > s.Size {
		return cp, errors.New("invalid checkpoint")
	}
	var wg sync.WaitGroup
	defer wg.Wait()
	var once sync.Once
	var failed error
	lanes := make(chan struct{}, 2)
	for cp.Offset < s.Size {
		if err := ctx.Err(); err != nil {
			return cp, err
		}
		idx := cp.Offset / directSize
		prefix := cp.Offset % directSize
		buf := make([]byte, min(int64(directSize), s.Size-idx*directSize))
		if prefix > 0 {
			old, e := readPart(tailPath(s, cp.Tail), prefix)
			if e != nil {
				return cp, e
			}
			copy(buf, old)
		}
		n, e := io.ReadFull(in, buf[prefix:])
		if e != nil && e != io.EOF && e != io.ErrUnexpectedEOF {
			return cp, e
		}
		if n == 0 {
			break
		}
		cp.Offset += int64(n)
		buf = buf[:int(prefix)+n]
		dst := partPath(s, idx)
		if cp.Offset%directSize != 0 && cp.Offset < s.Size {
			cp.Tail = !cp.Tail
			dst = tailPath(s, cp.Tail)
		}
		lanes <- struct{}{}
		directFlushes <- struct{}{}
		directSlots <- struct{}{}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-directFlushes }()
			f, err := writePart(dst, buf)
			buf = nil
			<-directSlots
			<-lanes
			if err == nil {
				err = errors.Join(f.Sync(), f.Close())
			}
			if err != nil {
				once.Do(func() { failed = err })
			}
		}()
		if e != nil {
			break
		}
	}
	var extra [1]byte
	if n, e := io.ReadFull(in, extra[:]); e != io.EOF || n != 0 {
		if e != nil {
			return cp, e
		}
		return cp, io.ErrUnexpectedEOF
	}
	if length >= 0 && cp.Offset-start != length {
		return cp, io.ErrUnexpectedEOF
	}
	wg.Wait()
	if failed != nil {
		return cp, failed
	}
	if err := ctx.Err(); err != nil {
		return cp, err
	}
	return cp, syncDirectDir(directDir(s))
}
func putDirect(w http.ResponseWriter, r *http.Request, s *uploadSession, limit int64) *appError {
	cp, err := receiveParts(r.Context(), s, http.MaxBytesReader(w, r.Body, limit), r.ContentLength)
	if err != nil {
		var large *http.MaxBytesError
		if errors.As(err, &large) {
			return sessionError(w, 413, "chunk_too_large", "chunk too large", map[string]interface{}{"offset": s.Direct.Offset})
		}
		if errors.Is(err, io.ErrUnexpectedEOF) || r.Context().Err() != nil || isNetworkErr(err) {
			return &appError{nil, "", 400}
		}
		return &appError{err, "", 500}
	}
	next := *s
	next.Direct = &cp
	next.Updated = sessionNow().Unix()
	if err := saveSession(&next); err != nil {
		return &appError{err, "", 500}
	}
	*s = next
	scheduleReadback(s)
	writeSessionJSON(w, 200, s.view())
	return nil
}

// Revalidate persisted bytes, not just the network stream. Never expose a
// block to other sessions before validation. A same-dataset link avoids a
// second data write; EXDEV and conflicting preexisting contents fail closed.
func indexDirect(ctx context.Context, s *uploadSession, store string, version int) (indexedUpload, error) {
	var zero indexedUpload
	if s.Direct.Offset != s.Size || s.Size <= 0 || store == "" || store == "." || store == ".." || filepath.Base(store) != store {
		return zero, errors.New("invalid direct session")
	}
	h := sha256.New()
	var ids []string
	var start int64
	if p := takePrefix(ctx, s); p != nil {
		h, ids, start = p.h, p.ids, p.bytes
	}
	// One block-ID worker overlaps ordered SHA-256 with the next disk read.
	// Each buffer is reusable only after both hashers finish with it.
	work := make(chan []byte, 1)
	done := make(chan string, 2)
	var worker sync.WaitGroup
	worker.Add(1)
	go func() {
		defer worker.Done()
		for b := range work {
			sum := sha1Chunked(b)
			done <- hex.EncodeToString(sum[:])
		}
	}()
	defer func() { close(work); worker.Wait() }()
	var buffers [2][]byte
	pending := 0
	for off := start; off < s.Size; {
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		if pending == 2 {
			ids = append(ids, <-done)
			pending--
		}
		i := (off / directSize) % 2
		n := min(int64(directSize), s.Size-off)
		if buffers[i] == nil {
			buffers[i] = make([]byte, n)
		}
		b := buffers[i][:n]
		f, err := os.Open(partPath(s, off/directSize))
		if err != nil {
			return zero, err
		}
		err = readExactPart(f, b)
		f.Close()
		if err != nil {
			return zero, err
		}
		work <- b
		pending++
		h.Write(b)
		off += int64(len(b))
	}
	for ; pending > 0; pending-- {
		ids = append(ids, <-done)
	}
	digest := hex.EncodeToString(h.Sum(nil))
	if digest != s.SHA256 {
		return zero, &uploadHashMismatch{digest}
	}
	root := filepath.Join(absDataDir, "storage", "blocks", store)
	dirty := map[string]bool{}
	for i, id := range ids {
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		dir := filepath.Join(root, id[:2])
		dst := filepath.Join(dir, id[2:])
		src := partPath(s, int64(i))
		if !dirty[dir] {
			if err := os.MkdirAll(dir, 0755); err != nil {
				return zero, err
			}
			dirty[dir] = true
		}
		if err := os.Link(src, dst); err != nil {
			if !os.IsExist(err) {
				return zero, err
			}
			n := min(int64(directSize), s.Size-int64(i)*directSize)
			a, e := readPart(src, n)
			if e != nil {
				return zero, e
			}
			b, e := readPart(dst, n)
			if e != nil {
				return zero, e
			}
			if !bytes.Equal(a, b) {
				return zero, errors.New("existing block content mismatch")
			}
		}
	}
	for dir := range dirty {
		if err := syncDirectDir(dir); err != nil {
			return zero, err
		}
	}
	for _, d := range []string{root, filepath.Dir(root)} {
		if err := syncDirectDir(d); err != nil {
			return zero, err
		}
	}
	id, err := writeSeafile(store, version, s.Size, ids)
	return indexedUpload{id, s.Size, digest}, err
}
