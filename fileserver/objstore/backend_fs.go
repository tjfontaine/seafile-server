// Implementation of file system storage backend.
package objstore

import (
	"bufio"
	"io"
	"os"
	"path"
	"sync"
	"sync/atomic"
)

// writeBufSize is the size of the writes to an object's temp file when the
// object arrives as a stream (a sync-protocol block PUT), instead of one
// write per 32 KiB network read.
const writeBufSize = 1 << 20

var writeBufPool = sync.Pool{
	New: func() any { return bufio.NewWriterSize(nil, writeBufSize) },
}

// writerOnly hides *os.File's ReadFrom, so bufio.Writer fills its buffer
// before writing.
type writerOnly struct{ io.Writer }

// copyCoalesced copies r to f in writes of up to writeBufSize. A reader that
// already holds its data (bytes.Reader, bytes.Buffer) is written directly.
func copyCoalesced(f *os.File, r io.Reader) error {
	bw := writeBufPool.Get().(*bufio.Writer)
	bw.Reset(writerOnly{f})
	_, err := io.Copy(bw, r)
	if err == nil {
		err = bw.Flush()
	}
	bw.Reset(nil)
	writeBufPool.Put(bw)
	return err
}

type fsBackend struct {
	// Path of the object directory
	objDir  string
	objType string
	tmpDir  string
}

func newFSBackend(seafileDataDir string, objType string) (*fsBackend, error) {
	objDir := path.Join(seafileDataDir, "storage", objType)
	err := os.MkdirAll(objDir, os.ModePerm)
	if err != nil {
		return nil, err
	}
	tmpDir := path.Join(seafileDataDir, "tmpfiles")
	err = os.MkdirAll(tmpDir, os.ModePerm)
	if err != nil {
		return nil, err
	}
	backend := new(fsBackend)
	backend.objDir = objDir
	backend.objType = objType
	backend.tmpDir = tmpDir
	return backend, nil
}

func (b *fsBackend) read(repoID string, objID string, w io.Writer) error {
	p := path.Join(b.objDir, repoID, objID[:2], objID[2:])
	fd, err := os.Open(p)
	if err != nil {
		return err
	}
	defer fd.Close()

	_, err = io.Copy(w, fd)
	if err != nil {
		return err
	}

	return nil
}

func (b *fsBackend) write(repoID string, objID string, r io.Reader, sync bool) error {
	parentDir := path.Join(b.objDir, repoID, objID[:2])
	p := path.Join(parentDir, objID[2:])
	_, statErr := os.Stat(parentDir)
	created := os.IsNotExist(statErr)
	err := os.MkdirAll(parentDir, os.ModePerm)
	if err != nil {
		return err
	}

	tmpDir := b.tmpDir
	if b.objType != "blocks" {
		tmpDir = parentDir
	}
	tFile, err := os.CreateTemp(tmpDir, objID+".*")
	if err != nil {
		return err
	}
	defer os.Remove(tFile.Name())
	defer tFile.Close()

	err = copyCoalesced(tFile, r)
	if err != nil {
		return err
	}

	// Durability: the content must be on stable storage before the rename publishes it, and
	// the new name must be before anything (a commit, the branch in the database) refers to
	// it. Upstream ignores the sync argument and never fsyncs, so a power loss could leave
	// the database pointing at objects that were never written.
	if durable.Load() {
		if err := syncFile(tFile); err != nil {
			return err
		}
	}
	if err := tFile.Close(); err != nil {
		return err
	}

	err = os.Rename(tFile.Name(), p)
	if err != nil {
		return err
	}

	if durable.Load() {
		if err := syncDir(parentDir); err != nil {
			return err
		}
		if created {
			// The object's directory is new (and maybe the library's): their entries must be
			// durable too. This happens once per id prefix per library.
			for _, d := range []string{path.Dir(parentDir), b.objDir} {
				if err := syncDir(d); err != nil {
					return err
				}
			}
		}
	}

	return nil
}

// durable makes every object write fsync its file before the rename and its directory after
// ([fileserver] fsync_objects, default on).
var durable atomic.Bool

func init() { durable.Store(true) }

// SetDurable turns fsync of object writes on or off.
func SetDurable(on bool) { durable.Store(on) }

var syncFile = func(f *os.File) error { return f.Sync() }

var syncDir = func(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

func (b *fsBackend) exists(repoID string, objID string) (bool, error) {
	path := path.Join(b.objDir, repoID, objID[:2], objID[2:])
	_, err := os.Stat(path)
	if err != nil {
		// Any error (not found, EACCES, EIO) means the object cannot be relied on: report it
		// absent with the error. Upstream reported true for errors other than not-found, so an
		// unreadable block counted as present for dedup and for clients' check-blocks.
		return false, err
	}
	return true, nil
}

func (b *fsBackend) stat(repoID string, objID string) (int64, error) {
	path := path.Join(b.objDir, repoID, objID[:2], objID[2:])
	fileInfo, err := os.Stat(path)
	if err != nil {
		return -1, err
	}
	return fileInfo.Size(), nil
}
