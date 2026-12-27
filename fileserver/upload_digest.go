package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"os"
	"strings"

	"github.com/haiwen/seafile-server/fileserver/fsmgr"
	"github.com/haiwen/seafile-server/fileserver/option"
	"github.com/haiwen/seafile-server/fileserver/repomgr"
)

const uploadDigestHeader = "X-Seafile-Content-SHA256"

// Legacy Content-Range uploads can have sparse temp files and no binding
// between requests. Use upload sessions for resumable digest verification.
func (fsm *recvData) parseUploadDigest(r *http.Request) *appError {
	values := r.Header.Values(uploadDigestHeader)
	if len(values) == 0 {
		return nil
	}
	if len(values) != 1 || !isHex(values[0], 64) || fsm.rstart >= 0 {
		return &appError{nil, "Invalid or unsupported " + uploadDigestHeader, http.StatusBadRequest}
	}
	fsm.expectedDigest = strings.ToLower(values[0])
	return nil
}

// Only acknowledge the digest actually computed for one committed plain file.
func uploadReceipt(w http.ResponseWriter, expected string, encrypted bool, files []indexedUpload) {
	if !encrypted && len(files) == 1 && expected != "" && files[0].digest == expected {
		w.Header().Set(uploadDigestHeader, files[0].digest)
	}
}

type indexedUpload struct {
	id     string
	size   int64
	digest string
}

func (u indexedUpload) remember(repo *repomgr.Repo) {
	if !repo.IsEncrypted && u.digest != "" {
		rememberFileDigest(repo.StoreID, u.id, u.size, u.digest)
	}
}

type uploadHashMismatch struct{ actual string }

func (e *uploadHashMismatch) Error() string { return "the uploaded data does not match sha256" }

func indexUpload(ctx context.Context, repo *repomgr.Repo, path string, part *multipart.FileHeader, key *seafileCrypt, expected string) (indexedUpload, *appError) {
	if path != "" {
		if id, size, ok, err := preIndexFinish(ctx, path, repo.Version); err != nil {
			os.Remove(sidecarPath(path))
			return indexedUpload{}, &appError{err, "Internal error.\n", http.StatusInternalServerError}
		} else if ok {
			return indexedUpload{id: id, size: size}, nil
		}
	}
	u, err := indexBlocks(ctx, repo.StoreID, repo.Version, path, part, key, expected)
	if err != nil {
		var mismatch *uploadHashMismatch
		if errors.As(err, &mismatch) {
			return indexedUpload{}, &appError{mismatch, mismatch.Error(), http.StatusUnprocessableEntity}
		}
		if ctx.Err() != nil {
			return indexedUpload{}, &appError{nil, "", http.StatusBadRequest}
		}
		return indexedUpload{}, &appError{fmt.Errorf("failed to index blocks: %w", err), "", http.StatusInternalServerError}
	}
	return u, nil
}

// Hash in file order while block writers run. Only
// actual reads grow the ID list; never allocate based on a declared length.
func indexBlocks(ctx context.Context, storeID string, version int, path string, part *multipart.FileHeader, key *seafileCrypt, expected string) (indexedUpload, error) {
	var file multipart.File
	var err error
	if part != nil {
		file, err = part.Open()
	} else {
		file, err = os.Open(path)
	}
	if err != nil {
		return indexedUpload{}, err
	}
	defer file.Close()
	size, err := file.Seek(0, io.SeekEnd)
	if err != nil {
		return indexedUpload{}, err
	}
	if size < 0 || (part != nil && size != part.Size) {
		return indexedUpload{}, errors.New("invalid upload size")
	}
	if _, err = file.Seek(0, io.SeekStart); err != nil {
		return indexedUpload{}, err
	}
	bs := int64(option.FixedBlockSize)
	if bs <= 0 {
		return indexedUpload{}, errors.New("invalid block size")
	}
	type result struct {
		index int
		bp    *[]byte
		id    string
		err   error
	}
	results := make(chan result)
	pending := 0
	var ids []string
	collect := func(reuse **[]byte) error {
		res := <-results
		pending--
		if reuse != nil && res.err == nil {
			*reuse = res.bp
		} else {
			putBlockBuf(res.bp)
		}
		ids[res.index] = res.id
		return res.err
	}
	// Wait for every writer even on cancellation or a truncated read.
	defer func() {
		for pending > 0 {
			collect(nil)
		}
	}()
	h := sha256.New()
	hashBlock := func(b []byte) {
		for len(b) > 0 {
			k := min(hashChunk, len(b))
			h.Write(b[:k])
			b = b[k:]
		}
	}

	for left := size; left > 0; {
		var bp *[]byte
		if pending >= max(1, int(option.MaxIndexingThreads)) {
			if err := collect(&bp); err != nil {
				return indexedUpload{}, err
			}
		}
		if err := ctx.Err(); err != nil {
			putBlockBuf(bp)
			return indexedUpload{}, err
		}
		n := min(bs, left)
		// Only the final block can be short. Reuse a completed full block directly.
		if bp == nil {
			bp = getBlockBuf(n)
		} else {
			*bp = (*bp)[:n]
		}
		if _, err := io.ReadFull(file, *bp); err != nil {
			putBlockBuf(bp)
			return indexedUpload{}, err
		}
		// Encryption may mutate the input; finish any plaintext hash first.
		if key != nil && expected != "" {
			hashBlock(*bp)
		}
		idx := len(ids)
		ids = append(ids, "")
		pending++
		left -= n
		go func() {
			res := result{index: idx, bp: bp}
			defer func() {
				if v := recover(); v != nil {
					res.err = fmt.Errorf("block write panic: %v", v)
				}
				results <- res
			}()
			if res.err = ctx.Err(); res.err == nil {
				res.id, res.err = writeChunk(storeID, *bp, n, key)
			}
		}()
		// Plain writeChunk reads only. Collection cannot recycle this buffer
		// until the ordered SHA-256 pass below completes, even on writer error.
		if key == nil {
			hashBlock(*bp)
		}
	}
	for pending > 0 {
		if err := collect(nil); err != nil {
			return indexedUpload{}, err
		}
	}
	if err := ctx.Err(); err != nil {
		return indexedUpload{}, err
	}
	var extra [1]byte
	if n, err := file.Read(extra[:]); n != 0 || err != io.EOF {
		return indexedUpload{}, errors.New("upload size changed during indexing")
	}
	digest := hex.EncodeToString(h.Sum(nil))
	if expected != "" && digest != expected {
		return indexedUpload{}, &uploadHashMismatch{digest}
	}
	if key != nil {
		digest = ""
	}
	id := fsmgr.EmptySha1
	if size > 0 {
		id, err = writeSeafile(storeID, version, size, ids)
		if err != nil {
			return indexedUpload{}, err
		}
	}
	if err := ctx.Err(); err != nil {
		return indexedUpload{}, err
	}
	return indexedUpload{id, size, digest}, nil
}
