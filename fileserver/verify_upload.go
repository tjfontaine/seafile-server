package main

// Verify what sync clients upload before it is stored.
//
// Upstream 13.0.32 stores a sync-protocol block PUT under the id in the URL without hashing it,
// stores recv-fs objects without checking that their content hashes to their id, and stores a
// commit PUT under the commit_id inside the body without checking it against the URL or even
// that it is a valid id. Because writes skip objects that already exist, one bad upload (a client
// bug, or a client with upload permission doing it on purpose) stays wrong forever: the right
// content uploaded later under the same id is silently skipped, and downloads return the wrong
// bytes with status 200 (reproduced against 13.0.32).
//
// Here:
//   - block PUT: the body is SHA-1'd while it streams into the temp file; on a mismatch the copy
//     fails before the rename, nothing is stored, and the client gets 400. A body over
//     maxSyncBlockSize is refused the same way.
//   - block PUT of a block that already exists: the stored block is hashed; if it is damaged
//     (wrong content, truncated), the verified new body replaces it (self-heal) and a warning is
//     logged. Clients only PUT blocks that check-blocks reported missing, so this is rare.
//   - recv-fs: each object (repo version >= 1) must zlib-inflate and hash to its id, like
//     seaf-fsck's verify_fs_object_json (common/fs-mgr.c); otherwise 400 and nothing more of the
//     pack is stored.
//   - commit PUT: the body's commit_id must be a valid id and equal the id in the URL.

import (
	"bytes"
	"compress/zlib"
	"crypto/sha1"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"

	"github.com/haiwen/seafile-server/fileserver/blockmgr"
	"github.com/haiwen/seafile-server/fileserver/utils"
)

// Blocks are 8 MiB by default (fixed_block_size); CDC clients cut at most 8 MiB too. 64 MiB leaves
// room for any configured block size while bounding what one PUT can write.
const maxSyncBlockSize = 64 << 20

// fs objects are small JSON documents (a directory of 100,000 entries is ~15 MB of JSON).
const maxFSObjectInflated = 256 << 20

var errBlockMismatch = errors.New("block content does not match its id")
var errSyncBlockTooLarge = errors.New("block is larger than the allowed maximum")

// verifyingReader passes r through, hashing it, and turns the final io.EOF into an error when the
// content does not hash to wantID. So a store write that copies from it fails before its rename.
type verifyingReader struct {
	r      io.Reader
	h      hash.Hash
	wantID string
	n      int64
	limit  int64
}

func newVerifyingReader(r io.Reader, wantID string, limit int64) *verifyingReader {
	return &verifyingReader{r: r, h: sha1.New(), wantID: wantID, limit: limit}
}

func (v *verifyingReader) Read(p []byte) (int, error) {
	n, err := v.r.Read(p)
	if n > 0 {
		v.n += int64(n)
		if v.limit > 0 && v.n > v.limit {
			return 0, errSyncBlockTooLarge
		}
		v.h.Write(p[:n])
	}
	if err == io.EOF && hex.EncodeToString(v.h.Sum(nil)) != v.wantID {
		return n, errBlockMismatch
	}
	return n, err
}

// storedBlockIntact reports whether the stored block hashes to its id.
func storedBlockIntact(storeID, blockID string) (bool, error) {
	h := sha1.New()
	if err := blockmgr.Read(storeID, blockID, h); err != nil {
		return false, err
	}
	return hex.EncodeToString(h.Sum(nil)) == blockID, nil
}

// writeVerifiedBlock stores body under blockID only if it hashes to blockID.
func writeVerifiedBlock(storeID, blockID string, body io.Reader) error {
	return blockmgr.Write(storeID, blockID, newVerifyingReader(body, blockID, maxSyncBlockSize))
}

// verifyFSObject checks a raw (zlib-compressed JSON) fs object against its id.
func verifyFSObject(objID string, raw []byte) error {
	zr, err := zlib.NewReader(bytes.NewReader(raw))
	if err != nil {
		return fmt.Errorf("fs object %s is not zlib data: %v", objID, err)
	}
	defer zr.Close()
	h := sha1.New()
	n, err := io.Copy(h, io.LimitReader(zr, maxFSObjectInflated+1))
	if err != nil {
		return fmt.Errorf("fs object %s does not inflate: %v", objID, err)
	}
	if n > maxFSObjectInflated {
		return fmt.Errorf("fs object %s inflates to more than %d bytes", objID, maxFSObjectInflated)
	}
	if got := hex.EncodeToString(h.Sum(nil)); got != objID {
		return fmt.Errorf("fs object %s content hashes to %s", objID, got)
	}
	return nil
}

// checkCommitID checks the id a client stores a commit under.
func checkCommitID(urlID, bodyID string) error {
	if !utils.IsObjectIDValid(bodyID) {
		return fmt.Errorf("commit id %q in the body is invalid", bodyID)
	}
	if bodyID != urlID {
		return fmt.Errorf("commit id %s in the body does not match %s in the URL", bodyID, urlID)
	}
	return nil
}
