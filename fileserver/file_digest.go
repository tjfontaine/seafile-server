package main

import (
	"context"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"strings"
	"unicode/utf8"

	"github.com/gorilla/mux"
	"github.com/haiwen/seafile-server/fileserver/blockmgr"
	"github.com/haiwen/seafile-server/fileserver/fsmgr"
	"github.com/haiwen/seafile-server/fileserver/repomgr"
	"github.com/haiwen/seafile-server/fileserver/utils"
)

// A rebuildable, store-local index. A cache miss is never evidence of a match.
func digestPath(storeID, fileID string) string {
	if absDataDir == "" || !utils.IsValidUUID(storeID) || !utils.IsObjectIDValid(fileID) {
		return ""
	}
	return filepath.Join(absDataDir, "file-sha256-v1", storeID, fileID[:2], fileID[2:])
}

func rememberFileDigest(storeID, fileID string, size int64, digest string) {
	name := digestPath(storeID, fileID)
	if name == "" || size < 0 || !isHex(digest, 64) {
		return
	}
	dir := filepath.Dir(name)
	if os.MkdirAll(dir, 0700) != nil {
		return
	}
	f, err := os.CreateTemp(dir, ".digest-")
	if err != nil {
		return
	}
	defer os.Remove(f.Name())
	_, err = fmt.Fprintf(f, "%d:%s", size, strings.ToLower(digest))
	if closeErr := f.Close(); err == nil && closeErr == nil {
		_ = os.Rename(f.Name(), name)
	}
}

func cachedFileDigest(storeID, fileID string, size int64) string {
	name := digestPath(storeID, fileID)
	if name == "" || size < 0 {
		return ""
	}
	b, err := os.ReadFile(name)
	if err != nil {
		return ""
	}
	prefix := fmt.Sprintf("%d:", size)
	d, ok := strings.CutPrefix(string(b), prefix)
	if !ok || !isHex(d, 64) {
		return ""
	}
	return d
}

func digestPaths(body io.Reader) ([]string, error) {
	const limit = 128 << 10
	raw, err := io.ReadAll(io.LimitReader(body, limit+1))
	var req struct {
		Paths []string `json:"paths"`
	}
	if err != nil || len(raw) > limit || !utf8.Valid(raw) || json.Unmarshal(raw, &req) != nil || len(req.Paths) == 0 || len(req.Paths) > 100 {
		return nil, fmt.Errorf("invalid paths")
	}
	seen := make(map[string]bool)
	for _, p := range req.Paths {
		if !strings.HasPrefix(p, "/") || p == "/" || path.Clean(p) != p || len(p) > 4096 || strings.ContainsRune(p, 0) || seen[p] {
			return nil, fmt.Errorf("invalid path")
		}
		seen[p] = true
	}
	return req.Paths, nil
}

// Sync uploads may reuse blocks. Hash in manifest order, including repeated blocks.
func digestBlocks(ctx context.Context, storeID string, ids []string, size int64, read func(string, string, io.Writer) error) string {
	whole := sha256.New()
	for _, id := range ids {
		if ctx.Err() != nil || !utils.IsObjectIDValid(id) {
			return ""
		}
		block := sha1.New() // Seafile block identity, not the whole-file checksum.
		w := &digestWriter{io.MultiWriter(whole, block), size}
		if read(storeID, id, w) != nil || hex.EncodeToString(block.Sum(nil)) != id {
			return ""
		}
		size = w.remaining
	}
	if size != 0 || ctx.Err() != nil {
		return ""
	}
	return hex.EncodeToString(whole.Sum(nil))
}

type digestWriter struct {
	dst       io.Writer
	remaining int64
}

func (w *digestWriter) Write(b []byte) (int, error) {
	if int64(len(b)) > w.remaining {
		return 0, io.ErrShortWrite
	}
	n, err := w.dst.Write(b)
	w.remaining -= int64(n)
	return n, err
}

type fileDigest struct {
	Path   string `json:"path"`
	FileID string `json:"file_id"`
	Size   int64  `json:"size"`
	SHA256 string `json:"sha256"`
}

// Bound cold lookups across simultaneous clients. Never initiate an unbounded scan.
var digestReaders = make(chan struct{}, 2)

func lookupDigest(ctx context.Context, storeID string, d *fsmgr.SeafDirent, budget *int64) string {
	if d.Size < 0 || !utils.IsObjectIDValid(d.ID) {
		return ""
	}
	if d.ID == fsmgr.EmptySha1 && d.Size == 0 {
		return fmt.Sprintf("%x", sha256.Sum256(nil))
	}
	if sum := cachedFileDigest(storeID, d.ID, d.Size); sum != "" {
		return sum
	}
	if d.Size > *budget || ctx.Err() != nil {
		return ""
	}
	select {
	case digestReaders <- struct{}{}:
		defer func() { <-digestReaders }()
	default:
		return ""
	}
	*budget -= d.Size
	file, err := fsmgr.GetSeafile(storeID, d.ID)
	if err != nil || file.FileSize != uint64(d.Size) || len(file.BlkIDs) > 4096 {
		return ""
	}
	expected, err := fsmgr.NewSeafile(file.Version, d.Size, file.BlkIDs)
	if err != nil || expected.FileID != d.ID {
		return ""
	}
	sum := digestBlocks(ctx, storeID, file.BlkIDs, d.Size, blockmgr.Read)
	if sum != "" {
		rememberFileDigest(storeID, d.ID, d.Size, sum)
	}
	return sum
}

func fileDigestCB(rsp http.ResponseWriter, r *http.Request) *appError {
	if r.Method != http.MethodPost {
		return &appError{nil, "POST required", http.StatusMethodNotAllowed}
	}
	id := mux.Vars(r)["repoid"]
	user, deny := validateToken(r, id, true)
	if deny != nil {
		return deny
	}
	if deny = checkPermission(id, user, "download", true); deny != nil {
		return deny
	}
	paths, err := digestPaths(r.Body)
	if err != nil {
		return &appError{nil, "invalid paths", http.StatusBadRequest}
	}
	repo := repomgr.Get(id)
	if repo == nil || repo.IsCorrupted {
		return &appError{nil, "library unavailable", http.StatusNotFound}
	}
	if repo.IsEncrypted {
		return &appError{nil, "encrypted library", http.StatusForbidden}
	}
	files := make([]fileDigest, 0, len(paths))
	budget := int64(32 << 20)
	for _, p := range paths {
		if r.Context().Err() != nil {
			return nil
		}
		d, err := fsmgr.GetDirentByPath(repo.StoreID, repo.RootID, p)
		if err != nil || d == nil || !fsmgr.IsRegular(d.Mode) {
			continue
		}
		if sum := lookupDigest(r.Context(), repo.StoreID, d, &budget); sum != "" {
			files = append(files, fileDigest{p, d.ID, d.Size, sum})
		}
	}
	rsp.Header().Set("Cache-Control", "no-store")
	rsp.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(rsp).Encode(map[string]interface{}{"files": files})
	return nil
}
