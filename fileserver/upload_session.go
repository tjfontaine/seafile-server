package main

// Resumable, cancellable upload sessions.
//
// Upstream's resumable upload-api keys its temp file by library + parent + file name, so a new
// upload of the same name can resume someone else's stale partial file, and nothing ever deletes
// abandoned temp files. A session is instead a server-chosen random id bound, when it is created,
// to the library, the user, the parent folder, the file name, the size and optional
// preconditions. All state lives under httptemp/sessions/<id>/ (meta.json + data), so sessions
// survive a fileserver restart; idle sessions expire and their files are removed.
//
//	POST   /upload-session/<upload token>          create: JSON {parent_dir, file_name, size,
//	                                               replace?, expected_file_id?, sha256?, last_modify?}
//	GET    /upload-session/<token>                 state: {session_id, offset, size, state, expires_at}
//	PUT    /upload-session/<token>                 body appended at Upload-Offset (must equal offset)
//	POST   /upload-session/<token>/commit          index and commit; idempotent
//	DELETE /upload-session/<token>                 cancel: removes the session and its data
//
// Every call but create names the session in the Seafile-Upload-Session header (kept out of URLs
// and so out of access logs). The token must be a valid upload or update token for the same user
// and library as the token that created the session.

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/haiwen/seafile-server/fileserver/commitmgr"
	"github.com/haiwen/seafile-server/fileserver/fsmgr"
	"github.com/haiwen/seafile-server/fileserver/option"
	"github.com/haiwen/seafile-server/fileserver/repomgr"
	"github.com/haiwen/seafile-server/fileserver/utils"
	log "github.com/sirupsen/logrus"
)

const (
	sessionHeader       = "Seafile-Upload-Session"
	sessionOffsetHeader = "Upload-Offset"

	sessionOpen       = "open"
	sessionCommitting = "committing"
	sessionCommitted  = "committed"
)

type uploadSession struct {
	Direct         *directCheckpoint `json:"direct_v1,omitempty"`
	ID             string            `json:"session_id"`
	RepoID         string            `json:"repo_id"`
	User           string            `json:"user"`
	ParentDir      string            `json:"parent_dir"`
	FileName       string            `json:"file_name"`
	Size           int64             `json:"size"`
	Replace        bool              `json:"replace"`
	ExpectedFileID string            `json:"expected_file_id,omitempty"`
	SHA256         string            `json:"sha256,omitempty"`
	LastModify     int64             `json:"last_modify,omitempty"`
	State          string            `json:"state"`
	FileID         string            `json:"file_id,omitempty"` // set when committing / committed
	Created        int64             `json:"created"`
	Updated        int64             `json:"updated"`
}

// sessionView is what clients see.
type sessionView struct {
	ID        string `json:"session_id"`
	ParentDir string `json:"parent_dir"`
	FileName  string `json:"file_name"`
	Size      int64  `json:"size"`
	Offset    int64  `json:"offset"`
	State     string `json:"state"`
	FileID    string `json:"file_id,omitempty"`
	ExpiresAt int64  `json:"expires_at"`
}

// sessionAuth is what a request's upload token grants.
type sessionAuth struct {
	repoID, user, parentDir, op string
}

// Hooks, so the handlers can be tested without seaf-server and a database.
var (
	sessionGetRepo    = repomgr.Get
	sessionAuthorize  = authorizeSessionToken
	sessionCheckQuota = func(repoID string, delta int64) (bool, error) {
		ret, err := checkQuota(repoID, delta)
		return ret != 1, err
	}
	sessionCommitFile   = commitSessionFile
	sessionRepoWritable = func(repoID string) bool {
		status, err := repomgr.GetRepoStatus(repoID)
		return err == nil && (status == repomgr.RepoStatusNormal || status == -1)
	}
	sessionNow = func() time.Time { return time.Now() }
)

var sessionLocks sync.Map // session id -> *sync.Mutex

func sessionLock(id string) func() {
	v, _ := sessionLocks.LoadOrStore(id, new(sync.Mutex))
	m := v.(*sync.Mutex)
	m.Lock()
	return m.Unlock
}

func sessionsRoot() string { return filepath.Join(absDataDir, "httptemp", "sessions") }

func sessionDir(id string) string { return filepath.Join(sessionsRoot(), id) }

func validSessionID(id string) bool {
	if len(id) != 32 {
		return false
	}
	_, err := hex.DecodeString(id)
	return err == nil
}

func loadSession(id string) (*uploadSession, error) {
	b, err := os.ReadFile(filepath.Join(sessionDir(id), "meta.json"))
	if err != nil {
		return nil, err
	}
	s := new(uploadSession)
	if err := json.Unmarshal(b, s); err != nil {
		return nil, err
	}
	return s, nil
}

// saveSession writes meta.json atomically (temp file, fsync, rename).
func saveSession(s *uploadSession) error {
	b, err := json.Marshal(s)
	if err != nil {
		return err
	}
	dir := sessionDir(s.ID)
	f, err := os.CreateTemp(dir, "meta-*.tmp")
	if err != nil {
		return err
	}
	if _, err := f.Write(b); err != nil {
		f.Close()
		os.Remove(f.Name())
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		os.Remove(f.Name())
		return err
	}
	if err := f.Close(); err != nil {
		os.Remove(f.Name())
		return err
	}
	if err := os.Rename(f.Name(), filepath.Join(dir, "meta.json")); err != nil {
		return err
	}
	if s.Direct != nil {
		return syncDirectDir(dir)
	}
	return nil
}

func sessionOffset(s *uploadSession) int64 {
	if s.Direct != nil {
		return s.Direct.Offset
	}
	if s.State == sessionCommitted {
		return s.Size
	}
	st, err := os.Stat(filepath.Join(sessionDir(s.ID), "data"))
	if err != nil {
		return 0
	}
	return st.Size()
}

func (s *uploadSession) view() sessionView {
	return sessionView{ID: s.ID, ParentDir: s.ParentDir, FileName: s.FileName, Size: s.Size,
		Offset: sessionOffset(s), State: s.State, FileID: s.FileID,
		ExpiresAt: s.Updated + option.UploadSessionTTL}
}

func writeSessionJSON(rsp http.ResponseWriter, code int, v interface{}) {
	rsp.Header().Set("Content-Type", "application/json; charset=utf-8")
	rsp.WriteHeader(code)
	json.NewEncoder(rsp).Encode(v)
}

// sessionError answers {"error": msg, "error_code": code, ...extra} with the given status.
func sessionError(rsp http.ResponseWriter, status int, code, msg string, extra map[string]interface{}) *appError {
	body := map[string]interface{}{"error": msg, "error_code": code}
	for k, v := range extra {
		body[k] = v
	}
	writeSessionJSON(rsp, status, body)
	return nil
}

func authorizeSessionToken(token string) (*sessionAuth, *appError) {
	info, appErr := parseWebaccessInfo(token)
	if appErr != nil {
		return nil, appErr
	}
	a := &sessionAuth{repoID: info.repoID, user: info.user, op: info.op}
	switch info.op {
	case "upload", "upload-link":
		obj := make(map[string]interface{})
		if err := json.Unmarshal([]byte(info.objID), &obj); err != nil {
			return nil, &appError{fmt.Errorf("failed to decode obj data: %v", err), "", http.StatusInternalServerError}
		}
		a.parentDir, _ = obj["parent_dir"].(string)
	case "update":
	default:
		return nil, &appError{nil, "Operation does not match access token.", http.StatusForbidden}
	}
	return a, nil
}

// uploadSessionCB routes /upload-session/<token>[/commit].
func uploadSessionCB(rsp http.ResponseWriter, r *http.Request) *appError {
	if r.Method == "OPTIONS" {
		setAccessControl(rsp)
		rsp.WriteHeader(http.StatusOK)
		return nil
	}
	parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
	if len(parts) < 2 || len(parts) > 3 || parts[0] != "upload-session" || len(parts[1]) < 36 {
		return &appError{nil, "Invalid URL", http.StatusBadRequest}
	}
	auth, appErr := sessionAuthorize(parts[1][:36])
	if appErr != nil {
		return appErr
	}
	if !sessionRepoWritable(auth.repoID) {
		return &appError{nil, "Repo status not writable.", http.StatusBadRequest}
	}
	if len(parts) == 3 {
		if parts[2] != "commit" || r.Method != http.MethodPost {
			return &appError{nil, "Invalid URL", http.StatusBadRequest}
		}
		return withSession(rsp, r, auth, commitUploadSession)
	}
	switch r.Method {
	case http.MethodPost:
		return createUploadSession(rsp, r, auth)
	case http.MethodGet, http.MethodHead:
		return withSession(rsp, r, auth, func(rsp http.ResponseWriter, r *http.Request, s *uploadSession) *appError {
			writeSessionJSON(rsp, http.StatusOK, s.view())
			return nil
		})
	case http.MethodPut, http.MethodPatch:
		return withSession(rsp, r, auth, putUploadSession)
	case http.MethodDelete:
		return withSession(rsp, r, auth, cancelUploadSession)
	}
	return &appError{nil, "Method not allowed.", http.StatusMethodNotAllowed}
}

// withSession loads the session named in the header, checks it belongs to the token's user and
// library (and, for an upload token, its folder), and runs fn under the session's lock.
func withSession(rsp http.ResponseWriter, r *http.Request, auth *sessionAuth,
	fn func(http.ResponseWriter, *http.Request, *uploadSession) *appError) *appError {
	id := strings.TrimSpace(r.Header.Get(sessionHeader))
	if !validSessionID(id) {
		return sessionError(rsp, http.StatusBadRequest, "invalid_session", "missing or invalid "+sessionHeader+" header", nil)
	}
	unlock := sessionLock(id)
	defer unlock()
	s, err := loadSession(id)
	if err != nil || s.RepoID != auth.repoID || s.User != auth.user ||
		(auth.parentDir != "" && !isParentMatched(auth.parentDir, s.ParentDir)) {
		// The same answer for "no such session" and "not yours": ids are not to be probed.
		return sessionError(rsp, http.StatusNotFound, "no_session", "no such upload session", nil)
	}
	if s.State != sessionCommitted && sessionExpired(s) {
		removeSession(id)
		return sessionError(rsp, http.StatusNotFound, "no_session", "no such upload session", nil)
	}
	return fn(rsp, r, s)
}

func sessionExpired(s *uploadSession) bool {
	return sessionNow().Unix() > s.Updated+option.UploadSessionTTL
}

func removeSession(id string) {
	if !validSessionID(id) {
		return
	}
	forgetPrefix(id)
	if err := os.RemoveAll(sessionDir(id)); err != nil {
		log.Warnf("failed to remove upload session %.8s: %v", id, err)
	}
}

type createSessionReq struct {
	ParentDir      string `json:"parent_dir"`
	FileName       string `json:"file_name"`
	Size           *int64 `json:"size"`
	Replace        bool   `json:"replace"`
	ExpectedFileID string `json:"expected_file_id"`
	SHA256         string `json:"sha256"`
	LastModify     string `json:"last_modify"`
}

func createUploadSession(rsp http.ResponseWriter, r *http.Request, auth *sessionAuth) *appError {
	var req createSessionReq
	if err := json.NewDecoder(io.LimitReader(r.Body, 64<<10)).Decode(&req); err != nil {
		return sessionError(rsp, http.StatusBadRequest, "invalid_request", "body must be JSON", nil)
	}
	parentDir := normalizeUTF8Path(req.ParentDir)
	fileName := normalizeUTF8Path(req.FileName)
	switch {
	case parentDir == "" || !strings.HasPrefix(parentDir, "/") || strings.Contains(parentDir, "//"):
		return sessionError(rsp, http.StatusBadRequest, "invalid_request", "invalid parent_dir", nil)
	case fileName == "" || strings.ContainsAny(fileName, "/\\") || fileName == "." || fileName == ".." || shouldIgnoreFile(fileName):
		return sessionError(rsp, http.StatusBadRequest, "invalid_request", "invalid file_name", nil)
	case req.Size == nil || *req.Size < 0:
		return sessionError(rsp, http.StatusBadRequest, "invalid_request", "size required", nil)
	case req.ExpectedFileID != "" && !utils.IsObjectIDValid(req.ExpectedFileID):
		return sessionError(rsp, http.StatusBadRequest, "invalid_request", "invalid expected_file_id", nil)
	case req.SHA256 != "" && !isHex(req.SHA256, 64):
		return sessionError(rsp, http.StatusBadRequest, "invalid_request", "invalid sha256", nil)
	}
	if auth.parentDir != "" && !isParentMatched(auth.parentDir, parentDir) {
		return &appError{nil, "Parent dir doesn't match.", http.StatusForbidden}
	}
	if auth.op == "update" && req.ExpectedFileID == "" && !req.Replace {
		return sessionError(rsp, http.StatusBadRequest, "invalid_request", "an update token needs replace or expected_file_id", nil)
	}
	if option.MaxUploadSize > 0 && uint64(*req.Size) > option.MaxUploadSize {
		return sessionError(rsp, seafHTTPResTooLarge, "too_large", "File size is too large.", nil)
	}
	// Session metadata persists the client-supplied digest across restarts.
	if req.SHA256 != "" {
		if _, appErr := plainSessionRepo(auth.repoID); appErr != nil {
			return appErr
		}
	}
	if ok, err := sessionCheckQuota(auth.repoID, *req.Size); err != nil {
		return &appError{fmt.Errorf("failed to check quota: %v", err), "Internal error.\n", http.StatusInternalServerError}
	} else if !ok {
		return sessionError(rsp, seafHTTPResNoQuota, "no_quota", "Out of quota.", nil)
	}
	if n := countUserSessions(auth.user); n >= option.UploadSessionMaxPerUser {
		return sessionError(rsp, http.StatusTooManyRequests, "too_many_sessions",
			fmt.Sprintf("%d open upload sessions; commit or cancel some", n), nil)
	}
	var lastModify int64
	if req.LastModify != "" {
		if t, err := time.Parse(time.RFC3339, req.LastModify); err == nil {
			lastModify = t.Unix()
		}
	}

	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return &appError{err, "", http.StatusInternalServerError}
	}
	now := sessionNow().Unix()
	s := &uploadSession{ID: hex.EncodeToString(raw[:]), RepoID: auth.repoID, User: auth.user,
		ParentDir: parentDir, FileName: fileName, Size: *req.Size, Replace: req.Replace,
		ExpectedFileID: req.ExpectedFileID, SHA256: strings.ToLower(req.SHA256), LastModify: lastModify,
		State: sessionOpen, Created: now, Updated: now}
	if err := os.MkdirAll(sessionDir(s.ID), 0700); err != nil {
		return &appError{err, "", http.StatusInternalServerError}
	}
	if os.Getenv("SEAF_DIRECT_BLOCKS") == "1" && s.SHA256 != "" && s.Size > 0 && option.FixedBlockSize == 8<<20 {
		s.Direct = &directCheckpoint{}
		if err := initDirect(s); err != nil {
			removeSession(s.ID)
			return &appError{err, "", 500}
		}
	} else {
		f, err := os.OpenFile(filepath.Join(sessionDir(s.ID), "data"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
		if err != nil {
			removeSession(s.ID)
			return &appError{err, "", http.StatusInternalServerError}
		}
		f.Close()
	}
	if err := saveSession(s); err != nil {
		removeSession(s.ID)
		return &appError{err, "", http.StatusInternalServerError}
	}
	writeSessionJSON(rsp, http.StatusCreated, s.view())
	return nil
}

func isHex(s string, n int) bool {
	if len(s) != n {
		return false
	}
	_, err := hex.DecodeString(s)
	return err == nil
}

func countUserSessions(user string) int {
	ents, err := os.ReadDir(sessionsRoot())
	if err != nil {
		return 0
	}
	n := 0
	for _, e := range ents {
		if !validSessionID(e.Name()) {
			continue
		}
		if s, err := loadSession(e.Name()); err == nil && s.User == user && s.State != sessionCommitted && !sessionExpired(s) {
			n++
		}
	}
	return n
}

func putUploadSession(rsp http.ResponseWriter, r *http.Request, s *uploadSession) *appError {
	if s.State != sessionOpen {
		return sessionError(rsp, http.StatusConflict, "not_open", "the session is "+s.State, map[string]interface{}{"state": s.State})
	}
	offset, err := strconv.ParseInt(r.Header.Get(sessionOffsetHeader), 10, 64)
	if err != nil || offset < 0 {
		return sessionError(rsp, http.StatusBadRequest, "invalid_request", "missing or invalid "+sessionOffsetHeader+" header", nil)
	}
	cur := sessionOffset(s)
	if offset != cur {
		return sessionError(rsp, http.StatusConflict, "offset_mismatch", "offset does not match the session",
			map[string]interface{}{"offset": cur})
	}
	limit := option.UploadSessionMaxChunk
	if rest := s.Size - cur; rest < limit {
		limit = rest
	}
	if r.ContentLength > limit {
		code, msg := "chunk_too_large", fmt.Sprintf("a chunk may be at most %d bytes", option.UploadSessionMaxChunk)
		if r.ContentLength > s.Size-cur {
			code, msg = "past_end", "the chunk goes past the declared size"
		}
		return sessionError(rsp, http.StatusRequestEntityTooLarge, code, msg, map[string]interface{}{"offset": cur})
	}
	if s.Direct != nil {
		return putDirect(rsp, r, s, limit)
	}
	path := filepath.Join(sessionDir(s.ID), "data")
	f, err := os.OpenFile(path, os.O_WRONLY, 0600)
	if err != nil {
		return &appError{err, "", http.StatusInternalServerError}
	}
	defer f.Close()
	if _, err := f.Seek(cur, io.SeekStart); err != nil {
		return &appError{err, "", http.StatusInternalServerError}
	}
	n, err := io.Copy(f, http.MaxBytesReader(rsp, r.Body, limit))
	if err == nil {
		err = r.Context().Err()
	}
	if err == nil && r.ContentLength >= 0 && n != r.ContentLength {
		err = io.ErrUnexpectedEOF
	}
	if err == nil {
		err = f.Sync() // the offset we report must survive a crash
	}
	if err != nil {
		// Keep only whole, acknowledged chunks: drop whatever this request wrote.
		if truncateErr := f.Truncate(cur); truncateErr != nil {
			return &appError{truncateErr, "", http.StatusInternalServerError}
		}
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			return sessionError(rsp, http.StatusRequestEntityTooLarge, "chunk_too_large", "chunk too large",
				map[string]interface{}{"offset": cur})
		}
		if isNetworkErr(err) || errors.Is(err, io.ErrUnexpectedEOF) || r.Context().Err() != nil {
			return &appError{nil, "", http.StatusBadRequest}
		}
		return &appError{err, "", http.StatusInternalServerError}
	}
	s.Updated = sessionNow().Unix()
	if err := saveSession(s); err != nil {
		return &appError{err, "", http.StatusInternalServerError}
	}
	writeSessionJSON(rsp, http.StatusOK, s.view())
	return nil
}

func cancelUploadSession(rsp http.ResponseWriter, r *http.Request, s *uploadSession) *appError {
	if s.State == sessionCommitting {
		return sessionError(rsp, http.StatusConflict, "committing", "the session is being committed", nil)
	}
	removeSession(s.ID)
	writeSessionJSON(rsp, http.StatusOK, map[string]interface{}{"session_id": s.ID, "cancelled": true})
	return nil
}

type commitResult struct {
	ID               string `json:"id"`
	Name             string `json:"name"`
	Size             int64  `json:"size"`
	ParentDir        string `json:"parent_dir"`
	AlreadyCommitted bool   `json:"already_committed"`
}

// commitUploadSession indexes the data and commits it. It is idempotent: a retry after a lost
// answer gets the same file id with already_committed true, never a second file.
func commitUploadSession(rsp http.ResponseWriter, r *http.Request, s *uploadSession) *appError {
	result := func(already bool) *appError {
		writeSessionJSON(rsp, http.StatusOK, commitResult{ID: s.FileID, Name: s.FileName, Size: s.Size,
			ParentDir: s.ParentDir, AlreadyCommitted: already})
		return nil
	}
	if s.State == sessionCommitted {
		return result(true)
	}
	if r.Context().Err() != nil {
		return &appError{nil, "", http.StatusBadRequest}
	}
	if off := sessionOffset(s); off != s.Size {
		return sessionError(rsp, http.StatusConflict, "incomplete", "the upload is not complete",
			map[string]interface{}{"offset": off, "size": s.Size})
	}
	dataPath := filepath.Join(sessionDir(s.ID), "data")
	if ok, err := sessionCheckQuota(s.RepoID, s.Size); err != nil {
		return &appError{fmt.Errorf("failed to check quota: %v", err), "Internal error.\n", http.StatusInternalServerError}
	} else if !ok {
		return sessionError(rsp, seafHTTPResNoQuota, "no_quota", "Out of quota.", nil)
	}

	retry := s.State == sessionCommitting
	s.State = sessionCommitting
	s.Updated = sessionNow().Unix()
	if err := saveSession(s); err != nil {
		return &appError{err, "", http.StatusInternalServerError}
	}
	fileID, cur, already, appErr := sessionCommitFile(r, s, dataPath, retry)
	if appErr != nil {
		// Back to open: the data is still there, the client may retry or cancel.
		s.State = sessionOpen
		saveSession(s)
		var mismatch *uploadHashMismatch
		if errors.As(appErr.Error, &mismatch) {
			return sessionError(rsp, http.StatusUnprocessableEntity, "hash_mismatch", "the uploaded data does not match sha256; cancel and upload again", map[string]interface{}{"sha256": mismatch.actual})
		}
		var nc *nameCollisionError
		if appErr.Message == "name_collision" && errors.As(appErr.Error, &nc) {
			return sessionError(rsp, http.StatusConflict, "name_collision",
				"a file or folder with this name exists (names in this library ignore case)",
				map[string]interface{}{"name": nc.Name, "existing": nc.Existing})
		}
		if appErr.Code == http.StatusConflict && appErr.Message == "" {
			extra := map[string]interface{}{"current_file_id": nil}
			if cur != "" {
				extra["current_file_id"] = cur
				rsp.Header().Set("X-Seafile-Current-File-Id", cur)
			}
			code, msg := "file_changed", "file changed on the server"
			if s.ExpectedFileID == "" {
				code, msg = "file_exists", "a file with this name exists; set replace or expected_file_id"
			}
			return sessionError(rsp, http.StatusConflict, code, msg, extra)
		}
		return appErr
	}
	s.FileID = fileID
	s.State = sessionCommitted
	s.Updated = sessionNow().Unix()
	if err := saveSession(s); err != nil {
		log.Warnf("upload session %.8s committed as %s but its state could not be saved: %v", s.ID, fileID, err)
	} else if s.Direct != nil {
		if err := os.RemoveAll(directDir(s)); err != nil {
			log.Warnf("direct cleanup: %v", err)
		}
	}
	os.Remove(dataPath)
	return result(already)
}

func plainSessionRepo(id string) (*repomgr.Repo, *appError) {
	repo := sessionGetRepo(id)
	if repo == nil {
		return nil, &appError{fmt.Errorf("failed to get repo %s", id), "Failed to get repo.\n", http.StatusInternalServerError}
	}
	if repo.IsEncrypted {
		return nil, &appError{nil, "Upload sessions are not supported for encrypted libraries.\n", http.StatusBadRequest}
	}
	return repo, nil
}

func indexSessionData(r *http.Request, s *uploadSession, repo *repomgr.Repo, path string) (indexedUpload, *appError) {
	if s.Direct != nil {
		u, err := indexDirect(r.Context(), s, repo.StoreID, repo.Version)
		if err != nil {
			return indexedUpload{}, &appError{err, "", 500}
		}
		return u, nil
	}
	u, err := indexBlocks(r.Context(), repo.StoreID, repo.Version, path, nil, nil, s.SHA256)
	if err != nil {
		if r.Context().Err() != nil {
			return indexedUpload{}, &appError{nil, "", http.StatusBadRequest}
		}
		return indexedUpload{}, &appError{fmt.Errorf("failed to index blocks: %w", err), "", http.StatusInternalServerError}
	}
	if u.size != s.Size {
		return indexedUpload{}, &appError{fmt.Errorf("session %.8s indexed %d bytes, expected %d", s.ID, u.size, s.Size), "", http.StatusInternalServerError}
	}
	return u, nil
}

// commitSessionFile indexes the data file and puts it at parent/name. Preconditions, checked on
// each head the commit is built on (the commit is made without the automatic merge, so a racing
// change to the file fails it and the check runs again):
//   - expected_file_id: the file must have that id;
//   - otherwise, without replace: the name must be free (no "name (1)" renaming, so the result
//     is known and a retry can recognise it);
//   - with replace: none.
//
// retry is true when an earlier commit of this session may have succeeded: if the file now has
// the id this data indexes to, that commit happened and nothing is committed again.
// On a failed precondition it returns a 409 appError with no message and the current id.
func commitSessionFile(r *http.Request, s *uploadSession, dataPath string, retry bool) (string, string, bool, *appError) {
	repo, appErr := plainSessionRepo(s.RepoID)
	if appErr != nil {
		return "", "", false, appErr
	}
	if err := checkParentDir(s.RepoID, s.ParentDir); err != nil {
		return "", "", false, err
	}
	gcID, err := repomgr.GetCurrentGCID(repo.StoreID)
	if err != nil {
		return "", "", false, &appError{fmt.Errorf("failed to get current gc id: %v", err), "", http.StatusInternalServerError}
	}
	u, appErr := indexSessionData(r, s, repo, dataPath)
	if appErr != nil {
		return "", "", false, appErr
	}
	fileID, size := u.id, u.size
	indexedRepo := repo
	s.FileID = fileID
	saveSession(s)

	unlock, lockErr := uploadCommits.acquire(r.Context(), s.RepoID)
	if lockErr != nil {
		return "", "", false, &appError{lockErr, "", http.StatusRequestTimeout}
	}
	defer unlock()
	// Indexing and waiting can span multiple changes to the library head.
	repo, appErr = plainSessionRepo(s.RepoID)
	if appErr != nil {
		return "", "", false, appErr
	}
	if repo.StoreID != indexedRepo.StoreID || repo.Version != indexedRepo.Version {
		return "", "", false, &appError{nil, "Library changed.", http.StatusConflict}
	}

	canonPath := getCanonPath(s.ParentDir)
	fullPath := filepath.Join(canonPath, s.FileName)
	mtime := sessionNow().Unix()
	if s.LastModify > 0 {
		mtime = s.LastModify
	}
	dent := fsmgr.NewDirent(fileID, s.FileName, uint32(syscall.S_IFREG|0644), mtime, s.User, size)
	desc := fmt.Sprintf("Added \"%s\"", s.FileName)
	if s.ExpectedFileID != "" || s.Replace {
		desc = fmt.Sprintf("Modified \"%s\"", s.FileName)
	}
	for attempt := 0; ; attempt++ {
		head, err := commitmgr.Load(repo.ID, repo.HeadCommitID)
		if err != nil {
			return "", "", false, &appError{fmt.Errorf("failed to get head commit for repo %s", repo.ID), "", http.StatusInternalServerError}
		}
		cur, _, _ := fsmgr.GetObjIDByPath(repo.StoreID, head.RootID, fullPath)
		if retry && cur == fileID {
			u.remember(indexedRepo)
			return fileID, cur, true, nil // the earlier attempt committed it
		}
		switch {
		case s.ExpectedFileID != "" && cur != s.ExpectedFileID:
			return "", cur, false, &appError{nil, "", http.StatusConflict}
		case s.ExpectedFileID == "" && !s.Replace && cur != "":
			return "", cur, false, &appError{nil, "", http.StatusConflict}
		case s.ExpectedFileID == "" && !s.Replace && repoCaseInsensitive(repo.StoreID):
			if d, err := fsmgr.GetSeafdirByPath(repo.StoreID, head.RootID, canonPath); err == nil {
				if other := findCollision(d.Entries, s.FileName, "", true); other != "" {
					return "", "", false, &appError{&nameCollisionError{Name: s.FileName, Existing: other}, "name_collision", http.StatusConflict}
				}
			}
		}
		var names []string
		rootID, err := doPostMultiFiles(repo, head.RootID, canonPath, []*fsmgr.SeafDirent{dent}, s.User, true, &names)
		if err != nil {
			var nc *nameCollisionError
			if errors.As(err, &nc) {
				return "", "", false, &appError{nc, "name_collision", http.StatusConflict}
			}
			return "", "", false, &appError{fmt.Errorf("failed to put file %s to %s in repo %s: %v", s.FileName, canonPath, repo.ID, err), "", http.StatusInternalServerError}
		}
		_, err = genNewCommit(repo, head, rootID, s.User, desc, false, gcID, true)
		if err == nil {
			u.remember(indexedRepo)
			return fileID, cur, false, nil
		}
		if errors.Is(err, ErrGCConflict) {
			return "", "", false, &appError{nil, "GC Conflict.\n", http.StatusConflict}
		}
		if !errors.Is(err, ErrConflict) || attempt >= 4 {
			return "", "", false, &appError{fmt.Errorf("failed to generate new commit: %v", err), "", http.StatusInternalServerError}
		}
		if repo = repomgr.Get(s.RepoID); repo == nil {
			return "", "", false, &appError{fmt.Errorf("failed to get repo %s", s.RepoID), "", http.StatusInternalServerError}
		}
	}
}

// sweepUploadSessions removes sessions idle for longer than upload_session_ttl, and committed
// sessions once their ttl passes too (kept that long so a retried commit is answered).
func sweepUploadSessions() int {
	ents, err := os.ReadDir(sessionsRoot())
	if err != nil {
		return 0
	}
	n := 0
	for _, e := range ents {
		id := e.Name()
		if !validSessionID(id) {
			continue
		}
		unlock := sessionLock(id)
		s, err := loadSession(id)
		stale := false
		if err != nil {
			// meta missing or unreadable: remove once the directory itself is old
			if st, serr := os.Stat(sessionDir(id)); serr == nil && sessionNow().Sub(st.ModTime()) > time.Duration(option.UploadSessionTTL)*time.Second {
				stale = true
			}
		} else if sessionExpired(s) {
			stale = true
		}
		if stale {
			removeSession(id)
			n++
		}
		unlock()
	}
	return n
}

func startUploadSessionSweeper() {
	go func() {
		for {
			time.Sleep(10 * time.Minute)
			if n := sweepUploadSessions(); n > 0 {
				log.Infof("removed %d expired upload sessions", n)
			}
		}
	}()
}
