package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/haiwen/seafile-server/fileserver/option"
	"github.com/haiwen/seafile-server/fileserver/repomgr"
)

const (
	sessTokA = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa" // alice, repo 1, folder /docs
	sessTokB = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb" // bob, repo 1
	sessTokC = "cccccccc-cccc-4ccc-8ccc-cccccccccccc" // alice, repo 2
	sessTokD = "dddddddd-dddd-4ddd-8ddd-dddddddddddd" // alice, repo 1, folder /other
)

type sessionTestEnv struct {
	t       *testing.T
	commits int
	files   map[string]string // path -> id, the fake library
	now     time.Time
}

func newSessionTestEnv(t *testing.T) *sessionTestEnv {
	e := &sessionTestEnv{t: t, files: map[string]string{}, now: time.Unix(1_800_000_000, 0)}
	oldGetRepo := sessionGetRepo
	t.Cleanup(func() { sessionGetRepo = oldGetRepo })
	sessionGetRepo = func(id string) *repomgr.Repo { return &repomgr.Repo{ID: id, StoreID: blkbufTestRepo, Version: 1} }
	oldDir, oldAuth, oldQuota, oldCommit, oldNow, oldW := absDataDir, sessionAuthorize, sessionCheckQuota, sessionCommitFile, sessionNow, sessionRepoWritable
	oldChunk, oldTTL, oldMax := option.UploadSessionMaxChunk, option.UploadSessionTTL, option.UploadSessionMaxPerUser
	t.Cleanup(func() {
		absDataDir, sessionAuthorize, sessionCheckQuota, sessionCommitFile, sessionNow, sessionRepoWritable = oldDir, oldAuth, oldQuota, oldCommit, oldNow, oldW
		option.UploadSessionMaxChunk, option.UploadSessionTTL, option.UploadSessionMaxPerUser = oldChunk, oldTTL, oldMax
	})
	absDataDir = t.TempDir()
	option.UploadSessionMaxChunk, option.UploadSessionTTL, option.UploadSessionMaxPerUser = 1000, 3600, 3
	sessionNow = func() time.Time { return e.now }
	sessionRepoWritable = func(string) bool { return true }
	sessionCheckQuota = func(string, int64) (bool, error) { return true, nil }
	sessionAuthorize = func(token string) (*sessionAuth, *appError) {
		switch token {
		case sessTokA:
			return &sessionAuth{repoID: "repo-1", user: "alice", parentDir: "/docs", op: "upload"}, nil
		case sessTokB:
			return &sessionAuth{repoID: "repo-1", user: "bob", parentDir: "/", op: "upload"}, nil
		case sessTokC:
			return &sessionAuth{repoID: "repo-2", user: "alice", parentDir: "/", op: "upload"}, nil
		case sessTokD:
			return &sessionAuth{repoID: "repo-1", user: "alice", parentDir: "/other", op: "upload"}, nil
		}
		return nil, &appError{nil, "Access token not found", http.StatusForbidden}
	}
	commitBlocksSetup(t)
	sessionCommitFile = func(r *http.Request, s *uploadSession, dataPath string, retry bool) (string, string, bool, *appError) {
		u, appErr := indexSessionData(r, s, sessionGetRepo(s.RepoID), dataPath)
		if appErr != nil {
			return "", "", false, appErr
		}
		id := u.id
		path := s.ParentDir + "/" + s.FileName
		cur := e.files[path]
		if retry && cur == id {
			return id, cur, true, nil
		}
		if s.ExpectedFileID != "" && cur != s.ExpectedFileID || s.ExpectedFileID == "" && !s.Replace && cur != "" {
			return "", cur, false, &appError{nil, "", http.StatusConflict}
		}
		e.commits++
		e.files[path] = id
		return id, cur, false, nil
	}
	return e
}

func (e *sessionTestEnv) do(method, token, suffix, sid string, body []byte, hdr map[string]string) (int, map[string]interface{}) {
	r := httptest.NewRequest(method, "/upload-session/"+token+suffix, bytes.NewReader(body))
	if sid != "" {
		r.Header.Set(sessionHeader, sid)
	}
	for k, v := range hdr {
		r.Header.Set(k, v)
	}
	w := httptest.NewRecorder()
	newHTTPRouter().ServeHTTP(w, r)
	out := map[string]interface{}{}
	json.Unmarshal(w.Body.Bytes(), &out)
	return w.Code, out
}

func (e *sessionTestEnv) create(token string, req map[string]interface{}) (int, map[string]interface{}) {
	b, _ := json.Marshal(req)
	return e.do("POST", token, "", "", b, nil)
}

func (e *sessionTestEnv) put(token, sid string, off int, data []byte) (int, map[string]interface{}) {
	return e.do("PUT", token, "", sid, data, map[string]string{sessionOffsetHeader: fmt.Sprint(off)})
}

func TestUploadSessionLifecycle(t *testing.T) {
	e := newSessionTestEnv(t)
	data := bytes.Repeat([]byte("0123456789"), 250) // 2500 bytes, 3 chunks of <= 1000
	sum := sha256.Sum256(data)
	code, s := e.create(sessTokA, map[string]interface{}{"parent_dir": "/docs", "file_name": "a.bin",
		"size": len(data), "sha256": hex.EncodeToString(sum[:])})
	if code != http.StatusCreated {
		t.Fatalf("create: %d %v", code, s)
	}
	sid := s["session_id"].(string)
	if len(sid) != 32 || s["offset"].(float64) != 0 {
		t.Fatalf("create body %v", s)
	}
	// nothing on disk is named after the file
	if _, err := os.Stat(filepath.Join(absDataDir, "httptemp", "sessions", sid, "data")); err != nil {
		t.Fatal(err)
	}

	if code, _ := e.put(sessTokA, sid, 0, data[:1000]); code != 200 {
		t.Fatalf("put 1: %d", code)
	}
	// a resent chunk (lost answer) at the old offset is refused with the real offset
	if code, b := e.put(sessTokA, sid, 0, data[:1000]); code != http.StatusConflict || b["offset"].(float64) != 1000 {
		t.Fatalf("stale offset: %d %v", code, b)
	}
	// chunk over the cap: refused, nothing written
	if code, b := e.put(sessTokA, sid, 1000, data[1000:2001]); code != http.StatusRequestEntityTooLarge || b["offset"].(float64) != 1000 {
		t.Fatalf("big chunk: %d %v", code, b)
	}
	if code, _ := e.put(sessTokA, sid, 1000, data[1000:2000]); code != 200 {
		t.Fatalf("put 2: %d", code)
	}
	// commit before complete
	if code, b := e.do("POST", sessTokA, "/commit", sid, nil, nil); code != http.StatusConflict || b["error_code"] != "incomplete" {
		t.Fatalf("early commit: %d %v", code, b)
	}
	// past the declared size
	if code, b := e.put(sessTokA, sid, 2000, append(append([]byte{}, data[2000:]...), 'x')); code != http.StatusRequestEntityTooLarge || b["error_code"] != "past_end" {
		t.Fatalf("past end: %d %v", code, b)
	}
	if code, b := e.put(sessTokA, sid, 2000, data[2000:]); code != 200 || b["offset"].(float64) != 2500 {
		t.Fatalf("put 3: %d %v", code, b)
	}
	if code, b := e.do("GET", sessTokA, "", sid, nil, nil); code != 200 || b["offset"].(float64) != 2500 || b["state"] != "open" {
		t.Fatalf("get: %d %v", code, b)
	}
	code, c1 := e.do("POST", sessTokA, "/commit", sid, nil, nil)
	if code != 200 || c1["already_committed"] != false || len(c1["id"].(string)) != 40 {
		t.Fatalf("commit: %d %v", code, c1)
	}
	// a retried commit (lost answer) names the same file and commits nothing new
	code, c2 := e.do("POST", sessTokA, "/commit", sid, nil, nil)
	if code != 200 || c2["already_committed"] != true || c2["id"] != c1["id"] || e.commits != 1 {
		t.Fatalf("retried commit: %d %v (commits %d)", code, c2, e.commits)
	}
	if _, err := os.Stat(filepath.Join(absDataDir, "httptemp", "sessions", sid, "data")); !os.IsNotExist(err) {
		t.Fatal("data kept after commit")
	}
}

func TestUploadSessionBoundToUserRepoAndFolder(t *testing.T) {
	e := newSessionTestEnv(t)
	_, s := e.create(sessTokA, map[string]interface{}{"parent_dir": "/docs", "file_name": "a", "size": 3})
	sid := s["session_id"].(string)
	for _, tok := range []string{sessTokB, sessTokC, sessTokD} {
		if code, b := e.put(tok, sid, 0, []byte("abc")); code != http.StatusNotFound || b["error_code"] != "no_session" {
			t.Fatalf("token %s used alice's session: %d %v", tok[:8], code, b)
		}
		if code, _ := e.do("DELETE", tok, "", sid, nil, nil); code != http.StatusNotFound {
			t.Fatalf("token %s cancelled alice's session: %d", tok[:8], code)
		}
	}
	if code, _ := e.do("GET", sessTokA, "", sid, nil, nil); code != 200 {
		t.Fatal("owner lost the session")
	}
	// creating outside the token's folder
	if code, _ := e.create(sessTokA, map[string]interface{}{"parent_dir": "/elsewhere", "file_name": "a", "size": 1}); code != http.StatusForbidden {
		t.Fatalf("create outside folder: %d", code)
	}
}

func TestUploadSessionCancelAndExpiry(t *testing.T) {
	e := newSessionTestEnv(t)
	_, s := e.create(sessTokA, map[string]interface{}{"parent_dir": "/docs", "file_name": "a", "size": 3})
	sid := s["session_id"].(string)
	if code, b := e.do("DELETE", sessTokA, "", sid, nil, nil); code != 200 || b["cancelled"] != true {
		t.Fatalf("cancel: %d %v", code, b)
	}
	if _, err := os.Stat(filepath.Join(absDataDir, "httptemp", "sessions", sid)); !os.IsNotExist(err) {
		t.Fatal("cancel left files")
	}

	_, s = e.create(sessTokA, map[string]interface{}{"parent_dir": "/docs", "file_name": "b", "size": 3})
	sid = s["session_id"].(string)
	e.put(sessTokA, sid, 0, []byte("ab"))
	e.now = e.now.Add(3599 * time.Second)
	if n := sweepUploadSessions(); n != 0 {
		t.Fatalf("swept a live session")
	}
	e.now = e.now.Add(2 * time.Second)
	if code, _ := e.do("GET", sessTokA, "", sid, nil, nil); code != http.StatusNotFound {
		t.Fatalf("expired session answered %d", code)
	}
	if code, _ := e.create(sessTokA, map[string]interface{}{"parent_dir": "/docs", "file_name": "c", "size": 3}); code != http.StatusCreated {
		t.Fatalf("create before expiry sweep: %d", code)
	}
	e.now = e.now.Add(3601 * time.Second)
	if n := sweepUploadSessions(); n != 1 {
		t.Fatalf("sweep removed %d, want 1", n)
	}
	if ents, _ := os.ReadDir(filepath.Join(absDataDir, "httptemp", "sessions")); len(ents) != 0 {
		t.Fatalf("left %d session dirs", len(ents))
	}
}

func TestUploadSessionPreconditionsAndNames(t *testing.T) {
	e := newSessionTestEnv(t)
	commit := func(req map[string]interface{}, data string) (int, map[string]interface{}) {
		req["size"] = len(data)
		_, s := e.create(sessTokA, req)
		sid := s["session_id"].(string)
		e.put(sessTokA, sid, 0, []byte(data))
		return e.do("POST", sessTokA, "/commit", sid, nil, nil)
	}
	code, first := commit(map[string]interface{}{"parent_dir": "/docs", "file_name": "f"}, "one")
	if code != 200 {
		t.Fatalf("first: %d", code)
	}
	// same name without replace: refused, not renamed
	if code, b := commit(map[string]interface{}{"parent_dir": "/docs", "file_name": "f"}, "two"); code != http.StatusConflict ||
		b["error_code"] != "file_exists" || b["current_file_id"] != first["id"] {
		t.Fatalf("existing name: %d %v", code, b)
	}
	// stale expected id
	if code, b := commit(map[string]interface{}{"parent_dir": "/docs", "file_name": "f",
		"expected_file_id": strings.Repeat("0", 40)}, "two"); code != http.StatusConflict || b["error_code"] != "file_changed" {
		t.Fatalf("stale expected: %d %v", code, b)
	}
	if code, _ := commit(map[string]interface{}{"parent_dir": "/docs", "file_name": "f",
		"expected_file_id": first["id"]}, "two"); code != 200 {
		t.Fatalf("right expected: %d", code)
	}
	for _, bad := range []map[string]interface{}{
		{"parent_dir": "/docs", "file_name": "../x", "size": 1},
		{"parent_dir": "/docs", "file_name": "x"},
		{"parent_dir": "/docs", "file_name": "x", "size": 1, "expected_file_id": "nope"},
		{"parent_dir": "/docs", "file_name": "x", "size": 1, "sha256": "12"},
	} {
		if code, _ := e.create(sessTokA, bad); code != http.StatusBadRequest {
			t.Fatalf("%v: %d", bad, code)
		}
	}
}

func TestUploadSessionHashAndLimits(t *testing.T) {
	e := newSessionTestEnv(t)
	_, s := e.create(sessTokA, map[string]interface{}{"parent_dir": "/docs", "file_name": "h", "size": 3,
		"sha256": strings.Repeat("ab", 32)})
	sid := s["session_id"].(string)
	e.put(sessTokA, sid, 0, []byte("abc"))
	if code, b := e.do("POST", sessTokA, "/commit", sid, nil, nil); code != http.StatusUnprocessableEntity || b["error_code"] != "hash_mismatch" || e.commits != 0 {
		t.Fatalf("hash mismatch: %d %v", code, b)
	}
	// per-user cap (3; the hash session above is one)
	e.create(sessTokA, map[string]interface{}{"parent_dir": "/docs", "file_name": "x", "size": 1})
	e.create(sessTokA, map[string]interface{}{"parent_dir": "/docs", "file_name": "y", "size": 1})
	if code, b := e.create(sessTokA, map[string]interface{}{"parent_dir": "/docs", "file_name": "z", "size": 1}); code != http.StatusTooManyRequests {
		t.Fatalf("cap: %d %v", code, b)
	}
	// quota checked at create and again at commit
	sessionCheckQuota = func(string, int64) (bool, error) { return false, nil }
	if code, _ := e.create(sessTokB, map[string]interface{}{"parent_dir": "/", "file_name": "q", "size": 1}); code != seafHTTPResNoQuota {
		t.Fatalf("quota at create: %d", code)
	}
	sessionCheckQuota = func(string, int64) (bool, error) { return true, nil }
	_, s = e.create(sessTokB, map[string]interface{}{"parent_dir": "/", "file_name": "q", "size": 1})
	sid = s["session_id"].(string)
	e.put(sessTokB, sid, 0, []byte("q"))
	sessionCheckQuota = func(string, int64) (bool, error) { return false, nil }
	if code, _ := e.do("POST", sessTokB, "/commit", sid, nil, nil); code != seafHTTPResNoQuota || e.commits != 0 {
		t.Fatalf("quota at commit: %d", code)
	}
}
