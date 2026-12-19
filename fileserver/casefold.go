package main

// House fork: opt-in, per-library case-insensitive names.
//
// A library listed in HouseRepoCaseInsensitive (seafile_db; seaf-server
// creates the table) refuses a second name in a folder that differs from an
// existing one only by case or Unicode normalization.  The key is
// NFC(casefold(name)) with full Unicode case folding: golang.org/x/text here,
// glib's g_utf8_casefold + g_utf8_normalize(NFC) in seaf-server.  The two
// agree on every code point (checked exhaustively against glib 2.80 and
// x/text v0.44.0) and on tests/case_fold_vectors.json, which both sides test.
//
// Web and API writes refuse or auto-rename; the sync protocol cannot refuse a
// client's commit without breaking the client, so collisions there are
// logged and counted only.

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"path"
	"sync"
	"sync/atomic"
	"time"

	"github.com/haiwen/seafile-server/fileserver/commitmgr"
	"github.com/haiwen/seafile-server/fileserver/diff"
	"github.com/haiwen/seafile-server/fileserver/fsmgr"
	log "github.com/sirupsen/logrus"
	"golang.org/x/text/cases"
	"golang.org/x/text/unicode/norm"
)

// foldKey is the comparison key for names in a case-insensitive library.
func foldKey(name string) string {
	// A Caser keeps state, so each call gets its own.
	return norm.NFC.String(cases.Fold().String(name))
}

// findCollision returns the name of the entry that collides with name (an
// exact match always does; with fold, also one with the same fold key),
// skipping the entry named ignore.  "" if none.
func findCollision(entries []*fsmgr.SeafDirent, name, ignore string, fold bool) string {
	for _, e := range entries {
		if e.Name == name && e.Name != ignore {
			return e.Name
		}
	}
	if !fold {
		return ""
	}
	key := foldKey(name)
	for _, e := range entries {
		if ignore != "" && e.Name == ignore {
			continue
		}
		if foldKey(e.Name) == key {
			return e.Name
		}
	}
	return ""
}

type caseFlag struct {
	on      bool
	expires time.Time
}

var (
	caseFlagMu    sync.Mutex
	caseFlagCache = map[string]caseFlag{}
	// caseFlagLookup reads the flag; tests replace it.
	caseFlagLookup = lookupCaseInsensitive
	// syncCaseCollisions counts collisions found in sync commits since start.
	syncCaseCollisions atomic.Int64
)

func lookupCaseInsensitive(storeID string) (bool, error) {
	if seafileDB == nil {
		return false, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var one int
	err := seafileDB.QueryRowContext(ctx, "SELECT 1 FROM HouseRepoCaseInsensitive WHERE repo_id=?", storeID).Scan(&one)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

// repoCaseInsensitive says whether the library stored under storeID has
// case-insensitive names.  Cached for 5 s; a database error means off.
func repoCaseInsensitive(storeID string) bool {
	now := time.Now()
	caseFlagMu.Lock()
	if c, ok := caseFlagCache[storeID]; ok && now.Before(c.expires) {
		caseFlagMu.Unlock()
		return c.on
	}
	caseFlagMu.Unlock()

	on, err := caseFlagLookup(storeID)
	if err != nil {
		log.Warnf("failed to read case-insensitive flag for %s: %v", storeID, err)
		on = false
	}
	caseFlagMu.Lock()
	caseFlagCache[storeID] = caseFlag{on: on, expires: now.Add(5 * time.Second)}
	caseFlagMu.Unlock()
	return on
}

// nameCollisionError is a refused explicit name.
type nameCollisionError struct {
	Name     string
	Existing string
}

func (e *nameCollisionError) Error() string {
	return fmt.Sprintf("name %q collides with existing %q in a case-insensitive library", e.Name, e.Existing)
}

// nameCollisionResponse answers 409 {"error", "error_code": "name_collision",
// "name", "existing"}.
func nameCollisionResponse(rsp http.ResponseWriter, e *nameCollisionError) *appError {
	rsp.Header().Set("Content-Type", "application/json; charset=utf-8")
	rsp.WriteHeader(http.StatusConflict)
	json.NewEncoder(rsp).Encode(map[string]interface{}{
		"error":      "A file or folder with this name already exists (names in this library ignore case).",
		"error_code": "name_collision",
		"name":       e.Name,
		"existing":   e.Existing,
	})
	return nil
}

// checkSyncCommitCollisions logs (and counts) names that the client's commit
// added next to an existing name with the same fold key.  It never refuses.
func checkSyncCommitCollisions(storeID, repoID string, base, newCommit *commitmgr.Commit) int {
	if !repoCaseInsensitive(storeID) {
		return 0
	}
	var results []*diff.DiffEntry
	if err := diff.DiffCommitRoots(storeID, base.RootID, newCommit.RootID, &results, false); err != nil {
		log.Warnf("case check: failed to diff commits of repo %s: %v", repoID, err)
		return 0
	}
	added := map[string][]string{}
	for _, de := range results {
		var p string
		switch de.Status {
		case diff.DiffStatusAdded, diff.DiffStatusDirAdded:
			p = de.Name
		case diff.DiffStatusRenamed, diff.DiffStatusDirRenamed:
			p = de.NewName
		default:
			continue
		}
		p = "/" + p
		added[path.Dir(p)] = append(added[path.Dir(p)], path.Base(p))
	}
	found := 0
	for dir, names := range added {
		d, err := fsmgr.GetSeafdirByPath(storeID, newCommit.RootID, dir)
		if err != nil {
			continue
		}
		for _, n := range names {
			if other := findCollision(d.Entries, n, n, true); other != "" {
				found++
				total := syncCaseCollisions.Add(1)
				log.Warnf("case-insensitive library %s: sync commit %s added %q next to %q in %s (sync collisions since start: %d)",
					repoID, newCommit.CommitID, n, other, dir, total)
			}
		}
	}
	return found
}
