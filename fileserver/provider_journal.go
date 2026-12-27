package main

import (
	"context"
	"encoding/json"
	"net/http"

	"github.com/gorilla/mux"
	"github.com/haiwen/seafile-server/fileserver/commitmgr"
	"github.com/haiwen/seafile-server/fileserver/repomgr"
	"github.com/haiwen/seafile-server/fileserver/utils"
)

// The persisted commit DAG is our journal. Return only a complete linear range
// anchored to the current library head. Never serialize keys or author metadata.
type journalEntry struct {
	ID     string `json:"commit_id"`
	Repo   string `json:"repo_id"`
	Root   string `json:"root_id"`
	Parent string `json:"parent_id,omitempty"`
}

func providerHistory(ctx context.Context, repo, head, known string, load func(string, string) (*commitmgr.Commit, error)) []journalEntry {
	var rows []journalEntry
	seen := map[string]bool{}
	for len(rows) <= 64 && ctx.Err() == nil && utils.IsObjectIDValid(head) && !seen[head] {
		seen[head] = true
		c, err := load(repo, head)
		if err != nil || c == nil || c.RepoID != repo || c.CommitID != head || !utils.IsObjectIDValid(c.RootID) {
			return nil
		}
		rows = append(rows, journalEntry{head, repo, c.RootID, c.ParentID.String})
		if head == known {
			return rows
		}
		if c.SecondParentID.String != "" {
			return nil
		}
		head = c.ParentID.String
	}
	return nil
}

func providerJournalCB(w http.ResponseWriter, r *http.Request) *appError {
	if r.Method != http.MethodGet {
		return &appError{nil, "GET required", 405}
	}
	id := mux.Vars(r)["repoid"]
	user, deny := validateToken(r, id, true)
	if deny != nil {
		return deny
	}
	if deny = checkPermission(id, user, "download", true); deny != nil {
		return deny
	}
	q := r.URL.Query()
	head, known := q.Get("head"), q.Get("known")
	if !utils.IsObjectIDValid(head) || !utils.IsObjectIDValid(known) {
		return &appError{nil, "invalid range", 400}
	}
	repo := repomgr.Get(id)
	if repo == nil || repo.IsCorrupted || repo.HeadCommitID != head {
		return &appError{nil, "head changed", 409}
	}
	rows := providerHistory(r.Context(), id, head, known, commitmgr.Load)
	if rows == nil {
		rows = []journalEntry{}
	}
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(rows)
	return nil
}
