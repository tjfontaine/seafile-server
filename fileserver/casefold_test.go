package main

import (
	"encoding/json"
	"os"
	"sort"
	"testing"

	"github.com/haiwen/seafile-server/fileserver/commitmgr"
	"github.com/haiwen/seafile-server/fileserver/fsmgr"
	"github.com/haiwen/seafile-server/fileserver/repomgr"
)

type foldVectors struct {
	Groups []struct {
		Why  string   `json:"why"`
		Same []string `json:"same"`
		Key  string   `json:"key"`
	} `json:"groups"`
	Distinct []struct {
		Why string `json:"why"`
		A   string `json:"a"`
		B   string `json:"b"`
	} `json:"distinct"`
}

// The same vectors are checked against seaf-server (glib) in
// tests/test_file_operation/test_case_insensitive.py.
func TestFoldKeyVectors(t *testing.T) {
	raw, err := os.ReadFile("../tests/case_fold_vectors.json")
	if err != nil {
		t.Fatal(err)
	}
	var v foldVectors
	if err := json.Unmarshal(raw, &v); err != nil {
		t.Fatal(err)
	}
	for _, g := range v.Groups {
		for _, n := range g.Same {
			if k := foldKey(n); k != g.Key {
				t.Errorf("%s: foldKey(%q) = %q, want %q", g.Why, n, k, g.Key)
			}
		}
	}
	for _, d := range v.Distinct {
		if foldKey(d.A) == foldKey(d.B) {
			t.Errorf("%s: %q and %q must not collide", d.Why, d.A, d.B)
		}
	}
}

func dents(names ...string) []*fsmgr.SeafDirent {
	var out []*fsmgr.SeafDirent
	for _, n := range names {
		out = append(out, &fsmgr.SeafDirent{Name: n})
	}
	return out
}

func TestFindCollisionAndUniqueName(t *testing.T) {
	es := dents("Report.pdf", "Straße")
	if got := findCollision(es, "report.PDF", "", false); got != "" {
		t.Errorf("fold off: got %q", got)
	}
	if got := findCollision(es, "report.PDF", "", true); got != "Report.pdf" {
		t.Errorf("fold on: got %q", got)
	}
	if got := findCollision(es, "STRASSE", "", true); got != "Straße" {
		t.Errorf("ß: got %q", got)
	}
	// A rename to another case of the same name ignores the item itself.
	if got := findCollision(es, "report.pdf", "Report.pdf", true); got != "" {
		t.Errorf("ignore self: got %q", got)
	}
	if got := genUniqueName("REPORT.pdf", es, true); got != "REPORT (1).pdf" {
		t.Errorf("unique name with fold: %q", got)
	}
	if got := genUniqueName("REPORT.pdf", es, false); got != "REPORT.pdf" {
		t.Errorf("unique name without fold: %q", got)
	}
}

func TestCaseFlagCache(t *testing.T) {
	calls := 0
	old := caseFlagLookup
	caseFlagLookup = func(string) (bool, error) { calls++; return true, nil }
	defer func() { caseFlagLookup = old; caseFlagMu.Lock(); delete(caseFlagCache, "store-x"); caseFlagMu.Unlock() }()
	if !repoCaseInsensitive("store-x") || !repoCaseInsensitive("store-x") {
		t.Fatal("flag should be on")
	}
	if calls != 1 {
		t.Errorf("lookups = %d, want 1 (cached)", calls)
	}
}

func TestAddNewEntriesRefusesExplicitCaseCollision(t *testing.T) {
	old := caseFlagLookup
	caseFlagLookup = func(string) (bool, error) { return true, nil }
	defer func() {
		caseFlagLookup = old
		caseFlagMu.Lock()
		caseFlagCache = map[string]caseFlag{}
		caseFlagMu.Unlock()
	}()

	existing := dents("Notes.txt")
	var names []string
	repo := &repomgr.Repo{ID: "r", StoreID: "store-y"}
	err := addNewEntries(repo, "u", &existing, dents("notes.TXT"), true, &names)
	if _, ok := err.(*nameCollisionError); !ok {
		t.Fatalf("replace with an explicit case variant: err = %v, want nameCollisionError", err)
	}
	existing = dents("Notes.txt")
	names = nil
	if err := addNewEntries(repo, "u", &existing, dents("notes.TXT"), false, &names); err != nil {
		t.Fatal(err)
	}
	if len(names) != 1 || names[0] != "notes (1).TXT" {
		t.Errorf("auto-rename: %v", names)
	}
	existing = dents("Notes.txt")
	names = nil
	if err := addNewEntries(repo, "u", &existing, dents("Notes.txt"), true, &names); err != nil {
		t.Errorf("exact replace must still work: %v", err)
	}
}

// A sync commit is never refused for case, but each collision it adds is logged and counted.
func TestSyncCommitCollisionsAreCounted(t *testing.T) {
	commitBlocksSetup(t)
	old := caseFlagLookup
	caseFlagLookup = func(string) (bool, error) { return true, nil }
	defer func() {
		caseFlagLookup = old
		caseFlagMu.Lock()
		caseFlagCache = map[string]caseFlag{}
		caseFlagMu.Unlock()
	}()

	save := func(ents ...*fsmgr.SeafDirent) string {
		sort.Sort(Dirents(ents)) // stored dirs are sorted; the diff walk relies on it
		d, err := fsmgr.NewSeafdir(1, ents)
		if err != nil {
			t.Fatal(err)
		}
		if err := fsmgr.SaveSeafdir(blkbufTestRepo, d); err != nil {
			t.Fatal(err)
		}
		return d.DirID
	}
	f := func(name string) *fsmgr.SeafDirent {
		return fsmgr.NewDirent(fsmgr.EmptySha1, name, 0100644, 1, "u", 0)
	}
	baseSub := save(f("Straße.txt"))
	baseRoot := save(fsmgr.NewDirent(baseSub, "docs", 040000, 1, "u", 0), f("A.txt"))
	newSub := save(f("STRASSE.txt"), f("Straße.txt"), f("other.txt"))
	newRoot := save(fsmgr.NewDirent(newSub, "docs", 040000, 1, "u", 0), f("A.txt"), f("a.txt"))

	before := syncCaseCollisions.Load()
	n := checkSyncCommitCollisions(blkbufTestRepo, "repo", &commitmgr.Commit{RootID: baseRoot},
		&commitmgr.Commit{RootID: newRoot, CommitID: "c"})
	if n != 2 {
		t.Fatalf("collisions = %d, want 2 (a.txt next to A.txt, STRASSE.txt next to Straße.txt)", n)
	}
	if got := syncCaseCollisions.Load() - before; got != 2 {
		t.Errorf("counter moved by %d", got)
	}

	caseFlagLookup = func(string) (bool, error) { return false, nil }
	caseFlagMu.Lock()
	caseFlagCache = map[string]caseFlag{}
	caseFlagMu.Unlock()
	if n := checkSyncCommitCollisions(blkbufTestRepo, "repo", &commitmgr.Commit{RootID: baseRoot},
		&commitmgr.Commit{RootID: newRoot, CommitID: "c"}); n != 0 {
		t.Errorf("flag off: %d", n)
	}
}
