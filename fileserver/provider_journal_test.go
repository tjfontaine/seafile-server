package main

import (
	"context"
	"github.com/haiwen/seafile-server/fileserver/commitmgr"
	"strings"
	"testing"
)

func TestProviderJournal(t *testing.T) {
	a, b := strings.Repeat("a", 40), strings.Repeat("b", 40)
	first := &commitmgr.Commit{RepoID: sessTokA, CommitID: a, RootID: b}
	first.ParentID.String = b
	last := &commitmgr.Commit{RepoID: sessTokA, CommitID: b, RootID: a}
	load := func(repo, id string) (*commitmgr.Commit, error) {
		if id == a {
			return first, nil
		}
		return last, nil
	}
	run := func() int { return len(providerHistory(context.Background(), sessTokA, a, b, load)) }
	if run() != 2 {
		t.Fatal("missing chain")
	}
	last.RepoID = sessTokB
	if run() != 0 {
		t.Fatal("foreign commit")
	}
	last.RepoID = sessTokA
	first.SecondParentID.String = b
	if run() != 0 {
		t.Fatal("merge")
	}
	first.SecondParentID.String = ""
	first.ParentID.String = a
	if run() != 0 {
		t.Fatal("cycle")
	}
}
