package fsmgr

import "testing"

func TestRetireSizeRoot(t *testing.T) {
	old, current := &SeafDir{DirID: "past"}, &SeafDir{DirID: "current"}
	for _, store := range []string{"first", "second"} {
		setSeafdirToCache(store, old)
		setSeafdirToCache(store, current)
	}
	fsCache.Wait()
	held := getSeafdirFromCache("first", old.DirID)
	if held != old {
		t.Fatal("cache not primed")
	}
	RetireSizeRoot("first", old.DirID, current.DirID)
	RetireSizeRoot("first", current.DirID, current.DirID)
	fsCache.Wait()
	if getSeafdirFromCache("first", old.DirID) != nil {
		t.Error("obsolete root retained")
	}
	if getSeafdirFromCache("second", old.DirID) != old || getSeafdirFromCache("first", current.DirID) != current || held.DirID != "past" {
		t.Error("unrelated or in-flight root changed")
	}
}
