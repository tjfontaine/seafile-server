//go:build linux

package main

import (
	"os"
	"testing"
)

func TestStreamVerifiedPrefix(t *testing.T) {
	data := randBytes(t, 2*directSize+71)
	e, id := fixture(t, data, "1")
	t.Setenv("SEAF_STREAM_VERIFY", "1")
	t.Cleanup(func() { forgetPrefix(id) })
	for _, cut := range [][2]int{{0, directSize + 37}, {directSize + 37, len(data)}} {
		if c, _ := e.put(sessTokA, id, cut[0], data[cut[0]:cut[1]]); c != 200 {
			t.Fatal(c)
		}
		p := prefixFor(id)
		if p == nil {
			t.Fatal("missing readback")
		}
		<-p.done
		want := 1
		if cut[1] == len(data) {
			want = 3
		}
		if len(p.ids) != want {
			t.Fatal("partial tail or skipped block", len(p.ids))
		}
	}
	if c, _ := e.do("POST", sessTokA, "/commit", id, nil, nil); c != 200 || e.commits != 1 || prefixFor(id) != nil {
		t.Fatal(c, e.commits)
	}
}

func TestStreamRejectChangedPart(t *testing.T) {
	data := randBytes(t, directSize+9)
	e, id := fixture(t, data, "1")
	t.Setenv("SEAF_STREAM_VERIFY", "1")
	t.Cleanup(func() { forgetPrefix(id) })
	if c, _ := e.put(sessTokA, id, 0, data); c != 200 {
		t.Fatal(c)
	}
	p := prefixFor(id)
	if p == nil {
		t.Fatal("missing readback")
	}
	<-p.done
	s, _ := loadSession(id)
	path := partPath(s, 0)
	st, _ := os.Stat(path)
	data[1] ^= 1
	if err := os.WriteFile(path, data[:directSize], 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(path, st.ModTime(), st.ModTime()); err != nil {
		t.Fatal(err)
	}
	if c, _ := e.do("POST", sessTokA, "/commit", id, nil, nil); c != 422 || e.commits != 0 {
		t.Fatal(c, e.commits)
	}
}
