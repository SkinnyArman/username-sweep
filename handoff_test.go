package main

import "testing"

func TestNameFilterShardsSplitTheList(t *testing.T) {
	a, err := nameFilter("cold", "1/2")
	if err != nil {
		t.Fatal(err)
	}
	b, _ := nameFilter("cold", "2/2")
	names := []string{"alpha", "bravo", "charlie", "delta", "echo", "foxtrot", "golf", "hotel", "india", "juliet"}
	na, nb := 0, 0
	for _, n := range names {
		ia, ib := a(n, "cold"), b(n, "cold")
		if ia == ib {
			t.Fatalf("%s is in both shards or neither (%v, %v)", n, ia, ib)
		}
		if ia {
			na++
		} else {
			nb++
		}
		if a(n, "hot") || b(n, "hot") {
			t.Fatalf("%s: hot names must be filtered out", n)
		}
	}
	if na == 0 || nb == 0 {
		t.Fatalf("lopsided split %d/%d", na, nb)
	}
}

func TestNameFilter(t *testing.T) {
	if f, err := nameFilter("", ""); err != nil || f != nil {
		t.Fatalf("no tiers and no shard should mean no filter, got %v %v", f != nil, err)
	}
	for _, bad := range []string{"0/2", "3/2", "1", "a/b", "1/0"} {
		if _, err := nameFilter("", bad); err == nil {
			t.Errorf("-shard %q accepted", bad)
		}
	}
}
