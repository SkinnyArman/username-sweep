package main

import (
	"io"
	"log"
	"path/filepath"
	"testing"
	"time"

	"usernamesweep/internal/tgx"
)

func testPool(t *testing.T, n, perDay, perHour int) *tgPool {
	minGap = 0
	var ss []*tgx.Session
	for i := 0; i < n; i++ {
		ss = append(ss, &tgx.Session{})
	}
	return newPool(filepath.Join(t.TempDir(), "b.json"), ss, perDay, perHour, log.New(io.Discard, "", 0), nil)
}

func count(p *tgPool, why purpose) (n int) {
	for p.reserve(why, nil) != nil {
		n++
	}
	return n
}

func TestBudgetPriorities(t *testing.T) {
	p := testPool(t, 2, 10, 3)
	if got := count(p, forRecheck); got != 6 { // hourly cap 3 per account
		t.Fatalf("recheck got %d calls, want 6", got)
	}
	if got := count(p, forHidden); got != 0 { // hourly cap also binds hidden re-asks
		t.Fatalf("hidden got %d, want 0", got)
	}
	if got := count(p, forDrop); got != 14 { // drops ignore the hourly cap, up to 10/day each
		t.Fatalf("drop got %d, want 14", got)
	}
}

func TestRecheckShareAndSpread(t *testing.T) {
	p := testPool(t, 2, 10, 100)
	if got := count(p, forRecheck); got != 8 { // 40% of 10, per account
		t.Fatalf("recheck got %d, want 8", got)
	}
	if a, b := p.accts[0].used(time.Hour), p.accts[1].used(time.Hour); a != 4 || b != 4 {
		t.Fatalf("uneven spread %d/%d", a, b)
	}
}

func TestFloodSkipsAccount(t *testing.T) {
	p := testPool(t, 2, 10, 100)
	p.accts[0].FloodUntil = time.Now().Add(time.Hour)
	for i := 0; i < 5; i++ {
		if a := p.reserve(forDrop, nil); a != p.accts[1] {
			t.Fatal("flooded account was picked")
		}
	}
}

func TestMinGap(t *testing.T) {
	p := testPool(t, 2, 10, 100)
	minGap = time.Hour
	defer func() { minGap = 0 }()
	if got := count(p, forDrop); got != 2 { // one call per account until the gap passes
		t.Fatalf("got %d calls inside the gap, want 2", got)
	}
}

func TestFreeSlots(t *testing.T) {
	p := testPool(t, 3, 10, 100)
	p.accts[0].slotsUsed, p.accts[0].slotsLimit = 1, 10
	p.accts[1].slotsUsed, p.accts[1].slotsLimit = 10, 10
	// accts[2] not fetched yet: assumed 10 with no holders
	if got := p.FreeSlots(); got != 19 {
		t.Fatalf("free %d, want 19", got)
	}
	p.accts[0].FullAt = time.Now() // Telegram said full: don't count it
	if got := p.FreeSlots(); got != 10 {
		t.Fatalf("free %d, want 10", got)
	}
}
