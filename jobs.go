package main

// Background jobs for `sweep watch`: session pings, periodic re-rank, reserved re-check.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"os/exec"
	"strings"
	"sync"
	"time"

	"usernamesweep/internal/gcs"
	"usernamesweep/internal/tgx"
	"usernamesweep/internal/watch"
)

// pingLoop keeps Session.Health fresh so a dead/revoked session raises an alert.
// It also refreshes each account's public-channel slot count every 30 minutes.
func pingLoop(ctx context.Context, s *tgPool) {
	s.Ping(ctx)
	s.RefreshSlots(ctx)
	t := time.NewTicker(5 * time.Minute)
	defer t.Stop()
	for i := 1; ; i++ {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			s.Ping(ctx)
			if i%6 == 0 {
				s.RefreshSlots(ctx)
			}
		}
	}
}

// rankLoop re-runs `sweep rank` (as a child process; t.me only, no Telegram session) so
// profiles and hot/warm/cold buckets stay fresh. The watcher reloads watchlist.txt itself.
func rankLoop(ctx context.Context, every time.Duration, args string, j *watch.Journal, logger *log.Logger) {
	exe, err := os.Executable()
	if err != nil {
		logger.Printf("rank job disabled: %v", err)
		return
	}
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(every):
		}
		start := time.Now()
		cmd := exec.CommandContext(ctx, exe, append([]string{"rank", "-top", "0"}, strings.Fields(args)...)...)
		out, err := cmd.CombinedOutput()
		tail := string(out)
		if len(tail) > 600 {
			tail = tail[len(tail)-600:]
		}
		f := map[string]any{"took_s": int(time.Since(start).Seconds()), "tail": tail}
		if err != nil {
			f["err"] = err.Error()
			logger.Printf("re-rank failed: %v", err)
		} else {
			logger.Printf("re-ranked in %s", time.Since(start).Round(time.Second))
		}
		j.Write("rank", f)
	}
}

// recheck cycles through names Telegram called reserved, asking about one per tick.
// Reserved names occasionally get released; if one comes back free we claim it.
type recheck struct {
	dir string

	mu    sync.Mutex
	State struct {
		Cursor int                  `json:"cursor"` // names asked this cycle
		Cycles int                  `json:"cycles"`
		Found  []string             `json:"found,omitempty"`
		Last   time.Time            `json:"last"`
		Seen   map[string]time.Time `json:"seen,omitempty"` // last time each name was asked
	}
	total int
}

func (r *recheck) path() string { return r.dir + "/recheck.json" }

// names: the scout's to-verify list (data/unverified.txt) plus everything Telegram
// already called reserved.
func (r *recheck) names() []string {
	var out []string
	seen := map[string]bool{}
	for _, p := range []string{r.dir + "/unverified.txt", r.dir + "/unhuntable.txt", r.dir + "/pool/unhuntable.txt"} {
		rows, _ := readTSV(p)
		for _, row := range rows {
			st := col(row, 2)
			if (st == "reserved (telegram)" || st == "free_now") && !seen[row[0]] {
				seen[row[0]] = true
				out = append(out, row[0])
			}
		}
	}
	return out
}

func (r *recheck) status() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.total == 0 {
		return "reserved re-check: idle"
	}
	return fmt.Sprintf("reserved re-check: %d/%d this cycle (%d cycles done, %d released so far)",
		r.State.Cursor, r.total, r.State.Cycles, len(r.State.Found))
}

func (r *recheck) save() {
	r.mu.Lock()
	b, _ := json.MarshalIndent(r.State, "", " ")
	r.mu.Unlock()
	os.WriteFile(r.path()+".tmp", b, 0o644)
	os.Rename(r.path()+".tmp", r.path())
}

func (r *recheck) loop(ctx context.Context, every time.Duration, p *tgPool, claimIt bool, auth watch.Authority, j *watch.Journal, logger *log.Logger, emit func(context.Context, watch.Event)) {
	if b, err := os.ReadFile(r.path()); err == nil {
		json.Unmarshal(b, &r.State)
	}
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		names := r.names()
		if len(names) == 0 {
			continue
		}
		// Ask the name asked longest ago (never-asked first).
		r.mu.Lock()
		if r.State.Seen == nil {
			r.State.Seen = map[string]time.Time{}
		}
		r.total = len(names)
		name := names[0]
		for _, n := range names {
			if r.State.Seen[n].Before(r.State.Seen[name]) {
				name = n
			}
		}
		r.mu.Unlock()

		// Leftover budget only (the pool keeps most of each account's daily allowance
		// for real drops); with nothing to spare, try again next tick.
		v, _, err := p.Check(ctx, name, forRecheck)
		if errors.Is(err, errNoBudget) {
			continue
		}
		r.mu.Lock()
		if !r.State.Seen[name].IsZero() && r.State.Cursor >= len(names) {
			r.State.Cursor = 0
			r.State.Cycles++
		}
		r.State.Cursor++
		r.State.Seen[name] = time.Now().UTC()
		r.State.Last = time.Now().UTC()
		r.mu.Unlock()
		if err != nil {
			j.Write("recheck", map[string]any{"name": name, "err": err.Error()})
			r.save()
			continue
		}
		out, detail := watch.OutUnhuntable, "telegram: "+string(v)
		switch v {
		case tgx.Free:
			out, detail = watch.OutFree, "FREE (verified by Telegram), released from reservation"
			if claimIt {
				out, detail = auth(ctx, name, "reserved")
				if out == watch.OutDeferred { // already verified free above: alert anyway
					out, detail = watch.OutFree, "FREE (verified by Telegram), not claimed: "+detail+" — claim it by hand"
				}
			}
		case tgx.Occupied:
			out = watch.OutOccupied
		}
		j.Write("recheck", map[string]any{"name": name, "verdict": string(v), "outcome": int(out), "detail": detail})
		switch out {
		case watch.OutClaimed, watch.OutFree:
			r.mu.Lock()
			r.State.Found = append(r.State.Found, name)
			r.mu.Unlock()
			kind := "DROPPED"
			if out == watch.OutClaimed {
				kind = "CLAIMED"
			}
			logger.Printf("reserved name released: @%s (%s) %s", name, kind, detail)
			emit(ctx, watch.Event{Name: name, Tier: "reserved", Kind: kind, Detail: detail})
		case watch.OutOccupied:
			logger.Printf("reserved name @%s is now held by someone (add it to the watch list?)", name)
		}
		r.save()
	}
}

// syncLoop pulls the scout's published lists from the bucket every interval and writes
// them atomically when they change; the watcher reloads watchlist.txt by itself.
func syncLoop(ctx context.Context, b *gcs.Client, dir string, every time.Duration, logger *log.Logger, alert func(string)) {
	fails := 0
	for {
		if syncOnce(ctx, b, dir, logger) {
			fails = 0
		} else if fails++; fails == 6 {
			alert(fmt.Sprintf("⚠️ hunter can't sync from the bucket for %s", 6*every))
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(every):
		}
	}
}

// syncOnce pulls the scout's published files that changed; false if any download failed.
func syncOnce(ctx context.Context, b *gcs.Client, dir string, logger *log.Logger) bool {
	files := map[string]string{"watchlist.txt": dir + "/watchlist.txt", "unverified.txt": dir + "/unverified.txt", "scout-status.txt": dir + "/scout-status.txt"}
	ok := true
	for obj, local := range files {
		data, err := b.Get(ctx, obj)
		if err == gcs.ErrNotFound {
			continue // scout hasn't published yet
		}
		if err != nil {
			ok = false
			logger.Printf("sync %s: %v", obj, err)
			continue
		}
		if old, _ := os.ReadFile(local); string(old) == string(data) {
			continue
		}
		if os.WriteFile(local+".tmp", data, 0o644) == nil && os.Rename(local+".tmp", local) == nil {
			logger.Printf("synced %s from bucket (%d bytes)", obj, len(data))
		}
	}
	return ok
}
