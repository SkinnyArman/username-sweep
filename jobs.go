package main

// Background jobs for `sweep watch`: session pings, periodic re-rank, reserved re-check.

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"os/exec"
	"strings"
	"sync"
	"time"

	"usernamesweep/internal/tgx"
	"usernamesweep/internal/watch"
)

// pingLoop keeps Session.Health fresh so a dead/revoked session raises an alert.
func pingLoop(ctx context.Context, s *tgx.Session) {
	s.Ping(ctx)
	t := time.NewTicker(5 * time.Minute)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			s.Ping(ctx)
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
		Cursor int       `json:"cursor"`
		Cycles int       `json:"cycles"`
		Found  []string  `json:"found,omitempty"`
		Last   time.Time `json:"last"`
	}
	total int
}

func (r *recheck) path() string { return r.dir + "/recheck.json" }

func (r *recheck) names() []string {
	var out []string
	seen := map[string]bool{}
	for _, p := range []string{r.dir + "/unhuntable.txt", r.dir + "/pool/unhuntable.txt"} {
		rows, _ := readTSV(p)
		for _, row := range rows {
			if col(row, 2) == "reserved (telegram)" && !seen[row[0]] {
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

func (r *recheck) loop(ctx context.Context, every time.Duration, auth watch.Authority, j *watch.Journal, logger *log.Logger, emit func(context.Context, watch.Event)) {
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
		r.mu.Lock()
		r.total = len(names)
		if r.State.Cursor >= len(names) {
			r.State.Cursor = 0
			r.State.Cycles++
		}
		name := names[r.State.Cursor]
		r.State.Cursor++
		r.State.Last = time.Now().UTC()
		r.mu.Unlock()

		out, detail := auth(ctx, name, "reserved")
		j.Write("recheck", map[string]any{"name": name, "outcome": int(out), "detail": detail})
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
