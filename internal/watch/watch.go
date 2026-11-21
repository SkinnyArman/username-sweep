// Package watch re-checks huntable usernames on a per-tier schedule and raises an
// alert when a held name looks dropped (confirmed twice on t.me, then Fragment).
package watch

import (
	"container/heap"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"golang.org/x/time/rate"

	"usernamesweep/internal/check"
)

// Name is one watched username and what we last saw.
type Name struct {
	Name       string    `json:"name"`
	Tier       string    `json:"tier"`
	Occupied   bool      `json:"occupied"` // last t.me result
	LastCheck  time.Time `json:"last_check"`
	Checks     int       `json:"checks"`
	Changes    int       `json:"changes"`
	LastChange time.Time `json:"last_change,omitempty"`
	Errors     int       `json:"errors"`
}

// Event is something worth telling a human about.
type Event struct {
	Time   time.Time `json:"time"`
	Name   string    `json:"name"`
	Tier   string    `json:"tier"`
	Kind   string    `json:"kind"` // DROPPED | CLAIMED_BY_SOMEONE | BECAME_NFT | FALSE_ALARM
	Detail string    `json:"detail,omitempty"`
}

type Config struct {
	DataDir       string
	Intervals     map[string]time.Duration // per tier; missing tier -> DefaultEvery
	DefaultEvery  time.Duration
	PerMinute     float64 // max HTTP requests per minute (all kinds)
	Workers       int
	ConfirmAfter  time.Duration // wait before re-checking a suspected drop
	OnEvent       func(context.Context, Event)
	Logf          func(format string, args ...any)
}

type Watcher struct {
	cfg     Config
	c       *check.Client
	lim     *rate.Limiter
	mu      sync.Mutex
	names   map[string]*Name
	q       dueQueue
	wake    chan struct{}
	started time.Time
	stats   struct{ checks, errors, rateLimited, events int }
	recent  []Event
	paused  time.Time // global pause until (after repeated 429s)
}

func New(cfg Config, c *check.Client) *Watcher {
	return &Watcher{
		cfg:   cfg,
		c:     c,
		lim:   rate.NewLimiter(rate.Limit(cfg.PerMinute/60), 2),
		names: map[string]*Name{},
		wake:  make(chan struct{}, 1),
	}
}

func (w *Watcher) every(tier string) time.Duration {
	if d, ok := w.cfg.Intervals[tier]; ok {
		return d
	}
	return w.cfg.DefaultEvery
}

// Load reads huntable.txt and the saved state. Names keep their last-seen state across
// restarts; new names start from the classify/verify status ("held" = occupied).
func (w *Watcher) Load() error {
	saved := map[string]*Name{}
	if b, err := os.ReadFile(w.statePath()); err == nil {
		var st struct{ Names []*Name }
		if err := json.Unmarshal(b, &st); err != nil {
			return fmt.Errorf("state.json: %w", err)
		}
		for _, n := range st.Names {
			saved[n.Name] = n
		}
	}
	rows, err := readTSV(filepath.Join(w.cfg.DataDir, "huntable.txt"))
	if err != nil {
		return err
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	now := time.Now()
	keep := map[string]bool{}
	for _, r := range rows {
		name, tier, status := r[0], col(r, 1), col(r, 2)
		keep[name] = true
		if _, ok := w.names[name]; ok {
			w.names[name].Tier = tier
			continue
		}
		n := saved[name]
		if n == nil {
			n = &Name{Name: name, Occupied: status == "held"}
		}
		n.Tier = tier
		w.names[name] = n
		// Stagger first checks across the tier interval so we don't burst on start.
		heap.Push(&w.q, &item{name: name, due: now.Add(stagger(name, w.every(tier)))})
	}
	for name := range w.names {
		if !keep[name] {
			delete(w.names, name) // its queue item is dropped lazily when popped
		}
	}
	return nil
}

func stagger(name string, every time.Duration) time.Duration {
	h := fnv.New32a()
	h.Write([]byte(name))
	return time.Duration(uint64(h.Sum32()) % uint64(every))
}

// Run schedules checks until ctx is cancelled. Huntable.txt is reloaded when it changes.
func (w *Watcher) Run(ctx context.Context) error {
	w.started = time.Now()
	jobs := make(chan string)
	var wg sync.WaitGroup
	for i := 0; i < w.cfg.Workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for name := range jobs {
				w.checkOne(ctx, name)
			}
		}()
	}
	go w.housekeeping(ctx)

	defer func() { close(jobs); wg.Wait(); w.save() }()
	for {
		w.mu.Lock()
		var next *item
		if w.q.Len() > 0 {
			next = w.q[0]
		}
		w.mu.Unlock()

		wait := time.Minute
		if next != nil {
			wait = time.Until(next.due)
		}
		if wait > 0 {
			select {
			case <-ctx.Done():
				return nil
			case <-w.wake:
				continue
			case <-time.After(wait):
				continue
			}
		}
		w.mu.Lock()
		it := heap.Pop(&w.q).(*item)
		n, ok := w.names[it.name]
		if ok {
			heap.Push(&w.q, &item{name: it.name, due: time.Now().Add(w.every(n.Tier))})
		}
		w.mu.Unlock()
		if !ok {
			continue
		}
		select {
		case jobs <- it.name:
		case <-ctx.Done():
			return nil
		}
	}
}

// acquire waits for a rate-limit token and for any global pause to pass.
func (w *Watcher) acquire(ctx context.Context) error {
	w.mu.Lock()
	p := w.paused
	w.mu.Unlock()
	if d := time.Until(p); d > 0 {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(d):
		}
	}
	return w.lim.Wait(ctx)
}

func (w *Watcher) tme(ctx context.Context, name string) (bool, error) {
	if err := w.acquire(ctx); err != nil {
		return false, err
	}
	occ, err := w.c.TmeOccupied(ctx, name)
	if errors.Is(err, check.ErrRateLimited) {
		w.onRateLimited()
	}
	return occ, err
}

func (w *Watcher) onRateLimited() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.stats.rateLimited++
	w.paused = time.Now().Add(2 * time.Minute)
	// Back off 20%; housekeeping slowly restores the configured rate.
	w.lim.SetLimit(w.lim.Limit() * 0.8)
	w.cfg.Logf("rate limited by t.me: pausing 2m, rate now %.1f/min", float64(w.lim.Limit())*60)
}

func (w *Watcher) checkOne(ctx context.Context, name string) {
	occ, err := w.tme(ctx, name)
	if ctx.Err() != nil {
		return
	}
	w.mu.Lock()
	n, ok := w.names[name]
	if !ok {
		w.mu.Unlock()
		return
	}
	n.LastCheck = time.Now()
	n.Checks++
	w.stats.checks++
	if err != nil {
		n.Errors++
		w.stats.errors++
		w.mu.Unlock()
		if !errors.Is(err, check.ErrRateLimited) {
			w.cfg.Logf("check %s: %v", name, err)
		}
		return
	}
	was := n.Occupied
	tier := n.Tier
	if occ && !was {
		n.Occupied, n.Changes, n.LastChange = true, n.Changes+1, time.Now()
	}
	w.mu.Unlock()

	switch {
	case occ && !was:
		w.emit(ctx, Event{Name: name, Tier: tier, Kind: "CLAIMED_BY_SOMEONE", Detail: "t.me now shows a profile"})
	case !occ && was:
		go w.confirmDrop(ctx, name, tier)
	}
}

// confirmDrop re-checks t.me after a delay, then asks Fragment, before alerting.
func (w *Watcher) confirmDrop(ctx context.Context, name, tier string) {
	select {
	case <-ctx.Done():
		return
	case <-time.After(w.cfg.ConfirmAfter):
	}
	occ, err := w.tme(ctx, name)
	if err != nil {
		w.cfg.Logf("confirm %s: %v", name, err)
		return
	}
	if occ {
		w.emit(ctx, Event{Name: name, Tier: tier, Kind: "FALSE_ALARM", Detail: "profile back on re-check"})
		return
	}
	if err := w.acquire(ctx); err != nil {
		return
	}
	fr, err := w.c.Fragment(ctx, name)
	if err != nil {
		w.cfg.Logf("confirm %s fragment: %v", name, err)
		return
	}
	w.mu.Lock()
	if n, ok := w.names[name]; ok {
		n.Occupied, n.Changes, n.LastChange = false, n.Changes+1, time.Now()
		if fr.Collectible() {
			delete(w.names, name) // no longer huntable
		}
	}
	w.mu.Unlock()
	if fr.Collectible() {
		w.emit(ctx, Event{Name: name, Tier: tier, Kind: "BECAME_NFT", Detail: "fragment: " + fr.Status})
		return
	}
	w.emit(ctx, Event{Name: name, Tier: tier, Kind: "DROPPED", Detail: "t.me empty twice, not on Fragment as NFT"})
}

func (w *Watcher) emit(ctx context.Context, e Event) {
	e.Time = time.Now().UTC()
	w.mu.Lock()
	w.stats.events++
	w.recent = append(w.recent, e)
	if len(w.recent) > 50 {
		w.recent = w.recent[len(w.recent)-50:]
	}
	w.mu.Unlock()
	if f, err := os.OpenFile(filepath.Join(w.cfg.DataDir, "events.log"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644); err == nil {
		json.NewEncoder(f).Encode(e)
		f.Close()
	}
	w.cfg.Logf("%s @%s (%s) %s", e.Kind, e.Name, e.Tier, e.Detail)
	if w.cfg.OnEvent != nil {
		w.cfg.OnEvent(ctx, e)
	}
}

// housekeeping: save state + stats every 30s, reload huntable.txt on change, recover rate.
func (w *Watcher) housekeeping(ctx context.Context) {
	t := time.NewTicker(30 * time.Second)
	defer t.Stop()
	var lastMod time.Time
	if fi, err := os.Stat(filepath.Join(w.cfg.DataDir, "huntable.txt")); err == nil {
		lastMod = fi.ModTime()
	}
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		w.save()
		if fi, err := os.Stat(filepath.Join(w.cfg.DataDir, "huntable.txt")); err == nil && fi.ModTime().After(lastMod) {
			lastMod = fi.ModTime()
			if err := w.Load(); err != nil {
				w.cfg.Logf("reload huntable.txt: %v", err)
			} else {
				w.cfg.Logf("reloaded huntable.txt")
				select {
				case w.wake <- struct{}{}:
				default:
				}
			}
		}
		w.mu.Lock()
		target := rate.Limit(w.cfg.PerMinute / 60)
		if l := w.lim.Limit(); l < target && time.Now().After(w.paused.Add(10*time.Minute)) {
			w.lim.SetLimit(min(target, l*1.05))
		}
		w.mu.Unlock()
	}
}

func (w *Watcher) statePath() string { return filepath.Join(w.cfg.DataDir, "state.json") }

// save writes state.json and a human-readable stats.txt (atomically).
func (w *Watcher) save() {
	w.mu.Lock()
	names := make([]*Name, 0, len(w.names))
	for _, n := range w.names {
		cp := *n
		names = append(names, &cp)
	}
	stats, recent, perMin := w.stats, append([]Event(nil), w.recent...), float64(w.lim.Limit())*60
	w.mu.Unlock()
	sort.Slice(names, func(i, j int) bool { return names[i].Name < names[j].Name })

	if b, err := json.MarshalIndent(struct{ Names []*Name }{names}, "", " "); err == nil {
		writeAtomic(w.statePath(), b)
	}

	type agg struct{ total, occ, free, checked int }
	tiers := map[string]*agg{}
	var dailyLoad float64
	for _, n := range names {
		a := tiers[n.Tier]
		if a == nil {
			a = &agg{}
			tiers[n.Tier] = a
		}
		a.total++
		if n.Occupied {
			a.occ++
		} else {
			a.free++
		}
		if n.Checks > 0 {
			a.checked++
		}
		dailyLoad += float64(24*time.Hour) / float64(w.every(n.Tier))
	}
	up := time.Since(w.started)
	var b strings.Builder
	fmt.Fprintf(&b, "sweep watch — updated %s\n", time.Now().UTC().Format(time.RFC3339))
	fmt.Fprintf(&b, "uptime %s | checks %d (%.1f/min) | errors %d | rate-limited %d | events %d\n",
		up.Round(time.Second), stats.checks, float64(stats.checks)/max(up.Minutes(), 1/60.0), stats.errors, stats.rateLimited, stats.events)
	fmt.Fprintf(&b, "rate cap %.1f/min | planned load ~%.0f checks/day\n\n", perMin, dailyLoad)
	fmt.Fprintf(&b, "%-8s %7s %9s %8s %10s %9s\n", "tier", "names", "every", "held", "empty/free", "checked")
	tl := make([]string, 0, len(tiers))
	for t := range tiers {
		tl = append(tl, t)
	}
	sort.Strings(tl)
	for _, t := range tl {
		a := tiers[t]
		fmt.Fprintf(&b, "%-8s %7d %9s %8d %10d %9d\n", t, a.total, w.every(t), a.occ, a.free, a.checked)
	}
	b.WriteString("\nrecent events:\n")
	if len(recent) == 0 {
		b.WriteString("  (none yet)\n")
	}
	for i := len(recent) - 1; i >= 0 && i >= len(recent)-15; i-- {
		e := recent[i]
		fmt.Fprintf(&b, "  %s  %-18s @%-14s %s\n", e.Time.Format("01-02 15:04:05"), e.Kind, e.Name, e.Detail)
	}
	writeAtomic(filepath.Join(w.cfg.DataDir, "stats.txt"), []byte(b.String()))
}

func writeAtomic(path string, b []byte) {
	tmp := path + ".tmp"
	if os.WriteFile(tmp, b, 0o644) == nil {
		os.Rename(tmp, path)
	}
}

// --- tiny helpers ---

type item struct {
	name string
	due  time.Time
}
type dueQueue []*item

func (q dueQueue) Len() int           { return len(q) }
func (q dueQueue) Less(i, j int) bool { return q[i].due.Before(q[j].due) }
func (q dueQueue) Swap(i, j int)      { q[i], q[j] = q[j], q[i] }
func (q *dueQueue) Push(x any)        { *q = append(*q, x.(*item)) }
func (q *dueQueue) Pop() any {
	old := *q
	it := old[len(old)-1]
	*q = old[:len(old)-1]
	return it
}

func readTSV(path string) ([][]string, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var out [][]string
	for _, l := range strings.Split(string(b), "\n") {
		l = strings.TrimSpace(l)
		if l == "" || strings.HasPrefix(l, "#") {
			continue
		}
		out = append(out, strings.Split(l, "\t"))
	}
	return out, nil
}

func col(r []string, i int) string {
	if i < len(r) {
		return r[i]
	}
	return ""
}
