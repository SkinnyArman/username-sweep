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
	// Hidden: t.me shows nothing but Telegram says occupied (deleted/banned/hidden holder).
	Hidden      bool      `json:"hidden,omitempty"`
	AuthorityAt time.Time `json:"authority_at,omitempty"`
	// SeenProfile: this hunter has seen a t.me profile for the name. Only then is
	// "t.me empty" a fresh drop; otherwise the holder was hidden all along.
	SeenProfile bool `json:"seen_profile,omitempty"`

	gen int // bumps when the name is rescheduled; older queue items are skipped
}

// Outcome is what the authority (a logged-in Telegram session) decided about a suspected drop.
type Outcome int

const (
	OutClaimed    Outcome = iota // we now own it
	OutFree                      // free but not claimed (claiming off, cap hit, no slots...)
	OutOccupied                  // Telegram says someone still holds it
	OutUnhuntable                // reserved / Fragment-only
	OutError
	OutDeferred  // couldn't ask Telegram now (budget used up, flood wait, error): retry on a later check, no alert
	OutHandedOff // passed to another machine that asks Telegram (checker mode): don't re-send for a while, no alert
)

// Authority checks (and possibly claims) a name with Telegram itself.
type Authority func(ctx context.Context, name, tier string) (Outcome, string)

// HiddenRecheck is how often a hidden-holder name may be re-asked to Telegram. Each
// ask spends the account's small daily checkUsername allowance, so it depends on tier.
func HiddenRecheck(tier string) time.Duration {
	switch tier {
	case "hot":
		return 6 * time.Hour
	case "warm":
		return 12 * time.Hour
	}
	return 48 * time.Hour
}

type hiddenKey struct{}

// IsHiddenReask tells an Authority that this call re-asks a name whose holder has a
// hidden profile (lower priority than a fresh drop).
func IsHiddenReask(ctx context.Context) bool { v, _ := ctx.Value(hiddenKey{}).(bool); return v }

// Event is something worth telling a human about.
type Event struct {
	Time   time.Time `json:"time"`
	Name   string    `json:"name"`
	Tier   string    `json:"tier"`
	Kind   string    `json:"kind"` // DROPPED | CLAIMED_BY_SOMEONE | BECAME_NFT | FALSE_ALARM
	Detail string    `json:"detail,omitempty"`
}

type Config struct {
	DataDir      string
	ListFile     string                       // names to watch (name<TAB>tier<TAB>status); default DataDir/huntable.txt
	Intervals    map[string]time.Duration     // per tier; missing tier -> DefaultEvery; negative = never check on a timer
	Keep         func(name, tier string) bool // optional: watch only names it accepts (tier filter, shard)
	DefaultEvery time.Duration
	PerMinute    float64 // max HTTP requests per minute (all kinds)
	Workers      int
	ConfirmAfter time.Duration // wait before re-checking a suspected drop (no-authority mode)
	Authority    Authority     // optional: ask Telegram immediately instead of t.me+Fragment re-checks
	OnEvent      func(context.Context, Event)
	Logf         func(format string, args ...any)

	MaxPerMinute     float64                       // adaptive rate may climb up to this (0 = stay at PerMinute)
	Journal          *Journal                      // structured jsonl log (optional)
	OnAlert          func(context.Context, string) // health alerts + daily digest (optional)
	ExtraHealth      func() map[string]string      // extra health conditions (e.g. telegram session)
	ReportLoc        *time.Location                // timezone for the end-of-day report (default UTC)
	ReportAt         time.Duration                 // time after local midnight to send it (e.g. 23h30m)
	ScoutChecksToday func() int                    // scout's checks today, added to the report
	DigestExtra      func() string                 // extra digest lines
}

type Watcher struct {
	cfg     Config
	c       *check.Client
	lim     *rate.Limiter
	mu      sync.Mutex
	names   map[string]*Name
	q       [3]dueQueue // hot, warm, everything else: a due hot name never waits behind cold backlog
	wake    chan struct{}
	started time.Time
	stats   struct{ checks, errors, rateLimited, events, blips int }
	recent  []Event
	paused  time.Time // global pause until (after repeated 429s)

	met         metrics
	lastLimited time.Time
	limitedAt   float64 // req/s when we last got limited
	alerted     map[string]time.Time
	allEvents   []Event // last 24h, for the digest
}

func New(cfg Config, c *check.Client) *Watcher {
	return &Watcher{
		cfg:     cfg,
		c:       c,
		lim:     rate.NewLimiter(rate.Limit(cfg.PerMinute/60), 2),
		names:   map[string]*Name{},
		wake:    make(chan struct{}, 1),
		alerted: map[string]time.Time{},
	}
}

func (w *Watcher) every(tier string) time.Duration {
	if d, ok := w.cfg.Intervals[tier]; ok && d != 0 {
		return max(d, 0) // negative: off
	}
	if w.cfg.DefaultEvery > 0 {
		return w.cfg.DefaultEvery
	}
	return 2 * time.Hour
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
	rows, err := readTSV(w.listPath())
	if err != nil {
		return err
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	now := time.Now()
	keep := map[string]bool{}
	for _, r := range rows {
		name, tier, status := r[0], col(r, 1), col(r, 2)
		if w.cfg.Keep != nil && !w.cfg.Keep(name, tier) {
			continue
		}
		keep[name] = true
		if n, ok := w.names[name]; ok {
			if n.Tier != tier {
				// Promoted (or demoted): reschedule on the new interval right away
				// instead of waiting for the slot booked on the old one.
				old := w.every(n.Tier)
				n.Tier = tier
				if e := w.every(tier); e > 0 && (old == 0 || e < old) {
					w.push(n, now.Add(stagger(name, e)))
				} else {
					w.push(n, now.Add(w.every(tier)))
				}
			}
			continue
		}
		n := saved[name]
		if n == nil {
			n = &Name{Name: name, Occupied: status == "held"}
		}
		n.Tier = tier
		w.names[name] = n
		// Stagger first checks across the tier interval so we don't burst on start.
		w.push(n, now.Add(stagger(name, w.every(tier))))
	}
	for name := range w.names {
		if !keep[name] {
			delete(w.names, name) // its queue item is dropped lazily when popped
		}
	}
	return nil
}

func prio(tier string) int {
	switch tier {
	case "hot":
		return 0
	case "warm":
		return 1
	}
	return 2
}

// push (re)schedules n; any item queued for it before is ignored when popped. w.mu held.
// Names in a tier that's off are only unscheduled (they can still be checked via Suspect).
func (w *Watcher) push(n *Name, due time.Time) {
	n.gen++
	if w.every(n.Tier) == 0 {
		return
	}
	heap.Push(&w.q[prio(n.Tier)], &item{name: n.Name, due: due, gen: n.gen, prio: prio(n.Tier)})
}

// next: the most important queue with something due (or -1 and how long to sleep).
func (w *Watcher) next(now time.Time) (int, time.Duration) {
	wait := time.Minute
	for p := range w.q {
		if w.q[p].Len() == 0 {
			continue
		}
		d := w.q[p][0].due.Sub(now)
		if d <= 0 {
			return p, 0
		}
		wait = min(wait, d)
	}
	return -1, wait
}

func stagger(name string, every time.Duration) time.Duration {
	if every <= 0 {
		return 0
	}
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
	go w.opsLoop(ctx)

	defer func() { close(jobs); wg.Wait(); w.save() }()
	for {
		// The most important queue with something due wins; else sleep until the
		// earliest due item in any queue.
		w.mu.Lock()
		pick, wait := w.next(time.Now())
		w.mu.Unlock()
		if pick < 0 {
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
		it := heap.Pop(&w.q[pick]).(*item)
		n, ok := w.names[it.name]
		ok = ok && n.gen == it.gen // stale item from before a reschedule / removal
		if ok {
			if lag := time.Since(it.due); lag > 0 && it.prio < 2 { // cold backlog is fine
				w.met.add(func(m *minute) { m.maxLag = max(m.maxLag, lag) })
			}
			w.push(n, time.Now().Add(w.every(n.Tier)))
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
	w.met.add(func(m *minute) { m.limited++ })
	w.mu.Lock()
	defer w.mu.Unlock()
	w.stats.rateLimited++
	if time.Since(w.lastLimited) < 30*time.Second {
		return // one burst of 429s = one backoff
	}
	w.lastLimited = time.Now()
	w.limitedAt = float64(w.lim.Limit())
	w.paused = time.Now().Add(time.Minute)
	// Back off 30%; adapt() climbs again after 5 quiet minutes, capped below this rate for 1h.
	w.lim.SetLimit(w.lim.Limit() * 0.7)
	w.cfg.Logf("rate limited by t.me at %.0f/min: cooling down 60s, rate now %.0f/min", w.limitedAt*60, float64(w.lim.Limit())*60)
	w.cfg.Journal.Write("ratelimit", map[string]any{"at_per_min": w.limitedAt * 60, "now_per_min": float64(w.lim.Limit()) * 60})
}

func (w *Watcher) checkOne(ctx context.Context, name string) {
	start := time.Now()
	occ, err := w.tme(ctx, name)
	if ctx.Err() != nil {
		return
	}
	ms := time.Since(start).Milliseconds()
	w.met.add(func(m *minute) {
		m.checks++
		if err != nil {
			m.errors++
		} else {
			m.ok++
		}
	})
	if w.cfg.Journal != nil {
		f := map[string]any{"name": name, "occupied": occ, "ms": ms}
		if err != nil {
			f["err"] = err.Error()
		}
		w.cfg.Journal.Write("check", f)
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
	if occ {
		// A profile is showing, so whatever Telegram said during an earlier blip, this
		// name is not "hidden": a later empty page must be treated as a fresh drop.
		n.SeenProfile, n.Hidden = true, false
	}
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

// confirmDrop decides whether a held name that looks empty on t.me really dropped.
func (w *Watcher) confirmDrop(ctx context.Context, name, tier string) {
	if w.cfg.Authority != nil {
		// t.me now and then serves a page without the profile for a moment. One more
		// t.me look (new connection, new source IP) costs nothing; a Telegram check
		// spends the accounts' small daily allowance.
		for i := 0; i < 2; i++ {
			occ, err := w.tme(ctx, name)
			if err == nil && occ {
				w.mu.Lock()
				w.stats.blips++
				w.mu.Unlock()
				return
			}
		}
		w.askAuthority(ctx, name, tier)
		return
	}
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

// askAuthority: one Telegram call right away (fastest path to a claim).
func (w *Watcher) askAuthority(ctx context.Context, name, tier string) {
	w.mu.Lock()
	n, ok := w.names[name]
	if !ok || (n.Hidden && time.Since(n.AuthorityAt) < HiddenRecheck(tier)) {
		w.mu.Unlock()
		return
	}
	hidden := n.Hidden || !n.SeenProfile // low priority unless we watched a profile vanish
	n.AuthorityAt = time.Now()
	w.mu.Unlock()

	out, detail := w.cfg.Authority(context.WithValue(ctx, hiddenKey{}, hidden), name, tier)

	w.mu.Lock()
	n, ok = w.names[name]
	if ok {
		switch out {
		case OutClaimed, OutUnhuntable:
			delete(w.names, name) // ours now / never claimable: stop watching
		case OutFree:
			n.Occupied, n.Hidden, n.Changes, n.LastChange = false, false, n.Changes+1, time.Now()
		case OutOccupied, OutHandedOff:
			n.Hidden = true // t.me empty but held (or handed off): re-ask at most every HiddenRecheck
		case OutDeferred:
			n.AuthorityAt = time.Time{} // still counted as held; the next t.me check asks again
		}
	}
	w.mu.Unlock()

	switch out {
	case OutClaimed:
		w.emit(ctx, Event{Name: name, Tier: tier, Kind: "CLAIMED", Detail: detail})
	case OutFree:
		w.emit(ctx, Event{Name: name, Tier: tier, Kind: "DROPPED", Detail: detail})
	case OutUnhuntable:
		w.emit(ctx, Event{Name: name, Tier: tier, Kind: "UNHUNTABLE", Detail: detail})
	case OutOccupied:
		w.emit(ctx, Event{Name: name, Tier: tier, Kind: "FALSE_ALARM", Detail: detail})
	case OutDeferred, OutHandedOff:
		// quiet: retried on the next check / the other machine reports it
	default:
		w.cfg.Logf("authority %s: %s", name, detail)
	}
}

// Suspect checks a name now because another machine (a checker on its own IP range)
// saw it go empty. It takes the normal path: a t.me look here, then the extra looks and
// Telegram. Names we don't watch, or already know as free, are ignored.
func (w *Watcher) Suspect(ctx context.Context, name string) bool {
	w.mu.Lock()
	n, ok := w.names[name]
	ok = ok && n.Occupied
	w.mu.Unlock()
	if ok {
		go w.checkOne(ctx, name)
	}
	return ok
}

// Emit records an event from outside the watch loop (e.g. the reserved re-check) so it
// shows up in alerts, events.log and the daily report.
func (w *Watcher) Emit(ctx context.Context, e Event) { w.emit(ctx, e) }

func (w *Watcher) emit(ctx context.Context, e Event) {
	e.Time = time.Now().UTC()
	w.mu.Lock()
	w.stats.events++
	w.recent = append(w.recent, e)
	w.allEvents = append(w.allEvents, e)
	if cut := time.Now().Add(-24 * time.Hour); len(w.allEvents) > 0 && w.allEvents[0].Time.Before(cut) {
		i := sort.Search(len(w.allEvents), func(i int) bool { return w.allEvents[i].Time.After(cut) })
		w.allEvents = w.allEvents[i:]
	}
	if len(w.recent) > 50 {
		w.recent = w.recent[len(w.recent)-50:]
	}
	w.mu.Unlock()
	if f, err := os.OpenFile(filepath.Join(w.cfg.DataDir, "events.log"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644); err == nil {
		json.NewEncoder(f).Encode(e)
		f.Close()
	}
	w.cfg.Logf("%s @%s (%s) %s", e.Kind, e.Name, e.Tier, e.Detail)
	w.cfg.Journal.Write("event", map[string]any{"event": e.Kind, "name": e.Name, "bucket": e.Tier, "detail": e.Detail})
	if w.cfg.OnEvent != nil {
		w.cfg.OnEvent(ctx, e)
	}
}

// housekeeping: save state + stats every 30s, reload huntable.txt on change, recover rate.
func (w *Watcher) housekeeping(ctx context.Context) {
	t := time.NewTicker(30 * time.Second)
	defer t.Stop()
	var lastMod time.Time
	if fi, err := os.Stat(w.listPath()); err == nil {
		lastMod = fi.ModTime()
	}
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		w.save()
		if fi, err := os.Stat(w.listPath()); err == nil && fi.ModTime().After(lastMod) {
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
	}
}

func (w *Watcher) listPath() string {
	if w.cfg.ListFile != "" {
		return w.cfg.ListFile
	}
	return filepath.Join(w.cfg.DataDir, "huntable.txt")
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
		if e := w.every(n.Tier); e > 0 {
			dailyLoad += float64(24*time.Hour) / float64(e)
		}
	}
	up := time.Since(w.started)
	var b strings.Builder
	fmt.Fprintf(&b, "sweep watch — updated %s\n", time.Now().UTC().Format(time.RFC3339))
	fmt.Fprintf(&b, "uptime %s | checks %d (%.1f/min) | errors %d | rate-limited %d | events %d | t.me blips %d\n",
		up.Round(time.Second), stats.checks, float64(stats.checks)/max(up.Minutes(), 1/60.0), stats.errors, stats.rateLimited, stats.events, stats.blips)
	fmt.Fprintf(&b, "rate cap %.1f/min | planned load ~%.0f checks/day\n\n", perMin, dailyLoad)
	fmt.Fprintf(&b, "%-8s %7s %9s %8s %10s %9s\n", "tier", "names", "every", "held", "empty/free", "checked")
	tl := make([]string, 0, len(tiers))
	for t := range tiers {
		tl = append(tl, t)
	}
	sort.Strings(tl)
	for _, t := range tl {
		a := tiers[t]
		every := "off"
		if e := w.every(t); e > 0 {
			every = e.String()
		}
		fmt.Fprintf(&b, "%-8s %7d %9s %8d %10d %9d\n", t, a.total, every, a.occ, a.free, a.checked)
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
	gen  int
	prio int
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
