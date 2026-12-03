package watch

// Operational layer: structured journal, rolling metrics, adaptive rate control,
// health alerts and the daily digest.

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"golang.org/x/time/rate"
)

// ---------- (5) structured journal: data/logs/sweep-YYYY-MM-DD.jsonl ----------

// Journal appends one JSON object per line to a file rotated daily (UTC), keeping Keep days.
type Journal struct {
	Dir  string
	Keep int

	mu  sync.Mutex
	day string
	f   *os.File
	enc *json.Encoder
}

func (j *Journal) Write(kind string, fields map[string]any) {
	if j == nil {
		return
	}
	now := time.Now().UTC()
	rec := map[string]any{"t": now.Format(time.RFC3339Nano), "kind": kind}
	for k, v := range fields {
		rec[k] = v
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if day := now.Format("2006-01-02"); day != j.day || j.f == nil {
		if j.f != nil {
			j.f.Close()
		}
		os.MkdirAll(j.Dir, 0o755)
		f, err := os.OpenFile(filepath.Join(j.Dir, "sweep-"+day+".jsonl"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
		if err != nil {
			return
		}
		j.f, j.enc, j.day = f, json.NewEncoder(f), day
		j.prune(now)
	}
	j.enc.Encode(rec)
}

func (j *Journal) prune(now time.Time) {
	if j.Keep <= 0 {
		return
	}
	files, _ := filepath.Glob(filepath.Join(j.Dir, "sweep-*.jsonl"))
	cut := now.AddDate(0, 0, -j.Keep).Format("2006-01-02")
	for _, f := range files {
		day := strings.TrimSuffix(strings.TrimPrefix(filepath.Base(f), "sweep-"), ".jsonl")
		if day < cut {
			os.Remove(f)
		}
	}
}

func (j *Journal) Close() {
	if j == nil {
		return
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.f != nil {
		j.f.Close()
	}
}

// ---------- rolling per-minute metrics (24h) ----------

type minute struct {
	at                          int64 // unix minute
	checks, errors, limited, ok int
	maxLag                      time.Duration
}

type metrics struct {
	mu   sync.Mutex
	ring [24 * 60]minute
}

func (m *metrics) bucket(now time.Time) *minute {
	u := now.Unix() / 60
	b := &m.ring[u%int64(len(m.ring))]
	if b.at != u {
		*b = minute{at: u}
	}
	return b
}

func (m *metrics) add(f func(*minute)) {
	m.mu.Lock()
	f(m.bucket(time.Now()))
	m.mu.Unlock()
}

// sum totals the last d.
type totals struct {
	checks, errors, limited, ok int
	maxLag                      time.Duration
	minutes                     int
}

func (m *metrics) sum(d time.Duration) totals {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now().Unix() / 60
	from := now - int64(d/time.Minute)
	var t totals
	for i := range m.ring {
		b := m.ring[i]
		if b.at > from && b.at <= now {
			t.checks += b.checks
			t.errors += b.errors
			t.limited += b.limited
			t.ok += b.ok
			t.maxLag = max(t.maxLag, b.maxLag)
			t.minutes++
		}
	}
	return t
}

// ---------- (3) adaptive rate: additive increase, multiplicative decrease ----------

// adapt runs every minute: no 429s for 5 min -> +5% (up to MaxPerMinute, and to 90% of the
// last rate that got us limited, for an hour). A 429 is handled in onRateLimited (x0.7).
func (w *Watcher) adapt() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if time.Since(w.lastLimited) < 5*time.Minute {
		return
	}
	ceiling := w.cfg.MaxPerMinute / 60
	if ceiling <= 0 {
		ceiling = w.cfg.PerMinute / 60
	}
	if w.limitedAt > 0 && time.Since(w.lastLimited) < time.Hour {
		ceiling = min(ceiling, w.limitedAt*0.9)
	}
	if l := float64(w.lim.Limit()); l < ceiling {
		w.lim.SetLimit(rate.Limit(min(ceiling, max(l*1.05, l+1.0/60))))
	}
}

// ---------- (1) health alerts ----------

// Alert kinds; each fires at most once per AlertEvery and sends "recovered" when it clears.
const AlertEvery = time.Hour

func (w *Watcher) health(ctx context.Context) {
	if w.cfg.OnAlert == nil {
		return
	}
	t := w.met.sum(10 * time.Minute)
	hot := w.every("hot")
	conds := map[string]string{}
	if time.Since(w.started) > 10*time.Minute && t.ok == 0 {
		conds["stalled"] = fmt.Sprintf("no successful check in 10 min (%d attempts, %d errors)", t.checks, t.errors)
	}
	if t.checks >= 20 && float64(t.errors)/float64(t.checks) > 0.3 {
		conds["errors"] = fmt.Sprintf("error rate %d%% over 10 min (%d/%d)", 100*t.errors/t.checks, t.errors, t.checks)
	}
	if l := w.met.sum(30 * time.Minute).limited; l >= 3 {
		conds["ratelimit"] = fmt.Sprintf("rate-limited %d times in 30 min; now %.0f req/min", l, float64(w.lim.Limit())*60)
	}
	if t.maxLag > 2*hot && hot > 0 {
		conds["lag"] = fmt.Sprintf("falling behind: oldest due check was %s late (hot interval %s) — rate cap too low for the list", t.maxLag.Round(time.Second), hot)
	}
	for k, v := range w.extraHealth() {
		conds[k] = v
	}
	w.mu.Lock()
	var fire, clear []string
	for k, msg := range conds {
		if time.Since(w.alerted[k]) >= AlertEvery {
			w.alerted[k] = time.Now()
			fire = append(fire, "⚠️ "+k+": "+msg)
		}
	}
	for k := range w.alerted {
		if _, still := conds[k]; !still {
			delete(w.alerted, k)
			clear = append(clear, "✅ recovered: "+k)
		}
	}
	w.mu.Unlock()
	for _, m := range append(fire, clear...) {
		w.cfg.Journal.Write("alert", map[string]any{"msg": m})
		w.cfg.Logf("%s", m)
		w.cfg.OnAlert(ctx, m)
	}
}

func (w *Watcher) extraHealth() map[string]string {
	if w.cfg.ExtraHealth == nil {
		return nil
	}
	return w.cfg.ExtraHealth()
}

// ---------- (2) daily digest ----------

func (w *Watcher) Digest() string {
	t := w.met.sum(24 * time.Hour)
	w.mu.Lock()
	kinds := map[string]int{}
	cut := time.Now().Add(-24 * time.Hour)
	for _, e := range w.allEvents {
		if e.Time.After(cut) {
			kinds[e.Kind]++
		}
	}
	buckets := map[string]int{}
	hidden := 0
	for _, n := range w.names {
		buckets[n.Tier]++
		if n.Hidden {
			hidden++
		}
	}
	perMin := float64(w.lim.Limit()) * 60
	up := time.Since(w.started)
	w.mu.Unlock()

	var b strings.Builder
	fmt.Fprintf(&b, "📊 sweep daily digest\n")
	fmt.Fprintf(&b, "uptime %s · checks %d (%d ok, %d errors) · rate-limited %d×\n",
		up.Round(time.Minute), t.checks, t.ok, t.errors, t.limited)
	fmt.Fprintf(&b, "speed now %.0f/min · worst lag %s\n", perMin, t.maxLag.Round(time.Second))
	fmt.Fprintf(&b, "events 24h: claimed %d · dropped %d · taken by others %d · became NFT %d · false alarms %d\n",
		kinds["CLAIMED"], kinds["DROPPED"], kinds["CLAIMED_BY_SOMEONE"], kinds["BECAME_NFT"], kinds["FALSE_ALARM"])
	bl := make([]string, 0, len(buckets))
	for k, v := range buckets {
		bl = append(bl, fmt.Sprintf("%s %d", k, v))
	}
	sort.Strings(bl)
	fmt.Fprintf(&b, "watching %s · hidden holders %d", strings.Join(bl, " · "), hidden)
	if w.cfg.DigestExtra != nil {
		b.WriteString("\n" + w.cfg.DigestExtra())
	}
	return b.String()
}

// opsLoop runs once a minute: adaptive rate, health, digest at DigestHour (UTC).
func (w *Watcher) opsLoop(ctx context.Context) {
	t := time.NewTicker(time.Minute)
	defer t.Stop()
	lastDigest := ""
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-t.C:
			w.adapt()
			w.health(ctx)
			u := now.UTC()
			if day := u.Format("2006-01-02"); u.Hour() == w.cfg.DigestHour && day != lastDigest && w.cfg.OnAlert != nil {
				lastDigest = day
				d := w.Digest()
				w.cfg.Journal.Write("digest", map[string]any{"text": d})
				w.cfg.OnAlert(ctx, d)
			}
		}
	}
}
