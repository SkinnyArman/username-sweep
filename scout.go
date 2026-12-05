package main

// sweep scout: the funnel, nonstop. Classifies every candidate (resumable, adaptive rate),
// periodically ranks all held names, and publishes the watchlist + to-verify list to the
// bucket for the hunter. No Telegram session here.

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"golang.org/x/time/rate"

	"usernamesweep/internal/check"
	"usernamesweep/internal/env"
	"usernamesweep/internal/gcs"
	"usernamesweep/internal/notify"
	"usernamesweep/internal/targets"
)

func scoutCmd(args []string) {
	fs := flag.NewFlagSet("scout", flag.ExitOnError)
	pools := fs.String("pools", "targets.txt,data/pool/targets.txt,data/scout/pool-curated.txt,data/scout/pool-en_freq.txt,data/scout/pool-lang_*.txt,data/scout/pool-long.txt,data/scout/pool-en_dict.txt,data/scout/pool-pal5.txt,data/scout/pool-pal6.txt,data/scout/pool-cvcvc.txt",
		"candidate files in priority order (globs ok)")
	dbPath := fs.String("db", "data/scout/classified.tsv", "append-only classification log (resumable)")
	perMin := fs.Float64("per-min", 300, "starting request rate")
	maxPerMin := fs.Float64("max-per-min", 3000, "adaptive rate ceiling")
	workers := fs.Int("c", 48, "concurrent workers")
	staleAfter := fs.Duration("reclassify-after", 30*24*time.Hour, "re-classify names older than this")
	publishEvery := fs.Duration("publish-every", 30*time.Minute, "rank + publish this often")
	rankArgs := fs.String("rank-args", "-rps 8 -c 16 -hot 500 -warm 5000 -max-fetch 30000", "flags for each rank run")
	fs.Parse(args)

	env.Load(".env")
	logger := log.New(os.Stderr, "", log.LstdFlags)
	bot := notify.FromEnv()
	var bucket *gcs.Client
	if b := os.Getenv("SWEEP_BUCKET"); b != "" {
		bucket = gcs.New(b)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	sc := &scout{db: *dbPath, logger: logger, bot: bot, bucket: bucket, rankArgs: *rankArgs}
	if err := sc.load(); err != nil {
		fatal(err)
	}
	cands, err := loadPools(*pools)
	if err != nil {
		fatal(err)
	}
	logger.Printf("scout: %d candidates, %d already classified", len(cands), len(sc.latest))
	bot.Send(ctx, fmt.Sprintf("🛰 scout started on the server: %s candidates, %s already classified. Classifying + ranking nonstop; you'll get a message after each ranking (max every 6h) and each finished pass.",
		commaInt(len(cands)), commaInt(len(sc.latest))))

	go sc.publishLoop(ctx, *publishEvery)
	for ctx.Err() == nil {
		n := sc.pass(ctx, cands, *staleAfter, *perMin, *maxPerMin, *workers)
		if n == 0 { // nothing left: idle until something goes stale
			select {
			case <-ctx.Done():
			case <-time.After(time.Hour):
			}
		}
	}
	logger.Print("scout stopped")
}

type record struct {
	cat, status string
	held, hunt  bool
	at          time.Time
}

type scout struct {
	db       string
	logger   *log.Logger
	bot      *notify.Bot
	bucket   *gcs.Client
	rankArgs string

	mu     sync.Mutex
	pubMu  sync.Mutex
	latest map[string]record
	f      *os.File

	checked, errs, limited atomic.Int64
	lastRankMsg            time.Time
	dayMu                  sync.Mutex
	day                    string
	today                  int
}

var berlin, _ = time.LoadLocation("Europe/Berlin")

// countToday tallies classify attempts per Berlin calendar day for the daily report.
func (s *scout) countToday() {
	d := time.Now().In(berlin).Format("2006-01-02")
	s.dayMu.Lock()
	if d != s.day {
		s.day, s.today = d, 0
	}
	s.today++
	s.dayMu.Unlock()
}

// db line: name, category, huntable(1/0), status, RFC3339 time
func (s *scout) load() error {
	s.latest = map[string]record{}
	os.MkdirAll(filepath.Dir(s.db), 0o755)
	if f, err := os.Open(s.db); err == nil {
		sc := bufio.NewScanner(f)
		sc.Buffer(make([]byte, 1<<20), 1<<20)
		for sc.Scan() {
			r := strings.Split(sc.Text(), "\t")
			if len(r) < 5 || strings.HasPrefix(r[0], "#") {
				continue
			}
			t, _ := time.Parse(time.RFC3339, r[4])
			s.latest[r[0]] = record{cat: r[1], hunt: r[2] == "1", status: r[3], held: r[2] == "1" && r[3] == "held", at: t}
		}
		f.Close()
	}
	f, err := os.OpenFile(s.db, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	s.f = f
	return err
}

func loadPools(spec string) ([]targets.Target, error) {
	var out []targets.Target
	seen := map[string]bool{}
	for _, pat := range strings.Split(spec, ",") {
		files, _ := filepath.Glob(strings.TrimSpace(pat))
		sort.Strings(files)
		for _, f := range files {
			ts, err := targets.Load(f)
			if err != nil {
				return nil, err
			}
			for _, t := range ts {
				if !seen[t.Name] {
					seen[t.Name] = true
					out = append(out, t)
				}
			}
		}
	}
	return out, nil
}

// pass classifies every candidate that is new or stale. Returns how many it attempted.
func (s *scout) pass(ctx context.Context, cands []targets.Target, stale time.Duration, perMin, maxPerMin float64, workers int) int {
	var todo []targets.Target
	s.mu.Lock()
	for _, t := range cands {
		if r, ok := s.latest[t.Name]; !ok || time.Since(r.at) > stale {
			todo = append(todo, t)
		}
	}
	s.mu.Unlock()
	if len(todo) == 0 {
		return 0
	}
	s.logger.Printf("scout pass: %d to classify", len(todo))
	start := time.Now()

	lim := rate.NewLimiter(rate.Limit(perMin/60), 4)
	var lastLimited atomic.Int64
	var limitedAt float64
	var lmu sync.Mutex
	onLimited := func() {
		s.limited.Add(1)
		lmu.Lock()
		defer lmu.Unlock()
		if time.Since(time.Unix(0, lastLimited.Load())) < 30*time.Second {
			return
		}
		lastLimited.Store(time.Now().UnixNano())
		limitedAt = float64(lim.Limit())
		lim.SetLimit(lim.Limit() * 0.7)
		s.logger.Printf("rate limited at %.0f/min -> %.0f/min, cooling 60s", limitedAt*60, float64(lim.Limit())*60)
	}
	actx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() { // adaptive climb + progress line every minute
		t := time.NewTicker(time.Minute)
		defer t.Stop()
		for {
			select {
			case <-actx.Done():
				return
			case <-t.C:
			}
			lmu.Lock()
			since := time.Since(time.Unix(0, lastLimited.Load()))
			ceil := maxPerMin / 60
			if limitedAt > 0 && since < time.Hour {
				ceil = min(ceil, limitedAt*0.9)
			}
			if l := float64(lim.Limit()); since > 5*time.Minute && l < ceil {
				lim.SetLimit(rate.Limit(min(ceil, l*1.05)))
			}
			lmu.Unlock()
			s.logger.Printf("scout: %d/%d this pass, %.0f/min now, %d errors, %d rate-limits",
				s.checked.Load(), len(todo), float64(lim.Limit())*60, s.errs.Load(), s.limited.Load())
		}
	}()
	wait := func() error {
		if d := time.Until(time.Unix(0, lastLimited.Load()).Add(time.Minute)); d > 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(d):
			}
		}
		return lim.Wait(ctx)
	}

	c := httpClient()
	jobs := make(chan targets.Target)
	var wg sync.WaitGroup
	s.checked.Store(0)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for t := range jobs {
				r := classifyOne(ctx, c, wait, t)
				s.checked.Add(1)
				s.countToday()
				if r.Err != nil {
					s.errs.Add(1)
					if errors.Is(r.Err, check.ErrRateLimited) {
						onLimited()
					}
					continue // not recorded: retried next pass
				}
				s.record(r)
			}
		}()
	}
feed:
	for _, t := range todo {
		select {
		case jobs <- t:
		case <-ctx.Done():
			break feed
		}
	}
	close(jobs)
	wg.Wait()
	s.logger.Printf("scout pass done: %d in %s", len(todo), time.Since(start).Round(time.Second))
	if ctx.Err() == nil {
		// Rank right away so the report (and the hunter) see the new names now.
		if err := s.publish(ctx); err != nil {
			s.logger.Printf("publish after pass: %v", err)
		}
		s.bot.Send(ctx, s.passReport(todo, time.Since(start)))
	}
	return len(todo)
}

// group buckets pool categories for the pass report.
func group(cat string) string {
	switch {
	case strings.HasPrefix(cat, "cur_names"):
		return "first names"
	case cat == "cur_club" || cat == "cur_clubfan":
		return "football clubs + fan names"
	case strings.HasPrefix(cat, "cur_"):
		return "curated"
	case cat == "en_long":
		return "English 7-11 letters"
	case strings.HasPrefix(cat, "lang_long_"):
		return "other languages 7-10"
	}
	return "other pools"
}

// passReport: what the finished pass found, for the bot.
func (s *scout) passReport(todo []targets.Target, took time.Duration) string {
	type tally struct{ n, held, verify, out int }
	groups := map[string]*tally{}
	inPass := map[string]bool{}
	s.mu.Lock()
	for _, t := range todo {
		inPass[t.Name] = true
		g := group(t.Tier)
		if groups[g] == nil {
			groups[g] = &tally{}
		}
		tl := groups[g]
		tl.n++
		switch r := s.latest[t.Name]; {
		case r.held:
			tl.held++
		case r.hunt && r.status == "free_now":
			tl.verify++
		default:
			tl.out++
		}
	}
	s.mu.Unlock()

	var b strings.Builder
	fmt.Fprintf(&b, "🛰 Scout pass finished: %s names in %s (%d errors, %d rate-limits)\n\n", commaInt(len(todo)), took.Round(time.Minute), s.errs.Load(), s.limited.Load())
	b.WriteString("group: huntable (held) · looks free (to verify) · unhuntable\n")
	var names []string
	for g := range groups {
		names = append(names, g)
	}
	sort.Slice(names, func(i, j int) bool { return groups[names[i]].n > groups[names[j]].n })
	for _, g := range names {
		t := groups[g]
		fmt.Fprintf(&b, "• %s (%s): %s · %s · %s\n", g, commaInt(t.n), commaInt(t.held), commaInt(t.verify), commaInt(t.out))
	}

	// New names that ranked into hot / warm.
	rows, _ := readTSV("data/scout/watchlist.txt")
	var hot, warm []string
	nHot, nWarm := 0, 0
	for _, r := range rows {
		switch col(r, 1) {
		case "hot":
			nHot++
			if inPass[r[0]] {
				hot = append(hot, r[0])
			}
		case "warm":
			nWarm++
			if inPass[r[0]] {
				warm = append(warm, r[0])
			}
		}
	}
	at := func(l []string, n int) string {
		if len(l) > n {
			l = l[:n]
		}
		return "@" + strings.Join(l, " @")
	}
	if len(hot) > 0 {
		fmt.Fprintf(&b, "\n🔥 %d new in hot (of %d), checked every 30s:\n%s\n", len(hot), nHot, at(hot, 40))
	}
	if len(warm) > 0 {
		fmt.Fprintf(&b, "\n🌡 %d new in warm (of %d), every 10 min. Top: %s\n", len(warm), nWarm, at(warm, 25))
	}
	b.WriteString("\nWatchlist published; the hunter picks it up within 5 min. Names that look free are verified with Telegram by the hunter.")
	return b.String()
}

func (s *scout) record(r result) {
	h := "0"
	if r.Huntable {
		h = "1"
	}
	now := time.Now().UTC()
	s.mu.Lock()
	defer s.mu.Unlock()
	fmt.Fprintf(s.f, "%s\t%s\t%s\t%s\t%s\n", r.Name, r.Tier, h, r.Status, now.Format(time.RFC3339))
	s.latest[r.Name] = record{cat: r.Tier, hunt: r.Huntable, status: r.Status, held: r.Huntable && r.Status == "held", at: now}
}

// publishLoop: write held + to-verify lists, rank them, upload to the bucket.
func (s *scout) publishLoop(ctx context.Context, every time.Duration) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(every):
		}
		if err := s.publish(ctx); err != nil {
			s.logger.Printf("publish: %v", err)
			s.bot.Send(ctx, "⚠️ scout publish failed: "+err.Error())
		}
	}
}

func (s *scout) publish(ctx context.Context) error {
	s.pubMu.Lock() // the timer and the end of a pass may both publish
	defer s.pubMu.Unlock()
	var held, unverified [][]string
	counts := map[string]int{}
	s.mu.Lock()
	for name, r := range s.latest {
		switch {
		case r.held:
			held = append(held, []string{name, r.cat, "held"})
			counts["held"]++
		case r.hunt && r.status == "free_now":
			unverified = append(unverified, []string{name, r.cat, "free_now"})
			counts["unverified"]++
		default:
			counts["unhuntable"]++
		}
	}
	s.mu.Unlock()
	stamp := "# published by `sweep scout` at " + time.Now().UTC().Format(time.RFC3339)
	if err := writeTSV("data/scout/held.txt", stamp+"\n# name\tcategory\tstatus", held); err != nil {
		return err
	}
	if err := writeTSV("data/scout/unverified.txt", stamp+"\n# name\tcategory\tstatus  (hunter verifies these with Telegram)", unverified); err != nil {
		return err
	}

	start := time.Now()
	exe, _ := os.Executable()
	args := append([]string{"rank", "-top", "0", "-lists", "data/scout/held.txt", "-out", "data/scout"}, strings.Fields(s.rankArgs)...)
	if out, err := exec.CommandContext(ctx, exe, args...).CombinedOutput(); err != nil {
		return fmt.Errorf("rank: %v: %.300s", err, out)
	}
	s.logger.Printf("ranked %d held names in %s (unverified %d, unhuntable %d)",
		counts["held"], time.Since(start).Round(time.Second), counts["unverified"], counts["unhuntable"])
	if time.Since(s.lastRankMsg) > 6*time.Hour {
		s.lastRankMsg = time.Now()
		s.bot.Send(ctx, fmt.Sprintf("📈 ranking done: %s classified · %s huntable (held) · %s to verify · %s unhuntable. Watchlist published to the hunter.",
			commaInt(len(s.latest)), commaInt(counts["held"]), commaInt(counts["unverified"]), commaInt(counts["unhuntable"])))
	}

	if s.bucket == nil {
		return nil
	}
	for _, f := range []string{"watchlist.txt", "ranked.tsv", "unverified.txt", "held.txt"} {
		b, err := os.ReadFile("data/scout/" + f)
		if err != nil {
			return err
		}
		if err := s.bucket.Put(ctx, f, b); err != nil {
			return err
		}
	}
	s.dayMu.Lock()
	day, today := s.day, s.today
	s.dayMu.Unlock()
	status := fmt.Sprintf("day=%s\nchecked_today=%d\nclassified=%d\nheld=%d\nto_verify=%d\nunhuntable=%d\nupdated=%s\n",
		day, today, len(s.latest), counts["held"], counts["unverified"], counts["unhuntable"], time.Now().UTC().Format(time.RFC3339))
	return s.bucket.Put(ctx, "scout-status.txt", []byte(status))
}

func commaInt(n int) string {
	s := fmt.Sprint(n)
	for i := len(s) - 3; i > 0; i -= 3 {
		s = s[:i] + "," + s[i:]
	}
	return s
}
