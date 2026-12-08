package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"usernamesweep/internal/env"
	"usernamesweep/internal/gcs"
	"usernamesweep/internal/notify"
	"usernamesweep/internal/tgx"
	"usernamesweep/internal/watch"
)

func watchCmd(args []string) {
	fs := flag.NewFlagSet("watch", flag.ExitOnError)
	dir := fs.String("data", "data", "data directory (reads huntable.txt, writes state.json / stats.txt / events.log)")
	list := fs.String("list", "", "names to watch (default: data/watchlist.txt from `sweep rank`, else data/huntable.txt)")
	intervals := fs.String("every", "hot=15m,warm=2h,cold=12h,tier1=10m,tier2=2h,tier3=6h,tier4=1h", "check interval per tier/bucket")
	perMin := fs.Float64("per-min", 20, "max t.me/Fragment requests per minute")
	workers := fs.Int("c", 4, "concurrent workers")
	confirm := fs.Duration("confirm-after", 15*time.Second, "no-login mode: wait before re-checking a suspected drop")
	claim := fs.Bool("claim", true, "auto-claim verified-free names onto holder channels (needs a session)")
	claimTiers := fs.String("claim-tiers", "all", "tiers to auto-claim (comma list, or \"all\"); other tiers only alert")
	maxClaims := fs.Int("max-claims-day", 0, "auto-claim cap per 24h (0 = no cap)")
	keepSlots := fs.Int("keep-slots", 15, "other tiers are only auto-claimed while this many public-channel slots stay free for -keep-for")
	keepFor := fs.String("keep-for", "hot,warm", "tiers that may always use the kept slots")
	maxAsks := fs.Int("max-tg-per-hour", 20, "per account: background Telegram checks per hour (fresh drops may exceed it)")
	perDay := fs.Int("tg-per-day", 250, "per account: Telegram name checks per rolling 24h (checkUsername has a small daily allowance)")
	maxPerMin := fs.Float64("max-per-min", 0, "adaptive rate may climb up to this many req/min (0 = fixed at -per-min)")
	reportAt := fs.String("report-at", "23:30", "local time for the end-of-day report to the bot")
	tz := fs.String("tz", "Europe/Berlin", "timezone for the report")
	logsKeep := fs.Int("logs-keep", 7, "days of structured logs to keep in data/logs")
	rankEvery := fs.Duration("rank-every", 24*time.Hour, "re-rank the list this often (0 = never)")
	rankArgs := fs.String("rank-args", "-rps 2 -hot 200 -warm 1500", "flags for the periodic `sweep rank`")
	recheckEvery := fs.Duration("recheck-every", 10*time.Minute, "ask Telegram about one reserved name this often (0 = off)")
	onlyTiers := fs.String("tiers", "", "watch only these tiers (comma list; default all)")
	shard := fs.String("shard", "", "watch only shard i of n of the list, e.g. 1/2 (checker VMs split the cold names)")
	handoff := fs.Bool("handoff", false, "checker mode: no Telegram; hand names that look dropped to the hunter via the bucket")
	takeHandoff := fs.Bool("take-handoffs", false, "hunter: verify and claim names the checker VMs hand over via the bucket")
	fs.Parse(args)

	env.Load(".env")
	iv := map[string]time.Duration{}
	for _, kv := range strings.Split(*intervals, ",") {
		k, v, ok := strings.Cut(strings.TrimSpace(kv), "=")
		if v == "off" {
			iv[k] = -1 // never on a timer (e.g. the hunter leaves cold names to checker VMs)
			continue
		}
		d, err := time.ParseDuration(v)
		if !ok || err != nil || d <= 0 {
			fatal(fmt.Errorf("bad -every entry %q", kv))
		}
		iv[k] = d
	}
	tiersOK := map[string]bool{}
	allTiers := *claimTiers == "all"
	for _, t := range strings.Split(*claimTiers, ",") {
		if t = strings.TrimSpace(t); t != "" {
			tiersOK[t] = true
		}
	}

	// "all" means the watched tiers; names freed from Telegram's reservation (tier
	// "reserved") were never wanted by anyone, so they'd only fill the ~10 public-channel
	// slots per account. Claim those only if asked for by name.
	claimTier := func(t string) bool { return tiersOK[t] || (allTiers && t != "reserved") }
	priority := map[string]bool{}
	for _, t := range strings.Split(*keepFor, ",") {
		priority[strings.TrimSpace(t)] = true
	}
	logger := log.New(os.Stderr, "", log.LstdFlags)
	bot := notify.FromEnv()
	freed := &digest{}
	if bot == nil {
		logger.Print("no TG_BOT_TOKEN/TG_CHAT_ID: alerts go to the log and data/events.log only")
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	keep, err := nameFilter(*onlyTiers, *shard)
	if err != nil {
		fatal(err)
	}
	bucket := os.Getenv("SWEEP_BUCKET")
	if (*handoff || *takeHandoff) && bucket == "" {
		fatal(errors.New("-handoff / -take-handoffs need SWEEP_BUCKET"))
	}

	var authority watch.Authority
	var pool *tgPool
	if *handoff {
		// Never open the Telegram sessions here: one process per session, and that's the hunter.
		authority = handoffAuthority(gcs.New(bucket), logger)
		logger.Printf("checker mode: tiers=%q shard=%q, drops go to gs://%s/%s", *onlyTiers, *shard, bucket, handoffPrefix)
	} else if accts := tgx.Accounts(*dir); len(accts) > 0 {
		var sessions []*tgx.Session
		for _, n := range accts {
			cfg, _ := tgx.LoadAccount(*dir, n)
			_, holders := tgx.AccountFiles(*dir, n)
			lp := func(f string, a ...any) { logger.Printf(fmt.Sprintf("[acct %d] ", n)+f, a...) }
			s, err := tgx.StartSession(ctx, cfg, holders, lp)
			if err != nil {
				// One broken account shouldn't stop the others.
				logger.Printf("telegram account %d: %v (skipped)", n, err)
				bot.Send(ctx, fmt.Sprintf("⚠️ Telegram account %d could not connect: %v — running without it", n, err))
				continue
			}
			sessions = append(sessions, s)
		}
		if len(sessions) == 0 {
			fatal(errors.New("no Telegram account could connect"))
		}
		pool = newPool(*dir+"/tg-budget.json", sessions, *perDay, *maxAsks, logger, func(m string) { bot.Send(ctx, m) })
		pool.BackfillTiers(*dir + "/claimed.txt")
		slotsFull := slotNotifier(bot, logger)
		if *claim {
			if err := pool.EnsureSpare(ctx); err != nil {
				logger.Printf("could not prepare holder channels (will retry on claim): %v", err)
				if errors.Is(err, tgx.ErrNoSlots) {
					slotsFull(ctx, "")
				}
			}
		}
		authority = newAuthority(pool, *claim, claimTier, *maxClaims, slotReserve{*keepSlots, priority}, logger, slotsFull)
		go pingLoop(ctx, pool)
		logger.Printf("telegram: %d account(s) connected, %d checks/day each; auto-claim=%v tiers=%s cap=%d/day, spare holders=%d",
			len(sessions), *perDay, *claim, *claimTiers, *maxClaims, pool.Spare())
	} else {
		logger.Print("no telegram session: drops are confirmed via t.me + Fragment only (run ./sweep login to enable claiming)")
	}

	if _, err := os.Stat(*dir + "/watchlist.txt"); err != nil && bucket != "" && *list == "" {
		// A fresh checker VM has no list yet: get the scout's before loading.
		syncOnce(ctx, gcs.New(bucket), *dir, logger)
	}
	if *list == "" {
		*list = *dir + "/huntable.txt"
		if _, err := os.Stat(*dir + "/watchlist.txt"); err == nil {
			*list = *dir + "/watchlist.txt"
		}
	}
	logger.Printf("watch list: %s", *list)
	loc, err := time.LoadLocation(*tz)
	if err != nil {
		fatal(fmt.Errorf("bad -tz: %w", err))
	}
	rt, err := time.Parse("15:04", *reportAt)
	if err != nil {
		fatal(fmt.Errorf("bad -report-at (want HH:MM): %w", err))
	}
	at := time.Duration(rt.Hour())*time.Hour + time.Duration(rt.Minute())*time.Minute
	journal := &watch.Journal{Dir: *dir + "/logs", Keep: *logsKeep}
	defer journal.Close()
	rc := &recheck{dir: *dir}
	w := watch.New(watch.Config{
		MaxPerMinute:     *maxPerMin,
		Journal:          journal,
		ReportLoc:        loc,
		ReportAt:         at,
		ScoutChecksToday: func() int { return scoutChecksToday(*dir+"/scout-status.txt", loc) },
		OnAlert: func(ctx context.Context, msg string) {
			if err := bot.Send(ctx, msg); err != nil {
				logger.Printf("bot: %v", err)
			}
		},
		ExtraHealth: func() map[string]string {
			if pool == nil {
				return nil
			}
			return pool.Health()
		},
		DigestExtra: func() string {
			if pool == nil {
				return "telegram: not logged in (alert-only)"
			}
			s := fmt.Sprintf("claimed so far %d · spare holder channels %d · %s · %s", pool.Claimed(), pool.Spare(), pool.Status(), rc.status())
			if *takeHandoff {
				s += fmt.Sprintf(" · drops handed over by checkers %d", handoffsTaken.Load())
			}
			return s
		},
		DataDir:      *dir,
		ListFile:     *list,
		Keep:         keep,
		Intervals:    iv,
		DefaultEvery: 2 * time.Hour,
		PerMinute:    *perMin,
		Workers:      *workers,
		ConfirmAfter: *confirm,
		Authority:    authority,
		Logf:         logger.Printf,
		OnEvent: func(ctx context.Context, e watch.Event) {
			icon := map[string]string{"CLAIMED": "✅", "DROPPED": "🟢"}[e.Kind]
			if e.Kind == "DROPPED" && e.Tier == "reserved" {
				freed.add(e.Name) // can be hundreds at once: one hourly digest instead
			} else if icon == "" || (e.Kind == "DROPPED" && !strings.Contains(e.Detail, "FREE")) {
				// Only things you can act on reach the bot: our claims, and names Telegram
				// itself says are free. Everything else is in events.log and the daily report.
			} else if err := bot.Send(ctx, fmt.Sprintf("%s %s  @%s  [%s]\n%s\nhttps://t.me/%s", icon, e.Kind, e.Name, e.Tier, e.Detail, e.Name)); err != nil {
				logger.Printf("bot: %v", err)
			}
			if e.Kind == "CLAIMED" {
				appendLine(*dir+"/claimed.txt", fmt.Sprintf("%s\t%s\t%s", e.Name, e.Tier, e.Time.Format(time.RFC3339)))
			}
		},
	}, httpClient())

	if err := w.Load(); err != nil {
		fatal(err)
	}
	mode := "alert-only (no login)"
	if pool != nil {
		mode = fmt.Sprintf("%d Telegram account(s) (%d name checks/day each), auto-claim %v for %s, spare holders %d",
			len(pool.accts), *perDay, *claim, *claimTiers, pool.Spare())
	}
	logger.Printf("watching (rate %.0f/min, adaptive up to %.0f/min, tiers %s). live stats: %s/stats.txt, logs: %s/logs", *perMin, max(*perMin, *maxPerMin), *intervals, *dir, *dir)
	if err := bot.Send(ctx, "👀 sweep watcher started — "+mode); err != nil {
		logger.Printf("bot: %v", err)
	}
	if b := bucket; b != "" {
		// Scout ranks and publishes; the hunter (and the checkers) just pull.
		go syncLoop(ctx, gcs.New(b), *dir, 5*time.Minute, logger, func(m string) { bot.Send(ctx, m) })
		logger.Printf("syncing watchlist from gs://%s every 5m (local re-rank off)", b)
		if *takeHandoff {
			go takeHandoffs(ctx, gcs.New(b), w, 30*time.Second, logger, func(m string) { bot.Send(ctx, m) })
		}
		if *handoff {
			go heartbeat(ctx, gcs.New(b), *dir, logger)
		}
	} else if *rankEvery > 0 {
		go rankLoop(ctx, *rankEvery, *rankArgs, journal, logger)
	}
	if pool != nil && *recheckEvery > 0 {
		// Released reserved names go through the watcher's events: alert, claimed.txt, report.
		go rc.loop(ctx, *recheckEvery, pool, claimTier("reserved"), authority, journal, logger, w.Emit)
	}
	go freed.loop(ctx, time.Hour, func(m string) {
		if err := bot.Send(ctx, m); err != nil {
			logger.Printf("bot: %v", err)
		}
	})
	if err := w.Run(ctx); err != nil {
		fatal(err)
	}
	logger.Print("stopped; state saved")
}

// newAuthority builds the "ask Telegram / claim" step on top of the account pool
// (which enforces the per-account budgets and flood waits).
// slotReserve keeps public-channel slots free for the valuable tiers.
type slotReserve struct {
	keep int
	for_ map[string]bool
}

func newAuthority(p *tgPool, claim bool, tierOK func(string) bool, maxClaims int, rsv slotReserve, logger *log.Logger, slotsFull func(context.Context, string)) watch.Authority {
	var mu sync.Mutex
	var claims []time.Time
	return func(ctx context.Context, name, tier string) (watch.Outcome, string) {
		mu.Lock()
		cut := time.Now().Add(-24 * time.Hour)
		for len(claims) > 0 && claims[0].Before(cut) {
			claims = claims[1:]
		}
		canClaim := claim && tierOK(tier) && (maxClaims <= 0 || len(claims) < maxClaims)
		mu.Unlock()

		why := forDrop
		if watch.IsHiddenReask(ctx) {
			why = forHidden
		}
		// Ask first (cheap, read-only). Most names that look empty on t.me are held by
		// accounts with hidden profiles; trying to claim each of those would burn
		// updateUsername calls and invite flood waits.
		v, acct, err := p.Check(ctx, name, why)
		if err != nil {
			if !errors.Is(err, errNoBudget) {
				logger.Printf("authority %s: telegram check failed: %v (will retry)", name, err)
			}
			return watch.OutDeferred, err.Error()
		}
		switch v {
		case tgx.Occupied:
			return watch.OutOccupied, "telegram: still occupied (hidden profile)"
		case tgx.Free:
		default:
			return watch.OutUnhuntable, "telegram: " + string(v)
		}

		if !canClaim {
			why := "auto-claim off for " + tier
			if claim && tierOK(tier) {
				why = fmt.Sprintf("daily auto-claim cap (%d) reached", maxClaims)
			}
			return watch.OutFree, "FREE (verified by Telegram) — claimable now (" + why + "). ./sweep claim " + name
		}
		if free := p.FreeSlots(); !rsv.for_[tier] && free-1 < rsv.keep {
			return watch.OutFree, fmt.Sprintf("FREE (verified by Telegram) — not auto-claimed: keeping %d slots free for hot/warm names (%d free now). ./sweep claim %s", rsv.keep, free, name)
		}
		h, by, err := p.Claim(ctx, name, tier, acct)
		bumped := ""
		if errors.Is(err, tgx.ErrNoSlots) && rsv.for_[tier] {
			// All full, but this one matters: let the oldest lower-tier claim go for it.
			h, by, bumped, err = p.Bump(ctx, name, tier, func(t string) bool { return rsv.for_[t] })
		}
		switch {
		case err == nil:
			mu.Lock()
			claims = append(claims, time.Now())
			mu.Unlock()
			go func() {
				if err := p.EnsureSpare(context.Background()); err != nil {
					logger.Printf("prepare next holder: %v", err)
					if errors.Is(err, tgx.ErrNoSlots) {
						slotsFull(context.Background(), "")
					}
				}
			}()
			if bumped != "" {
				return watch.OutClaimed, fmt.Sprintf("parked on your channel %d (account %d) — it's yours. Slots were full, so @%s (lower tier) was released for it", h.ID, by.n(), bumped)
			}
			return watch.OutClaimed, fmt.Sprintf("parked on your channel %d (account %d) — it's yours", h.ID, by.n())
		case errors.Is(err, tgx.ErrTaken):
			return watch.OutOccupied, "telegram: taken by someone else first"
		case errors.Is(err, tgx.ErrNotHere):
			return watch.OutUnhuntable, "telegram: reserved or Fragment-only"
		case errors.Is(err, tgx.ErrNoSlots):
			slotsFull(ctx, name)
			return watch.OutFree, "FREE (verified) but every account is out of public-channel slots — claim it by hand NOW"
		default:
			return watch.OutFree, "FREE (verified) but claim failed: " + err.Error() + " — claim it by hand NOW"
		}
	}
}

func slotNotifier(bot *notify.Bot, logger *log.Logger) func(context.Context, string) {
	var mu sync.Mutex
	var last time.Time
	return func(ctx context.Context, missed string) {
		mu.Lock()
		if missed == "" && time.Since(last) < 6*time.Hour {
			mu.Unlock()
			return
		}
		last = time.Now()
		mu.Unlock()
		msg := "🚫 OUT OF SLOTS: every account is at its public-channel limit, so sweep can't take more names.\nFree a slot (delete a holder you don't want) or add another account."
		if missed != "" {
			msg += "\n\nMissing right now: @" + missed + " is FREE — grab it by hand: https://t.me/" + missed
		}
		logger.Print("out of public channel slots")
		if err := bot.Send(ctx, msg); err != nil {
			logger.Printf("bot: %v", err)
		}
	}
}

// claimCmd: ./sweep claim <name> — park a name on a holder channel right now.
func claimCmd(args []string) {
	fs := flag.NewFlagSet("claim", flag.ExitOnError)
	acct := fs.Int("account", 1, "which Telegram account claims it (1, 2, 3...)")
	dir := fs.String("data", "data", "data directory")
	fs.Parse(args)
	if fs.NArg() != 1 {
		fatal(errors.New("usage: sweep claim [-account N] <username>  (stop the hunter first: one process per session)"))
	}
	name := strings.ToLower(strings.TrimPrefix(fs.Arg(0), "@"))
	cfg, err := tgx.LoadAccount(*dir, *acct)
	if err != nil {
		fatal(err)
	}
	_, holders := tgx.AccountFiles(*dir, *acct)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	s, err := tgx.StartSession(ctx, cfg, holders, log.New(os.Stderr, "", 0).Printf)
	if err != nil {
		fatal(err)
	}
	h, err := s.Claim(ctx, name)
	if err != nil {
		fatal(fmt.Errorf("claim @%s: %w", name, err))
	}
	appendLine(*dir+"/claimed.txt", fmt.Sprintf("%s\tmanual (account %d)\t%s", name, *acct, time.Now().UTC().Format(time.RFC3339)))
	fmt.Printf("claimed @%s on channel %d — https://t.me/%s\n", name, h.ID, name)
}

// holdersCmd: ./sweep holders [-prepare N] — list claimed names / make spare holder channels.
func holdersCmd(args []string) {
	fs := flag.NewFlagSet("holders", flag.ExitOnError)
	acct := fs.Int("account", 1, "which Telegram account (1, 2, 3...)")
	dir := fs.String("data", "data", "data directory")
	prepare := fs.Int("prepare", 0, "create spare holder channels until this many are ready")
	fs.Parse(args)
	cfg, err := tgx.LoadAccount(*dir, *acct)
	if err != nil {
		fatal(err)
	}
	_, holders := tgx.AccountFiles(*dir, *acct)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	s, err := tgx.StartSession(ctx, cfg, holders, log.New(os.Stderr, "", 0).Printf)
	if err != nil {
		fatal(err)
	}
	if *prepare > 0 {
		if err := s.EnsureSpare(ctx, *prepare); err != nil {
			fatal(err)
		}
	}
	for _, h := range s.Claimed() {
		fmt.Printf("@%-16s channel %d  claimed %s\n", h.Username, h.ID, h.ClaimedAt.Format("2006-01-02 15:04"))
	}
	fmt.Printf("spare holder channels: %d\n", s.Spare())
}

func appendLine(path, line string) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return
	}
	defer f.Close()
	fmt.Fprintln(f, line)
}

// scoutChecksToday reads the scout's published status (synced from the bucket):
// lines "day=YYYY-MM-DD" and "checked_today=N". Returns 0 if it's not from today.
func scoutChecksToday(path string, loc *time.Location) int {
	b, err := os.ReadFile(path)
	if err != nil {
		return 0
	}
	day, n := "", 0
	for _, l := range strings.Split(string(b), "\n") {
		if v, ok := strings.CutPrefix(l, "day="); ok {
			day = strings.TrimSpace(v)
		}
		if v, ok := strings.CutPrefix(l, "checked_today="); ok {
			fmt.Sscan(v, &n)
		}
	}
	if day != time.Now().In(loc).Format("2006-01-02") {
		return 0
	}
	return n
}

// digest collects names freed from Telegram's reservation and sends them as one
// message per interval (a recheck pass can turn up hundreds of junk words at once).
type digest struct {
	mu    sync.Mutex
	names []string
}

func (d *digest) add(name string) {
	d.mu.Lock()
	d.names = append(d.names, name)
	d.mu.Unlock()
}

func (d *digest) loop(ctx context.Context, every time.Duration, send func(string)) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		d.mu.Lock()
		names := d.names
		d.names = nil
		d.mu.Unlock()
		if len(names) == 0 {
			continue
		}
		list := names
		more := ""
		if len(list) > 40 {
			list, more = list[:40], fmt.Sprintf(" … +%d more (data/events.log)", len(names)-40)
		}
		send(fmt.Sprintf("🟢 %d formerly reserved names are free now (not auto-claimed; ./sweep claim NAME to take one):\n%s%s",
			len(names), strings.Join(list, ", "), more))
	}
}
