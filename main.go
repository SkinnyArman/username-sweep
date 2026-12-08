// sweep: Telegram username sweeper.
//
//	sweep classify   one-time pass: split targets.txt into huntable / unhuntable using Fragment + t.me
//	sweep login      interactive Telegram login (run in your own terminal); saves data/tg.session
//	sweep verify     ask Telegram itself (account.checkUsername) about data/free_now.txt
//	sweep watch      long-running watcher: re-checks huntable names per tier, alerts on drops,
//	                 and (when logged in) verifies instantly and auto-claims onto holder channels
//	sweep rank       score held names by value x drop-likelihood -> data/ranked.tsv, data/watchlist.txt
//	sweep scout      nonstop funnel: classify pools, rank, publish watchlist to the bucket
//	sweep claim X    park @X on a holder channel right now
//	sweep holders    list claimed names; -prepare N makes spare holder channels
//	sweep ratetest   measure how many t.me checks/min this VM's IPv6 range gets honestly
//	sweep iptest     prove IPv6 source rotation works on a server
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	_ "time/tzdata" // report timezone works on minimal servers too

	"usernamesweep/internal/check"
	"usernamesweep/internal/env"
	"usernamesweep/internal/targets"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: sweep <classify|login|verify|rank|scout|watch|claim|holders> [flags]")
		os.Exit(2)
	}
	switch os.Args[1] {
	case "classify":
		classify(os.Args[2:])
	case "login":
		login(os.Args[2:])
	case "verify":
		verify(os.Args[2:])
	case "watch":
		watchCmd(os.Args[2:])
	case "claim":
		claimCmd(os.Args[2:])
	case "rank":
		rankCmd(os.Args[2:])
	case "scout":
		scoutCmd(os.Args[2:])
	case "iptest":
		iptestCmd(os.Args[2:])
	case "ratetest":
		ratetestCmd(os.Args[2:])
	case "holders":
		holdersCmd(os.Args[2:])
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\n", os.Args[1])
		os.Exit(2)
	}
}

type result struct {
	targets.Target
	Huntable bool
	Status   string // huntable: "free_now" | "held"; unhuntable: fragment status ("sold", "on auction", ...)
	Err      error
}

func classify(args []string) {
	fs := flag.NewFlagSet("classify", flag.ExitOnError)
	path := fs.String("targets", "targets.txt", "targets file")
	out := fs.String("out", "data", "output directory")
	rps := fs.Float64("rps", 3, "max requests per second across all workers")
	workers := fs.Int("c", 6, "concurrent workers")
	fs.Parse(args)

	list, err := targets.Load(*path)
	if err != nil {
		fatal(err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	c := httpClient()
	tick := time.NewTicker(time.Duration(float64(time.Second) / *rps))
	defer tick.Stop()
	wait := func() error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
			return nil
		}
	}

	jobs := make(chan targets.Target)
	results := make([]result, 0, len(list))
	var mu sync.Mutex
	var done atomic.Int64
	start := time.Now()

	var wg sync.WaitGroup
	for i := 0; i < *workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for t := range jobs {
				r := classifyOne(ctx, c, wait, t)
				mu.Lock()
				results = append(results, r)
				mu.Unlock()
				if n := done.Add(1); n%100 == 0 {
					fmt.Fprintf(os.Stderr, "  %d/%d (%s)\n", n, len(list), time.Since(start).Round(time.Second))
				}
			}
		}()
	}
feed:
	for _, t := range list {
		select {
		case jobs <- t:
		case <-ctx.Done():
			break feed
		}
	}
	close(jobs)
	wg.Wait()

	if err := writeResults(*out, list, results); err != nil {
		fatal(err)
	}
	summarize(results, len(list), time.Since(start))
}

func classifyOne(ctx context.Context, c *check.Client, wait func() error, t targets.Target) result {
	r := result{Target: t}
	if r.Err = wait(); r.Err != nil {
		return r
	}
	fr, err := c.Fragment(ctx, t.Name)
	if err != nil {
		r.Err = fmt.Errorf("fragment: %w", err)
		return r
	}
	if fr.Collectible() {
		r.Status = fr.Status
		return r
	}
	r.Huntable = true
	if fr.OnFragment { // status "taken": held by a regular account, not an NFT
		r.Status = "held"
		return r
	}
	// Unknown to Fragment: ask t.me whether anyone holds it right now.
	if r.Err = wait(); r.Err != nil {
		return r
	}
	occupied, err := c.TmeOccupied(ctx, t.Name)
	if errors.Is(err, check.ErrReservedRoute) {
		r.Huntable, r.Status = false, "reserved (t.me route)"
		return r
	}
	if err != nil {
		r.Err = fmt.Errorf("t.me: %w", err)
		return r
	}
	r.Status = "free_now"
	if occupied {
		r.Status = "held"
	}
	return r
}

func writeResults(dir string, list []targets.Target, results []result) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	order := map[string]int{}
	for i, t := range list {
		order[t.Name] = i
	}
	sort.Slice(results, func(i, j int) bool { return order[results[i].Name] < order[results[j].Name] })

	files := map[string]*strings.Builder{}
	add := func(file, line string) {
		b := files[file]
		if b == nil {
			b = &strings.Builder{}
			files[file] = b
		}
		b.WriteString(line + "\n")
	}
	stamp := time.Now().UTC().Format(time.RFC3339)
	for _, f := range []string{"huntable.txt", "unhuntable.txt", "free_now.txt", "errors.txt"} {
		add(f, "# generated by `sweep classify` at "+stamp+"\n# name\ttier\tstatus")
	}
	for _, r := range results {
		switch {
		case r.Err != nil:
			add("errors.txt", fmt.Sprintf("%s\t%s\t%v", r.Name, r.Tier, r.Err))
		case r.Huntable:
			add("huntable.txt", fmt.Sprintf("%s\t%s\t%s", r.Name, r.Tier, r.Status))
			if r.Status == "free_now" {
				add("free_now.txt", fmt.Sprintf("%s\t%s\t%s", r.Name, r.Tier, r.Status))
			}
		default:
			add("unhuntable.txt", fmt.Sprintf("%s\t%s\t%s", r.Name, r.Tier, r.Status))
		}
	}
	for name, b := range files {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(b.String()), 0o644); err != nil {
			return err
		}
	}
	return nil
}

func summarize(results []result, total int, took time.Duration) {
	type key struct{ tier, bucket string }
	counts := map[key]int{}
	tiers := []string{}
	seenTier := map[string]bool{}
	for _, r := range results {
		b := "error"
		if r.Err == nil {
			b = r.Status
			if !r.Huntable {
				b = "unhuntable:" + r.Status
			}
		}
		counts[key{r.Tier, b}]++
		counts[key{"ALL", b}]++
		if !seenTier[r.Tier] {
			seenTier[r.Tier] = true
			tiers = append(tiers, r.Tier)
		}
	}
	sort.Strings(tiers)
	tiers = append(tiers, "ALL")
	buckets := map[string]bool{}
	for k := range counts {
		buckets[k.bucket] = true
	}
	bl := make([]string, 0, len(buckets))
	for b := range buckets {
		bl = append(bl, b)
	}
	sort.Strings(bl)

	fmt.Printf("\nchecked %d/%d in %s\n\n%-24s", len(results), total, took.Round(time.Second), "")
	for _, t := range tiers {
		fmt.Printf("%8s", t)
	}
	fmt.Println()
	for _, b := range bl {
		fmt.Printf("%-24s", b)
		for _, t := range tiers {
			fmt.Printf("%8d", counts[key{t, b}])
		}
		fmt.Println()
	}
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "error:", err)
	os.Exit(1)
}

// httpClient returns the t.me/Fragment client: rotating over SWEEP_IPV6_PREFIX (from the
// environment or .env) when set, else a normal keep-alive client.
func httpClient() *check.Client {
	env.Load(".env")
	c, err := check.NewClientFromEnv()
	if err != nil {
		fatal(err)
	}
	if p := os.Getenv("SWEEP_IPV6_PREFIX"); p != "" {
		fmt.Fprintf(os.Stderr, "rotating source IPs across %s\n", p)
	}
	return c
}
