package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"usernamesweep/internal/check"
	"usernamesweep/internal/rank"
)

type ranked struct {
	rank.Profile
	Category string
	Value    int
	Drop     int
	Score    int
	Bucket   string
}

// rankCmd: fetch public t.me signals for every held huntable name, score value x drop
// likelihood, write data/ranked.tsv and data/watchlist.txt (hot/warm/cold for the watcher).
func rankCmd(args []string) {
	fs := flag.NewFlagSet("rank", flag.ExitOnError)
	lists := fs.String("lists", "data/huntable.txt,data/pool/huntable.txt", "huntable lists to merge")
	metaPath := fs.String("meta", "data/pool/meta.tsv,data/scout/pool-meta.tsv,data/scout/pool-meta-long.tsv", "category/frequency metadata (comma list)")
	freqPath := fs.String("freq", "data/freq.tsv", "word frequency ranks (name<TAB>rank)")
	cachePath := fs.String("cache", "data/profiles.json", "profile cache")
	maxAge := fs.Duration("max-age", 24*time.Hour, "refetch profiles older than this")
	rps := fs.Float64("rps", 1.5, "max t.me requests per second")
	workers := fs.Int("c", 3, "concurrent workers")
	hot := fs.Int("hot", 100, "top N names -> hot bucket")
	warm := fs.Int("warm", 500, "next N names -> warm bucket")
	top := fs.Int("top", 40, "rows to print")
	maxFetch := fs.Int("max-fetch", 0, "fetch at most this many new profiles per run (0 = all); unprofiled names are watched as cold")
	outDir := fs.String("out", "data", "where to write ranked.tsv and watchlist.txt")
	fs.Parse(args)

	// Inputs: held names only (free_now ones were all reserved when verified).
	cat := map[string]string{}
	var names []string
	for _, p := range strings.Split(*lists, ",") {
		rows, err := readTSV(strings.TrimSpace(p))
		if errors.Is(err, os.ErrNotExist) {
			continue
		} else if err != nil {
			fatal(err)
		}
		for _, r := range rows {
			if col(r, 2) != "held" {
				continue
			}
			if _, dup := cat[r[0]]; !dup {
				names = append(names, r[0])
			}
			cat[r[0]] = col(r, 1)
		}
	}
	freq := map[string]int{}
	for _, p := range append([]string{*freqPath}, strings.Split(*metaPath, ",")...) {
		rows, _ := readTSV(p)
		for _, r := range rows {
			n, _ := strconv.Atoi(col(r, len(r)-1))
			if n > 0 && freq[r[0]] == 0 {
				freq[r[0]] = n
			}
			// Hand-curated names keep their curated category even if they were first
			// classified from another pool (e.g. "fierce" from en_freq).
			if c := col(r, 1); strings.HasPrefix(c, "cur_") {
				if _, held := cat[r[0]]; held {
					cat[r[0]] = c
				}
			}
		}
	}

	cache := map[string]rank.Profile{}
	if b, err := os.ReadFile(*cachePath); err == nil {
		json.Unmarshal(b, &cache)
	}
	var todo []string
	for _, n := range names {
		if p, ok := cache[n]; !ok || time.Since(p.FetchedAt) > *maxAge {
			todo = append(todo, n)
		}
	}
	if *maxFetch > 0 && len(todo) > *maxFetch {
		todo = todo[:*maxFetch]
	}
	fmt.Fprintf(os.Stderr, "%d held names, fetching %d profiles this run\n", len(names), len(todo))

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	c := httpClient()
	tick := time.NewTicker(time.Duration(float64(time.Second) / *rps))
	defer tick.Stop()
	var mu sync.Mutex
	var pauseUntil time.Time // t.me throttling us: everyone waits
	throttled := 0
	wait := func() error {
		mu.Lock()
		d := time.Until(pauseUntil)
		mu.Unlock()
		if d > 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(d):
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
			return nil
		}
	}
	var wg sync.WaitGroup
	jobs := make(chan string)
	done := 0
	saveCache := func() {
		mu.Lock()
		b, _ := json.Marshal(cache)
		mu.Unlock()
		os.WriteFile(*cachePath+".tmp", b, 0o644)
		os.Rename(*cachePath+".tmp", *cachePath)
	}
	for i := 0; i < *workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for n := range jobs {
				p, err := rank.Fetch(ctx, c, wait, n)
				mu.Lock()
				if err == nil {
					cache[n] = p
				} else if errors.Is(err, check.ErrRateLimited) {
					throttled++
					if time.Until(pauseUntil) <= 0 {
						pauseUntil = time.Now().Add(2 * time.Minute)
						fmt.Fprintf(os.Stderr, "  t.me is throttling us: pausing profile fetches 2 min (%d so far)\n", throttled)
					}
				}
				done++
				d := done
				mu.Unlock()
				if d%100 == 0 {
					fmt.Fprintf(os.Stderr, "  %d/%d\n", d, len(todo))
					saveCache()
				}
			}
		}()
	}
feed:
	for _, n := range todo {
		select {
		case jobs <- n:
		case <-ctx.Done():
			break feed
		}
	}
	close(jobs)
	wg.Wait()
	saveCache()

	now := time.Now()
	var out []ranked
	for _, n := range names {
		p, ok := cache[n]
		if !ok {
			continue
		}
		r := ranked{Profile: p, Category: cat[n]}
		r.Value = rank.Value(n, r.Category, freq[n])
		r.Drop = rank.Drop(p, now)
		r.Score = r.Value * r.Drop / 10 // 0..950
		out = append(out, r)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Score != out[j].Score {
			return out[i].Score > out[j].Score
		}
		return out[i].Value > out[j].Value
	})
	for i := range out {
		switch {
		case i < *hot:
			out[i].Bucket = "hot"
		case i < *hot+*warm:
			out[i].Bucket = "warm"
		default:
			out[i].Bucket = "cold"
		}
	}

	stamp := "# generated by `sweep rank` at " + time.Now().UTC().Format(time.RFC3339)
	var rows, wl [][]string
	for i, r := range out {
		lp := ""
		if !r.LastPost.IsZero() {
			lp = r.LastPost.Format("2006-01-02")
		}
		rows = append(rows, []string{strconv.Itoa(i + 1), r.Name, strconv.Itoa(r.Score), strconv.Itoa(r.Value), strconv.Itoa(r.Drop),
			r.Kind, strconv.Itoa(r.Audience), yn(r.Photo), yn(r.Bio), lp, r.Category, r.Bucket})
		wl = append(wl, []string{r.Name, r.Bucket, "held"})
	}
	// Names without a profile yet are still watched, at the cold interval.
	ranked := map[string]bool{}
	for _, r := range out {
		ranked[r.Name] = true
	}
	for _, n := range names {
		if !ranked[n] {
			wl = append(wl, []string{n, "cold", "held"})
		}
	}
	if err := writeTSV(*outDir+"/ranked.tsv", stamp+"\n# rank\tname\tscore\tvalue\tdrop\tkind\taudience\tphoto\tbio\tlast_post\tcategory\tbucket", rows); err != nil {
		fatal(err)
	}
	if err := writeTSV(*outDir+"/watchlist.txt", stamp+"\n# name\tbucket\tstatus  (watcher input: hot/warm/cold)", wl); err != nil {
		fatal(err)
	}
	printRanking(out, *top)
}

func printRanking(out []ranked, top int) {
	kinds := map[string]int{}
	var empty []string
	for _, r := range out {
		kinds[r.Kind]++
		if r.Kind == "empty" {
			empty = append(empty, r.Name)
		}
	}
	fmt.Printf("\nranked %d held names  |  users %d  channels %d  groups %d  bots %d  now-empty %d\n\n",
		len(out), kinds["user"], kinds["channel"], kinds["group"], kinds["bot"], kinds["empty"])
	fmt.Printf("%4s  %-14s %5s %5s %4s  %-7s %9s %5s %4s  %-10s %-8s %s\n",
		"#", "name", "score", "value", "drop", "kind", "audience", "photo", "bio", "last_post", "category", "bucket")
	for i, r := range out {
		if i >= top {
			break
		}
		lp := "-"
		if !r.LastPost.IsZero() {
			lp = r.LastPost.Format("2006-01-02")
		}
		fmt.Printf("%4d  %-14s %5d %5d %4d  %-7s %9d %5s %4s  %-10s %-8s %s\n",
			i+1, r.Name, r.Score, r.Value, r.Drop, r.Kind, r.Audience, yn(r.Photo), yn(r.Bio), lp, r.Category, r.Bucket)
	}
	if len(empty) > 0 {
		fmt.Printf("\n⚠ held at classify time but EMPTY on t.me now (possible drop!): %s\n", strings.Join(empty, " "))
	}
}

func yn(b bool) string {
	if b {
		return "y"
	}
	return "-"
}
