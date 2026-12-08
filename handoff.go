package main

// Checker mode. t.me lets one IPv6 range make roughly 100 honest checks a minute, so
// extra small VMs, each on its own range, watch a share of the cold names. They have no
// Telegram accounts: a name that looks dropped is written to the bucket as
// handoff/<name>, and the hunter (the only machine with the accounts) looks at it
// itself and claims it if Telegram agrees. Each checker also writes a heartbeat to
// checkers/<host>; the hunter alerts when one goes quiet.

import (
	"context"
	"fmt"
	"hash/fnv"
	"log"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"usernamesweep/internal/gcs"
	"usernamesweep/internal/watch"
)

const (
	handoffPrefix   = "handoff/"
	heartbeatPrefix = "checkers/"
)

var handoffsTaken atomic.Int64

// handoffAuthority stands in for Telegram on a checker: it passes the name on.
func handoffAuthority(b *gcs.Client, logger *log.Logger) watch.Authority {
	return func(ctx context.Context, name, tier string) (watch.Outcome, string) {
		if err := b.Put(ctx, handoffPrefix+name, []byte(tier)); err != nil {
			logger.Printf("handoff %s: %v (will retry)", name, err)
			return watch.OutDeferred, err.Error()
		}
		logger.Printf("handoff: @%s [%s] looks dropped, passed to the hunter", name, tier)
		return watch.OutHandedOff, "handed to the hunter"
	}
}

// takeHandoffs runs on the hunter: drain handoff/ and check each name the usual way.
// Every few minutes it also checks that the checkers are still alive.
func takeHandoffs(ctx context.Context, b *gcs.Client, w *watch.Watcher, every time.Duration, logger *log.Logger, alert func(string)) {
	alerted := map[string]time.Time{}
	var lastBeat time.Time
	for {
		objs, err := b.List(ctx, handoffPrefix)
		if err != nil && ctx.Err() == nil {
			logger.Printf("handoffs: %v", err)
		}
		for _, obj := range objs {
			if err := b.Delete(ctx, obj); err != nil {
				logger.Printf("handoffs: delete %s: %v", obj, err)
				continue
			}
			name := strings.TrimPrefix(obj, handoffPrefix)
			if w.Suspect(ctx, name) {
				handoffsTaken.Add(1)
				logger.Printf("handoff: checking @%s from a checker", name)
			}
		}
		if time.Since(lastBeat) >= 5*time.Minute {
			lastBeat = time.Now()
			for _, msg := range staleCheckers(ctx, b, 30*time.Minute) {
				if host := strings.Fields(msg)[1]; time.Since(alerted[host]) > 12*time.Hour {
					alerted[host] = time.Now()
					alert(msg)
				}
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(every):
		}
	}
}

// staleCheckers returns one alert line per checker whose heartbeat is older than max.
func staleCheckers(ctx context.Context, b *gcs.Client, max time.Duration) []string {
	objs, err := b.List(ctx, heartbeatPrefix)
	if err != nil {
		return nil
	}
	var out []string
	for _, obj := range objs {
		data, err := b.Get(ctx, obj)
		if err != nil {
			continue
		}
		at, _ := time.Parse(time.RFC3339, strings.SplitN(string(data), "\n", 2)[0])
		if age := time.Since(at); age > max {
			out = append(out, fmt.Sprintf("⚠️ %s (checker VM) silent for %s: its share of cold names isn't being watched",
				strings.TrimPrefix(obj, heartbeatPrefix), age.Round(time.Minute)))
		}
	}
	return out
}

// heartbeat runs on a checker: its time and live stats, every 5 minutes.
func heartbeat(ctx context.Context, b *gcs.Client, dir string, logger *log.Logger) {
	host, _ := os.Hostname()
	for {
		stats, _ := os.ReadFile(dir + "/stats.txt")
		lines := strings.SplitN(string(stats), "\n", 4)
		msg := time.Now().UTC().Format(time.RFC3339) + "\n" + strings.Join(lines[:min(3, len(lines))], "\n")
		if err := b.Put(ctx, heartbeatPrefix+host, []byte(msg)); err != nil && ctx.Err() == nil {
			logger.Printf("heartbeat: %v", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(5 * time.Minute):
		}
	}
}

// nameFilter keeps names in the given tiers (empty = all) and in shard "i/n" (empty = all).
func nameFilter(tiers, shard string) (func(name, tier string) bool, error) {
	want := map[string]bool{}
	for _, t := range strings.Split(tiers, ",") {
		if t = strings.TrimSpace(t); t != "" {
			want[t] = true
		}
	}
	i, n := 0, 1
	if shard != "" {
		a, b, ok := strings.Cut(shard, "/")
		var err1, err2 error
		i, err1 = strconv.Atoi(a)
		n, err2 = strconv.Atoi(b)
		if !ok || err1 != nil || err2 != nil || n < 1 || i < 1 || i > n {
			return nil, fmt.Errorf("bad -shard %q (want i/n, e.g. 1/2)", shard)
		}
		i--
	}
	if len(want) == 0 && n == 1 {
		return nil, nil
	}
	return func(name, tier string) bool {
		if len(want) > 0 && !want[tier] {
			return false
		}
		h := fnv.New32a()
		h.Write([]byte(name))
		return int(h.Sum32()%uint32(n)) == i
	}, nil
}
