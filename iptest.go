package main

import (
	"context"
	"flag"
	"fmt"
	"strings"
	"time"
)

// iptestCmd: prove IPv6 rotation works — fetch an echo-IP service and t.me N times and
// show which source address each request used.
func iptestCmd(args []string) {
	fs := flag.NewFlagSet("iptest", flag.ExitOnError)
	n := fs.Int("n", 5, "requests")
	fs.Parse(args)
	c := httpClient()
	ctx := context.Background()
	seen := map[string]bool{}
	for i := 0; i < *n; i++ {
		start := time.Now()
		body, _, err := c.Get(ctx, "https://api64.ipify.org")
		ip := strings.TrimSpace(body)
		if err != nil {
			ip = "error: " + err.Error()
		}
		seen[ip] = true
		occ, terr := c.TmeOccupied(ctx, "durov")
		fmt.Printf("%2d  source %-40s  t.me ok=%v err=%v  (%s)\n", i+1, ip, occ, terr, time.Since(start).Round(time.Millisecond))
	}
	fmt.Printf("%d distinct source IPs over %d requests\n", len(seen), *n)
}
