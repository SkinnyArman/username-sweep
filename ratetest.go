package main

// sweep ratetest: how many t.me checks per minute can this VM's IPv6 range make before
// t.me starts throttling it (serving "nobody owns this" pages instead of profiles)?
//
// It fetches names that are known to show a profile, stepping the rate up; each step
// counts honest pages vs fake empty ones. It stops at the first step where t.me fakes
// more than -max-fake, sends the table to the bot, and can delete its own VM.

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/time/rate"

	"usernamesweep/internal/env"
	"usernamesweep/internal/notify"
)

func ratetestCmd(args []string) {
	fs := flag.NewFlagSet("ratetest", flag.ExitOnError)
	rates := fs.String("rates", "60,120,300,600,1200", "requests per minute to try, in order")
	step := fs.Duration("step", 8*time.Minute, "how long to hold each rate")
	namesPath := fs.String("names", "names.txt", "names that show a profile on t.me (one per line)")
	maxFake := fs.Float64("max-fake", 0.05, "stop at the first step faking more than this share")
	label := fs.String("label", "", "label for the report (e.g. region)")
	selfDelete := fs.Bool("self-delete", false, "delete this GCE VM when done (needs compute scope)")
	fs.Parse(args)
	env.Load(".env")
	bot := notify.FromEnv()

	b, err := os.ReadFile(*namesPath)
	if err != nil {
		fatal(err)
	}
	var names []string
	for _, l := range strings.Fields(string(b)) {
		names = append(names, l)
	}
	if len(names) == 0 {
		fatal(fmt.Errorf("%s: no names", *namesPath))
	}
	c := httpClient()
	ctx := context.Background()

	type row struct {
		perMin                 int
		ok, fake, errs, ms429s int64
		ms                     int64
	}
	var rows []row
	var next atomic.Int64
	var lastErr atomic.Value // last request error, shown in the report
	report := func(final string) string {
		var sb strings.Builder
		fmt.Fprintf(&sb, "🧪 t.me rate test %s (range %s)\n\n", *label, os.Getenv("SWEEP_IPV6_PREFIX"))
		sb.WriteString("rate/min → honest · fake · errors · fake%\n")
		for _, r := range rows {
			tot := r.ok + r.fake
			pct := 0.0
			if tot > 0 {
				pct = 100 * float64(r.fake) / float64(tot)
			}
			avg := int64(0)
			if r.ok+r.fake > 0 {
				avg = r.ms / (r.ok + r.fake)
			}
			fmt.Fprintf(&sb, "%5d → %d · %d · %d · %.1f%%  (~%dms)\n", r.perMin, r.ok, r.fake, r.errs, pct, avg)
		}
		if e := lastErr.Load(); e != nil {
			fmt.Fprintf(&sb, "last error: %.200s\n", e)
		}
		sb.WriteString("\n" + final)
		return sb.String()
	}

	verdict := "never throttled up to the highest rate tried"
	for _, s := range strings.Split(*rates, ",") {
		pm, err := strconv.Atoi(strings.TrimSpace(s))
		if err != nil || pm <= 0 {
			continue
		}
		r := row{perMin: pm}
		lim := rate.NewLimiter(rate.Limit(float64(pm)/60), 1)
		stepCtx, cancel := context.WithTimeout(ctx, *step)
		var wg sync.WaitGroup
		var mu sync.Mutex
		workers := pm*3/60 + 4 // ~2s per request
		for i := 0; i < workers; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for lim.Wait(stepCtx) == nil {
					if lastErr.Load() != nil && r.errs > 0 && r.ok+r.fake == 0 && r.errs >= 5 {
						return // nothing gets through: don't hammer for 8 minutes
					}
					name := names[int(next.Add(1))%len(names)]
					start := time.Now()
					body, _, err := c.Get(stepCtx, "https://t.me/"+name)
					mu.Lock()
					switch {
					case stepCtx.Err() != nil:
					case err != nil:
						r.errs++
						lastErr.Store(err.Error())
					case strings.Contains(body, "tgme_page_title"):
						r.ok++
						r.ms += time.Since(start).Milliseconds()
					default:
						r.fake++
						r.ms += time.Since(start).Milliseconds()
					}
					mu.Unlock()
				}
			}()
		}
		wg.Wait()
		cancel()
		rows = append(rows, r)
		tot := r.ok + r.fake
		share := 0.0
		if tot > 0 {
			share = float64(r.fake) / float64(tot)
		}
		fmt.Printf("%5d/min: honest %d fake %d errors %d (%.1f%% fake)\n", pm, r.ok, r.fake, r.errs, 100*share)
		if tot == 0 || float64(r.errs) > float64(tot) {
			// Mostly network errors: this says nothing about throttling.
			verdict = fmt.Sprintf("❌ test FAILED at %d/min: %d errors vs %d answers — network problem, not a throttling result", pm, r.errs, tot)
			break
		}
		if share > *maxFake {
			if len(rows) > 1 {
				verdict = fmt.Sprintf("➡️ throttling starts between %d and %d checks/min for one range", rows[len(rows)-2].perMin, pm)
			} else {
				verdict = fmt.Sprintf("➡️ already throttled at %d/min (range penalized or limit is lower)", pm)
			}
			break
		}
	}
	msg := report(verdict)
	fmt.Println(msg)
	if bot != nil {
		bot.Send(ctx, msg)
	}
	if *selfDelete {
		if err := deleteSelf(ctx); err != nil {
			fmt.Fprintln(os.Stderr, "self-delete:", err)
			if bot != nil {
				bot.Send(ctx, "⚠️ test VM could not delete itself ("+err.Error()+"); it's shutting down instead")
			}
		}
	}
}

// deleteSelf asks the Compute API to delete the VM this runs on, using the metadata
// server for project, zone, name and an access token.
func deleteSelf(ctx context.Context) error {
	md := func(path string) (string, error) {
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "http://metadata.google.internal/computeMetadata/v1/"+path, nil)
		req.Header.Set("Metadata-Flavor", "Google")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return "", err
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return strings.TrimSpace(string(b)), nil
	}
	project, err := md("project/project-id")
	if err != nil {
		return err
	}
	zone, _ := md("instance/zone") // projects/N/zones/Z
	zone = zone[strings.LastIndex(zone, "/")+1:]
	name, _ := md("instance/name")
	tok, _ := md("instance/service-accounts/default/token")
	var t struct {
		AccessToken string `json:"access_token"`
	}
	json.Unmarshal([]byte(tok), &t)
	url := fmt.Sprintf("https://compute.googleapis.com/compute/v1/projects/%s/zones/%s/instances/%s", project, zone, name)
	req, _ := http.NewRequestWithContext(ctx, http.MethodDelete, url, nil)
	req.Header.Set("Authorization", "Bearer "+t.AccessToken)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		b, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("compute API %d: %.200s", resp.StatusCode, b)
	}
	return nil
}
