package main

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"math/rand/v2"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"time"

	"github.com/gotd/td/tg"

	"usernamesweep/internal/tgx"
)

func login(args []string) {
	fs := flag.NewFlagSet("login", flag.ExitOnError)
	acct := fs.Int("account", 1, "which account: 1 uses TG_API_ID/TG_API_HASH/TG_PHONE, n uses TG<n>_...")
	dir := fs.String("data", "data", "data directory (sessions live here)")
	fs.Parse(args)
	cfg, err := tgx.LoadAccount(*dir, *acct)
	if err != nil {
		fatal(err)
	}
	sess := &cfg.SessionPath
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	err = tgx.Run(ctx, cfg, true, func(ctx context.Context, api *tg.Client) error {
		full, err := api.UsersGetFullUser(ctx, &tg.InputUserSelf{})
		if err != nil {
			return err
		}
		for _, u := range full.Users {
			if u, ok := u.(*tg.User); ok && u.Self {
				fmt.Printf("logged in as %s (@%s). session saved to %s\n", u.FirstName, u.Username, *sess)
			}
		}
		return nil
	})
	if err != nil {
		fatal(err)
	}
}

// verify asks Telegram (account.checkUsername) about every name in -in, appending
// verdicts to -log so it can resume, then folds verdicts into huntable/unhuntable.
func verify(args []string) {
	fs := flag.NewFlagSet("verify", flag.ExitOnError)
	in := fs.String("in", "data/free_now.txt", "names to verify (name<TAB>tier...)")
	dir := fs.String("out", "data", "data directory holding huntable.txt / unhuntable.txt")
	logPath := fs.String("log", "data/verified.tsv", "append-only verdict log (resumable)")
	sess := fs.String("session", "data/tg.session", "session file")
	delay := fs.Duration("delay", 5*time.Second, "base delay between checks (plus up to 50% jitter)")
	maxWait := fs.Duration("max-flood-wait", 2*time.Minute, "sleep through FLOOD_WAITs up to this long; stop if longer")
	fs.Parse(args)

	cfg, err := tgx.LoadConfig(*sess)
	if err != nil {
		fatal(err)
	}
	names, err := readTSV(*in)
	if err != nil {
		fatal(err)
	}
	done, err := readTSV(*logPath)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		fatal(err)
	}
	have := map[string]bool{}
	for _, r := range done {
		have[r[0]] = true
	}
	var todo [][]string
	for _, r := range names {
		if !have[r[0]] {
			todo = append(todo, r)
		}
	}
	fmt.Fprintf(os.Stderr, "%d to verify (%d already in %s)\n", len(todo), len(names)-len(todo), *logPath)

	logf, err := os.OpenFile(*logPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		fatal(err)
	}
	defer logf.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	// Reconnect and resume if the connection drops mid-run (gotd ends Run quietly then).
	var runErr error
	for attempt := 1; ; attempt++ {
		runErr = verifyBatch(ctx, cfg, &todo, logf, *delay, *maxWait)
		if runErr != nil || len(todo) == 0 || ctx.Err() != nil {
			break
		}
		if attempt == 5 {
			runErr = fmt.Errorf("connection kept dropping; %d left (rerun to resume)", len(todo))
			break
		}
		fmt.Fprintf(os.Stderr, "  connection dropped with %d left; reconnecting (attempt %d)\n", len(todo), attempt+1)
		if !sleep(ctx, 5*time.Second) {
			break
		}
	}
	if err := applyVerdicts(*dir, *logPath); err != nil {
		fatal(err)
	}
	if runErr != nil {
		fatal(runErr)
	}
	if ctx.Err() != nil {
		fatal(fmt.Errorf("interrupted; %d left (rerun to resume)", len(todo)))
	}
}

// verifyBatch checks names from *todo, removing each one as its verdict is logged.
func verifyBatch(ctx context.Context, cfg tgx.Config, todo *[][]string, logf *os.File, delay, maxWait time.Duration) error {
	return tgx.Run(ctx, cfg, false, func(ctx context.Context, api *tg.Client) error {
		total := len(*todo)
		for i := 0; len(*todo) > 0; i++ {
			r := (*todo)[0]
			name, tier := r[0], col(r, 1)
			var v tgx.Verdict
			var err error
			for {
				v, err = tgx.CheckUsername(ctx, api, name)
				var fw tgx.FloodWaitError
				if errors.As(err, &fw) {
					if fw.Wait > maxWait {
						return fmt.Errorf("stopping: Telegram asked to wait %s (progress saved; rerun later to resume)", fw.Wait)
					}
					fmt.Fprintf(os.Stderr, "  flood wait %s, sleeping\n", fw.Wait)
					if !sleep(ctx, fw.Wait+time.Second) {
						return ctx.Err()
					}
					continue
				}
				break
			}
			if err != nil {
				if ctx.Err() != nil {
					return nil // connection closed under us; caller reconnects
				}
				return fmt.Errorf("%s: %w", name, err)
			}
			fmt.Fprintf(logf, "%s\t%s\t%s\t%s\n", name, tier, v, time.Now().UTC().Format(time.RFC3339))
			*todo = (*todo)[1:]
			fmt.Fprintf(os.Stderr, "  [%d/%d] %-14s %s\n", i+1, total, name, v)
			if len(*todo) > 0 && !sleep(ctx, delay+time.Duration(rand.Int64N(int64(delay)/2+1))) {
				return nil
			}
		}
		return nil
	})
}

// applyVerdicts moves names Telegram says are reserved/collectible into unhuntable.txt,
// marks the rest in huntable.txt as free_verified / held, and rewrites free_now.txt.
func applyVerdicts(dir, logPath string) error {
	vs, err := readTSV(logPath)
	if err != nil {
		return err
	}
	verdict := map[string]tgx.Verdict{}
	for _, r := range vs {
		verdict[r[0]] = tgx.Verdict(col(r, 2))
	}
	hunt, err := readTSV(filepath.Join(dir, "huntable.txt"))
	if err != nil {
		return err
	}
	unhunt, err := readTSV(filepath.Join(dir, "unhuntable.txt"))
	if err != nil {
		return err
	}
	var keep, free [][]string
	counts := map[tgx.Verdict]int{}
	for _, r := range hunt {
		v, ok := verdict[r[0]]
		if !ok {
			keep = append(keep, r)
			if col(r, 2) == "free_now" { // not verified yet: stays on the to-verify list
				free = append(free, r)
			}
			continue
		}
		counts[v]++
		switch v {
		case tgx.Reserved, tgx.Collectible:
			unhunt = append(unhunt, []string{r[0], col(r, 1), string(v) + " (telegram)"})
		case tgx.Free:
			r = []string{r[0], col(r, 1), "free_verified"}
			keep = append(keep, r)
			free = append(free, r)
		default:
			keep = append(keep, []string{r[0], col(r, 1), "held"})
		}
	}
	hdr := "# updated by `sweep verify` at " + time.Now().UTC().Format(time.RFC3339) + "\n# name\ttier\tstatus"
	for file, rows := range map[string][][]string{"huntable.txt": keep, "unhuntable.txt": unhunt, "free_now.txt": free} {
		if err := writeTSV(filepath.Join(dir, file), hdr, rows); err != nil {
			return err
		}
	}
	fmt.Printf("\nverdicts: free=%d occupied=%d reserved=%d collectible=%d\nhuntable now %d, unhuntable %d, verified free %d\n",
		counts[tgx.Free], counts[tgx.Occupied], counts[tgx.Reserved], counts[tgx.Collectible], len(keep), len(unhunt), len(free))
	return nil
}

func readTSV(path string) ([][]string, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var out [][]string
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		s := strings.TrimSpace(sc.Text())
		if s == "" || strings.HasPrefix(s, "#") {
			continue
		}
		out = append(out, strings.Split(s, "\t"))
	}
	return out, sc.Err()
}

func writeTSV(path, header string, rows [][]string) error {
	var b strings.Builder
	b.WriteString(header + "\n")
	for _, r := range rows {
		b.WriteString(strings.Join(r, "\t") + "\n")
	}
	return os.WriteFile(path, []byte(b.String()), 0o644)
}

func col(r []string, i int) string {
	if i < len(r) {
		return r[i]
	}
	return ""
}

func sleep(ctx context.Context, d time.Duration) bool {
	select {
	case <-ctx.Done():
		return false
	case <-time.After(d):
		return true
	}
}
