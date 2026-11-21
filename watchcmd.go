package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/gotd/td/tg"

	"usernamesweep/internal/check"
	"usernamesweep/internal/env"
	"usernamesweep/internal/notify"
	"usernamesweep/internal/tgx"
	"usernamesweep/internal/watch"
)

func watchCmd(args []string) {
	fs := flag.NewFlagSet("watch", flag.ExitOnError)
	dir := fs.String("data", "data", "data directory (reads huntable.txt, writes state.json / stats.txt / events.log)")
	intervals := fs.String("every", "tier1=10m,tier2=2h,tier3=6h,tier4=1h", "check interval per tier")
	perMin := fs.Float64("per-min", 20, "max t.me/Fragment requests per minute")
	workers := fs.Int("c", 4, "concurrent workers")
	confirm := fs.Duration("confirm-after", 15*time.Second, "wait before re-checking a suspected drop")
	sess := fs.String("session", "data/tg.session", "Telegram session for auto-verifying drops (optional)")
	fs.Parse(args)

	env.Load(".env")
	iv := map[string]time.Duration{}
	for _, kv := range strings.Split(*intervals, ",") {
		k, v, ok := strings.Cut(strings.TrimSpace(kv), "=")
		d, err := time.ParseDuration(v)
		if !ok || err != nil || d <= 0 {
			fatal(fmt.Errorf("bad -every entry %q", kv))
		}
		iv[k] = d
	}

	logger := log.New(os.Stderr, "", log.LstdFlags)
	bot := notify.FromEnv()
	if bot == nil {
		logger.Print("no TG_BOT_TOKEN/TG_CHAT_ID: alerts go to the log and data/events.log only")
	}
	verifyDrops := false
	if _, err := os.Stat(*sess); err == nil {
		verifyDrops = true
		logger.Print("telegram session found: drops will be verified with account.checkUsername")
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	w := watch.New(watch.Config{
		DataDir:      *dir,
		Intervals:    iv,
		DefaultEvery: 2 * time.Hour,
		PerMinute:    *perMin,
		Workers:      *workers,
		ConfirmAfter: *confirm,
		Logf:         logger.Printf,
		OnEvent: func(ctx context.Context, e watch.Event) {
			if e.Kind == "FALSE_ALARM" {
				return
			}
			msg := fmt.Sprintf("%s  @%s  [%s]\n%s\nhttps://t.me/%s", e.Kind, e.Name, e.Tier, e.Detail, e.Name)
			if e.Kind == "DROPPED" && verifyDrops {
				msg += "\ntelegram says: " + telegramVerdict(ctx, *sess, e.Name)
			}
			if err := bot.Send(ctx, msg); err != nil {
				logger.Printf("bot: %v", err)
			}
		},
	}, check.NewClient())

	if err := w.Load(); err != nil {
		fatal(err)
	}
	logger.Printf("watching (rate cap %.0f/min, tiers %s). live stats: %s/stats.txt", *perMin, *intervals, *dir)
	if err := w.Run(ctx); err != nil {
		fatal(err)
	}
	logger.Print("stopped; state saved")
}

func telegramVerdict(ctx context.Context, sess, name string) string {
	cfg, err := tgx.LoadConfig(sess)
	if err != nil {
		return "unverified (" + err.Error() + ")"
	}
	var v tgx.Verdict
	err = tgx.Run(ctx, cfg, false, func(ctx context.Context, api *tg.Client) error {
		v, err = tgx.CheckUsername(ctx, api, name)
		return err
	})
	if err != nil {
		return "unverified (" + err.Error() + ")"
	}
	if v == tgx.Free {
		return "FREE — claimable now"
	}
	return string(v)
}
