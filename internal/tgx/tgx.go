// Package tgx wraps a logged-in Telegram user session (MTProto via gotd).
package tgx

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/gotd/td/session"
	"github.com/gotd/td/telegram"
	"github.com/gotd/td/telegram/auth"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
	"golang.org/x/term"

	"usernamesweep/internal/env"
)

type Config struct {
	Account     int // 1, 2, 3... (which TG<n>_ credentials)
	APIID       int
	APIHash     string
	Phone       string // optional; prompted if empty
	SessionPath string
}

// LoadConfig reads TG_API_ID / TG_API_HASH / TG_PHONE from the environment,
// falling back to a .env file in the working directory.
func LoadConfig(sessionPath string) (Config, error) {
	env.Load(".env")
	id, err := strconv.Atoi(os.Getenv("TG_API_ID"))
	if err != nil || id == 0 || os.Getenv("TG_API_HASH") == "" {
		return Config{}, errors.New("set TG_API_ID and TG_API_HASH (get them at https://my.telegram.org) in .env or the environment")
	}
	return Config{Account: 1, APIID: id, APIHash: os.Getenv("TG_API_HASH"), Phone: os.Getenv("TG_PHONE"), SessionPath: sessionPath}, nil
}

// envPrefix: account 1 uses TG_API_ID..., account n uses TG<n>_API_ID...
func envPrefix(n int) string {
	if n <= 1 {
		return "TG_"
	}
	return "TG" + strconv.Itoa(n) + "_"
}

// AccountFiles returns account n's session and holder-channel files inside dir:
// tg.session/holders.json for account 1, tg<n>.session/holders<n>.json otherwise.
func AccountFiles(dir string, n int) (session, holders string) {
	if n <= 1 {
		return dir + "/tg.session", dir + "/holders.json"
	}
	k := strconv.Itoa(n)
	return dir + "/tg" + k + ".session", dir + "/holders" + k + ".json"
}

// LoadAccount reads account n's credentials (TG_* for 1, TG<n>_* otherwise) from the
// environment or .env, with its session file in dir.
func LoadAccount(dir string, n int) (Config, error) {
	env.Load(".env")
	p := envPrefix(n)
	id, err := strconv.Atoi(os.Getenv(p + "API_ID"))
	if err != nil || id == 0 || os.Getenv(p+"API_HASH") == "" {
		return Config{}, fmt.Errorf("account %d: set %sAPI_ID and %sAPI_HASH (https://my.telegram.org) in .env", n, p, p)
	}
	sess, _ := AccountFiles(dir, n)
	return Config{Account: n, APIID: id, APIHash: os.Getenv(p + "API_HASH"), Phone: os.Getenv(p + "PHONE"), SessionPath: sess}, nil
}

// Accounts lists the account numbers (1..9) that have both credentials and a session file.
func Accounts(dir string) []int {
	var out []int
	for n := 1; n <= 9; n++ {
		sess, _ := AccountFiles(dir, n)
		if _, err := os.Stat(sess); err != nil {
			continue
		}
		if _, err := LoadAccount(dir, n); err == nil {
			out = append(out, n)
		}
	}
	return out
}

func NewClient(cfg Config) *telegram.Client {
	return telegram.NewClient(cfg.APIID, cfg.APIHash, telegram.Options{
		SessionStorage: &session.FileStorage{Path: cfg.SessionPath},
	})
}

// Run connects and calls f with an authorized API client. If interactive is true and the
// session is not logged in yet, it prompts for phone / code / 2FA password on the terminal.
func Run(ctx context.Context, cfg Config, interactive bool, f func(ctx context.Context, api *tg.Client) error) error {
	c := NewClient(cfg)
	return c.Run(ctx, func(ctx context.Context) error {
		st, err := c.Auth().Status(ctx)
		if err != nil {
			return err
		}
		if !st.Authorized {
			if !interactive {
				return errors.New("not logged in: run `./sweep login` in your own terminal first")
			}
			flow := auth.NewFlow(termAuth{phone: cfg.Phone}, auth.SendCodeOptions{})
			if err := c.Auth().IfNecessary(ctx, flow); err != nil {
				return fmt.Errorf("login: %w", err)
			}
		}
		return f(ctx, c.API())
	})
}

// termAuth prompts on the terminal. Codes and passwords never leave this process.
type termAuth struct{ phone string }

func prompt(label string) (string, error) {
	fmt.Fprint(os.Stderr, label)
	s, err := bufio.NewReader(os.Stdin).ReadString('\n')
	return strings.TrimSpace(s), err
}

func (a termAuth) Phone(context.Context) (string, error) {
	if a.phone != "" {
		return a.phone, nil
	}
	return prompt("Phone (international, e.g. +44...): ")
}

func (termAuth) Code(context.Context, *tg.AuthSentCode) (string, error) {
	return prompt("Login code Telegram sent you: ")
}

func (termAuth) Password(context.Context) (string, error) {
	fmt.Fprint(os.Stderr, "2FA password: ")
	b, err := term.ReadPassword(int(os.Stdin.Fd()))
	fmt.Fprintln(os.Stderr)
	return string(b), err
}

func (termAuth) AcceptTermsOfService(context.Context, tg.HelpTermsOfService) error { return nil }

func (termAuth) SignUp(context.Context) (auth.UserInfo, error) {
	return auth.UserInfo{}, errors.New("this phone has no Telegram account; sign up in the app first")
}

// Verdict is Telegram's own answer to "can I set this username right now?".
type Verdict string

const (
	Free        Verdict = "free"        // claimable right now
	Occupied    Verdict = "occupied"    // held by some account (possibly hidden/deleted/banned) -> keep watching
	Reserved    Verdict = "reserved"    // USERNAME_INVALID: blocked/reserved by Telegram -> never claimable
	Collectible Verdict = "collectible" // USERNAME_PURCHASE_AVAILABLE: Fragment-only
)

// FloodWaitError means Telegram asked us to back off for Wait.
type FloodWaitError struct{ Wait time.Duration }

func (e FloodWaitError) Error() string { return fmt.Sprintf("FLOOD_WAIT %s", e.Wait) }

func CheckUsername(ctx context.Context, api *tg.Client, name string) (Verdict, error) {
	var ok bool
	var err error
	// Telegram sometimes answers 5xx (e.g. RPC_MCGET_FAIL) for a moment: retry those.
	for attempt, wait := 0, 2*time.Second; attempt < 4; attempt, wait = attempt+1, wait*2 {
		ok, err = api.AccountCheckUsername(ctx, name)
		if e, isRPC := tgerr.As(err); !isRPC || e.Code < 500 {
			break
		}
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-time.After(wait):
		}
	}
	switch {
	case err == nil && ok:
		return Free, nil
	case err == nil:
		return Occupied, nil
	case tgerr.Is(err, "USERNAME_OCCUPIED"):
		return Occupied, nil
	case tgerr.Is(err, "USERNAME_INVALID"):
		return Reserved, nil
	case tgerr.Is(err, "USERNAME_PURCHASE_AVAILABLE"):
		return Collectible, nil
	}
	if d, ok := tgerr.AsFloodWait(err); ok {
		return "", FloodWaitError{Wait: d}
	}
	return "", err
}
