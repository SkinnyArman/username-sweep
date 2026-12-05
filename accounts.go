package main

// tgPool spreads Telegram calls over every logged-in account while keeping each one
// well inside what Telegram tolerates.
//
// What we learned the hard way: account.checkUsername has a daily allowance per
// account. Around 500-900 calls in a few hours earned a ~20 hour FLOOD_WAIT, which
// blinded drop verification for the rest of the day. So each account gets:
//   - a rolling 24h budget (-tg-per-day), persisted so restarts can't reset it;
//   - an hourly cap for background work (-max-tg-per-hour) so it's spread out;
//   - priorities: a fresh drop may use the whole budget, hidden-holder re-asks
//     75% of it, the reserved re-check only 40%;
//   - at least minGap between calls on one account (bursts of ~20 quick calls earn
//     short FLOOD_WAITs);
//   - any FLOOD_WAIT parks that account until it expires; the others carry on.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"sort"
	"strings"
	"sync"
	"time"

	"usernamesweep/internal/tgx"
)

type purpose int

const (
	forDrop    purpose = iota // a watched name just went empty: top priority
	forHidden                 // re-asking a name whose holder has a hidden profile
	forRecheck                // reserved re-check: leftover budget only
)

func (p purpose) share() float64 {
	switch p {
	case forHidden:
		return 0.75
	case forRecheck:
		return 0.40
	}
	return 1
}

var errNoBudget = errors.New("no Telegram account has budget left right now")

// minGap spaces calls on one account; a fresh drop waits up to dropWait for a slot.
var minGap, dropWait = 2 * time.Second, 5 * time.Second

type tgAccount struct {
	s *tgx.Session
	// persisted
	Calls           []time.Time `json:"calls"` // checkUsername calls in the last 24h
	FloodUntil      time.Time   `json:"flood_until,omitempty"`
	ClaimFloodUntil time.Time   `json:"claim_flood_until,omitempty"`
	FullAt          time.Time   `json:"full_at,omitempty"` // out of public-channel slots
	last            time.Time   // last call (not persisted)
	slotsUsed       int         // public channels owned (all, not just sweep's)
	slotsLimit      int         // 0 = not fetched yet
}

func (a *tgAccount) n() int { return a.s.Account() }

func (a *tgAccount) used(d time.Duration) int {
	cut := time.Now().Add(-d)
	i := sort.Search(len(a.Calls), func(i int) bool { return a.Calls[i].After(cut) })
	return len(a.Calls) - i
}

func (a *tgAccount) full() bool { return !a.FullAt.IsZero() && time.Since(a.FullAt) < 6*time.Hour }

type tgPool struct {
	path    string
	perDay  int
	perHour int
	logger  *log.Logger
	alert   func(string)

	mu        sync.Mutex
	accts     []*tgAccount
	lastSlots string
}

func newPool(path string, sessions []*tgx.Session, perDay, perHour int, logger *log.Logger, alert func(string)) *tgPool {
	p := &tgPool{path: path, perDay: perDay, perHour: perHour, logger: logger, alert: alert}
	saved := map[int]*tgAccount{}
	if b, err := os.ReadFile(path); err == nil {
		json.Unmarshal(b, &saved)
	}
	for _, s := range sessions {
		a := &tgAccount{s: s}
		if old, ok := saved[s.Account()]; ok {
			a.Calls, a.FloodUntil, a.ClaimFloodUntil, a.FullAt = old.Calls, old.FloodUntil, old.ClaimFloodUntil, old.FullAt
		}
		p.accts = append(p.accts, a)
	}
	return p
}

func (p *tgPool) saveLocked() {
	m := map[int]*tgAccount{}
	for _, a := range p.accts {
		if cut := sort.Search(len(a.Calls), func(i int) bool { return time.Since(a.Calls[i]) < 24*time.Hour }); cut > 0 {
			a.Calls = append([]time.Time(nil), a.Calls[cut:]...)
		}
		m[a.n()] = a
	}
	b, _ := json.MarshalIndent(m, "", " ")
	os.WriteFile(p.path+".tmp", b, 0o644)
	os.Rename(p.path+".tmp", p.path)
}

// reserve picks the least-used account allowed to make a call for purpose and books
// the call against its budget. skip: accounts already tried for this request.
func (p *tgPool) reserve(why purpose, skip map[*tgAccount]bool) *tgAccount {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := time.Now()
	limit := int(float64(p.perDay) * why.share())
	var best *tgAccount
	for _, a := range p.accts {
		if skip[a] || now.Before(a.FloodUntil) || now.Sub(a.last) < minGap || a.used(24*time.Hour) >= limit {
			continue
		}
		if why != forDrop && a.used(time.Hour) >= p.perHour {
			continue
		}
		if best == nil || a.used(24*time.Hour) < best.used(24*time.Hour) {
			best = a
		}
	}
	if best != nil {
		best.last = now
		best.Calls = append(best.Calls, now)
		p.saveLocked()
	}
	return best
}

func (p *tgPool) flood(a *tgAccount, wait time.Duration, claim bool) {
	p.mu.Lock()
	until := time.Now().Add(wait + 5*time.Second)
	if claim {
		a.ClaimFloodUntil = until
	} else {
		a.FloodUntil = until
	}
	p.saveLocked()
	p.mu.Unlock()
	what := "name checks"
	if claim {
		what = "claims"
	}
	p.logger.Printf("account %d: Telegram paused %s for %s (FLOOD_WAIT)", a.n(), what, wait.Round(time.Second))
	if wait >= time.Hour && p.alert != nil {
		p.alert(fmt.Sprintf("⏳ account %d: Telegram paused %s for %s. Other accounts take over meanwhile.", a.n(), what, wait.Round(time.Minute)))
	}
}

// Check asks Telegram about name on the best available account, moving on to the
// next account if one is flood-waited.
func (p *tgPool) Check(ctx context.Context, name string, why purpose) (tgx.Verdict, *tgAccount, error) {
	tried := map[*tgAccount]bool{}
	deadline := time.Now().Add(dropWait)
	for {
		a := p.reserve(why, tried)
		if a == nil && why == forDrop && time.Now().Before(deadline) {
			// Accounts may just be spacing their calls: a real drop is worth a short wait.
			select {
			case <-ctx.Done():
				return "", nil, ctx.Err()
			case <-time.After(200 * time.Millisecond):
			}
			continue
		}
		if a == nil {
			return "", nil, errNoBudget
		}
		tried[a] = true
		v, err := a.s.Check(ctx, name)
		var fw tgx.FloodWaitError
		if errors.As(err, &fw) {
			p.flood(a, fw.Wait, false)
			continue
		}
		return v, a, err
	}
}

// Claim parks name on a holder channel, preferring account first (the one that just
// saw it free), then any other account with slots. Returns tgx.ErrNoSlots when every
// account is full.
func (p *tgPool) Claim(ctx context.Context, name, tier string, first *tgAccount) (tgx.Holder, *tgAccount, error) {
	p.mu.Lock()
	order := append([]*tgAccount(nil), p.accts...)
	p.mu.Unlock()
	sort.SliceStable(order, func(i, j int) bool { return order[i] == first && order[j] != first })
	lastErr := tgx.ErrNoSlots
	for _, a := range order {
		p.mu.Lock()
		skip := a.full() || time.Now().Before(a.ClaimFloodUntil)
		p.mu.Unlock()
		if skip {
			continue
		}
		h, err := a.s.Claim(ctx, name)
		var fw tgx.FloodWaitError
		switch {
		case err == nil:
			p.mu.Lock()
			a.slotsUsed++
			p.mu.Unlock()
			a.s.SetTier(name, tier)
			h.Tier = tier
			return h, a, nil
		case errors.Is(err, tgx.ErrNoSlots):
			p.mu.Lock()
			a.FullAt = time.Now()
			if a.slotsLimit > 0 {
				a.slotsUsed = a.slotsLimit
			}
			p.saveLocked()
			p.mu.Unlock()
			p.logger.Printf("account %d: out of public-channel slots", a.n())
		case errors.As(err, &fw):
			p.flood(a, fw.Wait, true)
			lastErr = err
		default:
			return tgx.Holder{}, a, err // taken / not claimable / network: don't retry elsewhere
		}
	}
	return tgx.Holder{}, nil, lastErr
}

// Bump makes room for name when every slot is full: the oldest claim whose tier isn't
// protected (and isn't manual) has its channel switched straight to name, in one call.
// Returns the username that was let go.
func (p *tgPool) Bump(ctx context.Context, name, tier string, protected func(string) bool) (tgx.Holder, *tgAccount, string, error) {
	tried := map[string]bool{}
	for {
		var acct *tgAccount
		var victim tgx.Holder
		for _, a := range p.accts {
			if time.Now().Before(a.ClaimFloodUntil) {
				continue
			}
			for _, h := range a.s.Claimed() {
				if tried[h.Username] || h.Tier == "" || h.Tier == "manual" || protected(h.Tier) {
					continue
				}
				if acct == nil || h.ClaimedAt.Before(victim.ClaimedAt) {
					acct, victim = a, h
				}
			}
		}
		if acct == nil {
			return tgx.Holder{}, nil, "", tgx.ErrNoSlots
		}
		tried[victim.Username] = true
		h, err := acct.s.Replace(ctx, victim.Username, name, tier)
		var fw tgx.FloodWaitError
		switch {
		case err == nil:
			p.logger.Printf("account %d: released @%s (%s) to make room for @%s (%s)", acct.n(), victim.Username, victim.Tier, name, tier)
			return h, acct, victim.Username, nil
		case errors.As(err, &fw):
			p.flood(acct, fw.Wait, true)
		case errors.Is(err, tgx.ErrTaken), errors.Is(err, tgx.ErrNotHere):
			return tgx.Holder{}, acct, "", err // the new name is the problem, not this account
		default:
			p.logger.Printf("account %d: swap @%s -> @%s: %v", acct.n(), victim.Username, name, err)
		}
	}
}

// BackfillTiers labels holders claimed before tiers were recorded, from claimed.txt
// (name, tier, time). Unknown ones count as manual, so they're never swapped out.
func (p *tgPool) BackfillTiers(claimedTxt string) {
	known := map[string]string{}
	if rows, err := readTSV(claimedTxt); err == nil {
		for _, r := range rows {
			if t := col(r, 1); t != "" {
				if strings.HasPrefix(t, "manual") {
					t = "manual"
				}
				known[r[0]] = t
			}
		}
	}
	for _, a := range p.accts {
		for _, h := range a.s.Claimed() {
			if h.Tier == "" {
				t := known[h.Username]
				if t == "" {
					t = "manual"
				}
				a.s.SetTier(h.Username, t)
			}
		}
	}
}

// RefreshSlots asks every account how many public channels it owns and may own.
func (p *tgPool) RefreshSlots(ctx context.Context) {
	defer func() {
		p.mu.Lock()
		var parts []string
		for _, a := range p.accts {
			parts = append(parts, fmt.Sprintf("acct %d %d/%d", a.n(), a.slotsUsed, a.slotsLimit))
		}
		p.mu.Unlock()
		if line := strings.Join(parts, ", "); line != p.lastSlots {
			p.lastSlots = line
			p.logger.Printf("public-channel slots used: %s — %d free", line, p.FreeSlots())
		}
	}()
	for _, a := range p.accts {
		used, limit, err := a.s.PublicSlots(ctx)
		if err != nil {
			p.logger.Printf("account %d: slot count: %v", a.n(), err)
			continue
		}
		p.mu.Lock()
		a.slotsUsed, a.slotsLimit = used, limit
		if used < limit {
			a.FullAt = time.Time{}
		}
		p.mu.Unlock()
	}
}

// FreeSlots: public usernames all accounts can still take.
func (p *tgPool) FreeSlots() (n int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, a := range p.accts {
		used, limit := a.slotsUsed, a.slotsLimit
		if limit == 0 { // not fetched yet: assume the default and count our own holders
			used, limit = len(a.s.Claimed()), 10
		}
		if a.full() {
			continue
		}
		n += max(0, limit-used)
	}
	return n
}

// EnsureSpare keeps one empty holder channel ready on every account with slots.
func (p *tgPool) EnsureSpare(ctx context.Context) error {
	var errs []string
	allFull := true
	for _, a := range p.accts {
		if a.full() {
			continue
		}
		if err := a.s.EnsureSpare(ctx, 1); err != nil {
			if errors.Is(err, tgx.ErrNoSlots) {
				p.mu.Lock()
				a.FullAt = time.Now()
				p.saveLocked()
				p.mu.Unlock()
				continue
			}
			errs = append(errs, fmt.Sprintf("account %d: %v", a.n(), err))
		}
		allFull = false
	}
	if allFull {
		return tgx.ErrNoSlots
	}
	if len(errs) > 0 {
		return errors.New(strings.Join(errs, "; "))
	}
	return nil
}

func (p *tgPool) Spare() (n int) {
	for _, a := range p.accts {
		n += a.s.Spare()
	}
	return n
}

func (p *tgPool) Claimed() (n int) {
	for _, a := range p.accts {
		n += len(a.s.Claimed())
	}
	return n
}

func (p *tgPool) Ping(ctx context.Context) {
	for _, a := range p.accts {
		a.s.Ping(ctx)
	}
}

// Health: one entry per account with a dead/unreachable session.
func (p *tgPool) Health() map[string]string {
	out := map[string]string{}
	for _, a := range p.accts {
		if h := a.s.Health(); h != "" {
			out[fmt.Sprintf("telegram account %d", a.n())] = h
		}
	}
	return out
}

// Status: "acct 1: 12/250 today · acct 2: paused 3h ..." for the digest and report.
func (p *tgPool) Status() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	var parts []string
	for _, a := range p.accts {
		s := fmt.Sprintf("acct %d: %d/%d checks today, %d claimed", a.n(), a.used(24*time.Hour), p.perDay, len(a.s.Claimed()))
		if a.slotsLimit > 0 {
			s += fmt.Sprintf(", slots %d/%d", a.slotsUsed, a.slotsLimit)
		}
		if d := time.Until(a.FloodUntil); d > 0 {
			s += fmt.Sprintf(", paused %s", d.Round(time.Minute))
		}
		if a.full() {
			s += ", slots full"
		}
		parts = append(parts, s)
	}
	return strings.Join(parts, " · ")
}
