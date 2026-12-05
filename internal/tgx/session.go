package tgx

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
)

// Holder is an empty broadcast channel on our account that a claimed username is parked on.
type Holder struct {
	ID         int64     `json:"id"`
	AccessHash int64     `json:"access_hash"`
	Username   string    `json:"username,omitempty"` // empty = spare
	ClaimedAt  time.Time `json:"claimed_at,omitempty"`
	Tier       string    `json:"tier,omitempty"` // watch tier the name came from; "manual" = never swapped out
}

var (
	ErrTaken   = errors.New("username taken")                                   // someone beat us / hidden holder
	ErrNoSlots = errors.New("out of public channel slots on this account")      // CHANNELS_ADMIN_PUBLIC_TOO_MUCH
	ErrNotHere = errors.New("username can't be claimed (reserved or Fragment)") // invalid / purchase-only
)

// Session keeps one authorized MTProto connection open so checks and claims are a single RPC.
type Session struct {
	cfg         Config
	holdersPath string
	logf        func(string, ...any)

	mu      sync.Mutex
	api     *tg.Client
	holders []*Holder
	lastOK  time.Time // last successful ping/check/claim
	lastErr string
}

// StartSession connects in the background and returns once authorized (or on error).
// The connection is re-established automatically until ctx ends.
func StartSession(ctx context.Context, cfg Config, holdersPath string, logf func(string, ...any)) (*Session, error) {
	s := &Session{cfg: cfg, holdersPath: holdersPath, logf: logf}
	if b, err := os.ReadFile(holdersPath); err == nil {
		if err := json.Unmarshal(b, &s.holders); err != nil {
			return nil, fmt.Errorf("%s: %w", holdersPath, err)
		}
	}
	ready := make(chan error, 1)
	go func() {
		first := true
		for ctx.Err() == nil {
			err := Run(ctx, cfg, false, func(ctx context.Context, api *tg.Client) error {
				s.mu.Lock()
				s.api = api
				s.mu.Unlock()
				if first {
					first = false
					ready <- nil
				}
				<-ctx.Done()
				return nil
			})
			s.mu.Lock()
			s.api = nil
			s.mu.Unlock()
			if first {
				ready <- err
				return
			}
			if ctx.Err() == nil {
				logf("telegram connection lost (%v); reconnecting in 5s", err)
				time.Sleep(5 * time.Second)
			}
		}
	}()
	select {
	case err := <-ready:
		if err != nil {
			return nil, err
		}
		return s, nil
	case <-time.After(45 * time.Second):
		return nil, errors.New("telegram: timed out connecting")
	}
}

// Account is the account number this session belongs to (1, 2, 3...).
func (s *Session) Account() int { return s.cfg.Account }

// Ping makes a cheap authorized call so health checks notice a dead or revoked session.
func (s *Session) Ping(ctx context.Context) error {
	api, err := s.client()
	if err == nil {
		ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
		defer cancel()
		_, err = api.UsersGetUsers(ctx, []tg.InputUserClass{&tg.InputUserSelf{}})
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err != nil {
		s.lastErr = err.Error()
		if tgerr.Is(err, "AUTH_KEY_UNREGISTERED", "SESSION_REVOKED", "SESSION_EXPIRED", "USER_DEACTIVATED", "USER_DEACTIVATED_BAN") {
			s.lastErr = "SESSION DEAD (" + err.Error() + ") — run ./sweep login again"
		}
		return err
	}
	s.lastOK, s.lastErr = time.Now(), ""
	return nil
}

// Health reports a problem string, or "" when the session answered recently.
func (s *Session) Health() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.lastErr != "" && time.Since(s.lastOK) > 5*time.Minute {
		return s.lastErr
	}
	return ""
}

func (s *Session) client() (*tg.Client, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.api == nil {
		return nil, errors.New("telegram: not connected")
	}
	return s.api, nil
}

func (s *Session) Check(ctx context.Context, name string) (Verdict, error) {
	api, err := s.client()
	if err != nil {
		return "", err
	}
	return CheckUsername(ctx, api, name)
}

// Spare reports how many holder channels are ready (no username yet).
func (s *Session) Spare() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, h := range s.holders {
		if h.Username == "" {
			n++
		}
	}
	return n
}

// Claimed returns the holders that carry a username.
func (s *Session) Claimed() []Holder {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []Holder
	for _, h := range s.holders {
		if h.Username != "" {
			out = append(out, *h)
		}
	}
	return out
}

// EnsureSpare creates holder channels until n are ready.
func (s *Session) EnsureSpare(ctx context.Context, n int) error {
	for s.Spare() < n {
		if _, err := s.createHolder(ctx); err != nil {
			return err
		}
	}
	return nil
}

func (s *Session) createHolder(ctx context.Context) (*Holder, error) {
	api, err := s.client()
	if err != nil {
		return nil, err
	}
	res, err := api.ChannelsCreateChannel(ctx, &tg.ChannelsCreateChannelRequest{
		Broadcast: true,
		Title:     "holder",
		About:     "",
	})
	if err != nil {
		return nil, mapErr(err)
	}
	var chats []tg.ChatClass
	switch u := res.(type) {
	case *tg.Updates:
		chats = u.Chats
	case *tg.UpdatesCombined:
		chats = u.Chats
	}
	for _, c := range chats {
		if ch, ok := c.(*tg.Channel); ok {
			h := &Holder{ID: ch.ID, AccessHash: ch.AccessHash}
			s.mu.Lock()
			s.holders = append(s.holders, h)
			s.mu.Unlock()
			s.save()
			s.logf("created holder channel %d", h.ID)
			return h, nil
		}
	}
	return nil, errors.New("create channel: no channel in response")
}

// Claim parks name on a spare holder channel (creating one if needed) with a single
// channels.updateUsername call. It returns ErrTaken, ErrNoSlots, ErrNotHere or FloodWaitError.
func (s *Session) Claim(ctx context.Context, name string) (Holder, error) {
	api, err := s.client()
	if err != nil {
		return Holder{}, err
	}
	s.mu.Lock()
	var h *Holder
	for _, x := range s.holders {
		if x.Username == "" {
			h = x
			break
		}
	}
	s.mu.Unlock()
	if h == nil {
		if h, err = s.createHolder(ctx); err != nil {
			return Holder{}, err
		}
	}
	_, err = api.ChannelsUpdateUsername(ctx, &tg.ChannelsUpdateUsernameRequest{
		Channel:  &tg.InputChannel{ChannelID: h.ID, AccessHash: h.AccessHash},
		Username: name,
	})
	if err != nil {
		return Holder{}, mapErr(err)
	}
	s.mu.Lock()
	h.Username, h.ClaimedAt = name, time.Now().UTC()
	out := *h
	s.mu.Unlock()
	s.save()
	// Best effort: title the channel after the name so it's recognisable in your chat list.
	api.ChannelsEditTitle(ctx, &tg.ChannelsEditTitleRequest{
		Channel: &tg.InputChannel{ChannelID: h.ID, AccessHash: h.AccessHash},
		Title:   "@" + name,
	})
	return out, nil
}

func mapErr(err error) error {
	switch {
	case tgerr.Is(err, "USERNAME_OCCUPIED"):
		return ErrTaken
	case tgerr.Is(err, "CHANNELS_ADMIN_PUBLIC_TOO_MUCH", "CHANNELS_TOO_MUCH"):
		return ErrNoSlots
	case tgerr.Is(err, "USERNAME_INVALID", "USERNAME_PURCHASE_AVAILABLE"):
		return ErrNotHere
	}
	if d, ok := tgerr.AsFloodWait(err); ok {
		return FloodWaitError{Wait: d}
	}
	return err
}

func (s *Session) save() {
	s.mu.Lock()
	b, err := json.MarshalIndent(s.holders, "", " ")
	s.mu.Unlock()
	if err == nil {
		tmp := s.holdersPath + ".tmp"
		if os.WriteFile(tmp, b, 0o600) == nil {
			os.Rename(tmp, s.holdersPath)
		}
	}
}

// PublicSlots reports how many public channels this account owns (all of them, not
// only sweep's holders) and how many it may own (Telegram's app config: 10 by
// default, 20 with Premium). Only channels with a username count; spare holders don't.
func (s *Session) PublicSlots(ctx context.Context) (used, limit int, err error) {
	api, err := s.client()
	if err != nil {
		return 0, 0, err
	}
	chats, err := api.ChannelsGetAdminedPublicChannels(ctx, &tg.ChannelsGetAdminedPublicChannelsRequest{})
	if err != nil {
		return 0, 0, err
	}
	if c, ok := chats.(interface{ GetChats() []tg.ChatClass }); ok {
		used = len(c.GetChats())
	}
	premium := false
	if us, err := api.UsersGetUsers(ctx, []tg.InputUserClass{&tg.InputUserSelf{}}); err == nil && len(us) > 0 {
		if u, ok := us[0].(*tg.User); ok {
			premium = u.Premium
		}
	}
	limit = 10
	if premium {
		limit = 20
	}
	if cfg, err := api.HelpGetAppConfig(ctx, 0); err == nil {
		if ac, ok := cfg.(*tg.HelpAppConfig); ok {
			key := "channels_public_limit_default"
			if premium {
				key = "channels_public_limit_premium"
			}
			if obj, ok := ac.Config.(*tg.JSONObject); ok {
				for _, kv := range obj.Value {
					if n, ok := kv.Value.(*tg.JSONNumber); ok && kv.Key == key && n.Value > 0 {
						limit = int(n.Value)
					}
				}
			}
		}
	}
	return used, limit, nil
}

// SetTier records which tier the name parked on a holder came from.
func (s *Session) SetTier(username, tier string) {
	s.mu.Lock()
	changed := false
	for _, h := range s.holders {
		if h.Username == username && h.Tier != tier {
			h.Tier, changed = tier, true
		}
	}
	s.mu.Unlock()
	if changed {
		s.save()
	}
}

// Replace moves the holder channel that carries old over to name in one
// channels.updateUsername call: no slot is needed, and if name can't be taken the
// channel keeps old. Returns the same errors as Claim.
func (s *Session) Replace(ctx context.Context, old, name, tier string) (Holder, error) {
	api, err := s.client()
	if err != nil {
		return Holder{}, err
	}
	s.mu.Lock()
	var h *Holder
	for _, x := range s.holders {
		if x.Username == old {
			h = x
		}
	}
	s.mu.Unlock()
	if h == nil {
		return Holder{}, fmt.Errorf("no holder carries @%s", old)
	}
	if _, err := api.ChannelsUpdateUsername(ctx, &tg.ChannelsUpdateUsernameRequest{
		Channel:  &tg.InputChannel{ChannelID: h.ID, AccessHash: h.AccessHash},
		Username: name,
	}); err != nil {
		return Holder{}, mapErr(err)
	}
	s.mu.Lock()
	h.Username, h.ClaimedAt, h.Tier = name, time.Now().UTC(), tier
	out := *h
	s.mu.Unlock()
	s.save()
	api.ChannelsEditTitle(ctx, &tg.ChannelsEditTitleRequest{
		Channel: &tg.InputChannel{ChannelID: h.ID, AccessHash: h.AccessHash},
		Title:   "@" + name,
	})
	return out, nil
}
