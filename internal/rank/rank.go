// Package rank scores huntable usernames by value x drop-likelihood, using only public
// signals from t.me (holder type, audience size, photo/bio presence, channel activity).
// It deliberately stores no titles or bio text, just the signals.
package rank

import (
	"context"
	"math"
	"regexp"
	"strconv"
	"strings"
	"time"

	"usernamesweep/internal/check"
)

type Profile struct {
	Name      string    `json:"name"`
	Kind      string    `json:"kind"` // user | channel | group | bot | empty
	Audience  int       `json:"audience,omitempty"`
	Photo     bool      `json:"photo"`
	Bio       bool      `json:"bio"`
	LastPost  time.Time `json:"last_post,omitempty"` // channels only
	FetchedAt time.Time `json:"fetched_at"`
}

var (
	reExtra  = regexp.MustCompile(`class="tgme_page_extra">([^<]*)`)
	reButton = regexp.MustCompile(`tgme_action_button_new[^>]*>([^<]+)`)
	reTime   = regexp.MustCompile(`<time datetime="([^"]+)"`)
	reNum    = regexp.MustCompile(`([\d ]+)\s+(subscribers|members|monthly users|subscriber|member|monthly user)`)
)

// Fetch reads t.me/<name> (and t.me/s/<name> for channels).
func Fetch(ctx context.Context, c *check.Client, wait func() error, name string) (Profile, error) {
	p := Profile{Name: name, FetchedAt: time.Now().UTC()}
	if err := wait(); err != nil {
		return p, err
	}
	body, _, err := c.Get(ctx, "https://t.me/"+name)
	if err != nil {
		return p, err
	}
	if !strings.Contains(body, "tgme_page_title") {
		// Held names that look empty: make sure t.me isn't throttling us (it serves
		// empty pages instead of 429s), or we'd cache a fake "abandoned" profile.
		if throttled, err := c.Throttled(ctx); err != nil {
			return p, err
		} else if throttled {
			return p, check.ErrRateLimited
		}
	}
	p.Photo = strings.Contains(body, `class="tgme_page_photo_image`)
	p.Bio = strings.Contains(body, `class="tgme_page_description`)
	btn := ""
	if m := reButton.FindStringSubmatch(body); m != nil {
		btn = strings.TrimSpace(m[1])
	}
	extra := ""
	for _, m := range reExtra.FindAllStringSubmatch(body, -1) {
		extra += " " + m[1]
	}
	if m := reNum.FindStringSubmatch(extra); m != nil {
		p.Audience, _ = strconv.Atoi(strings.ReplaceAll(m[1], " ", ""))
	}
	switch {
	case !strings.Contains(body, "tgme_page_title"):
		p.Kind = "empty"
	case btn == "Start Bot":
		p.Kind = "bot"
	case btn == "Send Message":
		p.Kind = "user"
	case strings.Contains(extra, "member"):
		p.Kind = "group"
	default:
		p.Kind = "channel"
	}
	if p.Kind == "channel" {
		if err := wait(); err != nil {
			return p, err
		}
		if sb, final, err := c.Get(ctx, "https://t.me/s/"+name); err == nil && strings.Contains(final, "/s/") {
			for _, m := range reTime.FindAllStringSubmatch(sb, -1) {
				if t, err := time.Parse(time.RFC3339, m[1]); err == nil && t.After(p.LastPost) {
					p.LastPost = t
				}
			}
		}
	}
	return p, nil
}

// Drop estimates (1-95) how likely the holder is to let the name go. Heuristic, not data:
// abandoned-looking holders score high, big active ones low.
func Drop(p Profile, now time.Time) int {
	s := 0
	switch p.Kind {
	case "user":
		// Inactive accounts self-destruct; empty profiles are the usual squats/abandoned ones.
		s = 40
		if !p.Photo {
			s += 20
		}
		if !p.Bio {
			s += 10
		}
	case "channel":
		age := now.Sub(p.LastPost)
		switch {
		case p.LastPost.IsZero():
			s = 55 // no visible posts at all
		case age > 2*365*24*time.Hour:
			s = 60
		case age > 365*24*time.Hour:
			s = 45
		case age > 180*24*time.Hour:
			s = 30
		default:
			s = 10
		}
		s += audienceAdj(p.Audience)
	case "group":
		s = 35 + audienceAdj(p.Audience)
	case "bot":
		s = 20
		if p.Audience == 0 {
			s = 45 // nobody uses it
		}
		s += audienceAdj(p.Audience) / 2
	default:
		s = 50
	}
	return clamp(s, 1, 95)
}

func audienceAdj(n int) int {
	switch {
	case n < 50:
		return 15
	case n < 1000:
		return 5
	case n < 10000:
		return -5
	case n < 100000:
		return -20
	default:
		return -30
	}
}

// Value estimates (0-100) how desirable the name is: shorter is better, curated
// categories get a boost, dictionary words get a frequency bonus (rank 1 = most common).
func Value(name, category string, freqRank int) int {
	v := 0
	switch n := len(name); {
	case n <= 5:
		v = 40
	case n == 6:
		v = 28
	case n == 7:
		v = 18
	default:
		v = 10
	}
	switch category {
	case "tier1":
		v += 40
	case "tier3":
		v += 35
	case "tier4", "persian":
		v += 30
	case "crypto":
		v += 10 // most tickers aren't words; real crypto words are in tier1/tier4
	case "mena":
		v += 20
	case "names":
		v += 8
	case "pal5", "pal6":
		if Pronounceable(name) {
			v += 15 // memorable shape (anona, reviver); a jumble like zsqqsz is not
		}
	case "en_freq":
		v += 5
	}
	if strings.HasPrefix(category, "lang_") {
		v += 8 // real word in another language: less contested than English
	}
	switch {
	case strings.HasPrefix(category, "cur_names"):
		v += 25 // common first names: wanted, but there are many
	case strings.HasPrefix(category, "cur_"):
		v += 45 // hand-picked for demand (lists/curated.txt): beats length
	}
	if category == "en_long" {
		v += 5
	}
	freqCat := category == "en5" || category == "en6" || category == "tier2" || category == "en_freq" ||
		category == "en_long" || strings.HasPrefix(category, "lang_") || strings.HasPrefix(category, "cur_")
	if freqRank > 0 && freqCat {
		v += int(25 * (1 - math.Log(float64(freqRank))/math.Log(50000)))
	} else if category == "tier2" {
		v += 12
	}
	if strings.ContainsAny(name, "0123456789_") {
		v -= 10
	}
	return clamp(v, 0, 100)
}

// Pronounceable: letters only, at least one vowel per three letters, and no run of
// three consonants. Cheap, but it separates "anona" from "zsqqsz".
func Pronounceable(name string) bool {
	vowels, run := 0, 0
	for _, c := range name {
		switch {
		case strings.ContainsRune("aeiouy", c):
			vowels++
			run = 0
		case c >= 'a' && c <= 'z':
			if run++; run >= 3 {
				return false
			}
		default:
			return false
		}
	}
	return vowels*3 >= len(name)
}

func clamp(v, lo, hi int) int { return max(lo, min(hi, v)) }
