// Package notify sends alerts through a Telegram bot (Bot API). Optional: without
// TG_BOT_TOKEN / TG_CHAT_ID it is a no-op and alerts only go to the log.
package notify

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"
)

type Bot struct {
	token, chatID string
	http          *http.Client
}

// FromEnv returns nil when the bot isn't configured.
func FromEnv() *Bot {
	t, c := os.Getenv("TG_BOT_TOKEN"), os.Getenv("TG_CHAT_ID")
	if t == "" || c == "" {
		return nil
	}
	return &Bot{token: t, chatID: c, http: &http.Client{Timeout: 10 * time.Second}}
}

func (b *Bot) Send(ctx context.Context, text string) error {
	if b == nil {
		return nil
	}
	form := url.Values{"chat_id": {b.chatID}, "text": {text}, "disable_web_page_preview": {"true"}}
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost,
		"https://api.telegram.org/bot"+b.token+"/sendMessage", strings.NewReader(form.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	resp, err := b.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	var r struct {
		OK          bool   `json:"ok"`
		Description string `json:"description"`
	}
	json.NewDecoder(resp.Body).Decode(&r)
	if !r.OK {
		return fmt.Errorf("bot api: %s", r.Description)
	}
	return nil
}
