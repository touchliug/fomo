package notify

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"strings"
	"time"

	"fomo/internal/config"
)

// TelegramBot sends notifications and polls incoming control commands.
type TelegramBot struct {
	token       string
	chatID      int64
	allowedIDs  map[int64]bool
	client      *http.Client
	pollClient  *http.Client
	onCommand   func(ctx context.Context, cmd string) string
}

func NewTelegramBot(cfg config.TelegramConfig, onCommand func(ctx context.Context, cmd string) string) (*TelegramBot, error) {
	transport := &http.Transport{MaxIdleConns: 16}
	if strings.TrimSpace(cfg.ProxyURL) != "" {
		u, err := url.Parse(cfg.ProxyURL)
		if err != nil {
			return nil, fmt.Errorf("telegram proxy_url: %w", err)
		}
		transport.Proxy = http.ProxyURL(u)
	}
	allowed := make(map[int64]bool)
	for _, id := range cfg.AllowedChatIDs {
		allowed[id] = true
	}
	if len(allowed) == 0 && cfg.ChatID != 0 {
		allowed[cfg.ChatID] = true
	}
	return &TelegramBot{
		token:      strings.TrimSpace(cfg.BotToken),
		chatID:     cfg.ChatID,
		allowedIDs: allowed,
		client:     &http.Client{Timeout: 12 * time.Second, Transport: transport},
		pollClient: &http.Client{Timeout: 35 * time.Second, Transport: transport},
		onCommand:  onCommand,
	}, nil
}

func (t *TelegramBot) Name() string { return "telegram" }

func (t *TelegramBot) Send(ctx context.Context, text string) error {
	if t.token == "" || t.chatID == 0 {
		return nil
	}
	return t.sendToChat(ctx, t.chatID, text)
}

func (t *TelegramBot) sendToChat(ctx context.Context, chatID int64, text string) error {
	endpoint := fmt.Sprintf("https://api.telegram.org/bot%s/sendMessage", t.token)
	payload := map[string]any{
		"chat_id":                  chatID,
		"text":                     text,
		"disable_web_page_preview": true,
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := t.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("telegram status %d: %s", resp.StatusCode, string(body))
	}
	return nil
}

type tgUpdatesResp struct {
	OK     bool `json:"ok"`
	Result []struct {
		UpdateID int64 `json:"update_id"`
		Message  *struct {
			Text string `json:"text"`
			Chat struct {
				ID int64 `json:"id"`
			} `json:"chat"`
		} `json:"message"`
	} `json:"result"`
}

// RunPolling listens for Telegram Bot commands until ctx is canceled.
func (t *TelegramBot) RunPolling(ctx context.Context) {
	if t.token == "" || t.onCommand == nil {
		return
	}
	log.Printf("[Telegram] command polling started")
	var offset int64
	for {
		if ctx.Err() != nil {
			return
		}
		endpoint := fmt.Sprintf("https://api.telegram.org/bot%s/getUpdates?timeout=25&offset=%d", t.token, offset)
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
		if err != nil {
			return
		}
		resp, err := t.pollClient.Do(req)
		if err != nil {
			if ctx.Err() == nil {
				log.Printf("[Telegram] poll error: %v", err)
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(3 * time.Second):
				continue
			}
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()

		var upd tgUpdatesResp
		if err := json.Unmarshal(body, &upd); err != nil || !upd.OK {
			select {
			case <-ctx.Done():
				return
			case <-time.After(2 * time.Second):
				continue
			}
		}
		for _, item := range upd.Result {
			if item.UpdateID >= offset {
				offset = item.UpdateID + 1
			}
			if item.Message == nil {
				continue
			}
			text := strings.TrimSpace(item.Message.Text)
			if !strings.HasPrefix(text, "/") {
				continue
			}
			chatID := item.Message.Chat.ID
			if len(t.allowedIDs) > 0 && !t.allowedIDs[chatID] {
				log.Printf("[Telegram] ignored unauthorized chat_id=%d", chatID)
				continue
			}
			reply := t.onCommand(ctx, text)
			if reply != "" {
				if err := t.sendToChat(ctx, chatID, reply); err != nil {
					log.Printf("[Telegram] reply error: %v", err)
				}
			}
		}
	}
}
