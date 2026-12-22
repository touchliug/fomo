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

// TelegramBot sends notifications and polls incoming control commands and inline button callbacks.
type TelegramBot struct {
	token         string
	chatID        int64
	allowedIDs    map[int64]bool
	enableButtons bool
	client        *http.Client
	pollClient    *http.Client
	onCommand     func(ctx context.Context, cmd string) string
}

func NewTelegramBot(cfg config.TelegramConfig, onCommand func(ctx context.Context, cmd string) string) (*TelegramBot, error) {
	transport := &http.Transport{MaxIdleConns: 16}
	if strings.TrimSpace(cfg.ProxyURL) != "" {
		u, err := url.Parse(strings.TrimSpace(cfg.ProxyURL))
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
		token:         strings.TrimSpace(cfg.BotToken),
		chatID:        cfg.ChatID,
		allowedIDs:    allowed,
		enableButtons: cfg.EnableButtons,
		client:        &http.Client{Timeout: 12 * time.Second, Transport: transport},
		pollClient:    &http.Client{Timeout: 35 * time.Second, Transport: transport},
		onCommand:     onCommand,
	}, nil
}

func (t *TelegramBot) Name() string { return "telegram" }

func (t *TelegramBot) Send(ctx context.Context, text string) error {
	if t.token == "" || t.chatID == 0 {
		return nil
	}
	var markup any
	if t.enableButtons {
		markup = buildInlineKeyboard(text)
	}
	return t.sendToChatWithMarkup(ctx, t.chatID, text, markup)
}

func buildInlineKeyboard(text string) any {
	var rows [][]map[string]string
	// Extract symbol from alert/receipt cards when possible for quick close button.
	sym := extractSymbolFromAlert(text)
	if strings.Contains(text, "自动下单回执") || strings.Contains(text, "移动挂单成交") {
		if sym != "" {
			rows = append(rows, []map[string]string{
				{"text": "🛑 平仓 " + sym, "callback_data": "/close " + sym},
				{"text": "💼 查看持仓", "callback_data": "/positions"},
			})
		}
		rows = append(rows, []map[string]string{
			{"text": "⏸ 暂停自动下单", "callback_data": "/auto off"},
			{"text": "📊 状态", "callback_data": "/status"},
		})
	} else if strings.Contains(text, "Pin ") || strings.Contains(text, "10m BOLL") || strings.Contains(text, "放量下跌") || strings.Contains(text, "ETH ") {
		rows = append(rows, []map[string]string{
			{"text": "💼 持仓", "callback_data": "/positions"},
			{"text": "📌 挂单", "callback_data": "/limits"},
			{"text": "⏸ 暂停自动", "callback_data": "/auto off"},
		})
	} else if strings.Contains(text, "宏观避险") || strings.Contains(text, "财经日历") {
		rows = append(rows, []map[string]string{
			{"text": "🧹 全部撤单", "callback_data": "/cancellimits"},
			{"text": "⏸ 暂停自动", "callback_data": "/auto off"},
			{"text": "📅 情报", "callback_data": "/intel"},
		})
	}
	if len(rows) == 0 {
		return nil
	}
	return map[string]any{"inline_keyboard": rows}
}

func extractSymbolFromAlert(text string) string {
	for _, line := range strings.Split(text, "\n") {
		if strings.HasPrefix(line, "币种: ") {
			parts := strings.Fields(strings.TrimPrefix(line, "币种: "))
			if len(parts) > 0 && strings.HasSuffix(parts[0], "USDT") {
				return parts[0]
			}
		}
	}
	return ""
}

func (t *TelegramBot) sendToChat(ctx context.Context, chatID int64, text string) error {
	return t.sendToChatWithMarkup(ctx, chatID, text, nil)
}

func (t *TelegramBot) sendToChatWithMarkup(ctx context.Context, chatID int64, text string, markup any) error {
	endpoint := fmt.Sprintf("https://api.telegram.org/bot%s/sendMessage", t.token)
	payload := map[string]any{
		"chat_id":                  chatID,
		"text":                     text,
		"disable_web_page_preview": true,
	}
	if markup != nil {
		payload["reply_markup"] = markup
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

func (t *TelegramBot) answerCallback(ctx context.Context, callbackID, text string) {
	if callbackID == "" {
		return
	}
	endpoint := fmt.Sprintf("https://api.telegram.org/bot%s/answerCallbackQuery", t.token)
	if len(text) > 180 {
		text = text[:180]
	}
	raw, _ := json.Marshal(map[string]any{
		"callback_query_id": callbackID,
		"text":              text,
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(raw))
	if err != nil {
		return
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := t.client.Do(req)
	if err == nil {
		_ = resp.Body.Close()
	}
}

type tgUpdatesResp struct {
	OK     bool `json:"ok"`
	Result []struct {
		UpdateID int64 `json:"update_id"`
		Message  *struct {
			Date int64  `json:"date"`
			Text string `json:"text"`
			Chat struct {
				ID int64 `json:"id"`
			} `json:"chat"`
		} `json:"message"`
		CallbackQuery *struct {
			ID      string `json:"id"`
			Data    string `json:"data"`
			Message *struct {
				Chat struct {
					ID int64 `json:"id"`
				} `json:"chat"`
			} `json:"message"`
		} `json:"callback_query"`
	} `json:"result"`
}

// RunPolling listens for Telegram Bot commands until ctx is canceled.
func (t *TelegramBot) RunPolling(ctx context.Context) {
	if t.token == "" || t.onCommand == nil {
		return
	}
	log.Printf("[Telegram] command polling started")
	startedAt := time.Now()
	if len(t.allowedIDs) == 0 {
		log.Printf("[Telegram] WARNING: allowed_chat_ids and chat_id are both empty; incoming commands will be denied (fail-closed)")
	}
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
			if item.CallbackQuery != nil {
				cb := item.CallbackQuery
				if cb.Message == nil {
					continue
				}
				chatID := cb.Message.Chat.ID
				if len(t.allowedIDs) == 0 || !t.allowedIDs[chatID] {
					t.answerCallback(ctx, cb.ID, "未授权的操作")
					continue
				}
				cmd := strings.TrimSpace(cb.Data)
				if strings.HasPrefix(cmd, "/") {
					reply := t.onCommand(ctx, cmd)
					t.answerCallback(ctx, cb.ID, "已执行: "+cmd)
					if reply != "" {
						if err := t.sendToChat(ctx, chatID, reply); err != nil {
							log.Printf("[Telegram] callback reply error: %v", err)
						}
					}
				}
				continue
			}
			if item.Message == nil {
				continue
			}
			// Skip stale commands queued before bot startup to prevent replaying old /closeall or /mode commands on restart.
			if item.Message.Date > 0 && time.Unix(item.Message.Date, 0).Before(startedAt.Add(-30*time.Second)) {
				continue
			}
			text := strings.TrimSpace(item.Message.Text)
			if !strings.HasPrefix(text, "/") {
				continue
			}
			chatID := item.Message.Chat.ID
			// Fail-closed authorization: deny all commands when allowlist is empty or chatID is not permitted.
			if len(t.allowedIDs) == 0 || !t.allowedIDs[chatID] {
				log.Printf("[Telegram] denied unauthorized chat_id=%d", chatID)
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
