package notify

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"fomo/internal/config"
)

type Sender interface {
	Name() string
	Send(ctx context.Context, text string) error
}

type notifyJob struct {
	ctx  context.Context
	text string
}

type MultiNotifier struct {
	senders   []Sender
	queue     chan notifyJob
	closeOnce sync.Once
	done      chan struct{}
}

func NewMultiNotifier(senders ...Sender) *MultiNotifier {
	m := &MultiNotifier{
		senders: senders,
		queue:   make(chan notifyJob, 256),
		done:    make(chan struct{}),
	}
	go m.worker()
	return m
}

func (m *MultiNotifier) worker() {
	defer close(m.done)
	for job := range m.queue {
		m.deliver(job.ctx, job.text)
	}
}

func (m *MultiNotifier) deliver(ctx context.Context, text string) {
	if ctx == nil {
		ctx = context.Background()
	}
	var wg sync.WaitGroup
	for _, s := range m.senders {
		wg.Add(1)
		go func(snd Sender) {
			defer wg.Done()
			cctx, cancel := context.WithTimeout(ctx, 10*time.Second)
			defer cancel()
			if err := snd.Send(cctx, text); err != nil {
				log.Printf("[Notify %s] send error: %v", snd.Name(), err)
			}
		}(s)
	}
	wg.Wait()
}

// Broadcast enqueues a notification asynchronously so callers (e.g. WebSocket loops) never block on HTTP I/O.
func (m *MultiNotifier) Broadcast(ctx context.Context, text string) {
	if m == nil || len(m.senders) == 0 {
		return
	}
	select {
	case m.queue <- notifyJob{ctx: ctx, text: text}:
	default:
		log.Printf("[Notify] queue full (256), dropping notification to protect market loop")
	}
}

// Close flushes queued notifications and stops the background dispatcher.
func (m *MultiNotifier) Close() {
	if m == nil {
		return
	}
	m.closeOnce.Do(func() {
		close(m.queue)
		<-m.done
	})
}

// ConsoleSender prints notifications to standard log output.
type ConsoleSender struct{}

func (ConsoleSender) Name() string { return "console" }
func (ConsoleSender) Send(_ context.Context, text string) error {
	fmt.Printf("\n================ FOMO 推送 ================\n%s\n==========================================\n", text)
	return nil
}

// FeishuSender sends text or interactive card messages to a Feishu (Lark) custom bot webhook.
type FeishuSender struct {
	webhookURL string
	secret     string
	useCard    bool
	client     *http.Client
}

func NewFeishuSender(cfg config.FeishuConfig) *FeishuSender {
	return &FeishuSender{
		webhookURL: strings.TrimSpace(cfg.WebhookURL),
		secret:     strings.TrimSpace(cfg.Secret),
		useCard:    cfg.UseCard,
		client:     &http.Client{Timeout: 10 * time.Second},
	}
}

func (f *FeishuSender) Name() string { return "feishu" }

func (f *FeishuSender) Send(ctx context.Context, text string) error {
	if f.webhookURL == "" {
		return nil
	}
	var payload map[string]any
	if f.useCard {
		title, tmpl := classifyAlertCard(text)
		payload = map[string]any{
			"msg_type": "interactive",
			"card": map[string]any{
				"config": map[string]any{"wide_screen_mode": true},
				"header": map[string]any{
					"title":    map[string]string{"tag": "plain_text", "content": title},
					"template": tmpl,
				},
				"elements": []map[string]any{
					{
						"tag": "div",
						"text": map[string]string{
							"tag":     "lark_md",
							"content": text,
						},
					},
				},
			},
		}
	} else {
		payload = map[string]any{
			"msg_type": "text",
			"content": map[string]string{
				"text": text,
			},
		}
	}
	if f.secret != "" {
		ts := strconv.FormatInt(time.Now().Unix(), 10)
		stringToSign := ts + "\n" + f.secret
		mac := hmac.New(sha256.New, []byte(stringToSign))
		_, _ = mac.Write(nil)
		payload["timestamp"] = ts
		payload["sign"] = base64.StdEncoding.EncodeToString(mac.Sum(nil))
	}
	return postJSON(ctx, f.client, f.webhookURL, payload)
}

func classifyAlertCard(text string) (title, template string) {
	switch {
	case strings.Contains(text, "熔断") || strings.Contains(text, "裸奔") || strings.Contains(text, "止损缺失") || strings.Contains(text, "🛑"):
		return "FOMO 风控/止损告警", "red"
	case strings.Contains(text, "✅") || strings.Contains(text, "💰") || strings.Contains(text, "🟢"):
		return "FOMO 交易回执", "green"
	case strings.Contains(text, "📅") || strings.Contains(text, "🛡️"):
		return "FOMO 宏观财经日历 L3", "orange"
	case strings.Contains(text, "🐋"):
		return "FOMO BSC 链上异动", "purple"
	case strings.Contains(text, "📈"):
		return "FOMO 策略复盘战报", "blue"
	default:
		return "FOMO 信号雷达", "yellow"
	}
}

// WeComSender sends text or markdown messages to an Enterprise WeChat (WeCom) group bot webhook.
type WeComSender struct {
	webhookURL  string
	useMarkdown bool
	client      *http.Client
}

func NewWeComSender(cfg config.WeComConfig) *WeComSender {
	return &WeComSender{
		webhookURL:  strings.TrimSpace(cfg.WebhookURL),
		useMarkdown: cfg.UseMarkdown,
		client:      &http.Client{Timeout: 10 * time.Second},
	}
}

func (w *WeComSender) Name() string { return "wecom" }

func (w *WeComSender) Send(ctx context.Context, text string) error {
	if w.webhookURL == "" {
		return nil
	}
	var payload map[string]any
	if w.useMarkdown {
		title, _ := classifyAlertCard(text)
		payload = map[string]any{
			"msgtype": "markdown",
			"markdown": map[string]string{
				"content": "**" + title + "**\n" + text,
			},
		}
	} else {
		payload = map[string]any{
			"msgtype": "text",
			"text": map[string]string{
				"content": text,
			},
		}
	}
	return postJSON(ctx, w.client, w.webhookURL, payload)
}

func postJSON(ctx context.Context, client *http.Client, endpoint string, payload any) error {
	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("webhook status %d", resp.StatusCode)
	}
	return nil
}
