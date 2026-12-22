package intel

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"sync"
	"time"

	"fomo/internal/config"
)

var cstLoc = time.FixedZone("CST", 8*3600)

// MacroEvent represents a high-impact USD macroeconomic release (CPI, NFP, FOMC, PCE, etc.).
type MacroEvent struct {
	Title    string    `json:"title"`
	Country  string    `json:"country"`
	Impact   string    `json:"impact"`
	Time     time.Time `json:"time"`
	Forecast string    `json:"forecast,omitempty"`
	Previous string    `json:"previous,omitempty"`
}

// PauseState describes whether macro calendar L3 protection is currently pausing auto-orders.
type PauseState struct {
	Paused bool        `json:"paused"`
	Event  *MacroEvent `json:"event,omitempty"`
	Reason string      `json:"reason,omitempty"`
	Until  time.Time   `json:"until,omitempty"`
}

// CalendarWatcher periodically fetches high-impact USD economic events, pushes pre-event alerts,
// and exposes an auto-order pause window before/after each release.
type CalendarWatcher struct {
	mu       sync.RWMutex
	cfgFn    func() config.CalendarConfig
	onAlert  func(string)
	onPause  func(MacroEvent)
	events   []MacroEvent
	reminded map[string]bool
	pausedID map[string]bool
	lastSync time.Time
	lastErr  string
	client   *http.Client
}

func NewCalendarWatcher(cfgFn func() config.CalendarConfig, onAlert func(string), onPause func(MacroEvent)) *CalendarWatcher {
	proxyURL := ""
	if cfgFn != nil {
		proxyURL = cfgFn().ProxyURL
	}
	transport := &http.Transport{
		Proxy:               http.ProxyFromEnvironment,
		MaxIdleConns:        8,
		IdleConnTimeout:     60 * time.Second,
	}
	if strings.TrimSpace(proxyURL) != "" {
		if u, err := url.Parse(strings.TrimSpace(proxyURL)); err == nil {
			transport.Proxy = http.ProxyURL(u)
		}
	}
	return &CalendarWatcher{
		cfgFn:    cfgFn,
		onAlert:  onAlert,
		onPause:  onPause,
		reminded: make(map[string]bool),
		pausedID: make(map[string]bool),
		client:   &http.Client{Timeout: 15 * time.Second, Transport: transport},
	}
}

func (w *CalendarWatcher) getCfg() config.CalendarConfig {
	if w.cfgFn == nil {
		return config.CalendarConfig{}
	}
	return w.cfgFn()
}

// SetEvents replaces the cached event list (useful for unit tests and manual imports).
func (w *CalendarWatcher) SetEvents(events []MacroEvent) {
	sorted := make([]MacroEvent, len(events))
	copy(sorted, events)
	sort.Slice(sorted, func(i, j int) bool {
		return sorted[i].Time.Before(sorted[j].Time)
	})
	w.mu.Lock()
	w.events = sorted
	w.lastSync = time.Now().UTC()
	w.mu.Unlock()
}

// UpcomingEvents returns up to `limit` future or currently active macro events.
func (w *CalendarWatcher) UpcomingEvents(now time.Time, limit int) []MacroEvent {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	if limit <= 0 {
		limit = 10
	}
	w.mu.RLock()
	defer w.mu.RUnlock()
	var out []MacroEvent
	cutoff := now.Add(-30 * time.Minute)
	for _, ev := range w.events {
		if ev.Time.After(cutoff) {
			out = append(out, ev)
			if len(out) >= limit {
				break
			}
		}
	}
	return out
}

// Status returns a lightweight snapshot for REST/WS APIs.
func (w *CalendarWatcher) Status(now time.Time) map[string]any {
	cfg := w.getCfg()
	ps := w.PauseWindow(now)
	w.mu.RLock()
	lastSync := w.lastSync
	lastErr := w.lastErr
	w.mu.RUnlock()
	return map[string]any{
		"enabled":              cfg.Enabled,
		"pause_before_minutes": cfg.PauseBeforeMinutes,
		"pause_after_minutes":  cfg.PauseAfterMinutes,
		"last_sync":            lastSync,
		"last_error":           lastErr,
		"pause_state":          ps,
		"upcoming":             w.UpcomingEvents(now, 8),
	}
}

// PauseWindow checks if `now` falls inside any enabled L3 macro event pause window.
func (w *CalendarWatcher) PauseWindow(now time.Time) PauseState {
	cfg := w.getCfg()
	if !cfg.Enabled {
		return PauseState{}
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	before := time.Duration(cfg.PauseBeforeMinutes) * time.Minute
	after := time.Duration(cfg.PauseAfterMinutes) * time.Minute
	if before <= 0 && after <= 0 {
		return PauseState{}
	}

	w.mu.RLock()
	defer w.mu.RUnlock()
	for i := range w.events {
		ev := w.events[i]
		start := ev.Time.Add(-before)
		end := ev.Time.Add(after)
		if !now.Before(start) && !now.After(end) {
			evCopy := ev
			return PauseState{
				Paused: true,
				Event:  &evCopy,
				Until:  end,
				Reason: fmt.Sprintf("宏观财经日历 L3 避险 (%s · %s)，暂停至 %s", ev.Title, ev.Time.In(cstLoc).Format("15:04"), end.In(cstLoc).Format("15:04")),
			}
		}
	}
	return PauseState{}
}

// Run polls the economic calendar feed and triggers pre-event reminders + pause-window notifications.
func (w *CalendarWatcher) Run(ctx context.Context) {
	lastFetch := time.Time{}
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()

	w.step(ctx, &lastFetch)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			w.step(ctx, &lastFetch)
		}
	}
}

func (w *CalendarWatcher) step(ctx context.Context, lastFetch *time.Time) {
	cfg := w.getCfg()
	if !cfg.Enabled {
		return
	}
	refresh := time.Duration(cfg.RefreshMinutes) * time.Minute
	if refresh <= 0 {
		refresh = 60 * time.Minute
	}
	if lastFetch.IsZero() || time.Since(*lastFetch) >= refresh {
		if err := w.Refresh(ctx); err != nil {
			log.Printf("[Intel Calendar] refresh warning: %v", err)
			w.mu.Lock()
			w.lastErr = err.Error()
			w.mu.Unlock()
		} else {
			w.mu.Lock()
			w.lastErr = ""
			w.mu.Unlock()
		}
		*lastFetch = time.Now()
	}
	w.EvaluateAlerts(time.Now().UTC())
}

// EvaluateAlerts checks reminders and pause-window entry notifications against `now`.
func (w *CalendarWatcher) EvaluateAlerts(now time.Time) {
	cfg := w.getCfg()
	if !cfg.Enabled {
		return
	}
	remindDur := time.Duration(cfg.RemindMinutesBefore) * time.Minute
	beforeDur := time.Duration(cfg.PauseBeforeMinutes) * time.Minute

	w.mu.Lock()
	var remindList []MacroEvent
	var pauseList []MacroEvent
	for _, ev := range w.events {
		id := ev.Title + "@" + ev.Time.UTC().Format(time.RFC3339)
		if remindDur > 0 && !w.reminded[id] {
			diff := ev.Time.Sub(now)
			if diff > 0 && diff <= remindDur {
				w.reminded[id] = true
				remindList = append(remindList, ev)
			}
		}
		if beforeDur > 0 && !w.pausedID[id] {
			start := ev.Time.Add(-beforeDur)
			end := ev.Time.Add(time.Duration(cfg.PauseAfterMinutes) * time.Minute)
			if !now.Before(start) && !now.After(end) {
				w.pausedID[id] = true
				pauseList = append(pauseList, ev)
			}
		}
	}
	w.mu.Unlock()

	for _, ev := range remindList {
		if w.onAlert != nil {
			mins := int(time.Until(ev.Time).Minutes())
			if mins < 0 {
				mins = 0
			}
			extra := ""
			if ev.Forecast != "" || ev.Previous != "" {
				extra = fmt.Sprintf("\n预期: %s | 前值: %s", orDash(ev.Forecast), orDash(ev.Previous))
			}
			w.onAlert(fmt.Sprintf(
				"📅 [财经日历 L3 提醒]\n事件: %s (%s)\n公布时间: %s (约 %d 分钟后)\n影响级别: %s%s\n避险窗口: 前 %d 分钟 ~ 后 %d 分钟自动暂停下单",
				ev.Title, ev.Country, ev.Time.In(cstLoc).Format("01-02 15:04"), mins, ev.Impact, extra,
				cfg.PauseBeforeMinutes, cfg.PauseAfterMinutes,
			))
		}
	}

	for _, ev := range pauseList {
		if w.onPause != nil {
			w.onPause(ev)
		}
		if w.onAlert != nil {
			end := ev.Time.Add(time.Duration(cfg.PauseAfterMinutes) * time.Minute)
			w.onAlert(fmt.Sprintf(
				"🛡️ [宏观避险窗口开启]\n事件: %s (%s)\n自动暂停自动下单并撤销移动挂单至 %s (CST)",
				ev.Title, ev.Time.In(cstLoc).Format("15:04"), end.In(cstLoc).Format("15:04"),
			))
		}
	}
}

type ffEvent struct {
	Title    string `json:"title"`
	Country  string `json:"country"`
	Date     string `json:"date"`
	Impact   string `json:"impact"`
	Forecast string `json:"forecast"`
	Previous string `json:"previous"`
}

// Refresh fetches and filters the configured economic calendar JSON feed.
func (w *CalendarWatcher) Refresh(ctx context.Context) error {
	cfg := w.getCfg()
	feedURL := strings.TrimSpace(cfg.FeedURL)
	if feedURL == "" {
		return fmt.Errorf("calendar feed_url is empty")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, feedURL, nil)
	if err != nil {
		return err
	}
	req.Header.Set("User-Agent", "fomo-trading-engine/1.0")
	resp, err := w.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("calendar feed HTTP %d", resp.StatusCode)
	}

	var raw []ffEvent
	if err := json.NewDecoder(resp.Body).Decode(&raw); err != nil {
		return fmt.Errorf("decode calendar feed: %w", err)
	}

	events := FilterFFEvents(raw, cfg.MinImpact, cfg.Keywords)
	w.SetEvents(events)
	log.Printf("[Intel Calendar] synced %d matching USD macro event(s)", len(events))
	return nil
}

// FilterFFEvents filters ForexFactory-format calendar rows to USD high-impact events matching keywords.
func FilterFFEvents(raw []ffEvent, minImpact string, keywords []string) []MacroEvent {
	targetRank := impactRank(minImpact)
	var out []MacroEvent
	for _, r := range raw {
		if !strings.EqualFold(r.Country, "USD") {
			continue
		}
		if impactRank(r.Impact) < targetRank {
			continue
		}
		if len(keywords) > 0 {
			upper := strings.ToUpper(r.Title)
			matched := false
			for _, kw := range keywords {
				if kw != "" && strings.Contains(upper, strings.ToUpper(kw)) {
					matched = true
					break
				}
			}
			if !matched {
				continue
			}
		}
		t, err := parseEventTime(r.Date)
		if err != nil {
			continue
		}
		out = append(out, MacroEvent{
			Title:    strings.TrimSpace(r.Title),
			Country:  strings.ToUpper(strings.TrimSpace(r.Country)),
			Impact:   strings.TrimSpace(r.Impact),
			Time:     t.UTC(),
			Forecast: strings.TrimSpace(r.Forecast),
			Previous: strings.TrimSpace(r.Previous),
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Time.Before(out[j].Time) })
	return out
}

func impactRank(s string) int {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "high", "l3":
		return 3
	case "medium", "l2":
		return 2
	case "low", "l1":
		return 1
	default:
		return 0
	}
}

func parseEventTime(s string) (time.Time, error) {
	s = strings.TrimSpace(s)
	layouts := []string{
		time.RFC3339,
		"2006-01-02T15:04:05-0700",
		"2006-01-02T15:04:05",
		"01-02-2006 3:04pm",
	}
	for _, layout := range layouts {
		if t, err := time.Parse(layout, s); err == nil {
			return t, nil
		}
	}
	return time.Time{}, fmt.Errorf("unrecognized date %q", s)
}

func orDash(s string) string {
	if s == "" {
		return "-"
	}
	return s
}
