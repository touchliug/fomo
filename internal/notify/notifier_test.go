package notify

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"fomo/internal/config"
	"fomo/internal/execution"
	"fomo/internal/market"
)

type slowSender struct {
	delay time.Duration
	mu    sync.Mutex
	msgs  []string
}

func (s *slowSender) Name() string { return "slow" }
func (s *slowSender) Send(_ context.Context, text string) error {
	time.Sleep(s.delay)
	s.mu.Lock()
	s.msgs = append(s.msgs, text)
	s.mu.Unlock()
	return nil
}

func TestMultiNotifierBroadcastIsNonBlocking(t *testing.T) {
	snd := &slowSender{delay: 120 * time.Millisecond}
	mn := NewMultiNotifier(snd)

	start := time.Now()
	mn.Broadcast(context.Background(), "hello")
	elapsed := time.Since(start)
	if elapsed > 40*time.Millisecond {
		t.Fatalf("expected non-blocking Broadcast, took %s", elapsed)
	}

	mn.Close()
	snd.mu.Lock()
	defer snd.mu.Unlock()
	if len(snd.msgs) != 1 || snd.msgs[0] != "hello" {
		t.Fatalf("expected message delivered before Close, got %+v", snd.msgs)
	}
}

func TestCommandRouterValidationAndWatchCallback(t *testing.T) {
	cfgMgr := config.NewManager(config.DefaultConfig(), nil)
	hub := market.NewHub()
	paper, err := execution.NewPaperExecutor(nil, nil)
	if err != nil {
		t.Fatalf("paper: %v", err)
	}
	router := NewCommandRouter(cfgMgr, hub, paper, nil)

	var added []string
	router.SetOnWatchAdded(func(sym string) {
		added = append(added, sym)
	})

	// Reject negative pin order amount
	reply := router.Handle(context.Background(), "/set pin -100 400")
	if !strings.Contains(reply, "参数更新失败") {
		t.Fatalf("expected validation error for negative pin amount, got %q", reply)
	}

	// Reject negative take profit
	reply = router.Handle(context.Background(), "/set tp -5")
	if !strings.Contains(reply, "参数更新失败") {
		t.Fatalf("expected validation error for negative tp, got %q", reply)
	}

	// Watch add triggers hook once for new symbol
	reply = router.Handle(context.Background(), "/watch add sol")
	if !strings.Contains(reply, "SOLUSDT") {
		t.Fatalf("expected SOLUSDT in reply, got %q", reply)
	}
	if len(added) != 1 || added[0] != "SOLUSDT" {
		t.Fatalf("expected onWatchAdded([SOLUSDT]), got %+v", added)
	}

	// Duplicate add should not re-trigger hook
	_ = router.Handle(context.Background(), "/watch add SOLUSDT")
	if len(added) != 1 {
		t.Fatalf("expected hook not called for duplicate symbol, got %+v", added)
	}

	// Resting limit orders must be auto-canceled on /watch del, /auto off, and /mode alert
	_, _ = paper.UpsertLimitOrder(context.Background(), execution.LimitOrder{
		Symbol:       "SOLUSDT",
		Strategy:     "DAILY_LIMIT_TIER2",
		Side:         "SELL",
		PositionSide: "SHORT",
		Price:        200,
		NotionalUSDT: 400,
	}, cfgMgr.Get())
	if len(paper.OpenLimitOrders()) != 1 {
		t.Fatalf("expected 1 resting limit")
	}
	_ = router.Handle(context.Background(), "/watch del SOLUSDT")
	if len(paper.OpenLimitOrders()) != 0 {
		t.Fatalf("expected /watch del to cancel resting DAILY_LIMIT_TIER2 order")
	}

	_, _ = paper.UpsertLimitOrder(context.Background(), execution.LimitOrder{
		Symbol:       "ETHUSDT",
		Strategy:     "ETH_MANUAL_LIMIT",
		Side:         "SELL",
		PositionSide: "SHORT",
		Price:        2500,
		NotionalUSDT: 5000,
	}, cfgMgr.Get())
	_ = router.Handle(context.Background(), "/auto off")
	if len(paper.OpenLimitOrders()) != 0 {
		t.Fatalf("expected /auto off to cancel all resting limit orders")
	}

	// Phase 3 commands: /set toggles, /intel, and inline keyboard generation
	if r := router.Handle(context.Background(), "/set pierce on"); !strings.Contains(r, "已更新") || !cfgMgr.Get().Trading.Pin.Boll10mPierceEnabled {
		t.Fatalf("expected /set pierce on to update config, got %q", r)
	}
	if r := router.Handle(context.Background(), "/set autopool on"); !strings.Contains(r, "已更新") || !cfgMgr.Get().Trading.DailyWatchlist.AutoPoolEnabled {
		t.Fatalf("expected /set autopool on to update config, got %q", r)
	}
	if r := router.Handle(context.Background(), "/set calendar on"); !strings.Contains(r, "已更新") || !cfgMgr.Get().Intel.Calendar.Enabled {
		t.Fatalf("expected /set calendar on to update config, got %q", r)
	}
	if kb := buildInlineKeyboard("✅ [自动下单回执 · paper]\n币种: AGTUSDT | 方向: SELL"); kb == nil {
		t.Fatalf("expected inline keyboard attached for open receipt")
	}
	if title, tmpl := classifyAlertCard("🛡️ [宏观避险窗口开启]"); title == "" || tmpl != "orange" {
		t.Fatalf("unexpected Feishu card classification: %q %q", title, tmpl)
	}
}
