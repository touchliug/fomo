package strategy

import (
	"math"
	"sort"
	"strings"

	"fomo/internal/config"
	"fomo/internal/market"
)

// AutoPoolCandidate summarizes a contract ranked for Daily Watchlist auto-pooling.
type AutoPoolCandidate struct {
	Symbol        string
	Change24hPct  float64
	Amp24hPct     float64
	QuoteVolume   float64
	Score         float64
}

// SelectAutoPool chooses high-volatility active USDT perpetuals to keep in the daily watchlist,
// always preserving manually pinned symbols and respecting exclusions.
func SelectAutoPool(tickers []market.Ticker24h, dw config.DailyWatchlistConfig, excluded []string) ([]string, []string, []string) {
	exclSet := make(map[string]bool, len(excluded))
	for _, s := range excluded {
		exclSet[strings.ToUpper(strings.TrimSpace(s))] = true
	}

	pinnedSet := make(map[string]bool, len(dw.PinnedSymbols))
	selected := make([]string, 0, dw.AutoPoolMaxSize+len(dw.PinnedSymbols))
	seen := make(map[string]bool)
	for _, s := range dw.PinnedSymbols {
		sym := strings.ToUpper(strings.TrimSpace(s))
		if sym == "" || exclSet[sym] || seen[sym] {
			continue
		}
		pinnedSet[sym] = true
		seen[sym] = true
		selected = append(selected, sym)
	}

	var cands []AutoPoolCandidate
	for _, t := range tickers {
		sym := strings.ToUpper(strings.TrimSpace(t.Symbol))
		if sym == "" || !strings.HasSuffix(sym, "USDT") || exclSet[sym] || pinnedSet[sym] {
			continue
		}
		if t.LowPrice <= 0 || t.HighPrice <= 0 {
			continue
		}
		if dw.AutoPoolMinQuoteVol > 0 && t.QuoteVolume < dw.AutoPoolMinQuoteVol {
			continue
		}
		absChg := math.Abs(t.PriceChangePc)
		amp := (t.HighPrice - t.LowPrice) / t.LowPrice * 100.0
		if absChg < dw.AutoPoolMinChangePct && amp < dw.AutoPoolMinAmpPct {
			continue
		}
		// Composite volatility & liquidity score
		volBoost := math.Log10(math.Max(t.QuoteVolume, 1.0))
		score := absChg*0.6 + amp*0.8 + volBoost*2.0
		cands = append(cands, AutoPoolCandidate{
			Symbol:       sym,
			Change24hPct: t.PriceChangePc,
			Amp24hPct:    amp,
			QuoteVolume:  t.QuoteVolume,
			Score:        score,
		})
	}

	sort.Slice(cands, func(i, j int) bool {
		return cands[i].Score > cands[j].Score
	})

	maxTotal := dw.AutoPoolMaxSize
	if maxTotal <= 0 {
		maxTotal = 12
	}
	for _, c := range cands {
		if len(selected) >= maxTotal {
			break
		}
		if !seen[c.Symbol] {
			seen[c.Symbol] = true
			selected = append(selected, c.Symbol)
		}
	}

	oldSet := make(map[string]bool, len(dw.Symbols))
	for _, s := range dw.Symbols {
		oldSet[strings.ToUpper(strings.TrimSpace(s))] = true
	}
	var added, removed []string
	for _, s := range selected {
		if !oldSet[s] {
			added = append(added, s)
		}
	}
	for _, s := range dw.Symbols {
		sym := strings.ToUpper(strings.TrimSpace(s))
		if sym != "" && !seen[sym] {
			removed = append(removed, sym)
		}
	}
	return selected, added, removed
}
