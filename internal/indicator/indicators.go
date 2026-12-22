package indicator

import (
	"math"
	"sort"
	"sync"

	"fomo/internal/market"
)

// SMA computes the simple moving average of the last `period` candle closes.
func SMA(candles []market.Candle, period int) (float64, bool) {
	return SMAAt(candles, len(candles)-1, period)
}

// SMAAt computes SMA ending at index `endIdx` (inclusive).
func SMAAt(candles []market.Candle, endIdx, period int) (float64, bool) {
	if period <= 0 || endIdx < period-1 || endIdx >= len(candles) {
		return 0, false
	}
	sum := 0.0
	for i := endIdx - period + 1; i <= endIdx; i++ {
		sum += candles[i].Close
	}
	return sum / float64(period), true
}

// Bollinger computes Bollinger Bands (middle, upper, lower) using population standard deviation.
func Bollinger(candles []market.Candle, period int, mult float64) (mid, upper, lower float64, ok bool) {
	return BollingerAt(candles, len(candles)-1, period, mult)
}

// BollingerAt computes Bollinger Bands ending at `endIdx` (inclusive).
func BollingerAt(candles []market.Candle, endIdx, period int, mult float64) (mid, upper, lower float64, ok bool) {
	mid, ok = SMAAt(candles, endIdx, period)
	if !ok {
		return 0, 0, 0, false
	}
	var sumSq float64
	for i := endIdx - period + 1; i <= endIdx; i++ {
		diff := candles[i].Close - mid
		sumSq += diff * diff
	}
	std := math.Sqrt(sumSq / float64(period))
	upper = mid + mult*std
	lower = mid - mult*std
	return mid, upper, lower, true
}

// Pin1KUpAmp calculates single 1m upward spike amplitude: (High - Open) / Open * 100.
func Pin1KUpAmp(cur market.Candle) float64 {
	if cur.Open <= 0 || cur.High <= cur.Open {
		return 0
	}
	return (cur.High - cur.Open) / cur.Open * 100.0
}

// Pin1KDownAmp calculates single 1m downward spike amplitude: (Open - Low) / Open * 100.
func Pin1KDownAmp(cur market.Candle) float64 {
	if cur.Open <= 0 || cur.Low <= 0 || cur.Low >= cur.Open {
		return 0
	}
	return (cur.Open - cur.Low) / cur.Open * 100.0
}

// Pin2KUpAmp calculates 2-bar composite upward spike amplitude: (max(prev.High, cur.High) - prev.Open) / prev.Open * 100.
func Pin2KUpAmp(prev, cur market.Candle) float64 {
	if prev.Open <= 0 {
		return 0
	}
	high := math.Max(prev.High, cur.High)
	if high <= prev.Open {
		return 0
	}
	return (high - prev.Open) / prev.Open * 100.0
}

// Pin2KDownAmp calculates 2-bar composite downward spike amplitude: (prev.Open - min(prev.Low, cur.Low)) / prev.Open * 100.
func Pin2KDownAmp(prev, cur market.Candle) float64 {
	if prev.Open <= 0 || prev.Low <= 0 || cur.Low <= 0 {
		return 0
	}
	low := math.Min(prev.Low, cur.Low)
	if low >= prev.Open {
		return 0
	}
	return (prev.Open - low) / prev.Open * 100.0
}

// Cur1mBodyPct returns the current 1m absolute close-open body percentage.
func Cur1mBodyPct(cur market.Candle) float64 {
	if cur.Open <= 0 {
		return 0
	}
	return math.Abs(cur.Close-cur.Open) / cur.Open * 100.0
}

// Cur1mExcursionPct returns the single-bar directional excursion amplitude:
// (High - Open) / Open * 100 for upward spikes (isShort=true),
// (Open - Low) / Open * 100 for downward spikes (isShort=false).
// Matches screenshot verification: AGTUSDT 3.63% and DRIFTUSDT 4.93%.
func Cur1mExcursionPct(cur market.Candle, isShort bool) float64 {
	if isShort {
		return Pin1KUpAmp(cur)
	}
	return Pin1KDownAmp(cur)
}

// PinTipPositionUp returns (price - cur.Open) / (cur.High - cur.Open), clamped to [0, 1].
// Matches screenshot verification: near 1.0 means price is pinned at the peak; dropping below 0.75 shows rejection.
func PinTipPositionUp(cur market.Candle, price float64) float64 {
	denom := cur.High - cur.Open
	if denom <= 0 {
		return 0
	}
	v := (price - cur.Open) / denom
	if v < 0 {
		return 0
	}
	if v > 1 {
		return 1
	}
	return v
}

// PinTipPositionDown returns (cur.Open - price) / (cur.Open - cur.Low), clamped to [0, 1].
func PinTipPositionDown(cur market.Candle, price float64) float64 {
	denom := cur.Open - cur.Low
	if denom <= 0 {
		return 0
	}
	v := (cur.Open - price) / denom
	if v < 0 {
		return 0
	}
	if v > 1 {
		return 1
	}
	return v
}

// VolumeCenterPct calculates where the bar's VWAP sits inside [Low, High] as a percentage (0-100%).
func VolumeCenterPct(cur market.Candle) float64 {
	span := cur.High - cur.Low
	if span <= 0 {
		return 50.0
	}
	vwap := cur.VWAP()
	pct := (vwap - cur.Low) / span * 100.0
	if pct < 0 {
		return 0
	}
	if pct > 100 {
		return 100
	}
	return pct
}

// BodyToBollWidthQ calculates Q = |cur.Close - cur.Open| / (Upper - Lower) using 1m BOLL(20, 2) on closed 1m bars.
func BodyToBollWidthQ(cur market.Candle, closed1m []market.Candle) (float64, bool) {
	if len(closed1m) < 20 {
		return 0, false
	}
	_, upper, lower, ok := Bollinger(closed1m, 20, 2.0)
	if !ok {
		return 0, false
	}
	width := upper - lower
	if width <= 0 {
		return 0, false
	}
	body := math.Abs(cur.Close - cur.Open)
	return body / width, true
}

// FindLatest10mCrossBase finds the most recent closed 10m bar where MA14 crossed above BOLL mid (MA20)
// (golden cross for upward reference) or below (death cross for downward reference).
func FindLatest10mCrossBase(closed10m []market.Candle, golden bool) (float64, bool) {
	if len(closed10m) < 22 {
		return 0, false
	}
	for i := len(closed10m) - 1; i >= 20; i-- {
		m14Cur, ok1 := SMAAt(closed10m, i, 14)
		m20Cur, ok2 := SMAAt(closed10m, i, 20)
		m14Prev, ok3 := SMAAt(closed10m, i-1, 14)
		m20Prev, ok4 := SMAAt(closed10m, i-1, 20)
		if !(ok1 && ok2 && ok3 && ok4) {
			continue
		}
		if golden && m14Prev <= m20Prev && m14Cur > m20Cur {
			return m20Cur, true
		}
		if !golden && m14Prev >= m20Prev && m14Cur < m20Cur {
			return m20Cur, true
		}
	}
	return 0, false
}

// LevelCluster represents a clustered historical support or resistance zone on 30m candles.
type LevelCluster struct {
	Price         float64 `json:"price"`
	Confirmations int     `json:"confirmations"`
}

// ClusterSupportResistance identifies historical 30m pivot highs (resistance) and pivot lows (support),
// merges nearby levels within `clusterPct`%, and counts historical touches as confirmations.
func ClusterSupportResistance(closed30m []market.Candle, pivotSpan int, clusterPct float64) (supports []LevelCluster, resistances []LevelCluster) {
	n := len(closed30m)
	if pivotSpan <= 0 {
		pivotSpan = 2
	}
	if clusterPct <= 0 {
		clusterPct = 0.4
	}
	if n < pivotSpan*2+1 {
		return nil, nil
	}

	var rawHighs []float64
	var rawLows []float64
	for i := pivotSpan; i < n-pivotSpan; i++ {
		hi := closed30m[i].High
		lo := closed30m[i].Low
		isHigh := true
		isLow := true
		for j := i - pivotSpan; j <= i+pivotSpan; j++ {
			if j == i {
				continue
			}
			if closed30m[j].High > hi {
				isHigh = false
			}
			if closed30m[j].Low < lo {
				isLow = false
			}
		}
		if isHigh && hi > 0 {
			rawHighs = append(rawHighs, hi)
		}
		if isLow && lo > 0 {
			rawLows = append(rawLows, lo)
		}
	}

	tol := clusterPct / 100.0
	minSep := pivotSpan + 1
	resistances = mergeAndCount(rawHighs, closed30m, tol, minSep, true)
	supports = mergeAndCount(rawLows, closed30m, tol, minSep, false)
	return supports, resistances
}

func mergeAndCount(pivots []float64, candles []market.Candle, tol float64, minSep int, isResistance bool) []LevelCluster {
	if len(pivots) == 0 {
		return nil
	}
	if minSep < 1 {
		minSep = 1
	}
	sort.Float64s(pivots)

	type group struct {
		sum   float64
		count int
	}
	var groups []group
	for _, p := range pivots {
		if len(groups) == 0 {
			groups = append(groups, group{sum: p, count: 1})
			continue
		}
		last := &groups[len(groups)-1]
		mean := last.sum / float64(last.count)
		if math.Abs(p-mean)/mean <= tol {
			last.sum += p
			last.count++
		} else {
			groups = append(groups, group{sum: p, count: 1})
		}
	}

	out := make([]LevelCluster, 0, len(groups))
	for _, g := range groups {
		lvl := g.sum / float64(g.count)
		// Count distinct swing touches separated by at least `minSep` candles so flat sideways
		// ranges don't inflate confirmation counts to 50+.
		touches := 0
		lastTouchIdx := -minSep - 1
		for i, c := range candles {
			hit := false
			if isResistance {
				hit = c.High >= lvl*(1-tol) && c.High <= lvl*(1+tol)
			} else {
				hit = c.Low >= lvl*(1-tol) && c.Low <= lvl*(1+tol)
			}
			if hit && i-lastTouchIdx >= minSep {
				touches++
				lastTouchIdx = i
			}
		}
		if touches < g.count {
			touches = g.count
		}
		out = append(out, LevelCluster{
			Price:         lvl,
			Confirmations: touches,
		})
	}
	return out
}

// NearestBelow returns the highest level strictly below `price`.
func NearestBelow(price float64, levels []LevelCluster) (LevelCluster, bool) {
	var best LevelCluster
	found := false
	for _, l := range levels {
		if l.Price < price && (!found || l.Price > best.Price) {
			best = l
			found = true
		}
	}
	return best, found
}

// NearestAbove returns the lowest level strictly above `price`.
func NearestAbove(price float64, levels []LevelCluster) (LevelCluster, bool) {
	var best LevelCluster
	found := false
	for _, l := range levels {
		if l.Price > price && (!found || l.Price < best.Price) {
			best = l
			found = true
		}
	}
	return best, found
}

type srCacheEntry struct {
	version     uint64
	pivotSpan   int
	clusterPct  float64
	supports    []LevelCluster
	resistances []LevelCluster
}

// SRCache memoizes 30m support/resistance clusters per symbol until Closed30mVersion or parameters change.
type SRCache struct {
	mu      sync.RWMutex
	entries map[string]srCacheEntry
}

func NewSRCache() *SRCache {
	return &SRCache{entries: make(map[string]srCacheEntry)}
}

func (c *SRCache) GetOrCompute(symbol string, version uint64, closed30m []market.Candle, pivotSpan int, clusterPct float64) ([]LevelCluster, []LevelCluster) {
	if c == nil || version == 0 || symbol == "" {
		return ClusterSupportResistance(closed30m, pivotSpan, clusterPct)
	}
	c.mu.RLock()
	if ent, ok := c.entries[symbol]; ok && ent.version == version && ent.pivotSpan == pivotSpan && ent.clusterPct == clusterPct {
		c.mu.RUnlock()
		return ent.supports, ent.resistances
	}
	c.mu.RUnlock()

	supports, resistances := ClusterSupportResistance(closed30m, pivotSpan, clusterPct)
	c.mu.Lock()
	c.entries[symbol] = srCacheEntry{
		version:     version,
		pivotSpan:   pivotSpan,
		clusterPct:  clusterPct,
		supports:    supports,
		resistances: resistances,
	}
	c.mu.Unlock()
	return supports, resistances
}
