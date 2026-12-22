package binance

import (
	"fmt"
	"math"
	"strconv"
	"strings"

	"fomo/internal/market"
)

// DecimalPlaces computes the required fractional digits for a step/tick size (e.g. 0.001 -> 3, 1 -> 0).
func DecimalPlaces(step float64) int {
	if step <= 0 || step >= 1 {
		return 0
	}
	s := strconv.FormatFloat(step, 'f', -1, 64)
	if idx := strings.IndexByte(s, '.'); idx >= 0 {
		frac := strings.TrimRight(s[idx+1:], "0")
		return len(frac)
	}
	return 0
}

// FormatPrice rounds price to the nearest TickSize and returns both numeric and Binance-formatted string.
func FormatPrice(price float64, f market.SymbolFilter) (float64, string, error) {
	if price <= 0 {
		return 0, "", fmt.Errorf("invalid price %.8f", price)
	}
	if f.TickSize <= 0 {
		return price, strconv.FormatFloat(price, 'f', 6, 64), nil
	}
	prec := DecimalPlaces(f.TickSize)
	rounded := math.Round(price/f.TickSize) * f.TickSize
	if rounded <= 0 {
		return 0, "", fmt.Errorf("price %.8f rounded to 0 with tickSize %.8f", price, f.TickSize)
	}
	str := strconv.FormatFloat(rounded, 'f', prec, 64)
	val, _ := strconv.ParseFloat(str, 64)
	return val, str, nil
}

// FormatQuantity floors quantity to StepSize, enforces MinQty and MinNotional, and formats cleanly.
func FormatQuantity(notionalUSDT, price float64, f market.SymbolFilter) (float64, string, error) {
	if price <= 0 || notionalUSDT <= 0 {
		return 0, "", fmt.Errorf("invalid notional=%.4f or price=%.8f", notionalUSDT, price)
	}
	rawQty := notionalUSDT / price
	return FormatRawQuantity(rawQty, price, f)
}

// FormatRawQuantity floors an explicit base quantity to StepSize and validates MinQty / MinNotional.
func FormatRawQuantity(rawQty, price float64, f market.SymbolFilter) (float64, string, error) {
	if rawQty <= 0 || price <= 0 {
		return 0, "", fmt.Errorf("invalid qty=%.8f or price=%.8f", rawQty, price)
	}
	qty := rawQty
	prec := 4
	if f.StepSize > 0 {
		prec = DecimalPlaces(f.StepSize)
		// Add tiny epsilon before floor to avoid IEEE-754 underflow like 10.0/0.1 -> 99.99999999999999
		qty = math.Floor(rawQty/f.StepSize+1e-9) * f.StepSize
	}
	str := strconv.FormatFloat(qty, 'f', prec, 64)
	val, _ := strconv.ParseFloat(str, 64)
	if val <= 0 {
		return 0, "", fmt.Errorf("quantity floored to 0 (raw=%.6f stepSize=%.6f)", rawQty, f.StepSize)
	}
	if f.MinQty > 0 && val < f.MinQty {
		return 0, "", fmt.Errorf("quantity %.6f < minQty %.6f", val, f.MinQty)
	}
	if f.MinNotional > 0 && val*price < f.MinNotional {
		return 0, "", fmt.Errorf("notional %.2f < minNotional %.2f", val*price, f.MinNotional)
	}
	return val, str, nil
}
