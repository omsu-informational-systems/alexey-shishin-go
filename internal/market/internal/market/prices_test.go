package market_test

import (
	"testing"

	"github.com/omsu-informational-systems/alexey-shishin/internal/market/internal/market"
)

func candleFor(open, high, low, closePrice string, volume int64) market.Candle {
	return market.NewUnvalidatedCandleForTest(open, high, low, closePrice, volume)
}

func TestPricesComputesOHLC(t *testing.T) {
	t.Parallel()

	ohlc, err := candleFor("100", "110", "90", "100", 10).Prices()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if ohlc.High != 110 || ohlc.Low != 90 || ohlc.Close != 100 {
		t.Fatalf("unexpected OHLC: %+v", ohlc)
	}

	if ohlc.Volume != 10 {
		t.Fatalf("expected volume 10, got %v", ohlc.Volume)
	}
}

func TestPricesIgnoresNonNumericOpen(t *testing.T) {
	t.Parallel()

	ohlc, err := candleFor("abc", "110", "90", "100", 10).Prices()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if ohlc.High != 110 || ohlc.Low != 90 || ohlc.Close != 100 {
		t.Fatalf("unexpected OHLC: %+v", ohlc)
	}
}

func TestPricesIgnoresZeroOpen(t *testing.T) {
	t.Parallel()

	ohlc, err := candleFor("0", "110", "90", "100", 10).Prices()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if ohlc.High != 110 || ohlc.Low != 90 || ohlc.Close != 100 {
		t.Fatalf("unexpected OHLC: %+v", ohlc)
	}
}

func TestPricesRejectsUnparsableStrings(t *testing.T) {
	t.Parallel()

	_, err := candleFor("100", "110", "90", "abc", 10).Prices()
	if err == nil {
		t.Fatalf("expected an error for an unparsable price")
	}
}

func TestPricesRejectsZeroPrice(t *testing.T) {
	t.Parallel()

	_, err := candleFor("100", "110", "90", "0", 10).Prices()
	if err == nil {
		t.Fatalf("expected an error for a zero price")
	}
}

func TestPricesRejectsNegativePrice(t *testing.T) {
	t.Parallel()

	_, err := candleFor("100", "110", "90", "-5", 10).Prices()
	if err == nil {
		t.Fatalf("expected an error for a negative price")
	}
}

func TestPricesRejectsNaN(t *testing.T) {
	t.Parallel()

	_, err := candleFor("100", "110", "90", "NaN", 10).Prices()
	if err == nil {
		t.Fatalf("expected an error for NaN")
	}
}

func TestPricesRejectsInf(t *testing.T) {
	t.Parallel()

	_, err := candleFor("100", "110", "90", "+Inf", 10).Prices()
	if err == nil {
		t.Fatalf("expected an error for Inf")
	}
}

func TestPricesRejectsHighLessThanLow(t *testing.T) {
	t.Parallel()

	_, err := candleFor("100", "90", "110", "100", 10).Prices()
	if err == nil {
		t.Fatalf("expected an error when high < low")
	}
}

func TestPricesRejectsNegativeVolume(t *testing.T) {
	t.Parallel()

	_, err := candleFor("100", "110", "90", "100", -1).Prices()
	if err == nil {
		t.Fatalf("expected an error for negative volume")
	}
}

func TestPricesAllowsZeroVolume(t *testing.T) {
	t.Parallel()

	ohlc, err := candleFor("100", "110", "90", "100", 0).Prices()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if ohlc.Volume != 0 {
		t.Fatalf("expected volume 0, got %v", ohlc.Volume)
	}
}
