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

	cases := map[string]struct {
		volume int64
		want   market.OHLC
	}{
		"positive volume": {10, market.OHLC{High: 110, Low: 90, Close: 100, Volume: 10}},
		"zero volume":     {0, market.OHLC{High: 110, Low: 90, Close: 100, Volume: 0}},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			ohlc, err := candleFor("100", "110", "90", "100", tc.volume).Prices()
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			if ohlc != tc.want {
				t.Fatalf("expected %+v, got %+v", tc.want, ohlc)
			}
		})
	}
}

func TestPricesRejectsInvalidCandle(t *testing.T) {
	t.Parallel()

	cases := map[string]market.Candle{
		"unparsable close": candleFor("100", "110", "90", "abc", 10),
		"zero close":       candleFor("100", "110", "90", "0", 10),
		"negative close":   candleFor("100", "110", "90", "-5", 10),
		"NaN close":        candleFor("100", "110", "90", "NaN", 10),
		"infinite close":   candleFor("100", "110", "90", "+Inf", 10),
		"high below low":   candleFor("100", "90", "110", "100", 10),
		"negative volume":  candleFor("100", "110", "90", "100", -1),
	}

	for name, candle := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			if _, err := candle.Prices(); err == nil {
				t.Fatalf("expected an error for %s", name)
			}
		})
	}
}
