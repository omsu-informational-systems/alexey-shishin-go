package market_test

import (
	"testing"

	"github.com/omsu-informational-systems/alexey-shishin/internal/market/internal/market"
)

func TestPriceRawReturnsOriginalString(t *testing.T) {
	t.Parallel()

	cases := []string{"100.50", "abc", "", "-5", "NaN"}
	for _, raw := range cases {
		if got := market.NewPrice(raw).Raw(); got != raw {
			t.Fatalf("expected Raw() to return %q, got %q", raw, got)
		}
	}
}
