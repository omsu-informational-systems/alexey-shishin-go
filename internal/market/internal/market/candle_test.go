package market_test

import (
	"errors"
	"testing"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/market/internal/market"
)

func validCandleParams() market.CandleParams {
	return market.CandleParams{
		RunID:          "run-1",
		Instrument:     market.Instrument{Ticker: "SBER"},
		SequenceNumber: 1,
		CandleTime:     time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
		Open:           "100.50",
		High:           "101.00",
		Low:            "99.90",
		Close:          "100.80",
		Volume:         1000,
	}
}

func TestNewCandleAcceptsValidParams(t *testing.T) {
	t.Parallel()

	if _, err := market.NewCandle(validCandleParams()); err != nil {
		t.Fatalf("expected valid candle, got %v", err)
	}
}

func TestNewCandleRejectsEachInvalidFieldSeparately(t *testing.T) {
	t.Parallel()

	cases := map[string]func(*market.CandleParams){
		"missing runId":           func(p *market.CandleParams) { p.RunID = "" },
		"missing ticker":          func(p *market.CandleParams) { p.Instrument.Ticker = "" },
		"negative sequenceNumber": func(p *market.CandleParams) { p.SequenceNumber = -1 },
		"missing candleTime":      func(p *market.CandleParams) { p.CandleTime = time.Time{} },
		"missing open":            func(p *market.CandleParams) { p.Open = "" },
		"missing high":            func(p *market.CandleParams) { p.High = "" },
		"missing low":             func(p *market.CandleParams) { p.Low = "" },
		"missing close":           func(p *market.CandleParams) { p.Close = "" },
		"negative volume":         func(p *market.CandleParams) { p.Volume = -1 },
	}

	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			params := validCandleParams()
			mutate(&params)

			_, err := market.NewCandle(params)

			var invalid *market.InvalidCandleError
			if !errors.As(err, &invalid) {
				t.Fatalf("expected *InvalidCandleError for %s, got %v", name, err)
			}

			if len(invalid.Problems) != 1 {
				t.Fatalf("expected exactly one problem for %s, got %v", name, invalid.Problems)
			}
		})
	}
}

func TestNewCandleAcceptsZeroSequenceNumberAndZeroVolume(t *testing.T) {
	t.Parallel()

	params := validCandleParams()
	params.SequenceNumber = 0
	params.Volume = 0

	if _, err := market.NewCandle(params); err != nil {
		t.Fatalf("expected zero sequenceNumber and zero volume to be valid, got %v", err)
	}
}

func TestNewCandleDoesNotRejectNonNumericPrices(t *testing.T) {
	t.Parallel()

	params := validCandleParams()
	params.Close = "abc"

	if _, err := market.NewCandle(params); err != nil {
		t.Fatalf("expected non-numeric price to be accepted by NewCandle, got %v", err)
	}
}

func TestNewCandleDoesNotRejectNonPositivePrices(t *testing.T) {
	t.Parallel()

	params := validCandleParams()
	params.Close = "0"

	if _, err := market.NewCandle(params); err != nil {
		t.Fatalf("expected non-positive price to be accepted by NewCandle, got %v", err)
	}
}

func TestNewCandleDoesNotRejectHighLessThanLow(t *testing.T) {
	t.Parallel()

	params := validCandleParams()
	params.High = "90"
	params.Low = "110"

	if _, err := market.NewCandle(params); err != nil {
		t.Fatalf("expected high<low to be accepted by NewCandle, got %v", err)
	}
}
