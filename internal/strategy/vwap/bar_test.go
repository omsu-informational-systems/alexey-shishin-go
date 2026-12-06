package vwap

import (
	"testing"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/events"
)

func candleFor(open, high, low, close string, volume int64) events.CandleClosedPayload {
	return events.CandleClosedPayload{
		Open:       open,
		High:       high,
		Low:        low,
		Close:      close,
		Volume:     volume,
		CandleTime: time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC),
	}
}

func TestParseBarComputesTypicalPrice(t *testing.T) {
	b, err := parseBar(candleFor("100", "110", "90", "100", 10))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	want := (110.0 + 90.0 + 100.0) / 3.0
	if b.typicalPrice != want {
		t.Fatalf("expected typical price %v, got %v", want, b.typicalPrice)
	}
	if b.close != 100 {
		t.Fatalf("expected close 100, got %v", b.close)
	}
	if b.volume != 10 {
		t.Fatalf("expected volume 10, got %v", b.volume)
	}
}

func TestParseBarRejectsUnparsableStrings(t *testing.T) {
	_, err := parseBar(candleFor("100", "110", "90", "abc", 10))
	if err == nil {
		t.Fatalf("expected an error for an unparsable price")
	}
}

func TestParseBarRejectsZeroPrice(t *testing.T) {
	_, err := parseBar(candleFor("100", "110", "90", "0", 10))
	if err == nil {
		t.Fatalf("expected an error for a zero price")
	}
}

func TestParseBarRejectsNegativePrice(t *testing.T) {
	_, err := parseBar(candleFor("100", "110", "90", "-5", 10))
	if err == nil {
		t.Fatalf("expected an error for a negative price")
	}
}

func TestParseBarRejectsNaN(t *testing.T) {
	_, err := parseBar(candleFor("100", "110", "90", "NaN", 10))
	if err == nil {
		t.Fatalf("expected an error for NaN")
	}
}

func TestParseBarRejectsInf(t *testing.T) {
	_, err := parseBar(candleFor("100", "110", "90", "+Inf", 10))
	if err == nil {
		t.Fatalf("expected an error for Inf")
	}
}

func TestParseBarRejectsHighLessThanLow(t *testing.T) {
	_, err := parseBar(candleFor("100", "90", "110", "100", 10))
	if err == nil {
		t.Fatalf("expected an error when high < low")
	}
}

func TestParseBarRejectsNegativeVolume(t *testing.T) {
	_, err := parseBar(candleFor("100", "110", "90", "100", -1))
	if err == nil {
		t.Fatalf("expected an error for negative volume")
	}
}

func TestParseBarAllowsZeroVolume(t *testing.T) {
	b, err := parseBar(candleFor("100", "110", "90", "100", 0))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if b.volume != 0 {
		t.Fatalf("expected volume 0, got %v", b.volume)
	}
}
