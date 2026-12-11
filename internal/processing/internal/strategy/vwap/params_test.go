package vwap_test

import (
	"testing"

	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/strategy/vwap"
)

func validParams() vwap.Params {
	return vwap.Params{
		Window:         30,
		MinCandles:     10,
		EntryDeviation: 0.002,
		ExitDeviation:  0.0005,
		EntryLots:      1,
		AllowShort:     true,
	}
}

func TestParamsValidateAcceptsDefaults(t *testing.T) {
	t.Parallel()

	if err := validParams().Validate(); err != nil {
		t.Fatalf("expected valid defaults, got %v", err)
	}
}

func TestParamsValidateRejectsWindowBelow2(t *testing.T) {
	t.Parallel()

	p := validParams()

	p.Window = 1
	if err := p.Validate(); err == nil {
		t.Fatalf("expected an error for Window < 2")
	}
}

func TestParamsValidateRejectsMinCandlesBelow2(t *testing.T) {
	t.Parallel()

	p := validParams()

	p.MinCandles = 1
	if err := p.Validate(); err == nil {
		t.Fatalf("expected an error for MinCandles < 2")
	}
}

func TestParamsValidateRejectsMinCandlesAboveWindow(t *testing.T) {
	t.Parallel()

	p := validParams()

	p.MinCandles = p.Window + 1
	if err := p.Validate(); err == nil {
		t.Fatalf("expected an error for MinCandles > Window")
	}
}

func TestParamsValidateRejectsNonPositiveEntryDeviation(t *testing.T) {
	t.Parallel()

	p := validParams()

	p.EntryDeviation = 0
	if err := p.Validate(); err == nil {
		t.Fatalf("expected an error for EntryDeviation <= 0")
	}
}

func TestParamsValidateRejectsNegativeExitDeviation(t *testing.T) {
	t.Parallel()

	p := validParams()

	p.ExitDeviation = -0.001
	if err := p.Validate(); err == nil {
		t.Fatalf("expected an error for negative ExitDeviation")
	}
}

func TestParamsValidateRejectsExitDeviationGreaterOrEqualEntry(t *testing.T) {
	t.Parallel()

	p := validParams()

	p.ExitDeviation = p.EntryDeviation
	if err := p.Validate(); err == nil {
		t.Fatalf("expected an error for ExitDeviation >= EntryDeviation")
	}
}

func TestParamsValidateRejectsEntryLotsBelow1(t *testing.T) {
	t.Parallel()

	p := validParams()

	p.EntryLots = 0
	if err := p.Validate(); err == nil {
		t.Fatalf("expected an error for EntryLots < 1")
	}
}
