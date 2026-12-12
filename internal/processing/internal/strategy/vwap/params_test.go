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

func TestParamsValidateRejectsEachBrokenRule(t *testing.T) {
	t.Parallel()

	cases := map[string]func(*vwap.Params){
		"window below 2":                 func(p *vwap.Params) { p.Window = 1 },
		"min candles below 2":            func(p *vwap.Params) { p.MinCandles = 1 },
		"min candles above window":       func(p *vwap.Params) { p.MinCandles = p.Window + 1 },
		"non-positive entry deviation":   func(p *vwap.Params) { p.EntryDeviation = 0 },
		"negative exit deviation":        func(p *vwap.Params) { p.ExitDeviation = -0.001 },
		"exit deviation not below entry": func(p *vwap.Params) { p.ExitDeviation = p.EntryDeviation },
		"entry lots below 1":             func(p *vwap.Params) { p.EntryLots = 0 },
	}

	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			params := validParams()
			mutate(&params)

			if err := params.Validate(); err == nil {
				t.Fatalf("expected an error for %s", name)
			}
		})
	}
}
