package vwap_test

import (
	"reflect"
	"testing"

	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/market/market"
	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/processing/strategy/vwap"
)

func TestReversionDegradedStaleDateDoesNotChangeMemo(t *testing.T) {
	t.Parallel()

	r := vwap.NewTestReversionForTest(t, vwap.ParamsForTest())
	r.Advance(vwap.BuildCandleForTest("run-1", "SBER", 1, vwap.MinuteForTest(0), "2026-12-02", string(market.SessionPhaseMainSession), 100, 1, false))
	before := vwap.MemoOfForTest(t, r, "run-1", "SBER")

	d := r.Advance(vwap.BuildCandleForTest("run-1", "SBER", 2, vwap.MinuteForTest(1), "2026-12-01", string(market.SessionPhaseMainSession), 100, 1, false))

	if d.Metadata()["rule"] != vwap.RuleDegradedStaleDateForTest {
		t.Fatalf("expected rule %s, got %v", vwap.RuleDegradedStaleDateForTest, d.Metadata()["rule"])
	}

	after := vwap.MemoOfForTest(t, r, "run-1", "SBER")
	if !reflect.DeepEqual(before, after) {
		t.Fatalf("expected memo to stay unchanged after DEGRADED_STALE_DATE, before=%+v after=%+v", before, after)
	}
}

func TestReversionDegradedOrderDoesNotChangeMemo(t *testing.T) {
	t.Parallel()

	r := vwap.NewTestReversionForTest(t, vwap.ParamsForTest())
	r.Advance(vwap.BuildCandleForTest("run-1", "SBER", 1, vwap.MinuteForTest(5), "2026-12-01", string(market.SessionPhaseMainSession), 100, 1, false))
	before := vwap.MemoOfForTest(t, r, "run-1", "SBER")

	d := r.Advance(vwap.BuildCandleForTest("run-1", "SBER", 2, vwap.MinuteForTest(2), "2026-12-01", string(market.SessionPhaseMainSession), 100, 1, false))

	if d.Metadata()["rule"] != vwap.RuleDegradedOrderForTest {
		t.Fatalf("expected rule %s, got %v", vwap.RuleDegradedOrderForTest, d.Metadata()["rule"])
	}

	after := vwap.MemoOfForTest(t, r, "run-1", "SBER")
	if !reflect.DeepEqual(before, after) {
		t.Fatalf("expected memo to stay unchanged after DEGRADED_ORDER, before=%+v after=%+v", before, after)
	}
}

func TestReversionDegradedInputDoesNotMutateSeries(t *testing.T) {
	t.Parallel()

	r := vwap.NewTestReversionForTest(t, vwap.ParamsForTest())
	r.Advance(vwap.BuildCandleForTest("run-1", "SBER", 1, vwap.MinuteForTest(0), "2026-12-01", string(market.SessionPhaseMainSession), 100, 1, false))
	before := vwap.MemoOfForTest(t, r, "run-1", "SBER")

	c := vwap.BuildCandleWithCloseForTest("run-1", "SBER", 2, vwap.MinuteForTest(1), "2026-12-01", string(market.SessionPhaseMainSession), 100, 1, false, "not-a-number")
	d := r.Advance(c)

	if d.Metadata()["rule"] != vwap.RuleDegradedInputForTest {
		t.Fatalf("expected rule %s, got %v", vwap.RuleDegradedInputForTest, d.Metadata()["rule"])
	}

	after := vwap.MemoOfForTest(t, r, "run-1", "SBER")
	if !reflect.DeepEqual(before, after) {
		t.Fatalf("expected memo to stay unchanged after DEGRADED_INPUT, before=%+v after=%+v", before, after)
	}
}

func TestReversionShouldIngestFalseStillCommitsMemoWithoutDoubleIngest(t *testing.T) {
	t.Parallel()

	r := vwap.NewTestReversionForTest(t, vwap.ParamsForTest())
	r.Advance(vwap.BuildCandleForTest("run-1", "SBER", 1, vwap.MinuteForTest(0), "2026-12-01", string(market.SessionPhaseMainSession), 100, 1, false))
	c := vwap.BuildCandleForTest("run-1", "SBER", 2, vwap.MinuteForTest(1), "2026-12-01", string(market.SessionPhaseMainSession), 60, 1, false)
	r.Observe(c)

	d := r.Advance(c)

	m := vwap.MemoOfForTest(t, r, "run-1", "SBER")
	if !m.Has || !m.CandleTime.Equal(c.CandleTime()) {
		t.Fatalf("expected a memo for the evaluated candle, got %+v", m)
	}

	if !reflect.DeepEqual(m.Decision, d) {
		t.Fatalf("expected the memoized decision to match the returned decision")
	}

	if d.Metadata()["windowSize"] != 2 {
		t.Fatalf("expected windowSize 2 (no double ingest on shouldIngest=false), got %v", d.Metadata()["windowSize"])
	}
}

func TestReversionEveryRuleStageLeavesAMemo(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name  string
		build func(t *testing.T) (r *vwap.Reversion, rule string)
	}{
		{
			name: "warmup",
			build: func(t *testing.T) (*vwap.Reversion, string) {
				t.Helper()

				r := vwap.NewTestReversionForTest(t, vwap.ParamsForTest())
				r.Advance(vwap.BuildCandleForTest("run-w", "SBER", 1, vwap.MinuteForTest(0), "2026-12-01", string(market.SessionPhaseMainSession), 100, 1, false))

				return r, vwap.RuleWarmupForTest
			},
		},
		{
			name: "noSignal",
			build: func(t *testing.T) (*vwap.Reversion, string) {
				t.Helper()

				r := vwap.NewTestReversionForTest(t, vwap.ParamsForTest())
				r.Advance(vwap.BuildCandleForTest("run-n", "SBER", 1, vwap.MinuteForTest(0), "2026-12-01", string(market.SessionPhaseMainSession), 100, 1, false))
				r.Advance(vwap.BuildCandleForTest("run-n", "SBER", 2, vwap.MinuteForTest(1), "2026-12-01", string(market.SessionPhaseMainSession), 100, 1, false))

				return r, vwap.RuleNoSignalForTest
			},
		},
		{
			name: "entryBuy",
			build: func(t *testing.T) (*vwap.Reversion, string) {
				t.Helper()

				r := vwap.NewTestReversionForTest(t, vwap.ParamsForTest())
				r.Advance(vwap.BuildCandleForTest("run-e", "SBER", 1, vwap.MinuteForTest(0), "2026-12-01", string(market.SessionPhaseMainSession), 100, 1, false))
				r.Advance(vwap.BuildCandleForTest("run-e", "SBER", 2, vwap.MinuteForTest(1), "2026-12-01", string(market.SessionPhaseMainSession), 60, 1, false))

				return r, vwap.RuleEntryBuyForTest
			},
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()

			r, rule := c.build(t)

			runID := r.AnySeriesRunIDForTest()

			m := vwap.MemoOfForTest(t, r, runID, "SBER")
			if !m.Has {
				t.Fatalf("expected the %s stage to leave a memo", rule)
			}

			if m.Decision.Metadata()["rule"] != rule {
				t.Fatalf("expected rule %s, got %v", rule, m.Decision.Metadata()["rule"])
			}
		})
	}
}
