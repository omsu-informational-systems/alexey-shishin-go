package vwap_test

import (
	"encoding/json"
	"math"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/market"
	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/strategy"
	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/strategy/vwap"
)

func metadataOf(t *testing.T, d strategy.Decision) map[string]any {
	t.Helper()

	if d.Metadata() == nil {
		t.Fatalf("expected non-nil metadata")
	}

	return d.Metadata()
}

type bar struct {
	phase  market.SessionPhase
	price  float64
	day    int
	volume int64
}

func mainBar(price float64) bar {
	return bar{phase: market.SessionPhaseMainSession, price: price, volume: 1}
}

func (b bar) in(phase market.SessionPhase) bar {
	b.phase = phase

	return b
}

func (b bar) nextDay() bar {
	b.day = 1

	return b
}

func (b bar) withVolume(volume int64) bar {
	b.volume = volume

	return b
}

func lastDecision(t *testing.T, params vwap.Params, bars []bar) strategy.Decision {
	t.Helper()

	r := vwap.NewTestReversionForTest(t, params)

	var decision strategy.Decision

	for i, b := range bars {
		candleTime := vwap.MinuteForTest(i).AddDate(0, 0, b.day)
		tradingDate := vwap.MinuteForTest(0).AddDate(0, 0, b.day).Format(time.DateOnly)
		decision = r.Advance(vwap.BuildCandleForTest("run-1", "SBER", int64(i+1), candleTime, tradingDate, string(b.phase), b.price, b.volume, false))
	}

	return decision
}

func expectClose(quantity int, confidence float64) func(*testing.T, strategy.Decision) {
	return func(t *testing.T, d strategy.Decision) {
		t.Helper()

		m := metadataOf(t, d)
		if m[strategy.MetadataKeyPositionEffect] != strategy.PositionEffectClose || m[strategy.MetadataKeyTargetPosition] != 0 {
			t.Fatalf("expected CLOSE/0, got %v/%v", m[strategy.MetadataKeyPositionEffect], m[strategy.MetadataKeyTargetPosition])
		}

		if d.SuggestedQuantity() != quantity {
			t.Fatalf("expected quantity %d, got %d", quantity, d.SuggestedQuantity())
		}

		if confidence > 0 && d.Confidence() != confidence {
			t.Fatalf("expected confidence %v, got %v", confidence, d.Confidence())
		}
	}
}

func TestReversionDecidesByRule(t *testing.T) {
	t.Parallel()

	const (
		flatten = market.SessionPhaseFlatten
		outside = market.SessionPhaseOutsideMainSession
		warmup  = market.SessionPhaseMainSessionWarmup
	)

	cases := []struct {
		name   string
		params func(*vwap.Params)
		bars   []bar
		signal strategy.Signal
		rule   string
		check  func(*testing.T, strategy.Decision)
	}{
		{
			name: "buy at exact entry threshold", bars: []bar{mainBar(100), mainBar(60)}, signal: strategy.SignalBuy,
			check: func(t *testing.T, d strategy.Decision) {
				t.Helper()

				if d.SuggestedQuantity() != 1 || math.Abs(d.Confidence()-0.5) > 1e-9 {
					t.Fatalf("expected BUY 1 lot with confidence 0.5, got %d/%v", d.SuggestedQuantity(), d.Confidence())
				}
			},
		},
		{name: "hold just inside entry threshold", bars: []bar{mainBar(100), mainBar(61)}, signal: strategy.SignalHold, rule: vwap.RuleNoSignalForTest},
		{
			name: "sell above entry threshold", bars: []bar{mainBar(100), mainBar(200)}, signal: strategy.SignalSell,
			check: func(t *testing.T, d strategy.Decision) {
				t.Helper()

				if d.SuggestedQuantity() != 1 {
					t.Fatalf("expected quantity 1, got %d", d.SuggestedQuantity())
				}
			},
		},
		{
			name: "short disabled", params: func(p *vwap.Params) { p.AllowShort = false },
			bars: []bar{mainBar(100), mainBar(200)}, signal: strategy.SignalHold, rule: vwap.RuleShortDisabledForTest,
		},
		{name: "neutral band", bars: []bar{mainBar(100), mainBar(100)}, signal: strategy.SignalHold},
		{name: "entry blocked in FLATTEN", bars: []bar{mainBar(100), mainBar(60).in(flatten)}, signal: strategy.SignalHold},
		{
			name: "entry blocked outside main session", bars: []bar{mainBar(100), mainBar(60).in(outside)},
			signal: strategy.SignalHold, rule: vwap.RuleEntryBlockedPhaseForTest,
		},
		{name: "entry blocked with empty phase", bars: []bar{mainBar(100), mainBar(60).in("")}, signal: strategy.SignalHold},
		{name: "entry blocked with unknown phase", bars: []bar{mainBar(100), mainBar(60).in("SOME_FUTURE_PHASE")}, signal: strategy.SignalHold},
		{name: "entry allowed in MAIN_SESSION_WARMUP", bars: []bar{mainBar(100).in(warmup), mainBar(60).in(warmup)}, signal: strategy.SignalBuy},
		{
			name: "zero window volume", bars: []bar{mainBar(100).withVolume(0), mainBar(100).withVolume(0)},
			signal: strategy.SignalHold, rule: vwap.RuleZeroVolumeForTest,
		},
		{
			name: "long closes on reversion", bars: []bar{mainBar(100), mainBar(60), mainBar(70)},
			signal: strategy.SignalSell, rule: vwap.RuleExitReversionForTest, check: expectClose(1, 0),
		},
		{
			name: "short closes on reversion", bars: []bar{mainBar(100), mainBar(200), mainBar(150)},
			signal: strategy.SignalBuy, rule: vwap.RuleExitReversionForTest,
		},
		{
			name: "position held until reverted", bars: []bar{mainBar(100), mainBar(60), mainBar(40)},
			signal: strategy.SignalHold, rule: vwap.RuleHoldPositionForTest,
		},
		{name: "no pyramiding on a repeated signal", bars: []bar{mainBar(100), mainBar(60), mainBar(10)}, signal: strategy.SignalHold},
		{
			name: "long closes in FLATTEN", bars: []bar{mainBar(100), mainBar(60), mainBar(40).in(flatten)},
			signal: strategy.SignalSell, rule: vwap.RuleExitFlattenForTest, check: expectClose(1, 1),
		},
		{
			name: "short closes in FLATTEN", bars: []bar{mainBar(100), mainBar(200), mainBar(250).in(flatten)},
			signal: strategy.SignalBuy, rule: vwap.RuleExitFlattenForTest,
		},
		{
			name: "long closes outside main session", bars: []bar{mainBar(100), mainBar(60), mainBar(40).in(outside)},
			signal: strategy.SignalSell, rule: vwap.RuleExitOutsideSessionForTest,
		},
		{
			name: "FLATTEN without a position", bars: []bar{mainBar(100).in(flatten)}, signal: strategy.SignalHold,
			check: func(t *testing.T, d strategy.Decision) {
				t.Helper()

				if _, has := metadataOf(t, d)[strategy.MetadataKeyPositionEffect]; has {
					t.Fatalf("expected no positionEffect without a position, got %v", d.Metadata())
				}
			},
		},
		{
			name: "carried-over long closes on a new trading date", bars: []bar{mainBar(100), mainBar(60), mainBar(60).nextDay()},
			signal: strategy.SignalSell, rule: vwap.RuleExitDateRolloverForTest,
		},
		{
			name: "carried-over short closes on a new trading date", bars: []bar{mainBar(100), mainBar(200), mainBar(200).nextDay()},
			signal: strategy.SignalBuy, rule: vwap.RuleExitDateRolloverForTest,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			params := vwap.ParamsForTest()
			if tc.params != nil {
				tc.params(&params)
			}

			d := lastDecision(t, params, tc.bars)
			if d.Signal() != tc.signal {
				t.Fatalf("expected signal %s, got %+v", tc.signal, d)
			}

			if tc.rule != "" && metadataOf(t, d)["rule"] != tc.rule {
				t.Fatalf("expected rule %s, got %v", tc.rule, d.Metadata()["rule"])
			}

			if tc.check != nil {
				tc.check(t, d)
			}
		})
	}
}

func TestReversionWarmupBeforeMinCandles(t *testing.T) {
	t.Parallel()

	r := vwap.NewTestReversionForTest(t, vwap.Params{Window: 5, MinCandles: 3, EntryDeviation: 0.25, ExitDeviation: 0.125, EntryLots: 1, AllowShort: true})

	d := r.Advance(vwap.BuildCandleForTest("run-1", "SBER", 1, vwap.MinuteForTest(0), "2026-12-01", string(market.SessionPhaseMainSession), 100, 1, false))
	if d.Signal() != strategy.SignalHold || d.Confidence() != 0 || d.SuggestedQuantity() != 0 {
		t.Fatalf("expected warmup HOLD/0/0, got %+v", d)
	}

	m := metadataOf(t, d)
	if warmup, _ := m["warmup"].(bool); !warmup {
		t.Fatalf("expected warmup=true, got %v", m["warmup"])
	}

	if !strings.Contains(d.Reason(), "1") || !strings.Contains(d.Reason(), "3") {
		t.Fatalf("expected reason to mention progress numbers, got %q", d.Reason())
	}
}

func TestReversionWarmupEndsAtMinCandles(t *testing.T) {
	t.Parallel()

	r := vwap.NewTestReversionForTest(t, vwap.Params{Window: 5, MinCandles: 3, EntryDeviation: 0.25, ExitDeviation: 0.125, EntryLots: 1, AllowShort: true})
	r.Advance(vwap.BuildCandleForTest("run-1", "SBER", 1, vwap.MinuteForTest(0), "2026-12-01", string(market.SessionPhaseMainSession), 100, 1, false))
	r.Advance(vwap.BuildCandleForTest("run-1", "SBER", 2, vwap.MinuteForTest(1), "2026-12-01", string(market.SessionPhaseMainSession), 100, 1, false))
	d := r.Advance(vwap.BuildCandleForTest("run-1", "SBER", 3, vwap.MinuteForTest(2), "2026-12-01", string(market.SessionPhaseMainSession), 100, 1, false))

	m := metadataOf(t, d)
	if warmup, _ := m["warmup"].(bool); warmup {
		t.Fatalf("expected warmup=false on the Mth candle, got %v", m["warmup"])
	}
}

func TestReversionIsWarmupFlagForcesHold(t *testing.T) {
	t.Parallel()

	r := vwap.NewTestReversionForTest(t, vwap.ParamsForTest())
	r.Advance(vwap.BuildCandleForTest("run-1", "SBER", 1, vwap.MinuteForTest(0), "2026-12-01", string(market.SessionPhaseMainSession), 100, 1, false))

	d := r.Advance(vwap.BuildCandleForTest("run-1", "SBER", 2, vwap.MinuteForTest(1), "2026-12-01", string(market.SessionPhaseMainSession), 60, 1, true))
	if d.Signal() != strategy.SignalHold {
		t.Fatalf("expected isWarmup=true to force HOLD even past MinCandles, got %+v", d)
	}

	m := metadataOf(t, d)
	if warmup, _ := m["warmup"].(bool); !warmup {
		t.Fatalf("expected warmup=true for isWarmup candle with a full window, got %v", m["warmup"])
	}
}

func TestReversionDegradedInputOnUnparsablePrice(t *testing.T) {
	t.Parallel()

	r := vwap.NewTestReversionForTest(t, vwap.ParamsForTest())
	c := vwap.BuildCandleWithCloseForTest("run-1", "SBER", 1, vwap.MinuteForTest(0), "2026-12-01", string(market.SessionPhaseMainSession), 100, 1, false, "not-a-number")

	d := r.Advance(c)
	if d.Signal() != strategy.SignalHold || d.DataQuality() != strategy.DataQualityDegraded {
		t.Fatalf("expected DEGRADED HOLD for unparsable input, got %+v", d)
	}

	if d.Metadata()["rule"] != vwap.RuleDegradedInputForTest {
		t.Fatalf("expected rule %s, got %v", vwap.RuleDegradedInputForTest, d.Metadata()["rule"])
	}
}

func TestReversionDegradedStaleDate(t *testing.T) {
	t.Parallel()

	r := vwap.NewTestReversionForTest(t, vwap.ParamsForTest())
	r.Advance(vwap.BuildCandleForTest("run-1", "SBER", 1, vwap.MinuteForTest(0), "2026-12-02", string(market.SessionPhaseMainSession), 100, 1, false))

	d := r.Advance(vwap.BuildCandleForTest("run-1", "SBER", 2, vwap.MinuteForTest(1), "2026-12-01", string(market.SessionPhaseMainSession), 100, 1, false))
	if d.Signal() != strategy.SignalHold || d.DataQuality() != strategy.DataQualityDegraded {
		t.Fatalf("expected DEGRADED HOLD for a stale trading date, got %+v", d)
	}

	if d.Metadata()["rule"] != vwap.RuleDegradedStaleDateForTest {
		t.Fatalf("expected rule %s, got %v", vwap.RuleDegradedStaleDateForTest, d.Metadata()["rule"])
	}
}

func TestReversionDegradedOrderOnCandleTimeBeforeLast(t *testing.T) {
	t.Parallel()

	r := vwap.NewTestReversionForTest(t, vwap.ParamsForTest())
	r.Advance(vwap.BuildCandleForTest("run-1", "SBER", 1, vwap.MinuteForTest(5), "2026-12-01", string(market.SessionPhaseMainSession), 100, 1, false))

	d := r.Advance(vwap.BuildCandleForTest("run-1", "SBER", 2, vwap.MinuteForTest(2), "2026-12-01", string(market.SessionPhaseMainSession), 100, 1, false))
	if d.Signal() != strategy.SignalHold || d.DataQuality() != strategy.DataQualityDegraded {
		t.Fatalf("expected DEGRADED HOLD for out-of-order candleTime, got %+v", d)
	}

	if d.Metadata()["rule"] != vwap.RuleDegradedOrderForTest {
		t.Fatalf("expected rule %s, got %v", vwap.RuleDegradedOrderForTest, d.Metadata()["rule"])
	}
}

func TestReversionRepeatedLastCandleReturnsMemoizedDecision(t *testing.T) {
	t.Parallel()

	r := vwap.NewTestReversionForTest(t, vwap.ParamsForTest())
	r.Advance(vwap.BuildCandleForTest("run-1", "SBER", 1, vwap.MinuteForTest(0), "2026-12-01", string(market.SessionPhaseMainSession), 100, 1, false))
	c := vwap.BuildCandleForTest("run-1", "SBER", 2, vwap.MinuteForTest(1), "2026-12-01", string(market.SessionPhaseMainSession), 60, 1, false)
	d1 := r.Advance(c)

	d2 := r.Advance(c)
	if !reflect.DeepEqual(d1, d2) {
		t.Fatalf("expected identical memoized decision on redelivery, got %+v and %+v", d1, d2)
	}
}

func TestReversionDuplicateCandleTimeAfterObserveEvaluatesWithoutMemo(t *testing.T) {
	t.Parallel()

	r := vwap.NewTestReversionForTest(t, vwap.ParamsForTest())
	r.Advance(vwap.BuildCandleForTest("run-1", "SBER", 1, vwap.MinuteForTest(0), "2026-12-01", string(market.SessionPhaseMainSession), 100, 1, false))
	c := vwap.BuildCandleForTest("run-1", "SBER", 2, vwap.MinuteForTest(1), "2026-12-01", string(market.SessionPhaseMainSession), 60, 1, false)
	r.Observe(c)

	d := r.Advance(c)
	if d.Signal() != strategy.SignalBuy {
		t.Fatalf("expected the deferred decision to be computed from the observed window, got %+v", d)
	}

	if d.Metadata()["windowSize"] != 2 {
		t.Fatalf("expected windowSize 2 (no double ingest), got %v", d.Metadata()["windowSize"])
	}
}

func TestReversionTwoTickersSameRunIDIndependent(t *testing.T) {
	t.Parallel()

	r := vwap.NewTestReversionForTest(t, vwap.ParamsForTest())
	r.Advance(vwap.BuildCandleForTest("run-1", "SBER", 1, vwap.MinuteForTest(0), "2026-12-01", string(market.SessionPhaseMainSession), 100, 1, false))
	r.Advance(vwap.BuildCandleForTest("run-1", "GAZP", 1, vwap.MinuteForTest(0), "2026-12-01", string(market.SessionPhaseMainSession), 500, 1, false))
	sber := r.Advance(vwap.BuildCandleForTest("run-1", "SBER", 2, vwap.MinuteForTest(1), "2026-12-01", string(market.SessionPhaseMainSession), 60, 1, false))
	gazp := r.Advance(vwap.BuildCandleForTest("run-1", "GAZP", 2, vwap.MinuteForTest(1), "2026-12-01", string(market.SessionPhaseMainSession), 500, 1, false))

	if sber.Signal() != strategy.SignalBuy {
		t.Fatalf("expected SBER to enter BUY independently, got %+v", sber)
	}

	if gazp.Signal() != strategy.SignalHold {
		t.Fatalf("expected GAZP window unaffected by SBER, got %+v", gazp)
	}
}

func TestReversionTwoRunIDsSameTickerIndependent(t *testing.T) {
	t.Parallel()

	r := vwap.NewTestReversionForTest(t, vwap.ParamsForTest())
	r.Advance(vwap.BuildCandleForTest("run-1", "SBER", 1, vwap.MinuteForTest(0), "2026-12-01", string(market.SessionPhaseMainSession), 100, 1, false))
	r.Advance(vwap.BuildCandleForTest("run-2", "SBER", 1, vwap.MinuteForTest(0), "2026-12-01", string(market.SessionPhaseMainSession), 500, 1, false))
	run1 := r.Advance(vwap.BuildCandleForTest("run-1", "SBER", 2, vwap.MinuteForTest(1), "2026-12-01", string(market.SessionPhaseMainSession), 60, 1, false))
	run2 := r.Advance(vwap.BuildCandleForTest("run-2", "SBER", 2, vwap.MinuteForTest(1), "2026-12-01", string(market.SessionPhaseMainSession), 500, 1, false))

	if run1.Signal() != strategy.SignalBuy {
		t.Fatalf("expected run-1 to enter BUY independently, got %+v", run1)
	}

	if run2.Signal() != strategy.SignalHold {
		t.Fatalf("expected run-2 window unaffected by run-1, got %+v", run2)
	}
}

func TestReversionSameSequenceNumberDifferentTickersNotTreatedAsDuplicate(t *testing.T) {
	t.Parallel()

	r := vwap.NewTestReversionForTest(t, vwap.ParamsForTest())
	r.Advance(vwap.BuildCandleForTest("run-1", "SBER", 7, vwap.MinuteForTest(0), "2026-12-01", string(market.SessionPhaseMainSession), 100, 1, false))
	sber := r.Advance(vwap.BuildCandleForTest("run-1", "SBER", 7, vwap.MinuteForTest(1), "2026-12-01", string(market.SessionPhaseMainSession), 60, 1, false))
	gazp := r.Advance(vwap.BuildCandleForTest("run-1", "GAZP", 7, vwap.MinuteForTest(0), "2026-12-01", string(market.SessionPhaseMainSession), 500, 1, false))

	if sber.Signal() != strategy.SignalBuy {
		t.Fatalf("expected sequenceNumber reuse across tickers not to degrade SBER, got %+v", sber)
	}

	if gazp.DataQuality() != strategy.DataQualityOK {
		t.Fatalf("expected sequenceNumber reuse across tickers not to degrade GAZP, got %+v", gazp)
	}
}

func candleSequence() []market.Candle {
	return []market.Candle{
		vwap.BuildCandleForTest("run-1", "SBER", 1, vwap.MinuteForTest(0), "2026-12-01", string(market.SessionPhaseMainSession), 100, 1, false),
		vwap.BuildCandleForTest("run-1", "SBER", 2, vwap.MinuteForTest(1), "2026-12-01", string(market.SessionPhaseMainSession), 60, 1, false),
		vwap.BuildCandleForTest("run-1", "SBER", 3, vwap.MinuteForTest(2), "2026-12-01", string(market.SessionPhaseMainSession), 70, 1, false),
		vwap.BuildCandleForTest("run-1", "SBER", 4, vwap.MinuteForTest(3), "2026-12-01", string(market.SessionPhaseFlatten), 70, 1, false),
	}
}

func TestReversionReproducibilityAcrossInstances(t *testing.T) {
	t.Parallel()

	r1 := vwap.NewTestReversionForTest(t, vwap.ParamsForTest())
	r2 := vwap.NewTestReversionForTest(t, vwap.ParamsForTest())

	var d1, d2 []strategy.Decision
	for _, c := range candleSequence() {
		d1 = append(d1, r1.Advance(c))
	}

	for _, c := range candleSequence() {
		d2 = append(d2, r2.Advance(c))
	}

	if !reflect.DeepEqual(d1, d2) {
		t.Fatalf("expected identical decisions across independent instances on the same sequence")
	}
}

func TestReversionConfidenceAlwaysInZeroOneRange(t *testing.T) {
	t.Parallel()

	r := vwap.NewTestReversionForTest(t, vwap.ParamsForTest())
	r.Advance(vwap.BuildCandleForTest("run-1", "SBER", 1, vwap.MinuteForTest(0), "2026-12-01", string(market.SessionPhaseMainSession), 100, 1, false))

	prices := []float64{1, 10, 50, 60, 61, 99, 100, 101, 150, 200, 1000, 1e6}
	for i, p := range prices {
		d := r.Advance(vwap.BuildCandleForTest("run-1", "SBER", int64(i+2), vwap.MinuteForTest(i+1), "2026-12-01", string(market.SessionPhaseMainSession), p, 1, false))
		if math.IsNaN(d.Confidence()) || math.IsInf(d.Confidence(), 0) {
			t.Fatalf("expected finite confidence for price %v, got %v", p, d.Confidence())
		}

		if d.Confidence() < 0 || d.Confidence() > 1 {
			t.Fatalf("expected confidence in [0,1] for price %v, got %v", p, d.Confidence())
		}
	}
}

func TestReversionCloseJSONShapeHasPositionEffectAndIntegerTargetPosition(t *testing.T) {
	t.Parallel()

	r := vwap.NewTestReversionForTest(t, vwap.ParamsForTest())
	r.Advance(vwap.BuildCandleForTest("run-1", "SBER", 1, vwap.MinuteForTest(0), "2026-12-01", string(market.SessionPhaseMainSession), 100, 1, false))
	r.Advance(vwap.BuildCandleForTest("run-1", "SBER", 2, vwap.MinuteForTest(1), "2026-12-01", string(market.SessionPhaseMainSession), 60, 1, false))
	d := r.Advance(vwap.BuildCandleForTest("run-1", "SBER", 3, vwap.MinuteForTest(2), "2026-12-01", string(market.SessionPhaseFlatten), 40, 1, false))

	raw, err := json.Marshal(d.Metadata())
	if err != nil {
		t.Fatalf("unexpected marshal error: %v", err)
	}

	if !strings.Contains(string(raw), `"positionEffect":"CLOSE"`) {
		t.Fatalf("expected positionEffect CLOSE in JSON, got %s", raw)
	}

	if !strings.Contains(string(raw), `"targetPosition":0`) {
		t.Fatalf("expected targetPosition 0 as a JSON number, got %s", raw)
	}
}

func TestReversionNonCloseDecisionHasNoPositionEffectKeys(t *testing.T) {
	t.Parallel()

	r := vwap.NewTestReversionForTest(t, vwap.ParamsForTest())

	d := r.Advance(vwap.BuildCandleForTest("run-1", "SBER", 1, vwap.MinuteForTest(0), "2026-12-01", string(market.SessionPhaseMainSession), 100, 1, false))
	if _, has := d.Metadata()[strategy.MetadataKeyPositionEffect]; has {
		t.Fatalf("expected no positionEffect key on a non-CLOSE decision, got %v", d.Metadata())
	}

	if _, has := d.Metadata()[strategy.MetadataKeyTargetPosition]; has {
		t.Fatalf("expected no targetPosition key on a non-CLOSE decision, got %v", d.Metadata())
	}
}

func TestReversionObserveUpdatesWindowWithoutPositionOrMemo(t *testing.T) {
	t.Parallel()

	r := vwap.NewTestReversionForTest(t, vwap.ParamsForTest())
	r.Observe(vwap.BuildCandleForTest("run-1", "SBER", 1, vwap.MinuteForTest(0), "2026-12-01", string(market.SessionPhaseMainSession), 100, 1, false))
	r.Observe(vwap.BuildCandleForTest("run-1", "SBER", 2, vwap.MinuteForTest(1), "2026-12-01", string(market.SessionPhaseMainSession), 60, 1, false))

	d := r.Advance(vwap.BuildCandleForTest("run-1", "SBER", 3, vwap.MinuteForTest(2), "2026-12-01", string(market.SessionPhaseMainSession), 70, 1, false))
	if d.Metadata()["windowSize"] != 2 {
		t.Fatalf("expected Observe to have grown the window to 2 before this Decide, got %v", d.Metadata()["windowSize"])
	}

	if d.Metadata()["position"] != 0 {
		t.Fatalf("expected Observe not to open a position, got %v", d.Metadata()["position"])
	}
}

func TestReversionObserveIgnoresStaleTradingDate(t *testing.T) {
	t.Parallel()

	r := vwap.NewTestReversionForTest(t, vwap.ParamsForTest())
	r.Advance(vwap.BuildCandleForTest("run-1", "SBER", 1, vwap.MinuteForTest(0), "2026-12-02", string(market.SessionPhaseMainSession), 100, 1, false))
	r.Observe(vwap.BuildCandleForTest("run-1", "SBER", 2, vwap.MinuteForTest(1), "2026-12-01", string(market.SessionPhaseMainSession), 999, 1, false))

	d := r.Advance(vwap.BuildCandleForTest("run-1", "SBER", 3, vwap.MinuteForTest(2), "2026-12-02", string(market.SessionPhaseMainSession), 60, 1, false))
	if d.Metadata()["windowSize"] != 2 {
		t.Fatalf("expected the stale Observe candle to be ignored, got windowSize %v", d.Metadata()["windowSize"])
	}
}

func TestReversionObserveIgnoresOlderOrEqualCandleTime(t *testing.T) {
	t.Parallel()

	r := vwap.NewTestReversionForTest(t, vwap.ParamsForTest())
	r.Observe(vwap.BuildCandleForTest("run-1", "SBER", 1, vwap.MinuteForTest(5), "2026-12-01", string(market.SessionPhaseMainSession), 100, 1, false))
	r.Observe(vwap.BuildCandleForTest("run-1", "SBER", 2, vwap.MinuteForTest(5), "2026-12-01", string(market.SessionPhaseMainSession), 999, 1, false))
	r.Observe(vwap.BuildCandleForTest("run-1", "SBER", 3, vwap.MinuteForTest(2), "2026-12-01", string(market.SessionPhaseMainSession), 999, 1, false))

	d := r.Advance(vwap.BuildCandleForTest("run-1", "SBER", 4, vwap.MinuteForTest(6), "2026-12-01", string(market.SessionPhaseMainSession), 60, 1, false))
	if d.Metadata()["windowSize"] != 2 {
		t.Fatalf("expected equal/older Observe candleTime to be ignored, got windowSize %v", d.Metadata()["windowSize"])
	}
}

func TestReversionExitReversionZeroExitThresholdNoNaN(t *testing.T) {
	t.Parallel()

	p := vwap.ParamsForTest()
	p.ExitDeviation = 0
	r := vwap.NewTestReversionForTest(t, p)
	r.Advance(vwap.BuildCandleForTest("run-1", "SBER", 1, vwap.MinuteForTest(0), "2026-12-01", string(market.SessionPhaseMainSession), 135, 1, false))

	entry := r.Advance(vwap.BuildCandleForTest("run-1", "SBER", 2, vwap.MinuteForTest(1), "2026-12-01", string(market.SessionPhaseMainSession), 81, 1, false))
	if entry.Signal() != strategy.SignalBuy {
		t.Fatalf("setup failed: expected BUY entry, got %+v", entry)
	}

	d := r.Advance(vwap.BuildCandleForTest("run-1", "SBER", 3, vwap.MinuteForTest(2), "2026-12-01", string(market.SessionPhaseMainSession), 81, 1, false))
	if d.Signal() != strategy.SignalSell {
		t.Fatalf("expected SELL to close long with ExitDeviation=0, got %+v", d)
	}

	if d.DataQuality() != strategy.DataQualityOK {
		t.Fatalf("expected non-DEGRADED close with ExitDeviation=0, got %+v", d)
	}

	if math.IsNaN(d.Confidence()) || math.IsInf(d.Confidence(), 0) {
		t.Fatalf("expected finite confidence with ExitDeviation=0, got %v", d.Confidence())
	}

	if d.Confidence() <= 0 || d.Confidence() > 1 {
		t.Fatalf("expected confidence in (0,1] with ExitDeviation=0, got %v", d.Confidence())
	}
}

func TestReversionExitReversionConfidenceAtAndBeyondBoundary(t *testing.T) {
	t.Parallel()

	r := vwap.NewTestReversionForTest(t, vwap.ParamsForTest())
	r.Advance(vwap.BuildCandleForTest("run-1", "SBER", 1, vwap.MinuteForTest(0), "2026-12-01", string(market.SessionPhaseMainSession), 135, 1, false))

	entry := r.Advance(vwap.BuildCandleForTest("run-1", "SBER", 2, vwap.MinuteForTest(1), "2026-12-01", string(market.SessionPhaseMainSession), 81, 1, false))
	if entry.Signal() != strategy.SignalBuy {
		t.Fatalf("setup failed: expected BUY entry, got %+v", entry)
	}

	d := r.Advance(vwap.BuildCandleForTest("run-1", "SBER", 3, vwap.MinuteForTest(2), "2026-12-01", string(market.SessionPhaseMainSession), 63, 1, false))
	if d.Signal() != strategy.SignalSell {
		t.Fatalf("expected SELL to close exactly at exit boundary, got %+v", d)
	}

	if math.IsNaN(d.Confidence()) {
		t.Fatalf("expected no NaN confidence at exit boundary")
	}

	if math.Abs(d.Confidence()-0.5) > 1e-9 {
		t.Fatalf("expected confidence 1-X/E=0.5 at exit boundary, got %v", d.Confidence())
	}

	r2 := vwap.NewTestReversionForTest(t, vwap.ParamsForTest())
	r2.Advance(vwap.BuildCandleForTest("run-1", "SBER", 1, vwap.MinuteForTest(0), "2026-12-01", string(market.SessionPhaseMainSession), 135, 1, false))

	entry2 := r2.Advance(vwap.BuildCandleForTest("run-1", "SBER", 2, vwap.MinuteForTest(1), "2026-12-01", string(market.SessionPhaseMainSession), 81, 1, false))
	if entry2.Signal() != strategy.SignalBuy {
		t.Fatalf("setup failed: expected BUY entry, got %+v", entry2)
	}

	d2 := r2.Advance(vwap.BuildCandleForTest("run-1", "SBER", 3, vwap.MinuteForTest(2), "2026-12-01", string(market.SessionPhaseMainSession), 200, 1, false))
	if d2.Signal() != strategy.SignalSell {
		t.Fatalf("expected SELL to close well beyond the exit boundary, got %+v", d2)
	}

	if math.IsNaN(d2.Confidence()) {
		t.Fatalf("expected no NaN confidence beyond exit boundary")
	}

	if d2.Confidence() != 1 {
		t.Fatalf("expected confidence to grow to 1 well beyond exit boundary, got %v", d2.Confidence())
	}
}

func TestReversionCarryOverLongClosedAfterObserveOnNewDate(t *testing.T) {
	t.Parallel()

	r := vwap.NewTestReversionForTest(t, vwap.ParamsForTest())
	r.Advance(vwap.BuildCandleForTest("run-1", "SBER", 1, vwap.MinuteForTest(0), "2026-12-01", string(market.SessionPhaseMainSession), 135, 1, false))

	entry := r.Advance(vwap.BuildCandleForTest("run-1", "SBER", 2, vwap.MinuteForTest(1), "2026-12-01", string(market.SessionPhaseMainSession), 81, 1, false))
	if entry.Signal() != strategy.SignalBuy {
		t.Fatalf("setup failed: expected BUY entry, got %+v", entry)
	}

	r.Observe(vwap.BuildCandleForTest("run-1", "SBER", 3, vwap.MinuteForTest(2).AddDate(0, 0, 1), "2026-12-02", string(market.SessionPhaseMainSessionWarmup), 90, 1, true))

	d := r.Advance(vwap.BuildCandleForTest("run-1", "SBER", 4, vwap.MinuteForTest(3).AddDate(0, 0, 1), "2026-12-02", string(market.SessionPhaseMainSession), 90, 1, false))
	if d.Signal() != strategy.SignalSell {
		t.Fatalf("expected SELL to close long carried over through Observe, got %+v", d)
	}

	m := metadataOf(t, d)
	if m["rule"] != vwap.RuleExitDateRolloverForTest {
		t.Fatalf("expected rule %s, got %v", vwap.RuleExitDateRolloverForTest, m["rule"])
	}

	if m[strategy.MetadataKeyPositionEffect] != strategy.PositionEffectClose {
		t.Fatalf("expected positionEffect CLOSE, got %v", m[strategy.MetadataKeyPositionEffect])
	}

	if m[strategy.MetadataKeyTargetPosition] != 0 {
		t.Fatalf("expected targetPosition 0, got %v", m[strategy.MetadataKeyTargetPosition])
	}

	if m["positionAfter"] != 0 {
		t.Fatalf("expected positionAfter 0, got %v", m["positionAfter"])
	}

	d2 := r.Advance(vwap.BuildCandleForTest("run-1", "SBER", 5, vwap.MinuteForTest(4).AddDate(0, 0, 1), "2026-12-02", string(market.SessionPhaseMainSession), 90, 1, false))
	if d2.Metadata()["rule"] == vwap.RuleExitDateRolloverForTest {
		t.Fatalf("expected no repeated rollover close on the next candle, got %+v", d2)
	}

	if d2.Signal() == strategy.SignalBuy {
		t.Fatalf("expected no new entry on the same candle right after the rollover close, got %+v", d2)
	}
}

func TestReversionCarryOverShortClosedAfterObserveOnNewDate(t *testing.T) {
	t.Parallel()

	r := vwap.NewTestReversionForTest(t, vwap.ParamsForTest())
	r.Advance(vwap.BuildCandleForTest("run-1", "SBER", 1, vwap.MinuteForTest(0), "2026-12-01", string(market.SessionPhaseMainSession), 81, 1, false))

	entry := r.Advance(vwap.BuildCandleForTest("run-1", "SBER", 2, vwap.MinuteForTest(1), "2026-12-01", string(market.SessionPhaseMainSession), 135, 1, false))
	if entry.Signal() != strategy.SignalSell {
		t.Fatalf("setup failed: expected SELL entry, got %+v", entry)
	}

	r.Observe(vwap.BuildCandleForTest("run-1", "SBER", 3, vwap.MinuteForTest(2).AddDate(0, 0, 1), "2026-12-02", string(market.SessionPhaseMainSessionWarmup), 90, 1, true))

	d := r.Advance(vwap.BuildCandleForTest("run-1", "SBER", 4, vwap.MinuteForTest(3).AddDate(0, 0, 1), "2026-12-02", string(market.SessionPhaseMainSession), 90, 1, false))
	if d.Signal() != strategy.SignalBuy {
		t.Fatalf("expected BUY to close short carried over through Observe, got %+v", d)
	}

	m := metadataOf(t, d)
	if m["rule"] != vwap.RuleExitDateRolloverForTest {
		t.Fatalf("expected rule %s, got %v", vwap.RuleExitDateRolloverForTest, m["rule"])
	}

	if m["positionAfter"] != 0 {
		t.Fatalf("expected positionAfter 0, got %v", m["positionAfter"])
	}

	if m[strategy.MetadataKeyTargetPosition] != 0 {
		t.Fatalf("expected targetPosition 0, got %v", m[strategy.MetadataKeyTargetPosition])
	}
}

func TestReversionSameDayOpenAndCloseHasNoCarryOverNextDay(t *testing.T) {
	t.Parallel()

	r := vwap.NewTestReversionForTest(t, vwap.ParamsForTest())
	r.Advance(vwap.BuildCandleForTest("run-1", "SBER", 1, vwap.MinuteForTest(0), "2026-12-01", string(market.SessionPhaseMainSession), 135, 1, false))

	entry := r.Advance(vwap.BuildCandleForTest("run-1", "SBER", 2, vwap.MinuteForTest(1), "2026-12-01", string(market.SessionPhaseMainSession), 81, 1, false))
	if entry.Signal() != strategy.SignalBuy {
		t.Fatalf("setup failed: expected BUY entry, got %+v", entry)
	}

	exit := r.Advance(vwap.BuildCandleForTest("run-1", "SBER", 3, vwap.MinuteForTest(2), "2026-12-01", string(market.SessionPhaseMainSession), 63, 1, false))
	if exit.Signal() != strategy.SignalSell {
		t.Fatalf("setup failed: expected SELL exit on the same day, got %+v", exit)
	}

	d := r.Advance(vwap.BuildCandleForTest("run-1", "SBER", 4, vwap.MinuteForTest(3).AddDate(0, 0, 1), "2026-12-02", string(market.SessionPhaseMainSession), 63, 1, false))
	if d.Metadata()["rule"] == vwap.RuleExitDateRolloverForTest {
		t.Fatalf("expected no false carry-over close for a flat position, got %+v", d)
	}
}

func TestReversionDecisionIndependentOfObserveVsDecidePath(t *testing.T) {
	t.Parallel()

	viaObserve := vwap.NewTestReversionForTest(t, vwap.ParamsForTest())
	viaObserve.Observe(vwap.BuildCandleForTest("run-1", "SBER", 1, vwap.MinuteForTest(0), "2026-12-01", string(market.SessionPhaseMainSession), 100, 1, false))
	dObserve := viaObserve.Advance(vwap.BuildCandleForTest("run-1", "SBER", 2, vwap.MinuteForTest(1), "2026-12-01", string(market.SessionPhaseMainSession), 60, 1, false))

	viaDecide := vwap.NewTestReversionForTest(t, vwap.ParamsForTest())
	viaDecide.Advance(vwap.BuildCandleForTest("run-1", "SBER", 1, vwap.MinuteForTest(0), "2026-12-01", string(market.SessionPhaseMainSession), 100, 1, false))
	dDecide := viaDecide.Advance(vwap.BuildCandleForTest("run-1", "SBER", 2, vwap.MinuteForTest(1), "2026-12-01", string(market.SessionPhaseMainSession), 60, 1, false))

	if dObserve.Signal() != dDecide.Signal() || dObserve.Metadata()["windowSize"] != dDecide.Metadata()["windowSize"] {
		t.Fatalf("expected the same final decision whether the first candle went through Observe or Decide, got %+v vs %+v", dObserve, dDecide)
	}
}
