package vwap

import (
	"encoding/json"
	"math"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/market"
	"github.com/omsu-informational-systems/alexey-shishin/internal/market/markettest"
	"github.com/omsu-informational-systems/alexey-shishin/internal/strategy"
)

func buildCandle(runID, ticker string, seq int64, when time.Time, tradingDate, phase string, price float64, volume int64, isWarmup bool) market.Candle {
	ps := strconv.FormatFloat(price, 'f', -1, 64)

	return buildCandleWithClose(runID, ticker, seq, when, tradingDate, phase, price, volume, isWarmup, ps)
}

func buildCandleWithClose(
	runID, ticker string,
	seq int64,
	when time.Time,
	tradingDate, phase string,
	price float64,
	volume int64,
	isWarmup bool,
	closePrice string,
) market.Candle {
	ps := strconv.FormatFloat(price, 'f', -1, 64)

	return markettest.Candle().
		WithRunID(runID).
		WithTicker(ticker).
		WithSequenceNumber(seq).
		WithCandleTime(when).
		WithReportedTradingDate(tradingDate).
		WithSessionPhase(market.SessionPhase(phase)).
		WithOpen(ps).
		WithHigh(ps).
		WithLow(ps).
		WithClose(closePrice).
		WithVolume(volume).
		WithIsWarmup(isWarmup).
		Build()
}

func testParams() Params {
	return Params{Window: 2, MinCandles: 2, EntryDeviation: 0.25, ExitDeviation: 0.125, EntryLots: 1, AllowShort: true}
}

func newTestReversion(t *testing.T, p Params) *Reversion {
	t.Helper()

	r, err := New(p)
	if err != nil {
		t.Fatalf("unexpected error from New: %v", err)
	}

	return r
}

var baseTime = time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)

func minute(n int) time.Time {
	return baseTime.Add(time.Duration(n) * time.Minute)
}

func metadataOf(t *testing.T, d strategy.Decision) map[string]any {
	t.Helper()

	if d.Metadata() == nil {
		t.Fatalf("expected non-nil metadata")
	}

	return d.Metadata()
}

func TestReversionWarmupBeforeMinCandles(t *testing.T) {
	r := newTestReversion(t, Params{Window: 5, MinCandles: 3, EntryDeviation: 0.25, ExitDeviation: 0.125, EntryLots: 1, AllowShort: true})

	d := r.Advance(buildCandle("run-1", "SBER", 1, minute(0), "2026-12-01", string(market.SessionPhaseMainSession), 100, 1, false))
	if d.Signal() != strategy.SignalHold || d.Confidence() != 0 || d.SuggestedQuantity() != 0 {
		t.Fatalf("expected warmup HOLD/0/0, got %+v", d)
	}

	m := metadataOf(t, d)
	if m["warmup"] != true {
		t.Fatalf("expected warmup=true, got %v", m["warmup"])
	}

	if !strings.Contains(d.Reason(), "1") || !strings.Contains(d.Reason(), "3") {
		t.Fatalf("expected reason to mention progress numbers, got %q", d.Reason())
	}
}

func TestReversionWarmupEndsAtMinCandles(t *testing.T) {
	r := newTestReversion(t, Params{Window: 5, MinCandles: 3, EntryDeviation: 0.25, ExitDeviation: 0.125, EntryLots: 1, AllowShort: true})
	r.Advance(buildCandle("run-1", "SBER", 1, minute(0), "2026-12-01", string(market.SessionPhaseMainSession), 100, 1, false))
	r.Advance(buildCandle("run-1", "SBER", 2, minute(1), "2026-12-01", string(market.SessionPhaseMainSession), 100, 1, false))
	d := r.Advance(buildCandle("run-1", "SBER", 3, minute(2), "2026-12-01", string(market.SessionPhaseMainSession), 100, 1, false))

	m := metadataOf(t, d)
	if m["warmup"] != false {
		t.Fatalf("expected warmup=false on the Mth candle, got %v", m["warmup"])
	}
}

func TestReversionIsWarmupFlagForcesHold(t *testing.T) {
	r := newTestReversion(t, testParams())
	r.Advance(buildCandle("run-1", "SBER", 1, minute(0), "2026-12-01", string(market.SessionPhaseMainSession), 100, 1, false))

	d := r.Advance(buildCandle("run-1", "SBER", 2, minute(1), "2026-12-01", string(market.SessionPhaseMainSession), 60, 1, true))
	if d.Signal() != strategy.SignalHold {
		t.Fatalf("expected isWarmup=true to force HOLD even past MinCandles, got %+v", d)
	}

	if m := metadataOf(t, d); m["warmup"] != true {
		t.Fatalf("expected warmup=true for isWarmup candle with a full window, got %v", m["warmup"])
	}
}

func TestReversionBuyAtExactEntryThreshold(t *testing.T) {
	r := newTestReversion(t, testParams())
	r.Advance(buildCandle("run-1", "SBER", 1, minute(0), "2026-12-01", string(market.SessionPhaseMainSession), 100, 1, false))

	d := r.Advance(buildCandle("run-1", "SBER", 2, minute(1), "2026-12-01", string(market.SessionPhaseMainSession), 60, 1, false))
	if d.Signal() != strategy.SignalBuy {
		t.Fatalf("expected BUY at exact entry threshold, got %+v", d)
	}

	if d.SuggestedQuantity() != 1 {
		t.Fatalf("expected quantity 1, got %d", d.SuggestedQuantity())
	}

	if math.Abs(d.Confidence()-0.5) > 1e-9 {
		t.Fatalf("expected confidence 0.5 at exact threshold, got %v", d.Confidence())
	}
}

func TestReversionHoldJustInsideEntryThreshold(t *testing.T) {
	r := newTestReversion(t, testParams())
	r.Advance(buildCandle("run-1", "SBER", 1, minute(0), "2026-12-01", string(market.SessionPhaseMainSession), 100, 1, false))

	d := r.Advance(buildCandle("run-1", "SBER", 2, minute(1), "2026-12-01", string(market.SessionPhaseMainSession), 61, 1, false))
	if d.Signal() != strategy.SignalHold {
		t.Fatalf("expected HOLD just inside entry threshold, got %+v", d)
	}

	m := metadataOf(t, d)
	if m["rule"] != ruleNoSignal {
		t.Fatalf("expected rule %s, got %v", ruleNoSignal, m["rule"])
	}
}

func TestReversionSellAboveEntryThreshold(t *testing.T) {
	r := newTestReversion(t, testParams())
	r.Advance(buildCandle("run-1", "SBER", 1, minute(0), "2026-12-01", string(market.SessionPhaseMainSession), 100, 1, false))

	d := r.Advance(buildCandle("run-1", "SBER", 2, minute(1), "2026-12-01", string(market.SessionPhaseMainSession), 200, 1, false))
	if d.Signal() != strategy.SignalSell {
		t.Fatalf("expected SELL above entry threshold, got %+v", d)
	}

	if d.SuggestedQuantity() != 1 {
		t.Fatalf("expected quantity 1, got %d", d.SuggestedQuantity())
	}
}

func TestReversionHoldWhenShortDisabled(t *testing.T) {
	p := testParams()
	p.AllowShort = false
	r := newTestReversion(t, p)
	r.Advance(buildCandle("run-1", "SBER", 1, minute(0), "2026-12-01", string(market.SessionPhaseMainSession), 100, 1, false))

	d := r.Advance(buildCandle("run-1", "SBER", 2, minute(1), "2026-12-01", string(market.SessionPhaseMainSession), 200, 1, false))
	if d.Signal() != strategy.SignalHold {
		t.Fatalf("expected HOLD when short disabled, got %+v", d)
	}

	m := metadataOf(t, d)
	if m["rule"] != ruleShortDisabled {
		t.Fatalf("expected rule %s, got %v", ruleShortDisabled, m["rule"])
	}
}

func TestReversionHoldInNeutralBand(t *testing.T) {
	r := newTestReversion(t, testParams())
	r.Advance(buildCandle("run-1", "SBER", 1, minute(0), "2026-12-01", string(market.SessionPhaseMainSession), 100, 1, false))

	d := r.Advance(buildCandle("run-1", "SBER", 2, minute(1), "2026-12-01", string(market.SessionPhaseMainSession), 100, 1, false))
	if d.Signal() != strategy.SignalHold {
		t.Fatalf("expected HOLD in neutral band, got %+v", d)
	}
}

func entryBlockedCase(t *testing.T, phase string) strategy.Decision {
	t.Helper()
	r := newTestReversion(t, testParams())
	r.Advance(buildCandle("run-1", "SBER", 1, minute(0), "2026-12-01", string(market.SessionPhaseMainSession), 100, 1, false))

	return r.Advance(buildCandle("run-1", "SBER", 2, minute(1), "2026-12-01", phase, 60, 1, false))
}

func TestReversionEntryBlockedInFlattenPhase(t *testing.T) {
	d := entryBlockedCase(t, string(market.SessionPhaseFlatten))
	if d.Signal() != strategy.SignalHold {
		t.Fatalf("expected no new entry in FLATTEN, got %+v", d)
	}
}

func TestReversionEntryBlockedInOutsideMainSession(t *testing.T) {
	d := entryBlockedCase(t, string(market.SessionPhaseOutsideMainSession))
	if d.Signal() != strategy.SignalHold {
		t.Fatalf("expected entry blocked outside main session, got %+v", d)
	}

	m := metadataOf(t, d)
	if m["rule"] != ruleEntryBlockedPhase {
		t.Fatalf("expected rule %s, got %v", ruleEntryBlockedPhase, m["rule"])
	}
}

func TestReversionEntryBlockedWithEmptyPhase(t *testing.T) {
	d := entryBlockedCase(t, "")
	if d.Signal() != strategy.SignalHold {
		t.Fatalf("expected entry blocked with empty phase, got %+v", d)
	}
}

func TestReversionEntryBlockedWithUnknownPhase(t *testing.T) {
	d := entryBlockedCase(t, "SOME_FUTURE_PHASE")
	if d.Signal() != strategy.SignalHold {
		t.Fatalf("expected entry blocked with unknown phase, got %+v", d)
	}
}

func TestReversionEntryAllowedInMainSessionWarmupPhase(t *testing.T) {
	r := newTestReversion(t, testParams())
	r.Advance(buildCandle("run-1", "SBER", 1, minute(0), "2026-12-01", string(market.SessionPhaseMainSessionWarmup), 100, 1, false))

	d := r.Advance(buildCandle("run-1", "SBER", 2, minute(1), "2026-12-01", string(market.SessionPhaseMainSessionWarmup), 60, 1, false))
	if d.Signal() != strategy.SignalBuy {
		t.Fatalf("expected entry allowed in MAIN_SESSION_WARMUP, got %+v", d)
	}
}

func TestReversionExitReversionLongOnReturn(t *testing.T) {
	r := newTestReversion(t, testParams())
	r.Advance(buildCandle("run-1", "SBER", 1, minute(0), "2026-12-01", string(market.SessionPhaseMainSession), 100, 1, false))

	entry := r.Advance(buildCandle("run-1", "SBER", 2, minute(1), "2026-12-01", string(market.SessionPhaseMainSession), 60, 1, false))
	if entry.Signal() != strategy.SignalBuy {
		t.Fatalf("setup failed: expected BUY entry, got %+v", entry)
	}

	d := r.Advance(buildCandle("run-1", "SBER", 3, minute(2), "2026-12-01", string(market.SessionPhaseMainSession), 70, 1, false))
	if d.Signal() != strategy.SignalSell {
		t.Fatalf("expected SELL to close long on reversion, got %+v", d)
	}

	m := metadataOf(t, d)
	if m["rule"] != ruleExitReversion {
		t.Fatalf("expected rule %s, got %v", ruleExitReversion, m["rule"])
	}

	if m[strategy.MetadataKeyPositionEffect] != strategy.PositionEffectClose {
		t.Fatalf("expected positionEffect CLOSE, got %v", m[strategy.MetadataKeyPositionEffect])
	}

	if m[strategy.MetadataKeyTargetPosition] != 0 {
		t.Fatalf("expected targetPosition 0, got %v", m[strategy.MetadataKeyTargetPosition])
	}

	if d.SuggestedQuantity() != 1 {
		t.Fatalf("expected quantity equal to position size 1, got %d", d.SuggestedQuantity())
	}
}

func TestReversionExitReversionShortOnReturn(t *testing.T) {
	r := newTestReversion(t, testParams())
	r.Advance(buildCandle("run-1", "SBER", 1, minute(0), "2026-12-01", string(market.SessionPhaseMainSession), 100, 1, false))

	entry := r.Advance(buildCandle("run-1", "SBER", 2, minute(1), "2026-12-01", string(market.SessionPhaseMainSession), 200, 1, false))
	if entry.Signal() != strategy.SignalSell {
		t.Fatalf("setup failed: expected SELL entry, got %+v", entry)
	}

	d := r.Advance(buildCandle("run-1", "SBER", 3, minute(2), "2026-12-01", string(market.SessionPhaseMainSession), 150, 1, false))
	if d.Signal() != strategy.SignalBuy {
		t.Fatalf("expected BUY to close short on reversion, got %+v", d)
	}

	m := metadataOf(t, d)
	if m["rule"] != ruleExitReversion {
		t.Fatalf("expected rule %s, got %v", ruleExitReversion, m["rule"])
	}
}

func TestReversionHoldPositionWhenNotYetReverted(t *testing.T) {
	r := newTestReversion(t, testParams())
	r.Advance(buildCandle("run-1", "SBER", 1, minute(0), "2026-12-01", string(market.SessionPhaseMainSession), 100, 1, false))

	entry := r.Advance(buildCandle("run-1", "SBER", 2, minute(1), "2026-12-01", string(market.SessionPhaseMainSession), 60, 1, false))
	if entry.Signal() != strategy.SignalBuy {
		t.Fatalf("setup failed: expected BUY entry, got %+v", entry)
	}

	d := r.Advance(buildCandle("run-1", "SBER", 3, minute(2), "2026-12-01", string(market.SessionPhaseMainSession), 40, 1, false))
	if d.Signal() != strategy.SignalHold {
		t.Fatalf("expected HOLD_POSITION while deviation is still deep negative, got %+v", d)
	}

	m := metadataOf(t, d)
	if m["rule"] != ruleHoldPosition {
		t.Fatalf("expected rule %s, got %v", ruleHoldPosition, m["rule"])
	}
}

func TestReversionNoPyramidingOnRepeatedSignal(t *testing.T) {
	r := newTestReversion(t, testParams())
	r.Advance(buildCandle("run-1", "SBER", 1, minute(0), "2026-12-01", string(market.SessionPhaseMainSession), 100, 1, false))

	entry := r.Advance(buildCandle("run-1", "SBER", 2, minute(1), "2026-12-01", string(market.SessionPhaseMainSession), 60, 1, false))
	if entry.Signal() != strategy.SignalBuy || entry.SuggestedQuantity() != 1 {
		t.Fatalf("setup failed: expected BUY 1 lot, got %+v", entry)
	}

	d := r.Advance(buildCandle("run-1", "SBER", 3, minute(2), "2026-12-01", string(market.SessionPhaseMainSession), 10, 1, false))
	if d.Signal() == strategy.SignalBuy {
		t.Fatalf("expected no additional BUY while a long position is already open, got %+v", d)
	}
}

func TestReversionCloseInFlattenLong(t *testing.T) {
	r := newTestReversion(t, testParams())
	r.Advance(buildCandle("run-1", "SBER", 1, minute(0), "2026-12-01", string(market.SessionPhaseMainSession), 100, 1, false))

	entry := r.Advance(buildCandle("run-1", "SBER", 2, minute(1), "2026-12-01", string(market.SessionPhaseMainSession), 60, 1, false))
	if entry.Signal() != strategy.SignalBuy {
		t.Fatalf("setup failed: expected BUY entry, got %+v", entry)
	}

	d := r.Advance(buildCandle("run-1", "SBER", 3, minute(2), "2026-12-01", string(market.SessionPhaseFlatten), 40, 1, false))
	if d.Signal() != strategy.SignalSell {
		t.Fatalf("expected SELL to close long in FLATTEN, got %+v", d)
	}

	m := metadataOf(t, d)
	if m["rule"] != ruleExitFlatten {
		t.Fatalf("expected rule %s, got %v", ruleExitFlatten, m["rule"])
	}

	if m[strategy.MetadataKeyPositionEffect] != strategy.PositionEffectClose || m[strategy.MetadataKeyTargetPosition] != 0 {
		t.Fatalf("expected CLOSE/0, got %v/%v", m[strategy.MetadataKeyPositionEffect], m[strategy.MetadataKeyTargetPosition])
	}

	if d.Confidence() != 1 {
		t.Fatalf("expected forced close confidence 1.0, got %v", d.Confidence())
	}
}

func TestReversionCloseInFlattenShort(t *testing.T) {
	r := newTestReversion(t, testParams())
	r.Advance(buildCandle("run-1", "SBER", 1, minute(0), "2026-12-01", string(market.SessionPhaseMainSession), 100, 1, false))

	entry := r.Advance(buildCandle("run-1", "SBER", 2, minute(1), "2026-12-01", string(market.SessionPhaseMainSession), 200, 1, false))
	if entry.Signal() != strategy.SignalSell {
		t.Fatalf("setup failed: expected SELL entry, got %+v", entry)
	}

	d := r.Advance(buildCandle("run-1", "SBER", 3, minute(2), "2026-12-01", string(market.SessionPhaseFlatten), 250, 1, false))
	if d.Signal() != strategy.SignalBuy {
		t.Fatalf("expected BUY to close short in FLATTEN, got %+v", d)
	}

	m := metadataOf(t, d)
	if m["rule"] != ruleExitFlatten {
		t.Fatalf("expected rule %s, got %v", ruleExitFlatten, m["rule"])
	}
}

func TestReversionCloseInOutsideMainSession(t *testing.T) {
	r := newTestReversion(t, testParams())
	r.Advance(buildCandle("run-1", "SBER", 1, minute(0), "2026-12-01", string(market.SessionPhaseMainSession), 100, 1, false))

	entry := r.Advance(buildCandle("run-1", "SBER", 2, minute(1), "2026-12-01", string(market.SessionPhaseMainSession), 60, 1, false))
	if entry.Signal() != strategy.SignalBuy {
		t.Fatalf("setup failed: expected BUY entry, got %+v", entry)
	}

	d := r.Advance(buildCandle("run-1", "SBER", 3, minute(2), "2026-12-01", string(market.SessionPhaseOutsideMainSession), 40, 1, false))
	if d.Signal() != strategy.SignalSell {
		t.Fatalf("expected SELL to close long outside main session, got %+v", d)
	}

	m := metadataOf(t, d)
	if m["rule"] != ruleExitOutsideSession {
		t.Fatalf("expected rule %s, got %v", ruleExitOutsideSession, m["rule"])
	}
}

func TestReversionFlattenWithoutPositionIsHold(t *testing.T) {
	r := newTestReversion(t, testParams())

	d := r.Advance(buildCandle("run-1", "SBER", 1, minute(0), "2026-12-01", string(market.SessionPhaseFlatten), 100, 1, false))
	if d.Signal() != strategy.SignalHold {
		t.Fatalf("expected HOLD in FLATTEN without a position, got %+v", d)
	}

	m := metadataOf(t, d)
	if _, has := m[strategy.MetadataKeyPositionEffect]; has {
		t.Fatalf("expected no positionEffect without a position, got %v", m[strategy.MetadataKeyPositionEffect])
	}
}

func TestReversionCarryOverLongClosedOnNewDate(t *testing.T) {
	r := newTestReversion(t, testParams())
	r.Advance(buildCandle("run-1", "SBER", 1, minute(0), "2026-12-01", string(market.SessionPhaseMainSession), 100, 1, false))

	entry := r.Advance(buildCandle("run-1", "SBER", 2, minute(1), "2026-12-01", string(market.SessionPhaseMainSession), 60, 1, false))
	if entry.Signal() != strategy.SignalBuy {
		t.Fatalf("setup failed: expected BUY entry, got %+v", entry)
	}

	d := r.Advance(buildCandle("run-1", "SBER", 3, minute(2).AddDate(0, 0, 1), "2026-12-02", string(market.SessionPhaseMainSession), 60, 1, false))
	if d.Signal() != strategy.SignalSell {
		t.Fatalf("expected SELL to close carried-over long on new trading date, got %+v", d)
	}

	m := metadataOf(t, d)
	if m["rule"] != ruleExitDateRollover {
		t.Fatalf("expected rule %s, got %v", ruleExitDateRollover, m["rule"])
	}

	d2 := r.Advance(buildCandle("run-1", "SBER", 4, minute(3).AddDate(0, 0, 1), "2026-12-02", string(market.SessionPhaseMainSession), 60, 1, false))
	if d2.Signal() == strategy.SignalBuy {
		t.Fatalf("expected no entry on the same candle after a rollover close, got %+v", d2)
	}
}

func TestReversionCarryOverShortClosedOnNewDate(t *testing.T) {
	r := newTestReversion(t, testParams())
	r.Advance(buildCandle("run-1", "SBER", 1, minute(0), "2026-12-01", string(market.SessionPhaseMainSession), 100, 1, false))

	entry := r.Advance(buildCandle("run-1", "SBER", 2, minute(1), "2026-12-01", string(market.SessionPhaseMainSession), 200, 1, false))
	if entry.Signal() != strategy.SignalSell {
		t.Fatalf("setup failed: expected SELL entry, got %+v", entry)
	}

	d := r.Advance(buildCandle("run-1", "SBER", 3, minute(2).AddDate(0, 0, 1), "2026-12-02", string(market.SessionPhaseMainSession), 200, 1, false))
	if d.Signal() != strategy.SignalBuy {
		t.Fatalf("expected BUY to close carried-over short on new trading date, got %+v", d)
	}

	m := metadataOf(t, d)
	if m["rule"] != ruleExitDateRollover {
		t.Fatalf("expected rule %s, got %v", ruleExitDateRollover, m["rule"])
	}
}

func TestReversionZeroVolumeHold(t *testing.T) {
	r := newTestReversion(t, testParams())
	r.Advance(buildCandle("run-1", "SBER", 1, minute(0), "2026-12-01", string(market.SessionPhaseMainSession), 100, 0, false))

	d := r.Advance(buildCandle("run-1", "SBER", 2, minute(1), "2026-12-01", string(market.SessionPhaseMainSession), 100, 0, false))
	if d.Signal() != strategy.SignalHold {
		t.Fatalf("expected HOLD when window volume sum is zero, got %+v", d)
	}

	m := metadataOf(t, d)
	if m["rule"] != ruleZeroVolume {
		t.Fatalf("expected rule %s, got %v", ruleZeroVolume, m["rule"])
	}
}

func TestReversionDegradedInputOnUnparsablePrice(t *testing.T) {
	r := newTestReversion(t, testParams())
	c := buildCandleWithClose("run-1", "SBER", 1, minute(0), "2026-12-01", string(market.SessionPhaseMainSession), 100, 1, false, "not-a-number")

	d := r.Advance(c)
	if d.Signal() != strategy.SignalHold || d.DataQuality() != strategy.DataQualityDegraded {
		t.Fatalf("expected DEGRADED HOLD for unparsable input, got %+v", d)
	}

	if d.Metadata()["rule"] != ruleDegradedInput {
		t.Fatalf("expected rule %s, got %v", ruleDegradedInput, d.Metadata()["rule"])
	}
}

func TestReversionDegradedStaleDate(t *testing.T) {
	r := newTestReversion(t, testParams())
	r.Advance(buildCandle("run-1", "SBER", 1, minute(0), "2026-12-02", string(market.SessionPhaseMainSession), 100, 1, false))

	d := r.Advance(buildCandle("run-1", "SBER", 2, minute(1), "2026-12-01", string(market.SessionPhaseMainSession), 100, 1, false))
	if d.Signal() != strategy.SignalHold || d.DataQuality() != strategy.DataQualityDegraded {
		t.Fatalf("expected DEGRADED HOLD for a stale trading date, got %+v", d)
	}

	if d.Metadata()["rule"] != ruleDegradedStaleDate {
		t.Fatalf("expected rule %s, got %v", ruleDegradedStaleDate, d.Metadata()["rule"])
	}
}

func TestReversionDegradedOrderOnCandleTimeBeforeLast(t *testing.T) {
	r := newTestReversion(t, testParams())
	r.Advance(buildCandle("run-1", "SBER", 1, minute(5), "2026-12-01", string(market.SessionPhaseMainSession), 100, 1, false))

	d := r.Advance(buildCandle("run-1", "SBER", 2, minute(2), "2026-12-01", string(market.SessionPhaseMainSession), 100, 1, false))
	if d.Signal() != strategy.SignalHold || d.DataQuality() != strategy.DataQualityDegraded {
		t.Fatalf("expected DEGRADED HOLD for out-of-order candleTime, got %+v", d)
	}

	if d.Metadata()["rule"] != ruleDegradedOrder {
		t.Fatalf("expected rule %s, got %v", ruleDegradedOrder, d.Metadata()["rule"])
	}
}

func TestReversionRepeatedLastCandleReturnsMemoizedDecision(t *testing.T) {
	r := newTestReversion(t, testParams())
	r.Advance(buildCandle("run-1", "SBER", 1, minute(0), "2026-12-01", string(market.SessionPhaseMainSession), 100, 1, false))
	c := buildCandle("run-1", "SBER", 2, minute(1), "2026-12-01", string(market.SessionPhaseMainSession), 60, 1, false)
	d1 := r.Advance(c)

	d2 := r.Advance(c)
	if !reflect.DeepEqual(d1, d2) {
		t.Fatalf("expected identical memoized decision on redelivery, got %+v and %+v", d1, d2)
	}
}

func TestReversionDuplicateCandleTimeAfterObserveEvaluatesWithoutMemo(t *testing.T) {
	r := newTestReversion(t, testParams())
	r.Advance(buildCandle("run-1", "SBER", 1, minute(0), "2026-12-01", string(market.SessionPhaseMainSession), 100, 1, false))
	c := buildCandle("run-1", "SBER", 2, minute(1), "2026-12-01", string(market.SessionPhaseMainSession), 60, 1, false)
	r.Observe(c)

	d := r.Advance(c)
	if d.Signal() != strategy.SignalBuy {
		t.Fatalf("expected the deferred decision to be computed from the observed window, got %+v", d)
	}

	if d.Metadata()["windowSize"] != 2 {
		t.Fatalf("expected windowSize 2 (no double ingest), got %v", d.Metadata()["windowSize"])
	}
}

func TestReversionWeekendTradingDatesProcessedNormally(t *testing.T) {
	r := newTestReversion(t, testParams())
	r.Advance(buildCandle("run-1", "SBER", 1, minute(0), "2026-12-05", string(market.SessionPhaseMainSession), 100, 1, false))

	d := r.Advance(buildCandle("run-1", "SBER", 2, minute(1), "2026-12-05", string(market.SessionPhaseMainSession), 60, 1, false))
	if d.Signal() != strategy.SignalBuy {
		t.Fatalf("expected weekend trading dates to be processed as ordinary dates, got %+v", d)
	}
}

func TestReversionTwoTickersSameRunIDIndependent(t *testing.T) {
	r := newTestReversion(t, testParams())
	r.Advance(buildCandle("run-1", "SBER", 1, minute(0), "2026-12-01", string(market.SessionPhaseMainSession), 100, 1, false))
	r.Advance(buildCandle("run-1", "GAZP", 1, minute(0), "2026-12-01", string(market.SessionPhaseMainSession), 500, 1, false))
	sber := r.Advance(buildCandle("run-1", "SBER", 2, minute(1), "2026-12-01", string(market.SessionPhaseMainSession), 60, 1, false))
	gazp := r.Advance(buildCandle("run-1", "GAZP", 2, minute(1), "2026-12-01", string(market.SessionPhaseMainSession), 500, 1, false))

	if sber.Signal() != strategy.SignalBuy {
		t.Fatalf("expected SBER to enter BUY independently, got %+v", sber)
	}

	if gazp.Signal() != strategy.SignalHold {
		t.Fatalf("expected GAZP window unaffected by SBER, got %+v", gazp)
	}
}

func TestReversionTwoRunIDsSameTickerIndependent(t *testing.T) {
	r := newTestReversion(t, testParams())
	r.Advance(buildCandle("run-1", "SBER", 1, minute(0), "2026-12-01", string(market.SessionPhaseMainSession), 100, 1, false))
	r.Advance(buildCandle("run-2", "SBER", 1, minute(0), "2026-12-01", string(market.SessionPhaseMainSession), 500, 1, false))
	run1 := r.Advance(buildCandle("run-1", "SBER", 2, minute(1), "2026-12-01", string(market.SessionPhaseMainSession), 60, 1, false))
	run2 := r.Advance(buildCandle("run-2", "SBER", 2, minute(1), "2026-12-01", string(market.SessionPhaseMainSession), 500, 1, false))

	if run1.Signal() != strategy.SignalBuy {
		t.Fatalf("expected run-1 to enter BUY independently, got %+v", run1)
	}

	if run2.Signal() != strategy.SignalHold {
		t.Fatalf("expected run-2 window unaffected by run-1, got %+v", run2)
	}
}

func TestReversionSameSequenceNumberDifferentTickersNotTreatedAsDuplicate(t *testing.T) {
	r := newTestReversion(t, testParams())
	r.Advance(buildCandle("run-1", "SBER", 7, minute(0), "2026-12-01", string(market.SessionPhaseMainSession), 100, 1, false))
	sber := r.Advance(buildCandle("run-1", "SBER", 7, minute(1), "2026-12-01", string(market.SessionPhaseMainSession), 60, 1, false))
	gazp := r.Advance(buildCandle("run-1", "GAZP", 7, minute(0), "2026-12-01", string(market.SessionPhaseMainSession), 500, 1, false))

	if sber.Signal() != strategy.SignalBuy {
		t.Fatalf("expected sequenceNumber reuse across tickers not to degrade SBER, got %+v", sber)
	}

	if gazp.DataQuality() != strategy.DataQualityOK {
		t.Fatalf("expected sequenceNumber reuse across tickers not to degrade GAZP, got %+v", gazp)
	}
}

func candleSequence() []market.Candle {
	return []market.Candle{
		buildCandle("run-1", "SBER", 1, minute(0), "2026-12-01", string(market.SessionPhaseMainSession), 100, 1, false),
		buildCandle("run-1", "SBER", 2, minute(1), "2026-12-01", string(market.SessionPhaseMainSession), 60, 1, false),
		buildCandle("run-1", "SBER", 3, minute(2), "2026-12-01", string(market.SessionPhaseMainSession), 70, 1, false),
		buildCandle("run-1", "SBER", 4, minute(3), "2026-12-01", string(market.SessionPhaseFlatten), 70, 1, false),
	}
}

func TestReversionReproducibilityAcrossInstances(t *testing.T) {
	r1 := newTestReversion(t, testParams())
	r2 := newTestReversion(t, testParams())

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

func TestReversionPrefixDecisionsIndependentOfFutureCandles(t *testing.T) {
	seq := candleSequence()
	k := 2

	rA := newTestReversion(t, testParams())

	var prefixA []strategy.Decision
	for i := range k {
		prefixA = append(prefixA, rA.Advance(seq[i]))
	}

	rB := newTestReversion(t, testParams())

	var prefixB []strategy.Decision
	for i := range k {
		prefixB = append(prefixB, rB.Advance(seq[i]))
	}

	for i := k; i < len(seq); i++ {
		rB.Advance(seq[i])
	}

	if !reflect.DeepEqual(prefixA, prefixB) {
		t.Fatalf("expected the first %d decisions to be independent of later candles", k)
	}
}

func TestReversionConfidenceAlwaysInZeroOneRange(t *testing.T) {
	r := newTestReversion(t, testParams())
	r.Advance(buildCandle("run-1", "SBER", 1, minute(0), "2026-12-01", string(market.SessionPhaseMainSession), 100, 1, false))

	prices := []float64{1, 10, 50, 60, 61, 99, 100, 101, 150, 200, 1000, 1e6}
	for i, p := range prices {
		d := r.Advance(buildCandle("run-1", "SBER", int64(i+2), minute(i+1), "2026-12-01", string(market.SessionPhaseMainSession), p, 1, false))
		if math.IsNaN(d.Confidence()) || math.IsInf(d.Confidence(), 0) {
			t.Fatalf("expected finite confidence for price %v, got %v", p, d.Confidence())
		}

		if d.Confidence() < 0 || d.Confidence() > 1 {
			t.Fatalf("expected confidence in [0,1] for price %v, got %v", p, d.Confidence())
		}
	}
}

func TestReversionCloseJSONShapeHasPositionEffectAndIntegerTargetPosition(t *testing.T) {
	r := newTestReversion(t, testParams())
	r.Advance(buildCandle("run-1", "SBER", 1, minute(0), "2026-12-01", string(market.SessionPhaseMainSession), 100, 1, false))
	r.Advance(buildCandle("run-1", "SBER", 2, minute(1), "2026-12-01", string(market.SessionPhaseMainSession), 60, 1, false))
	d := r.Advance(buildCandle("run-1", "SBER", 3, minute(2), "2026-12-01", string(market.SessionPhaseFlatten), 40, 1, false))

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
	r := newTestReversion(t, testParams())

	d := r.Advance(buildCandle("run-1", "SBER", 1, minute(0), "2026-12-01", string(market.SessionPhaseMainSession), 100, 1, false))
	if _, has := d.Metadata()[strategy.MetadataKeyPositionEffect]; has {
		t.Fatalf("expected no positionEffect key on a non-CLOSE decision, got %v", d.Metadata())
	}

	if _, has := d.Metadata()[strategy.MetadataKeyTargetPosition]; has {
		t.Fatalf("expected no targetPosition key on a non-CLOSE decision, got %v", d.Metadata())
	}
}

func TestReversionMetadataJSONMarshalsWithoutError(t *testing.T) {
	r := newTestReversion(t, testParams())

	d := r.Advance(buildCandle("run-1", "SBER", 1, minute(0), "2026-12-01", string(market.SessionPhaseMainSession), 100, 1, false))
	if _, err := json.Marshal(d.Metadata()); err != nil {
		t.Fatalf("unexpected marshal error: %v", err)
	}
}

func TestReversionObserveUpdatesWindowWithoutPositionOrMemo(t *testing.T) {
	r := newTestReversion(t, testParams())
	r.Observe(buildCandle("run-1", "SBER", 1, minute(0), "2026-12-01", string(market.SessionPhaseMainSession), 100, 1, false))
	r.Observe(buildCandle("run-1", "SBER", 2, minute(1), "2026-12-01", string(market.SessionPhaseMainSession), 60, 1, false))

	d := r.Advance(buildCandle("run-1", "SBER", 3, minute(2), "2026-12-01", string(market.SessionPhaseMainSession), 70, 1, false))
	if d.Metadata()["windowSize"] != 2 {
		t.Fatalf("expected Observe to have grown the window to 2 before this Decide, got %v", d.Metadata()["windowSize"])
	}

	if d.Metadata()["position"] != 0 {
		t.Fatalf("expected Observe not to open a position, got %v", d.Metadata()["position"])
	}
}

func TestReversionObserveIgnoresStaleTradingDate(t *testing.T) {
	r := newTestReversion(t, testParams())
	r.Advance(buildCandle("run-1", "SBER", 1, minute(0), "2026-12-02", string(market.SessionPhaseMainSession), 100, 1, false))
	r.Observe(buildCandle("run-1", "SBER", 2, minute(1), "2026-12-01", string(market.SessionPhaseMainSession), 999, 1, false))

	d := r.Advance(buildCandle("run-1", "SBER", 3, minute(2), "2026-12-02", string(market.SessionPhaseMainSession), 60, 1, false))
	if d.Metadata()["windowSize"] != 2 {
		t.Fatalf("expected the stale Observe candle to be ignored, got windowSize %v", d.Metadata()["windowSize"])
	}
}

func TestReversionObserveIgnoresOlderOrEqualCandleTime(t *testing.T) {
	r := newTestReversion(t, testParams())
	r.Observe(buildCandle("run-1", "SBER", 1, minute(5), "2026-12-01", string(market.SessionPhaseMainSession), 100, 1, false))
	r.Observe(buildCandle("run-1", "SBER", 2, minute(5), "2026-12-01", string(market.SessionPhaseMainSession), 999, 1, false))
	r.Observe(buildCandle("run-1", "SBER", 3, minute(2), "2026-12-01", string(market.SessionPhaseMainSession), 999, 1, false))

	d := r.Advance(buildCandle("run-1", "SBER", 4, minute(6), "2026-12-01", string(market.SessionPhaseMainSession), 60, 1, false))
	if d.Metadata()["windowSize"] != 2 {
		t.Fatalf("expected equal/older Observe candleTime to be ignored, got windowSize %v", d.Metadata()["windowSize"])
	}
}

func TestReversionExitReversionZeroExitThresholdNoNaN(t *testing.T) {
	p := testParams()
	p.ExitDeviation = 0
	r := newTestReversion(t, p)
	r.Advance(buildCandle("run-1", "SBER", 1, minute(0), "2026-12-01", string(market.SessionPhaseMainSession), 135, 1, false))

	entry := r.Advance(buildCandle("run-1", "SBER", 2, minute(1), "2026-12-01", string(market.SessionPhaseMainSession), 81, 1, false))
	if entry.Signal() != strategy.SignalBuy {
		t.Fatalf("setup failed: expected BUY entry, got %+v", entry)
	}

	d := r.Advance(buildCandle("run-1", "SBER", 3, minute(2), "2026-12-01", string(market.SessionPhaseMainSession), 81, 1, false))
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
	r := newTestReversion(t, testParams())
	r.Advance(buildCandle("run-1", "SBER", 1, minute(0), "2026-12-01", string(market.SessionPhaseMainSession), 135, 1, false))

	entry := r.Advance(buildCandle("run-1", "SBER", 2, minute(1), "2026-12-01", string(market.SessionPhaseMainSession), 81, 1, false))
	if entry.Signal() != strategy.SignalBuy {
		t.Fatalf("setup failed: expected BUY entry, got %+v", entry)
	}

	d := r.Advance(buildCandle("run-1", "SBER", 3, minute(2), "2026-12-01", string(market.SessionPhaseMainSession), 63, 1, false))
	if d.Signal() != strategy.SignalSell {
		t.Fatalf("expected SELL to close exactly at exit boundary, got %+v", d)
	}

	if math.IsNaN(d.Confidence()) {
		t.Fatalf("expected no NaN confidence at exit boundary")
	}

	if math.Abs(d.Confidence()-0.5) > 1e-9 {
		t.Fatalf("expected confidence 1-X/E=0.5 at exit boundary, got %v", d.Confidence())
	}

	r2 := newTestReversion(t, testParams())
	r2.Advance(buildCandle("run-1", "SBER", 1, minute(0), "2026-12-01", string(market.SessionPhaseMainSession), 135, 1, false))

	entry2 := r2.Advance(buildCandle("run-1", "SBER", 2, minute(1), "2026-12-01", string(market.SessionPhaseMainSession), 81, 1, false))
	if entry2.Signal() != strategy.SignalBuy {
		t.Fatalf("setup failed: expected BUY entry, got %+v", entry2)
	}

	d2 := r2.Advance(buildCandle("run-1", "SBER", 3, minute(2), "2026-12-01", string(market.SessionPhaseMainSession), 200, 1, false))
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
	r := newTestReversion(t, testParams())
	r.Advance(buildCandle("run-1", "SBER", 1, minute(0), "2026-12-01", string(market.SessionPhaseMainSession), 135, 1, false))

	entry := r.Advance(buildCandle("run-1", "SBER", 2, minute(1), "2026-12-01", string(market.SessionPhaseMainSession), 81, 1, false))
	if entry.Signal() != strategy.SignalBuy {
		t.Fatalf("setup failed: expected BUY entry, got %+v", entry)
	}

	r.Observe(buildCandle("run-1", "SBER", 3, minute(2).AddDate(0, 0, 1), "2026-12-02", string(market.SessionPhaseMainSessionWarmup), 90, 1, true))

	d := r.Advance(buildCandle("run-1", "SBER", 4, minute(3).AddDate(0, 0, 1), "2026-12-02", string(market.SessionPhaseMainSession), 90, 1, false))
	if d.Signal() != strategy.SignalSell {
		t.Fatalf("expected SELL to close long carried over through Observe, got %+v", d)
	}

	m := metadataOf(t, d)
	if m["rule"] != ruleExitDateRollover {
		t.Fatalf("expected rule %s, got %v", ruleExitDateRollover, m["rule"])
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

	d2 := r.Advance(buildCandle("run-1", "SBER", 5, minute(4).AddDate(0, 0, 1), "2026-12-02", string(market.SessionPhaseMainSession), 90, 1, false))
	if d2.Metadata()["rule"] == ruleExitDateRollover {
		t.Fatalf("expected no repeated rollover close on the next candle, got %+v", d2)
	}

	if d2.Signal() == strategy.SignalBuy {
		t.Fatalf("expected no new entry on the same candle right after the rollover close, got %+v", d2)
	}
}

func TestReversionCarryOverShortClosedAfterObserveOnNewDate(t *testing.T) {
	r := newTestReversion(t, testParams())
	r.Advance(buildCandle("run-1", "SBER", 1, minute(0), "2026-12-01", string(market.SessionPhaseMainSession), 81, 1, false))

	entry := r.Advance(buildCandle("run-1", "SBER", 2, minute(1), "2026-12-01", string(market.SessionPhaseMainSession), 135, 1, false))
	if entry.Signal() != strategy.SignalSell {
		t.Fatalf("setup failed: expected SELL entry, got %+v", entry)
	}

	r.Observe(buildCandle("run-1", "SBER", 3, minute(2).AddDate(0, 0, 1), "2026-12-02", string(market.SessionPhaseMainSessionWarmup), 90, 1, true))

	d := r.Advance(buildCandle("run-1", "SBER", 4, minute(3).AddDate(0, 0, 1), "2026-12-02", string(market.SessionPhaseMainSession), 90, 1, false))
	if d.Signal() != strategy.SignalBuy {
		t.Fatalf("expected BUY to close short carried over through Observe, got %+v", d)
	}

	m := metadataOf(t, d)
	if m["rule"] != ruleExitDateRollover {
		t.Fatalf("expected rule %s, got %v", ruleExitDateRollover, m["rule"])
	}

	if m["positionAfter"] != 0 {
		t.Fatalf("expected positionAfter 0, got %v", m["positionAfter"])
	}

	if m[strategy.MetadataKeyTargetPosition] != 0 {
		t.Fatalf("expected targetPosition 0, got %v", m[strategy.MetadataKeyTargetPosition])
	}
}

func TestReversionSameDayOpenAndCloseHasNoCarryOverNextDay(t *testing.T) {
	r := newTestReversion(t, testParams())
	r.Advance(buildCandle("run-1", "SBER", 1, minute(0), "2026-12-01", string(market.SessionPhaseMainSession), 135, 1, false))

	entry := r.Advance(buildCandle("run-1", "SBER", 2, minute(1), "2026-12-01", string(market.SessionPhaseMainSession), 81, 1, false))
	if entry.Signal() != strategy.SignalBuy {
		t.Fatalf("setup failed: expected BUY entry, got %+v", entry)
	}

	exit := r.Advance(buildCandle("run-1", "SBER", 3, minute(2), "2026-12-01", string(market.SessionPhaseMainSession), 63, 1, false))
	if exit.Signal() != strategy.SignalSell {
		t.Fatalf("setup failed: expected SELL exit on the same day, got %+v", exit)
	}

	d := r.Advance(buildCandle("run-1", "SBER", 4, minute(3).AddDate(0, 0, 1), "2026-12-02", string(market.SessionPhaseMainSession), 63, 1, false))
	if d.Metadata()["rule"] == ruleExitDateRollover {
		t.Fatalf("expected no false carry-over close for a flat position, got %+v", d)
	}
}

func TestReversionDecisionIndependentOfObserveVsDecidePath(t *testing.T) {
	viaObserve := newTestReversion(t, testParams())
	viaObserve.Observe(buildCandle("run-1", "SBER", 1, minute(0), "2026-12-01", string(market.SessionPhaseMainSession), 100, 1, false))
	dObserve := viaObserve.Advance(buildCandle("run-1", "SBER", 2, minute(1), "2026-12-01", string(market.SessionPhaseMainSession), 60, 1, false))

	viaDecide := newTestReversion(t, testParams())
	viaDecide.Advance(buildCandle("run-1", "SBER", 1, minute(0), "2026-12-01", string(market.SessionPhaseMainSession), 100, 1, false))
	dDecide := viaDecide.Advance(buildCandle("run-1", "SBER", 2, minute(1), "2026-12-01", string(market.SessionPhaseMainSession), 60, 1, false))

	if dObserve.Signal() != dDecide.Signal() || dObserve.Metadata()["windowSize"] != dDecide.Metadata()["windowSize"] {
		t.Fatalf("expected the same final decision whether the first candle went through Observe or Decide, got %+v vs %+v", dObserve, dDecide)
	}
}
