package vwap

import (
	"strconv"
	"testing"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/market/market"
	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/market/market/markettest"
	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/processing/strategy"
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

var baseTimeForTest = time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)

func minute(n int) time.Time {
	return baseTimeForTest.Add(time.Duration(n) * time.Minute)
}

const (
	RuleWarmupForTest             = ruleWarmup
	RuleNoSignalForTest           = ruleNoSignal
	RuleEntryBuyForTest           = ruleEntryBuy
	RuleEntrySellForTest          = ruleEntrySell
	RuleDegradedStaleDateForTest  = ruleDegradedStaleDate
	RuleDegradedOrderForTest      = ruleDegradedOrder
	RuleDegradedInputForTest      = ruleDegradedInput
	RuleEntryBlockedPhaseForTest  = ruleEntryBlockedPhase
	RuleShortDisabledForTest      = ruleShortDisabled
	RuleHoldPositionForTest       = ruleHoldPosition
	RuleExitReversionForTest      = ruleExitReversion
	RuleExitFlattenForTest        = ruleExitFlatten
	RuleExitOutsideSessionForTest = ruleExitOutsideSession
	RuleExitDateRolloverForTest   = ruleExitDateRollover
	RuleZeroVolumeForTest         = ruleZeroVolume
)

type WindowForTest struct {
	w *window
}

func NewWindowForTest(capacity int) *WindowForTest {
	return &WindowForTest{w: newWindow(capacity)}
}

func (x *WindowForTest) Add(typicalPrice, closePrice, volume float64) {
	x.w.add(bar{typicalPrice: typicalPrice, close: closePrice, volume: volume})
}

func (x *WindowForTest) Len() int {
	return x.w.len()
}

func (x *WindowForTest) VWAP() (float64, bool) {
	return x.w.vwap()
}

func BuildCandleForTest(
	runID, ticker string, seq int64, when time.Time, tradingDate, phase string, price float64, volume int64, isWarmup bool,
) market.Candle {
	return buildCandle(runID, ticker, seq, when, tradingDate, phase, price, volume, isWarmup)
}

func BuildCandleWithCloseForTest(
	runID, ticker string,
	seq int64,
	when time.Time,
	tradingDate, phase string,
	price float64,
	volume int64,
	isWarmup bool,
	closePrice string,
) market.Candle {
	return buildCandleWithClose(runID, ticker, seq, when, tradingDate, phase, price, volume, isWarmup, closePrice)
}

func MinuteForTest(n int) time.Time {
	return minute(n)
}

func ParamsForTest() Params {
	return testParams()
}

func NewTestReversionForTest(t *testing.T, p Params) *Reversion {
	t.Helper()

	return newTestReversion(t, p)
}

type MemoSnapshotForTest struct {
	Has        bool
	CandleTime time.Time
	Decision   strategy.Decision
}

func MemoOfForTest(t *testing.T, r *Reversion, runID, ticker string) MemoSnapshotForTest {
	t.Helper()

	s, ok := r.series[market.SeriesKey{RunID: runID, Ticker: ticker}]
	if !ok {
		t.Fatalf("expected an existing series for %s/%s", runID, ticker)
	}

	return MemoSnapshotForTest{Has: s.memo.has, CandleTime: s.memo.candleTime, Decision: s.memo.decision}
}

func StateKeyForTest() market.SeriesKey {
	return market.SeriesKey{RunID: "run-1", Ticker: "SBER"}
}

func StateTestParamsForTest() Params {
	return Params{Window: 3, MinCandles: 2, EntryDeviation: 0.05, ExitDeviation: 0.01, EntryLots: 1, AllowShort: true}
}

func (r *Reversion) AnySeriesRunIDForTest() string {
	for key := range r.series {
		return key.RunID
	}

	return ""
}
