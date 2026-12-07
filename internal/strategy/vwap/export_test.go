package vwap

import (
	"testing"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/market"
	"github.com/omsu-informational-systems/alexey-shishin/internal/strategy"
)

const (
	RuleWarmupForTest            = ruleWarmup
	RuleNoSignalForTest          = ruleNoSignal
	RuleEntryBuyForTest          = ruleEntryBuy
	RuleDegradedStaleDateForTest = ruleDegradedStaleDate
	RuleDegradedOrderForTest     = ruleDegradedOrder
	RuleDegradedInputForTest     = ruleDegradedInput
)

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

func (r *Reversion) AnySeriesRunIDForTest() string {
	for key := range r.series {
		return key.RunID
	}

	return ""
}
