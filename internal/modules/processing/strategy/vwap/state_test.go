package vwap_test

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/market/market"
	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/processing/strategy"
	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/processing/strategy/vwap"
)

type stateOp struct {
	observe bool
	candle  market.Candle
}

func statePlan() []stateOp {
	day1 := func(n int, phase string, price float64) market.Candle {
		return vwap.BuildCandleForTest("run-1", "SBER", int64(n+1), vwap.MinuteForTest(n), "2026-12-01", phase, price, 10, false)
	}
	day2 := func(n int, phase string, price float64) market.Candle {
		return vwap.BuildCandleForTest("run-1", "SBER", int64(n+1), vwap.MinuteForTest(24*60+n), "2026-12-02", phase, price, 10, false)
	}
	main := string(market.SessionPhaseMainSession)

	return []stateOp{
		{false, day1(0, main, 100)},
		{false, day1(1, main, 100)},
		{true, day1(2, main, 100)},
		{false, day1(3, main, 90)},
		{true, day1(4, main, 89)},
		{false, day1(5, main, 88)},
		{true, day1(6, main, 87)},
		{false, day2(7, main, 87)},
		{false, day2(8, main, 87)},
		{false, day2(9, main, 80)},
		{true, day2(10, main, 79)},
		{false, day2(11, main, 95)},
		{false, day2(12, main, 120)},
		{false, day2(13, main, 118)},
		{false, day2(14, string(market.SessionPhaseFlatten), 118)},
		{false, day2(15, main, 118)},
	}
}

func applyOp(r *vwap.Reversion, op *stateOp) (strategy.Decision, bool) {
	if op.observe {
		r.Observe(op.candle)

		return strategy.Decision{}, false
	}

	return r.Advance(op.candle), true
}

type decisionDumpForStateTest struct {
	Signal            strategy.Signal
	Confidence        float64
	SuggestedQuantity int
	DataQuality       strategy.DataQuality
	Reason            string
	Metadata          map[string]any
}

func decisionJSON(t *testing.T, d strategy.Decision) string {
	t.Helper()

	dump := decisionDumpForStateTest{
		Signal:            d.Signal(),
		Confidence:        d.Confidence(),
		SuggestedQuantity: d.SuggestedQuantity(),
		DataQuality:       d.DataQuality(),
		Reason:            d.Reason(),
		Metadata:          d.Metadata(),
	}

	raw, err := json.Marshal(dump)
	if err != nil {
		t.Fatalf("marshal decision: %v", err)
	}

	return string(raw)
}

type continuousRun struct {
	decisions []string
	snapshots []strategy.StateSnapshot
	rules     map[string]bool
}

func runContinuously(t *testing.T, plan []stateOp) continuousRun {
	t.Helper()
	r := vwap.NewTestReversionForTest(t, vwap.StateTestParamsForTest())
	run := continuousRun{rules: map[string]bool{}}

	for i := range plan {
		decision, decided := applyOp(r, &plan[i])
		if decided {
			run.decisions = append(run.decisions, decisionJSON(t, decision))
			run.rules[decision.Metadata()["rule"].(string)] = true
		} else {
			run.decisions = append(run.decisions, "")
		}

		snapshot, err := r.Snapshot(vwap.StateKeyForTest())
		if err != nil {
			t.Fatalf("snapshot: %v", err)
		}

		run.snapshots = append(run.snapshots, snapshot)
	}

	return run
}

func TestStatePlanCoversEveryDecisionPathAcrossCuts(t *testing.T) {
	t.Parallel()

	run := runContinuously(t, statePlan())

	rules := []string{
		vwap.RuleWarmupForTest, vwap.RuleEntryBuyForTest, vwap.RuleHoldPositionForTest, vwap.RuleExitDateRolloverForTest,
		vwap.RuleExitReversionForTest, vwap.RuleEntrySellForTest, vwap.RuleExitFlattenForTest,
	}
	for _, rule := range rules {
		if !run.rules[rule] {
			t.Fatalf("expected the plan to exercise rule %s, got %v", rule, run.rules)
		}
	}
}

func TestRestoredReversionMatchesContinuousRunAtEveryCut(t *testing.T) {
	t.Parallel()

	plan := statePlan()
	run := runContinuously(t, plan)

	for cut := range len(plan) - 1 {
		restored := vwap.NewTestReversionForTest(t, vwap.StateTestParamsForTest())
		if err := restored.Restore(run.snapshots[cut]); err != nil {
			t.Fatalf("cut %d: restore: %v", cut, err)
		}

		if !plan[cut].observe {
			repeated := restored.Advance(plan[cut].candle)
			if got := decisionJSON(t, repeated); got != run.decisions[cut] {
				t.Fatalf("cut %d: repeated last candle after restore differs\ngot:  %s\nwant: %s", cut, got, run.decisions[cut])
			}
		}

		for next := cut + 1; next < len(plan); next++ {
			decision, decided := applyOp(restored, &plan[next])
			if !decided {
				continue
			}

			if got := decisionJSON(t, decision); got != run.decisions[next] {
				t.Fatalf("cut %d, step %d: decision differs\ngot:  %s\nwant: %s", cut, next, got, run.decisions[next])
			}
		}
	}
}

func TestSnapshotRestoreSnapshotRoundTripIsStable(t *testing.T) {
	t.Parallel()

	run := runContinuously(t, statePlan())

	for cut, snapshot := range run.snapshots {
		restored := vwap.NewTestReversionForTest(t, vwap.StateTestParamsForTest())
		if err := restored.Restore(snapshot); err != nil {
			t.Fatalf("cut %d: restore: %v", cut, err)
		}

		again, err := restored.Snapshot(vwap.StateKeyForTest())
		if err != nil {
			t.Fatalf("cut %d: snapshot: %v", cut, err)
		}

		if !reflect.DeepEqual(again.State, snapshot.State) {
			t.Fatalf("cut %d: snapshot changed after a restore round trip\nbefore: %+v\nafter:  %+v", cut, snapshot.State, again.State)
		}

		if again.Strategy != vwap.StrategyName() || again.Key != vwap.StateKeyForTest() {
			t.Fatalf("cut %d: unexpected snapshot header %+v", cut, again)
		}
	}
}

func TestRestoreRejectsForeignStrategy(t *testing.T) {
	t.Parallel()

	r := vwap.NewTestReversionForTest(t, vwap.StateTestParamsForTest())

	state := vwap.NewState(
		vwap.StateTestParamsForTest(), vwap.NewStateDay(false, "", time.Time{}, false, nil), 0, "", vwap.NoStateMemo(),
	)

	err := r.Restore(strategy.StateSnapshot{Key: vwap.StateKeyForTest(), Strategy: "other", State: state})
	if err == nil {
		t.Fatalf("expected an error for a foreign strategy")
	}
}

type foreignState struct{}

func (foreignState) StrategyName() string { return vwap.StrategyName() }

func TestRestoreRejectsWrongStateType(t *testing.T) {
	t.Parallel()

	r := vwap.NewTestReversionForTest(t, vwap.StateTestParamsForTest())

	err := r.Restore(strategy.StateSnapshot{Key: vwap.StateKeyForTest(), Strategy: vwap.StrategyName(), State: foreignState{}})
	if err == nil {
		t.Fatalf("expected an error for a wrong state type")
	}

	if _, snapshotErr := r.Snapshot(vwap.StateKeyForTest()); snapshotErr == nil {
		t.Fatalf("expected a failed restore to leave no series behind")
	}
}

func TestSnapshotOfUnknownSeriesFails(t *testing.T) {
	t.Parallel()

	r := vwap.NewTestReversionForTest(t, vwap.StateTestParamsForTest())

	if _, err := r.Snapshot(vwap.StateKeyForTest()); err == nil {
		t.Fatalf("expected an error for a series that was never seen")
	}
}

func TestForgetDropsSeriesState(t *testing.T) {
	t.Parallel()

	r := vwap.NewTestReversionForTest(t, vwap.StateTestParamsForTest())
	r.Advance(vwap.BuildCandleForTest("run-1", "SBER", 1, vwap.MinuteForTest(0), "2026-12-01", string(market.SessionPhaseMainSession), 100, 10, false))
	r.Advance(vwap.BuildCandleForTest("run-1", "SBER", 2, vwap.MinuteForTest(1), "2026-12-01", string(market.SessionPhaseMainSession), 100, 10, false))

	r.Forget(vwap.StateKeyForTest())

	if _, err := r.Snapshot(vwap.StateKeyForTest()); err == nil {
		t.Fatalf("expected no state after Forget")
	}

	decision := r.Advance(vwap.BuildCandleForTest("run-1", "SBER", 3, vwap.MinuteForTest(2), "2026-12-01", string(market.SessionPhaseMainSession), 100, 10, false))
	if size := decision.Metadata()["windowSize"]; size != 1 {
		t.Fatalf("expected a fresh window of size 1 after Forget, got %v", size)
	}
}

func TestForgetKeepsOtherSeries(t *testing.T) {
	t.Parallel()

	r := vwap.NewTestReversionForTest(t, vwap.StateTestParamsForTest())
	r.Advance(vwap.BuildCandleForTest("run-1", "SBER", 1, vwap.MinuteForTest(0), "2026-12-01", string(market.SessionPhaseMainSession), 100, 10, false))
	r.Advance(vwap.BuildCandleForTest("run-1", "GAZP", 1, vwap.MinuteForTest(0), "2026-12-01", string(market.SessionPhaseMainSession), 100, 10, false))

	r.Forget(vwap.StateKeyForTest())

	if _, err := r.Snapshot(market.SeriesKey{RunID: "run-1", Ticker: "GAZP"}); err != nil {
		t.Fatalf("expected the other series to survive Forget: %v", err)
	}
}

func TestRestoreCutsWindowToSmallerCurrentCapacityAndWarns(t *testing.T) {
	t.Parallel()

	wide := vwap.NewTestReversionForTest(t, vwap.Params{Window: 5, MinCandles: 2, EntryDeviation: 0.05, ExitDeviation: 0.01, EntryLots: 1, AllowShort: true})
	for i := range 5 {
		wide.Advance(vwap.BuildCandleForTest("run-1", "SBER", int64(i+1), vwap.MinuteForTest(i), "2026-12-01", string(market.SessionPhaseMainSession), 100, 10, false))
	}

	snapshot, err := wide.Snapshot(vwap.StateKeyForTest())
	if err != nil {
		t.Fatalf("snapshot: %v", err)
	}

	var logs bytes.Buffer

	narrow := vwap.NewTestReversionForTest(t, vwap.StateTestParamsForTest())

	narrow.Logger = slog.New(slog.NewTextHandler(&logs, nil))
	if err := narrow.Restore(snapshot); err != nil {
		t.Fatalf("restore: %v", err)
	}

	decision := narrow.Advance(vwap.BuildCandleForTest("run-1", "SBER", 6, vwap.MinuteForTest(5), "2026-12-01", string(market.SessionPhaseMainSession), 100, 10, false))
	if size := decision.Metadata()["windowSize"]; size != 3 {
		t.Fatalf("expected the window cut to capacity 3, got %v", size)
	}

	if from, ok := decision.Metadata()["windowFrom"].(time.Time); !ok || !from.Equal(vwap.MinuteForTest(3)) {
		t.Fatalf("expected the window to start at the 4th candle, got %v", decision.Metadata()["windowFrom"])
	}

	if !strings.Contains(logs.String(), "level=WARN") || !strings.Contains(logs.String(), "params differ") {
		t.Fatalf("expected a warn about changed params, got %q", logs.String())
	}
}

func TestRestoreWithSameParamsDoesNotWarn(t *testing.T) {
	t.Parallel()

	source := vwap.NewTestReversionForTest(t, vwap.StateTestParamsForTest())
	source.Advance(vwap.BuildCandleForTest("run-1", "SBER", 1, vwap.MinuteForTest(0), "2026-12-01", string(market.SessionPhaseMainSession), 100, 10, false))

	snapshot, err := source.Snapshot(vwap.StateKeyForTest())
	if err != nil {
		t.Fatalf("snapshot: %v", err)
	}

	var logs bytes.Buffer

	target := vwap.NewTestReversionForTest(t, vwap.StateTestParamsForTest())

	target.Logger = slog.New(slog.NewTextHandler(&logs, nil))
	if err := target.Restore(snapshot); err != nil {
		t.Fatalf("restore: %v", err)
	}

	if logs.Len() != 0 {
		t.Fatalf("expected no log output for matching params, got %q", logs.String())
	}
}
