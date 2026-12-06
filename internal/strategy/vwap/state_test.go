package vwap

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/events"
	"github.com/omsu-informational-systems/alexey-shishin/internal/strategy"
)

var stateKey = strategy.SeriesKey{RunID: "run-1", Ticker: "SBER"}

type stateOp struct {
	observe bool
	candle  events.CandleClosedPayload
}

func statePlan() []stateOp {
	day1 := func(n int, phase string, price float64) events.CandleClosedPayload {
		return buildCandle("run-1", "SBER", int64(n+1), minute(n), "2026-12-01", phase, price, 10, false)
	}
	day2 := func(n int, phase string, price float64) events.CandleClosedPayload {
		return buildCandle("run-1", "SBER", int64(n+1), minute(24*60+n), "2026-12-02", phase, price, 10, false)
	}
	main := events.SessionPhaseMainSession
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
		{false, day2(14, events.SessionPhaseFlatten, 118)},
		{false, day2(15, main, 118)},
	}
}

func stateTestParams() Params {
	return Params{Window: 3, MinCandles: 2, EntryDeviation: 0.05, ExitDeviation: 0.01, EntryLots: 1, AllowShort: true}
}

func applyOp(r *Reversion, op stateOp) (strategy.Decision, bool) {
	if op.observe {
		r.Observe(op.candle)
		return strategy.Decision{}, false
	}
	return r.Decide(op.candle), true
}

func decisionJSON(t *testing.T, d strategy.Decision) string {
	t.Helper()
	raw, err := json.Marshal(d)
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
	r := newTestReversion(t, stateTestParams())
	run := continuousRun{rules: map[string]bool{}}
	for _, op := range plan {
		decision, decided := applyOp(r, op)
		if decided {
			run.decisions = append(run.decisions, decisionJSON(t, decision))
			run.rules[decision.Metadata["rule"].(string)] = true
		} else {
			run.decisions = append(run.decisions, "")
		}
		snapshot, err := r.Snapshot(stateKey)
		if err != nil {
			t.Fatalf("snapshot: %v", err)
		}
		run.snapshots = append(run.snapshots, snapshot)
	}
	return run
}

func TestStatePlanCoversEveryDecisionPathAcrossCuts(t *testing.T) {
	run := runContinuously(t, statePlan())

	for _, rule := range []string{ruleWarmup, ruleEntryBuy, ruleHoldPosition, ruleExitDateRollover, ruleExitReversion, ruleEntrySell, ruleExitFlatten} {
		if !run.rules[rule] {
			t.Fatalf("expected the plan to exercise rule %s, got %v", rule, run.rules)
		}
	}
}

func TestRestoredReversionMatchesContinuousRunAtEveryCut(t *testing.T) {
	plan := statePlan()
	run := runContinuously(t, plan)

	for cut := 0; cut < len(plan)-1; cut++ {
		restored := newTestReversion(t, stateTestParams())
		if err := restored.Restore(run.snapshots[cut]); err != nil {
			t.Fatalf("cut %d: restore: %v", cut, err)
		}

		if !plan[cut].observe {
			repeated := restored.Decide(plan[cut].candle)
			if got := decisionJSON(t, repeated); got != run.decisions[cut] {
				t.Fatalf("cut %d: repeated last candle after restore differs\ngot:  %s\nwant: %s", cut, got, run.decisions[cut])
			}
		}

		for next := cut + 1; next < len(plan); next++ {
			decision, decided := applyOp(restored, plan[next])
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
	run := runContinuously(t, statePlan())

	for cut, snapshot := range run.snapshots {
		restored := newTestReversion(t, stateTestParams())
		if err := restored.Restore(snapshot); err != nil {
			t.Fatalf("cut %d: restore: %v", cut, err)
		}
		again, err := restored.Snapshot(stateKey)
		if err != nil {
			t.Fatalf("cut %d: snapshot: %v", cut, err)
		}
		if string(again.Data) != string(snapshot.Data) {
			t.Fatalf("cut %d: snapshot changed after a restore round trip\nbefore: %s\nafter:  %s", cut, snapshot.Data, again.Data)
		}
		if again.Strategy != strategyName || again.Key != stateKey {
			t.Fatalf("cut %d: unexpected snapshot header %+v", cut, again)
		}
	}
}

func TestRestoreRejectsForeignStrategy(t *testing.T) {
	r := newTestReversion(t, stateTestParams())

	err := r.Restore(strategy.StateSnapshot{Key: stateKey, Strategy: "other", Data: json.RawMessage(`{}`)})

	if err == nil {
		t.Fatalf("expected an error for a foreign strategy")
	}
}

func TestRestoreRejectsUnknownVersion(t *testing.T) {
	r := newTestReversion(t, stateTestParams())

	err := r.Restore(strategy.StateSnapshot{Key: stateKey, Strategy: strategyName, Data: json.RawMessage(`{"version":99}`)})

	if err == nil || !strings.Contains(err.Error(), "version") {
		t.Fatalf("expected an unsupported version error, got %v", err)
	}
}

func TestRestoreRejectsMalformedData(t *testing.T) {
	r := newTestReversion(t, stateTestParams())

	err := r.Restore(strategy.StateSnapshot{Key: stateKey, Strategy: strategyName, Data: json.RawMessage(`{"version":`)})

	if err == nil {
		t.Fatalf("expected an error for malformed data")
	}
	if _, snapshotErr := r.Snapshot(stateKey); snapshotErr == nil {
		t.Fatalf("expected a failed restore to leave no series behind")
	}
}

func TestSnapshotOfUnknownSeriesFails(t *testing.T) {
	r := newTestReversion(t, stateTestParams())

	if _, err := r.Snapshot(stateKey); err == nil {
		t.Fatalf("expected an error for a series that was never seen")
	}
}

func TestForgetDropsSeriesState(t *testing.T) {
	r := newTestReversion(t, stateTestParams())
	r.Decide(buildCandle("run-1", "SBER", 1, minute(0), "2026-12-01", events.SessionPhaseMainSession, 100, 10, false))
	r.Decide(buildCandle("run-1", "SBER", 2, minute(1), "2026-12-01", events.SessionPhaseMainSession, 100, 10, false))

	r.Forget(stateKey)

	if _, err := r.Snapshot(stateKey); err == nil {
		t.Fatalf("expected no state after Forget")
	}
	decision := r.Decide(buildCandle("run-1", "SBER", 3, minute(2), "2026-12-01", events.SessionPhaseMainSession, 100, 10, false))
	if size := decision.Metadata["windowSize"]; size != 1 {
		t.Fatalf("expected a fresh window of size 1 after Forget, got %v", size)
	}
}

func TestForgetKeepsOtherSeries(t *testing.T) {
	r := newTestReversion(t, stateTestParams())
	r.Decide(buildCandle("run-1", "SBER", 1, minute(0), "2026-12-01", events.SessionPhaseMainSession, 100, 10, false))
	r.Decide(buildCandle("run-1", "GAZP", 1, minute(0), "2026-12-01", events.SessionPhaseMainSession, 100, 10, false))

	r.Forget(stateKey)

	if _, err := r.Snapshot(strategy.SeriesKey{RunID: "run-1", Ticker: "GAZP"}); err != nil {
		t.Fatalf("expected the other series to survive Forget: %v", err)
	}
}

func TestRestoreCutsWindowToSmallerCurrentCapacityAndWarns(t *testing.T) {
	wide := newTestReversion(t, Params{Window: 5, MinCandles: 2, EntryDeviation: 0.05, ExitDeviation: 0.01, EntryLots: 1, AllowShort: true})
	for i := 0; i < 5; i++ {
		wide.Decide(buildCandle("run-1", "SBER", int64(i+1), minute(i), "2026-12-01", events.SessionPhaseMainSession, 100, 10, false))
	}
	snapshot, err := wide.Snapshot(stateKey)
	if err != nil {
		t.Fatalf("snapshot: %v", err)
	}

	var logs bytes.Buffer
	narrow := newTestReversion(t, stateTestParams())
	narrow.Logger = slog.New(slog.NewTextHandler(&logs, nil))
	if err := narrow.Restore(snapshot); err != nil {
		t.Fatalf("restore: %v", err)
	}

	decision := narrow.Decide(buildCandle("run-1", "SBER", 6, minute(5), "2026-12-01", events.SessionPhaseMainSession, 100, 10, false))
	if size := decision.Metadata["windowSize"]; size != 3 {
		t.Fatalf("expected the window cut to capacity 3, got %v", size)
	}
	if from, ok := decision.Metadata["windowFrom"].(time.Time); !ok || !from.Equal(minute(3)) {
		t.Fatalf("expected the window to start at the 4th candle, got %v", decision.Metadata["windowFrom"])
	}
	if !strings.Contains(logs.String(), "level=WARN") || !strings.Contains(logs.String(), "params differ") {
		t.Fatalf("expected a warn about changed params, got %q", logs.String())
	}
}

func TestRestoreWithSameParamsDoesNotWarn(t *testing.T) {
	source := newTestReversion(t, stateTestParams())
	source.Decide(buildCandle("run-1", "SBER", 1, minute(0), "2026-12-01", events.SessionPhaseMainSession, 100, 10, false))
	snapshot, err := source.Snapshot(stateKey)
	if err != nil {
		t.Fatalf("snapshot: %v", err)
	}

	var logs bytes.Buffer
	target := newTestReversion(t, stateTestParams())
	target.Logger = slog.New(slog.NewTextHandler(&logs, nil))
	if err := target.Restore(snapshot); err != nil {
		t.Fatalf("restore: %v", err)
	}

	if logs.Len() != 0 {
		t.Fatalf("expected no log output for matching params, got %q", logs.String())
	}
}
