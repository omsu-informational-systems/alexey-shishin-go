package vwap_test

import (
	"bytes"
	"encoding/json"
	"flag"
	"os"
	"path/filepath"
	"testing"

	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/market/market"
	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/processing/strategy"
	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/processing/strategy/vwap"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/fixtures"
)

var updateGolden = flag.Bool("update", false, "regenerate golden files from the current code output")

func goldenDir(t *testing.T) string {
	t.Helper()

	return fixtures.EventsTestdata(t)
}

func checkGolden(t *testing.T, relPath string, got []byte) {
	t.Helper()

	path := filepath.Join(goldenDir(t), relPath)
	if *updateGolden {
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatalf("mkdir golden dir for %s: %v", path, err)
		}

		if err := os.WriteFile(path, got, 0o644); err != nil {
			t.Fatalf("write golden %s: %v", path, err)
		}

		return
	}

	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read golden %s (run with -update to regenerate): %v", path, err)
	}

	if !bytes.Equal(want, got) {
		t.Fatalf("golden mismatch for %s:\n--- want ---\n%s\n--- got ---\n%s", path, want, got)
	}
}

type decisionDump struct {
	Signal            strategy.Signal
	Confidence        float64
	SuggestedQuantity int
	DataQuality       strategy.DataQuality
	Reason            string
	Metadata          map[string]any
}

func marshalDecision(t *testing.T, d strategy.Decision) []byte {
	t.Helper()

	dump := decisionDump{
		Signal:            d.Signal(),
		Confidence:        d.Confidence(),
		SuggestedQuantity: d.SuggestedQuantity(),
		DataQuality:       d.DataQuality(),
		Reason:            d.Reason(),
		Metadata:          d.Metadata(),
	}

	out, err := json.MarshalIndent(dump, "", "  ")
	if err != nil {
		t.Fatalf("marshal decision: %v", err)
	}

	return append(out, '\n')
}

func goldenParams() vwap.Params {
	return vwap.Params{Window: 3, MinCandles: 2, EntryDeviation: 0.2, ExitDeviation: 0.1, EntryLots: 2, AllowShort: true}
}

func newGoldenReversion(t *testing.T, allowShort bool) *vwap.Reversion {
	t.Helper()

	p := goldenParams()
	p.AllowShort = allowShort

	r, err := vwap.New(p)
	if err != nil {
		t.Fatalf("new reversion: %v", err)
	}

	return r
}

const goldenDate = "2026-12-01"

func TestGoldenRuleDecisions(t *testing.T) {
	t.Parallel()

	r := newGoldenReversion(t, true)

	warmup := r.Advance(vwap.BuildCandleForTest("run-golden", "GOLD", 1, vwap.MinuteForTest(0), goldenDate, string(market.SessionPhaseMainSession), 100, 1, false))
	checkGolden(t, "recommendations/WARMUP.json", marshalDecision(t, warmup))

	noSignal := r.Advance(vwap.BuildCandleForTest("run-golden", "GOLD", 2, vwap.MinuteForTest(1), goldenDate, string(market.SessionPhaseMainSession), 100, 1, false))
	checkGolden(t, "recommendations/NO_SIGNAL.json", marshalDecision(t, noSignal))

	entryBuy := r.Advance(vwap.BuildCandleForTest("run-golden", "GOLD", 3, vwap.MinuteForTest(2), goldenDate, string(market.SessionPhaseMainSession), 60, 1, false))
	checkGolden(t, "recommendations/ENTRY_BUY.json", marshalDecision(t, entryBuy))

	holdPosition := r.Advance(vwap.BuildCandleForTest("run-golden", "GOLD", 4, vwap.MinuteForTest(3), goldenDate, string(market.SessionPhaseMainSession), 65, 1, false))
	checkGolden(t, "recommendations/HOLD_POSITION.json", marshalDecision(t, holdPosition))

	exitReversion := r.Advance(vwap.BuildCandleForTest("run-golden", "GOLD", 5, vwap.MinuteForTest(4), goldenDate, string(market.SessionPhaseMainSession), 70, 1, false))
	checkGolden(t, "recommendations/EXIT_REVERSION.json", marshalDecision(t, exitReversion))

	entrySell := r.Advance(vwap.BuildCandleForTest("run-golden", "GOLD", 6, vwap.MinuteForTest(5), goldenDate, string(market.SessionPhaseMainSession), 100, 1, false))
	checkGolden(t, "recommendations/ENTRY_SELL.json", marshalDecision(t, entrySell))

	key := market.SeriesKey{RunID: "run-golden", Ticker: "GOLD"}
	if _, err := r.Snapshot(key); err != nil {
		t.Fatalf("snapshot: %v", err)
	}
}

func TestGoldenExitFlatten(t *testing.T) {
	t.Parallel()

	r := newGoldenReversion(t, true)
	r.Advance(vwap.BuildCandleForTest("run-flatten", "GOLD", 1, vwap.MinuteForTest(0), goldenDate, string(market.SessionPhaseMainSession), 100, 1, false))
	r.Advance(vwap.BuildCandleForTest("run-flatten", "GOLD", 2, vwap.MinuteForTest(1), goldenDate, string(market.SessionPhaseMainSession), 60, 1, false))
	exitFlatten := r.Advance(vwap.BuildCandleForTest("run-flatten", "GOLD", 3, vwap.MinuteForTest(2), goldenDate, string(market.SessionPhaseFlatten), 60, 1, false))
	checkGolden(t, "recommendations/EXIT_FLATTEN.json", marshalDecision(t, exitFlatten))
}

func TestGoldenExitOutsideSession(t *testing.T) {
	t.Parallel()

	r := newGoldenReversion(t, true)
	r.Advance(vwap.BuildCandleForTest("run-outside", "GOLD", 1, vwap.MinuteForTest(0), goldenDate, string(market.SessionPhaseMainSession), 100, 1, false))
	r.Advance(vwap.BuildCandleForTest("run-outside", "GOLD", 2, vwap.MinuteForTest(1), goldenDate, string(market.SessionPhaseMainSession), 60, 1, false))
	exitOutside := r.Advance(vwap.BuildCandleForTest("run-outside", "GOLD", 3, vwap.MinuteForTest(2), goldenDate, string(market.SessionPhaseOutsideMainSession), 60, 1, false))
	checkGolden(t, "recommendations/EXIT_OUTSIDE_SESSION.json", marshalDecision(t, exitOutside))
}

func TestGoldenExitDateRollover(t *testing.T) {
	t.Parallel()

	r := newGoldenReversion(t, true)
	r.Advance(vwap.BuildCandleForTest("run-rollover", "GOLD", 1, vwap.MinuteForTest(0), goldenDate, string(market.SessionPhaseMainSession), 100, 1, false))
	r.Advance(vwap.BuildCandleForTest("run-rollover", "GOLD", 2, vwap.MinuteForTest(1), goldenDate, string(market.SessionPhaseMainSession), 60, 1, false))
	exitRollover := r.Advance(vwap.BuildCandleForTest("run-rollover", "GOLD", 3, vwap.MinuteForTest(2), "2026-12-02", string(market.SessionPhaseMainSession), 60, 1, false))
	checkGolden(t, "recommendations/EXIT_DATE_ROLLOVER.json", marshalDecision(t, exitRollover))
}

func TestGoldenEntryBlockedPhase(t *testing.T) {
	t.Parallel()

	r := newGoldenReversion(t, true)
	r.Advance(vwap.BuildCandleForTest("run-blocked", "GOLD", 1, vwap.MinuteForTest(0), goldenDate, string(market.SessionPhaseMainSession), 100, 1, false))
	blocked := r.Advance(vwap.BuildCandleForTest("run-blocked", "GOLD", 2, vwap.MinuteForTest(1), goldenDate, string(market.SessionPhaseOutsideMainSession), 100, 1, false))
	checkGolden(t, "recommendations/ENTRY_BLOCKED_PHASE.json", marshalDecision(t, blocked))
}

func TestGoldenZeroVolume(t *testing.T) {
	t.Parallel()

	r := newGoldenReversion(t, true)
	r.Advance(vwap.BuildCandleForTest("run-zerovol", "GOLD", 1, vwap.MinuteForTest(0), goldenDate, string(market.SessionPhaseMainSession), 100, 0, false))
	zeroVolume := r.Advance(vwap.BuildCandleForTest("run-zerovol", "GOLD", 2, vwap.MinuteForTest(1), goldenDate, string(market.SessionPhaseMainSession), 100, 0, false))
	checkGolden(t, "recommendations/ZERO_VOLUME.json", marshalDecision(t, zeroVolume))
}

func TestGoldenShortDisabled(t *testing.T) {
	t.Parallel()

	r := newGoldenReversion(t, false)
	r.Advance(vwap.BuildCandleForTest("run-shortdisabled", "GOLD", 1, vwap.MinuteForTest(0), goldenDate, string(market.SessionPhaseMainSession), 100, 1, false))
	r.Advance(vwap.BuildCandleForTest("run-shortdisabled", "GOLD", 2, vwap.MinuteForTest(1), goldenDate, string(market.SessionPhaseMainSession), 100, 1, false))
	shortDisabled := r.Advance(vwap.BuildCandleForTest("run-shortdisabled", "GOLD", 3, vwap.MinuteForTest(2), goldenDate, string(market.SessionPhaseMainSession), 140, 1, false))
	checkGolden(t, "recommendations/SHORT_DISABLED.json", marshalDecision(t, shortDisabled))
}

func TestGoldenDegradedInput(t *testing.T) {
	t.Parallel()

	r := newGoldenReversion(t, true)
	c := vwap.BuildCandleWithCloseForTest("run-degraded-input", "GOLD", 1, vwap.MinuteForTest(0), goldenDate, string(market.SessionPhaseMainSession), 100, 1, false, "not-a-number")
	degradedInput := r.Advance(c)
	checkGolden(t, "recommendations/DEGRADED_INPUT.json", marshalDecision(t, degradedInput))
}

func TestGoldenDegradedStaleDate(t *testing.T) {
	t.Parallel()

	r := newGoldenReversion(t, true)
	r.Advance(vwap.BuildCandleForTest("run-degraded-stale", "GOLD", 1, vwap.MinuteForTest(0), goldenDate, string(market.SessionPhaseMainSession), 100, 1, false))
	degradedStale := r.Advance(vwap.BuildCandleForTest("run-degraded-stale", "GOLD", 2, vwap.MinuteForTest(1), "2026-11-30", string(market.SessionPhaseMainSession), 100, 1, false))
	checkGolden(t, "recommendations/DEGRADED_STALE_DATE.json", marshalDecision(t, degradedStale))
}

func TestGoldenDegradedOrder(t *testing.T) {
	t.Parallel()

	r := newGoldenReversion(t, true)
	r.Advance(vwap.BuildCandleForTest("run-degraded-order", "GOLD", 1, vwap.MinuteForTest(5), goldenDate, string(market.SessionPhaseMainSession), 100, 1, false))
	degradedOrder := r.Advance(vwap.BuildCandleForTest("run-degraded-order", "GOLD", 2, vwap.MinuteForTest(2), goldenDate, string(market.SessionPhaseMainSession), 100, 1, false))
	checkGolden(t, "recommendations/DEGRADED_ORDER.json", marshalDecision(t, degradedOrder))
}
