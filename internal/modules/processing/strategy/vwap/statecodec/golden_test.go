package statecodec_test

import (
	"bytes"
	"encoding/json"
	"flag"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/market/market"
	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/market/market/markettest"
	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/processing/strategy/vwap"
	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/processing/strategy/vwap/statecodec"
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

var goldenBaseTime = time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)

func goldenMinute(n int) time.Time {
	return goldenBaseTime.Add(time.Duration(n) * time.Minute)
}

func goldenCandle(runID, ticker string, seq int64, when time.Time, tradingDate, phase string, price float64, volume int64) market.Candle {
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
		WithClose(ps).
		WithVolume(volume).
		WithIsWarmup(false).
		Build()
}

const goldenDate = "2026-12-01"

func TestGoldenStateV1(t *testing.T) {
	t.Parallel()

	p := vwap.Params{Window: 3, MinCandles: 2, EntryDeviation: 0.2, ExitDeviation: 0.1, EntryLots: 2, AllowShort: true}

	r, err := vwap.New(p)
	if err != nil {
		t.Fatalf("new reversion: %v", err)
	}

	main := string(market.SessionPhaseMainSession)
	r.Advance(goldenCandle("run-golden", "GOLD", 1, goldenMinute(0), goldenDate, main, 100, 1))
	r.Advance(goldenCandle("run-golden", "GOLD", 2, goldenMinute(1), goldenDate, main, 100, 1))
	r.Advance(goldenCandle("run-golden", "GOLD", 3, goldenMinute(2), goldenDate, main, 60, 1))
	r.Advance(goldenCandle("run-golden", "GOLD", 4, goldenMinute(3), goldenDate, main, 65, 1))
	r.Advance(goldenCandle("run-golden", "GOLD", 5, goldenMinute(4), goldenDate, main, 70, 1))
	r.Advance(goldenCandle("run-golden", "GOLD", 6, goldenMinute(5), goldenDate, main, 100, 1))

	key := market.SeriesKey{RunID: "run-golden", Ticker: "GOLD"}

	snapshot, err := r.Snapshot(key)
	if err != nil {
		t.Fatalf("snapshot: %v", err)
	}

	codec := statecodec.New()

	data, err := codec.Encode(snapshot.Strategy, snapshot.State)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}

	var doc any

	unmarshalErr := json.Unmarshal(data, &doc)
	if unmarshalErr != nil {
		t.Fatalf("decode encoded state for canonical re-encoding: %v", unmarshalErr)
	}

	canonical, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		t.Fatalf("re-encode state: %v", err)
	}

	checkGolden(t, "strategy_state.state.v1.json", append(canonical, '\n'))
}
