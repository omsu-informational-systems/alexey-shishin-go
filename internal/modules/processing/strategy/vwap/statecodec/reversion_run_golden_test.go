package statecodec_test

import (
	"bytes"
	"encoding/json"
	"os"
	"testing"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/market/market"
	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/processing/strategy"
	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/processing/strategy/vwap"
	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/processing/strategy/vwap/statecodec"
)

type runDecisionDump struct {
	Signal            strategy.Signal
	Confidence        float64
	SuggestedQuantity int
	DataQuality       strategy.DataQuality
	Reason            string
	Metadata          map[string]any
}

type runStepResult struct {
	Index    int             `json:"index"`
	Decision runDecisionDump `json:"decision"`
}

type runSnapshotDump struct {
	Key      market.SeriesKey
	Strategy string
	Data     json.RawMessage
}

type runOutput struct {
	Steps    []runStepResult `json:"steps"`
	Snapshot runSnapshotDump `json:"snapshot"`
}

type runCandleSpec struct {
	offsetMinutes int
	tradingDate   string
	sessionPhase  string
	open          string
	high          string
	low           string
	close         string
	volume        int64
	isWarmup      bool
}

func TestReversionRunMatchesGolden(t *testing.T) {
	t.Parallel()

	params := vwap.Params{
		Window:         5,
		MinCandles:     3,
		EntryDeviation: 0.01,
		ExitDeviation:  0.003,
		EntryLots:      1,
		AllowShort:     true,
	}

	r, err := vwap.New(params)
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	base := time.Date(2026, 1, 5, 10, 0, 0, 0, time.UTC)
	instrument := market.Instrument{Ticker: "SBER", FIGI: "FIGI1", Currency: "RUB", LotSize: 10}

	specs := []runCandleSpec{
		{0, "2026-01-05", string(market.SessionPhaseMainSessionWarmup), "100", "101", "99", "100", 1000, true},
		{1, "2026-01-05", string(market.SessionPhaseMainSession), "100", "101", "99", "100.5", 1000, false},
		{2, "2026-01-05", string(market.SessionPhaseMainSession), "100.5", "101", "99.5", "100.2", 1000, false},
		{3, "2026-01-05", string(market.SessionPhaseMainSession), "100.2", "101", "99.5", "98.5", 1500, false},
		{4, "2026-01-05", string(market.SessionPhaseMainSession), "98.5", "99", "97", "98.4", 1500, false},
		{5, "2026-01-05", string(market.SessionPhaseMainSession), "98.4", "99", "97", "99.2", 1500, false},
		{6, "2026-01-05", string(market.SessionPhaseMainSession), "99.2", "100", "98", "101.9", 1500, false},
		{7, "2026-01-05", string(market.SessionPhaseMainSession), "101.9", "102", "100", "101.8", 1500, false},
		{8, "2026-01-05", string(market.SessionPhaseFlatten), "101.8", "102", "100", "101.7", 1500, false},
		{9, "2026-01-05", string(market.SessionPhaseMainSession), "not-a-number", "102", "100", "bad", 1500, false},
		{4, "2026-01-05", string(market.SessionPhaseMainSession), "98.5", "99", "97", "98.4", 1500, false},
		{10, "2026-01-05", string(market.SessionPhaseMainSession), "100", "101", "99", "100.1", 0, false},
		{11, "2026-01-06", string(market.SessionPhaseOutsideMainSession), "100.1", "101", "99", "100.0", 1000, false},
	}

	var steps []runStepResult

	for i, sp := range specs {
		candle, newCandleErr := market.NewCandle(market.CandleParams{
			RunID:               "run-1",
			GroupID:             "group-1",
			Instrument:          instrument,
			Timeframe:           "1m",
			SequenceNumber:      int64(i + 1),
			CandleTime:          base.Add(time.Duration(sp.offsetMinutes) * time.Minute),
			ReportedTradingDate: sp.tradingDate,
			SessionPhase:        market.SessionPhase(sp.sessionPhase),
			Open:                sp.open,
			High:                sp.high,
			Low:                 sp.low,
			Close:               sp.close,
			Volume:              sp.volume,
			IsWarmup:            sp.isWarmup,
		})
		if newCandleErr != nil {
			t.Fatalf("NewCandle: %v", newCandleErr)
		}

		decision := r.Advance(candle)
		steps = append(steps, runStepResult{Index: i, Decision: runDecisionDump{
			Signal:            decision.Signal(),
			Confidence:        decision.Confidence(),
			SuggestedQuantity: decision.SuggestedQuantity(),
			DataQuality:       decision.DataQuality(),
			Reason:            decision.Reason(),
			Metadata:          decision.Metadata(),
		}})
	}

	snap, err := r.Snapshot(market.SeriesKey{RunID: "run-1", Ticker: "SBER"})
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}

	codec := statecodec.New()

	data, err := codec.Encode(snap.Strategy, snap.State)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}

	snapDump := runSnapshotDump{Key: snap.Key, Strategy: snap.Strategy, Data: json.RawMessage(data)}

	got, err := json.MarshalIndent(runOutput{Steps: steps, Snapshot: snapDump}, "", "  ")
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}

	want, err := os.ReadFile("../testdata/reversion_run.golden.json")
	if err != nil {
		t.Fatalf("read golden: %v", err)
	}

	if !bytes.Equal(got, want) {
		t.Fatalf("reversion run output diverges from golden\ngot:\n%s\nwant:\n%s", got, want)
	}
}
