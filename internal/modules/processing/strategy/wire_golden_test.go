package strategy_test

import (
	"bytes"
	"encoding/json"
	"flag"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/market/market"
	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/processing/strategy"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/fixtures"
)

var updateGolden = flag.Bool("update", false, "regenerate golden files from the current code output")

func goldenPath(t *testing.T, relPath string) string {
	t.Helper()

	return filepath.Join(fixtures.EventsTestdata(t), relPath)
}

func checkGolden(t *testing.T, relPath string, got []byte) {
	t.Helper()

	path := goldenPath(t, relPath)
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

func readGoldenAsMap(t *testing.T, relPath string) map[string]any {
	t.Helper()

	raw, err := os.ReadFile(goldenPath(t, relPath))
	if err != nil {
		t.Fatalf("read golden %s: %v", relPath, err)
	}

	var row map[string]any
	if err := json.Unmarshal(raw, &row); err != nil {
		t.Fatalf("unmarshal golden %s: %v", relPath, err)
	}

	return row
}

func marshalJSON(t *testing.T, v any) []byte {
	t.Helper()

	out, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}

	return append(out, '\n')
}

type decisionDump struct {
	Signal            strategy.Signal
	Confidence        float64
	SuggestedQuantity int
	DataQuality       strategy.DataQuality
	Reason            string
	Metadata          map[string]any
}

func dumpDecision(d strategy.Decision) decisionDump {
	return decisionDump{
		Signal:            d.Signal(),
		Confidence:        d.Confidence(),
		SuggestedQuantity: d.SuggestedQuantity(),
		DataQuality:       d.DataQuality(),
		Reason:            d.Reason(),
		Metadata:          d.Metadata(),
	}
}

type badStrategy struct{}

func (badStrategy) Advance(market.Candle) strategy.Decision {
	return strategy.NewRawDecisionForTest("WEIRD", 2, -1, "OK", "irrelevant")
}

func TestGoldenContractViolation(t *testing.T) {
	t.Parallel()

	guard := strategy.NewContractGuard(badStrategy{}, nil)

	decision := guard.Advance(market.Candle{})
	checkGolden(t, "recommendations/CONTRACT_VIOLATION.json", marshalJSON(t, dumpDecision(decision)))
}

func TestGoldenDeterministicID(t *testing.T) {
	t.Parallel()

	ids := map[string]string{
		"recommendation": strategy.DeterministicIDForTest("candle-event-fixed", "acc-golden", "strat-golden", "recommendation"),
		"event":          strategy.DeterministicIDForTest("candle-event-fixed", "acc-golden", "strat-golden", "event"),
		"otherSalt":      strategy.DeterministicIDForTest("candle-event-fixed", "acc-golden", "strat-golden", "other"),
		"otherEventID":   strategy.DeterministicIDForTest("candle-event-other", "acc-golden", "strat-golden", "event"),
	}
	checkGolden(t, "deterministic-ids.json", marshalJSON(t, ids))
}

func goldenWireEnvelope() strategy.WireEnvelopeForTest {
	return strategy.WireEnvelopeForTest{
		EventID:       "candle-event-fixed",
		OccurredAt:    time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC),
		CorrelationID: "corr-golden",
	}
}

func goldenWireCandlePayload() strategy.WireCandlePayloadForTest {
	return strategy.WireCandlePayloadForTest{
		RunID:          "run-golden",
		GroupID:        "group-golden",
		Instrument:     strategy.WireInstrumentForTest{Ticker: "GOLD", FIGI: "FIGI000GOLD", Currency: "RUB", LotSize: 10},
		Timeframe:      "1m",
		SequenceNumber: 42,
		CandleTime:     time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC),
		TradingDate:    "2026-12-01",
		SessionPhase:   "MAIN_SESSION",
		Open:           "100",
		High:           "101",
		Low:            "99",
		Close:          "100.5",
		Volume:         1000,
		IsWarmup:       false,
	}
}

func assertRecommendationMatchesGoldenEnvelope(t *testing.T, rec strategy.Recommendation, golden map[string]any) {
	t.Helper()

	decision := rec.Decision()

	if rec.EventID() != golden["eventId"] {
		t.Errorf("eventId: got %q, want %v", rec.EventID(), golden["eventId"])
	}

	if rec.CorrelationID() != golden["correlationId"] {
		t.Errorf("correlationId: got %q, want %v", rec.CorrelationID(), golden["correlationId"])
	}

	if golden["causationId"] != nil && rec.CausationID() != golden["causationId"] {
		t.Errorf("causationId: got %q, want %v", rec.CausationID(), golden["causationId"])
	}

	if rec.Producer() != golden["producer"] {
		t.Errorf("producer: got %q, want %v", rec.Producer(), golden["producer"])
	}

	payload, ok := golden["payload"].(map[string]any)
	if !ok {
		t.Fatalf("golden payload is not an object: %v", golden["payload"])
	}

	if rec.ID() != payload["recommendationId"] {
		t.Errorf("recommendationId: got %q, want %v", rec.ID(), payload["recommendationId"])
	}

	if rec.SourceEventID() != payload["sourceEventId"] {
		t.Errorf("sourceEventId: got %q, want %v", rec.SourceEventID(), payload["sourceEventId"])
	}

	if rec.RunID() != payload["runId"] {
		t.Errorf("runId: got %q, want %v", rec.RunID(), payload["runId"])
	}

	if float64(rec.SequenceNumber()) != payload["sequenceNumber"] {
		t.Errorf("sequenceNumber: got %d, want %v", rec.SequenceNumber(), payload["sequenceNumber"])
	}

	if rec.Ticker() != payload["instrument"] {
		t.Errorf("instrument: got %q, want %v", rec.Ticker(), payload["instrument"])
	}

	if rec.StrategyID() != payload["strategyId"] {
		t.Errorf("strategyId: got %q, want %v", rec.StrategyID(), payload["strategyId"])
	}

	if rec.AccountID() != payload["accountId"] {
		t.Errorf("accountId: got %q, want %v", rec.AccountID(), payload["accountId"])
	}

	if rec.GroupID() != payload["groupId"] {
		t.Errorf("groupId: got %q, want %v", rec.GroupID(), payload["groupId"])
	}

	if string(decision.Signal()) != payload["signal"] {
		t.Errorf("signal: got %q, want %v", decision.Signal(), payload["signal"])
	}

	if decision.Confidence() != payload["confidence"] {
		t.Errorf("confidence: got %v, want %v", decision.Confidence(), payload["confidence"])
	}

	if float64(decision.SuggestedQuantity()) != payload["suggestedQuantity"] {
		t.Errorf("suggestedQuantity: got %v, want %v", decision.SuggestedQuantity(), payload["suggestedQuantity"])
	}

	if string(decision.DataQuality()) != payload["dataQuality"] {
		t.Errorf("dataQuality: got %q, want %v", decision.DataQuality(), payload["dataQuality"])
	}

	if decision.Reason() != payload["reason"] {
		t.Errorf("reason: got %q, want %v", decision.Reason(), payload["reason"])
	}

	if float64(rec.ProcessingTime().Milliseconds()) != payload["processingTimeMs"] {
		t.Errorf("processingTimeMs: got %v, want %v", rec.ProcessingTime().Milliseconds(), payload["processingTimeMs"])
	}
}

func TestGoldenRecommendationEnvelopeWireAssembly(t *testing.T) {
	t.Parallel()

	cc := strategy.CandleClosedForTest(t, goldenWireEnvelope(), goldenWireCandlePayload())
	payload := goldenWireCandlePayload()

	h := &strategy.Handler{
		Identity: strategy.TestIdentityForTest(),
		Clock:    strategy.FixedClockForTest(time.Date(2026, 12, 1, 10, 0, 0, 500_000_000, time.UTC)),
	}

	diagnostics, err := strategy.NewDiagnostics(map[string]any{
		"strategy":       "vwap-reversion",
		"windowSize":     3,
		"candleTime":     payload.CandleTime,
		"windowFrom":     payload.CandleTime.Add(-2 * time.Minute),
		"position":       0,
		"positionAfter":  2,
		"vwap":           86.666667,
		"close":          60.0,
		"deviation":      -0.307692,
		"entryThreshold": 0.2,
		"exitThreshold":  0.1,
	})
	if err != nil {
		t.Fatalf("new diagnostics: %v", err)
	}

	decision, err := strategy.NewEntry(strategy.SignalBuy, 0.5, 2, "golden fixture decision", "ENTRY_BUY", diagnostics)
	if err != nil {
		t.Fatalf("new entry: %v", err)
	}

	recommendation, err := h.BuildRecommendationForTest(cc, decision, h.ClockNowForTest())
	if err != nil {
		t.Fatalf("build recommendation: %v", err)
	}

	golden := readGoldenAsMap(t, "recommendations/envelope-wire-sample.json")
	assertRecommendationMatchesGoldenEnvelope(t, recommendation, golden)
}

func TestGoldenRecommendationEnvelopeLegacySecretless(t *testing.T) {
	t.Parallel()

	cc := strategy.CandleClosedForTest(t, goldenWireEnvelope(), goldenWireCandlePayload())

	h := &strategy.Handler{
		Identity: strategy.TestIdentityForTest(),
		Clock:    strategy.FixedClockForTest(time.Date(2026, 12, 1, 10, 0, 0, 500_000_000, time.UTC)),
	}

	diagnostics, err := strategy.NewDiagnostics(map[string]any{"strategy": "vwap-reversion"})
	if err != nil {
		t.Fatalf("new diagnostics: %v", err)
	}

	decision, err := strategy.NewHold(strategy.DataQualityOK, "golden legacy fixture decision", "NO_SIGNAL", diagnostics)
	if err != nil {
		t.Fatalf("new hold: %v", err)
	}

	recommendation, err := h.BuildRecommendationForTest(cc, decision, h.ClockNowForTest())
	if err != nil {
		t.Fatalf("build recommendation: %v", err)
	}

	golden := readGoldenAsMap(t, "recommendations/legacy-envelope-secretless.json")
	assertRecommendationMatchesGoldenEnvelope(t, recommendation, golden)
}
