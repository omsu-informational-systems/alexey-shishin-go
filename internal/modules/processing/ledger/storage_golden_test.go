package ledger_test

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/market/market"
	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/processing/ledger"
	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/processing/strategy"
	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/processing/strategy/vwap"
	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/processing/strategy/vwap/statecodec"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/fixtures"
)

func goldenEventsPath(t *testing.T, relPath string) string {
	t.Helper()

	return filepath.Join(fixtures.EventsTestdata(t), relPath)
}

func readGoldenEvents(t *testing.T, relPath string) []byte {
	t.Helper()

	path := goldenEventsPath(t, relPath)

	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read golden %s: %v", path, err)
	}

	return raw
}

type goldenEnvelopeDocument struct {
	EventID       string  `json:"eventId"`
	OccurredAt    string  `json:"occurredAt"`
	CorrelationID string  `json:"correlationId"`
	CausationID   *string `json:"causationId"`
	Producer      string  `json:"producer"`
	Payload       struct {
		RecommendationID  string         `json:"recommendationId"`
		SourceEventID     string         `json:"sourceEventId"`
		RunID             string         `json:"runId"`
		SequenceNumber    int64          `json:"sequenceNumber"`
		Instrument        string         `json:"instrument"`
		StrategyID        string         `json:"strategyId"`
		AccountID         string         `json:"accountId"`
		GroupID           string         `json:"groupId"`
		Signal            string         `json:"signal"`
		Confidence        float64        `json:"confidence"`
		SuggestedQuantity int            `json:"suggestedQuantity"`
		DataQuality       string         `json:"dataQuality"`
		Reason            string         `json:"reason"`
		ProcessingTimeMs  int64          `json:"processingTimeMs"`
		Metadata          map[string]any `json:"metadata"`
	} `json:"payload"`
}

func recommendationRecordFromGoldenEnvelope(t *testing.T, raw []byte) ledger.RecommendationRecord {
	t.Helper()

	var document goldenEnvelopeDocument
	if err := json.Unmarshal(raw, &document); err != nil {
		t.Fatalf("decode golden envelope: %v", err)
	}

	occurredAt, err := time.Parse(time.RFC3339Nano, document.OccurredAt)
	if err != nil {
		t.Fatalf("parse occurredAt: %v", err)
	}

	causationID := ""
	if document.CausationID != nil {
		causationID = *document.CausationID
	}

	return ledger.RecommendationRecord{
		RecommendationID:  document.Payload.RecommendationID,
		EventID:           document.EventID,
		SourceEventID:     document.Payload.SourceEventID,
		CorrelationID:     document.CorrelationID,
		CausationID:       causationID,
		OccurredAt:        occurredAt,
		ProcessingTime:    time.Duration(document.Payload.ProcessingTimeMs) * time.Millisecond,
		Producer:          document.Producer,
		AccountID:         document.Payload.AccountID,
		StrategyID:        document.Payload.StrategyID,
		GroupID:           document.Payload.GroupID,
		RunID:             document.Payload.RunID,
		Ticker:            document.Payload.Instrument,
		SequenceNumber:    document.Payload.SequenceNumber,
		Signal:            document.Payload.Signal,
		Confidence:        document.Payload.Confidence,
		SuggestedQuantity: document.Payload.SuggestedQuantity,
		DataQuality:       document.Payload.DataQuality,
		Reason:            document.Payload.Reason,
		Metadata:          document.Payload.Metadata,
	}
}

func TestPriorOfReadsLegacyDecidedRowUnpublished(t *testing.T) {
	t.Parallel()

	envelope := readGoldenEvents(t, "recommendations/envelope-wire-sample.json")
	record := recommendationRecordFromGoldenEnvelope(t, envelope)

	processed := ledger.Processed{Disposition: ledger.DispositionDecided, Recommendation: record, Published: false}

	prior, err := ledger.PriorOf(processed)
	if err != nil {
		t.Fatalf("priorOf: %v", err)
	}

	if prior.Status != strategy.PriorPending {
		t.Fatalf("expected PriorPending for an unpublished legacy row, got %v", prior.Status)
	}

	decision := prior.Recommendation.Decision()
	if string(decision.Signal()) != "BUY" {
		t.Fatalf("expected legacy row signal BUY, got %q", decision.Signal())
	}

	metadata := decision.Metadata()
	if _, ok := metadata["windowSize"].(float64); !ok {
		t.Fatalf("expected legacy metadata windowSize to decode as float64, got %T", metadata["windowSize"])
	}

	if _, ok := metadata["rule"].(string); !ok {
		t.Fatalf("expected legacy metadata rule to decode as string, got %T", metadata["rule"])
	}
}

func TestPriorOfReadsLegacyDecidedRowPublished(t *testing.T) {
	t.Parallel()

	envelope := readGoldenEvents(t, "recommendations/envelope-wire-sample.json")
	record := recommendationRecordFromGoldenEnvelope(t, envelope)

	processed := ledger.Processed{Disposition: ledger.DispositionDecided, Recommendation: record, Published: true}

	prior, err := ledger.PriorOf(processed)
	if err != nil {
		t.Fatalf("priorOf: %v", err)
	}

	if prior.Status != strategy.PriorPublished {
		t.Fatalf("expected PriorPublished for a published legacy row, got %v", prior.Status)
	}
}

func TestPriorOfReadsLegacyObservedRow(t *testing.T) {
	t.Parallel()

	prior, err := ledger.PriorOf(ledger.Processed{Disposition: ledger.DispositionObserved})
	if err != nil {
		t.Fatalf("priorOf: %v", err)
	}

	if prior.Status != strategy.PriorObserved {
		t.Fatalf("expected PriorObserved, got %v", prior.Status)
	}
}

func TestRestorerRestoresLegacyStateRecordWithOpenPositionAndZeroSkipped(t *testing.T) {
	t.Parallel()

	legacyState := readGoldenEvents(t, "strategy_state.state.v1.json")

	reversion, err := vwap.New(vwap.Params{Window: 3, MinCandles: 2, EntryDeviation: 0.2, ExitDeviation: 0.1, EntryLots: 2, AllowShort: true})
	if err != nil {
		t.Fatalf("new reversion: %v", err)
	}

	decodedState, err := statecodec.New().Decode("vwap-reversion", legacyState)
	if err != nil {
		t.Fatalf("decode legacy state: %v", err)
	}

	store := ledger.NewRestoreTestStore([]ledger.StateRecord{{
		Key:                market.SeriesKey{RunID: "run-golden", Ticker: "GOLD"},
		Strategy:           "vwap-reversion",
		State:              decodedState,
		LastSequenceNumber: 6,
		LastSourceEventID:  "candle-6",
	}}, 6, true)

	seq := ledger.NewRestoreTestSequenceRestorer()
	logs := &bytes.Buffer{}
	restorer := &ledger.Restorer{Store: store, State: reversion, Sequence: seq, Logger: slog.New(slog.NewTextHandler(logs, nil))}

	if restoreErr := restorer.Restore(context.Background()); restoreErr != nil {
		t.Fatalf("restore: %v", restoreErr)
	}

	snapshot, err := reversion.Snapshot(market.SeriesKey{RunID: "run-golden", Ticker: "GOLD"})
	if err != nil {
		t.Fatalf("snapshot restored series: %v", err)
	}

	restored, ok := snapshot.State.(vwap.State)
	if !ok {
		t.Fatalf("expected a vwap.State, got %T", snapshot.State)
	}

	if restored.Position() != -2 {
		t.Fatalf("expected restored open position -2, got %d", restored.Position())
	}

	out := logs.String()
	if !bytes.Contains([]byte(out), []byte("skipped=0")) {
		t.Fatalf("expected zero skipped series in restore log, got %q", out)
	}

	calls := ledger.RestoreTestSequenceRestorerCalls(seq)
	if len(calls) != 1 || calls[0] != 6 {
		t.Fatalf("expected last sequence number 6 restored, got %v", calls)
	}
}
