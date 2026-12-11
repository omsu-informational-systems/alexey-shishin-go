package postgres_test

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/processing/ledger"
	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/processing/postgres"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/fixtures"
)

type testCandleInstrumentDocument struct {
	Ticker   string `json:"ticker"`
	FIGI     string `json:"figi"`
	Currency string `json:"currency"`
	LotSize  int    `json:"lotSize"`
}

type testCandleDocument struct {
	RunID          string                       `json:"runId"`
	GroupID        string                       `json:"groupId"`
	Instrument     testCandleInstrumentDocument `json:"instrument"`
	Timeframe      string                       `json:"timeframe"`
	SequenceNumber int64                        `json:"sequenceNumber"`
	CandleTime     time.Time                    `json:"candleTime"`
	TradingDate    string                       `json:"tradingDate"`
	SessionPhase   string                       `json:"sessionPhase"`
	Open           string                       `json:"open"`
	High           string                       `json:"high"`
	Low            string                       `json:"low"`
	Close          string                       `json:"close"`
	Volume         int64                        `json:"volume"`
	IsWarmup       bool                         `json:"isWarmup"`
}

func decodeCandlePayload(payload []byte, record *ledger.CandleRecord) error {
	var document testCandleDocument
	if err := json.Unmarshal(payload, &document); err != nil {
		return err
	}

	record.RunID = document.RunID
	record.GroupID = document.GroupID
	record.Ticker = document.Instrument.Ticker
	record.FIGI = document.Instrument.FIGI
	record.Currency = document.Instrument.Currency
	record.LotSize = document.Instrument.LotSize
	record.Timeframe = document.Timeframe
	record.SequenceNumber = document.SequenceNumber
	record.CandleTime = document.CandleTime
	record.TradingDate = document.TradingDate
	record.SessionPhase = document.SessionPhase
	record.Open = document.Open
	record.High = document.High
	record.Low = document.Low
	record.Close = document.Close
	record.Volume = document.Volume
	record.IsWarmup = document.IsWarmup

	return nil
}

func goldenCandleRecord() ledger.CandleRecord {
	return ledger.CandleRecord{
		RunID:          "run-golden",
		GroupID:        "group-golden",
		Ticker:         "GOLD",
		FIGI:           "FIGI000GOLD",
		Currency:       "RUB",
		LotSize:        10,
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

func readGoldenCandlePayload(t *testing.T) []byte {
	t.Helper()

	data, err := os.ReadFile(filepath.Join(fixtures.EventsTestdata(t), "candle-payload.json"))
	if err != nil {
		t.Fatalf("read golden candle payload: %v", err)
	}

	return data
}

func TestEncodeCandlePayloadMatchesGoldenBytes(t *testing.T) {
	t.Parallel()

	record := goldenCandleRecord()

	encoded, err := postgres.EncodeCandleDocumentPayload(&record)
	if err != nil {
		t.Fatalf("encode candle payload: %v", err)
	}

	var got, want map[string]any
	if err := json.Unmarshal(encoded, &got); err != nil {
		t.Fatalf("unmarshal encoded: %v", err)
	}

	if err := json.Unmarshal(readGoldenCandlePayload(t), &want); err != nil {
		t.Fatalf("unmarshal golden: %v", err)
	}

	gotJSON, _ := json.Marshal(got)

	wantJSON, _ := json.Marshal(want)
	if !bytes.Equal(gotJSON, wantJSON) {
		t.Fatalf("encoded candle payload does not match golden bytes: got %s want %s", encoded, readGoldenCandlePayload(t))
	}
}

func TestDecodeCandlePayloadRoundTripsGoldenBytes(t *testing.T) {
	t.Parallel()

	var record ledger.CandleRecord
	if err := decodeCandlePayload(readGoldenCandlePayload(t), &record); err != nil {
		t.Fatalf("decode candle payload: %v", err)
	}

	want := goldenCandleRecord()
	if record != want {
		t.Fatalf("decoded record mismatch:\n got  %+v\n want %+v", record, want)
	}
}

func TestEncodeDecodeCandlePayloadIsLossless(t *testing.T) {
	t.Parallel()

	want := goldenCandleRecord()

	encoded, err := postgres.EncodeCandleDocumentPayload(&want)
	if err != nil {
		t.Fatalf("encode candle payload: %v", err)
	}

	var got ledger.CandleRecord
	if err := decodeCandlePayload(encoded, &got); err != nil {
		t.Fatalf("decode candle payload: %v", err)
	}

	if got != want {
		t.Fatalf("round trip mismatch:\n got  %+v\n want %+v", got, want)
	}
}

func readGoldenRecommendationEnvelope(t *testing.T, name string) []byte {
	t.Helper()

	data, err := os.ReadFile(filepath.Join(fixtures.EventsTestdata(t), "recommendations", name))
	if err != nil {
		t.Fatalf("read golden recommendation envelope %s: %v", name, err)
	}

	return data
}

func goldenWireRecommendationRecord() ledger.RecommendationRecord {
	causationID := "candle-event-fixed"

	return ledger.RecommendationRecord{
		RecommendationID:  "1bd78942-6576-4de5-8108-fd1bdc514a2c",
		EventID:           "f0e81856-379b-40c1-b57c-551fff621cf5",
		SourceEventID:     "candle-event-fixed",
		CorrelationID:     "corr-golden",
		CausationID:       causationID,
		OccurredAt:        time.Date(2026, 12, 1, 10, 0, 0, 500_000_000, time.UTC),
		ProcessingTime:    0,
		Producer:          "vwap-reversion",
		AccountID:         "acc-1",
		StrategyID:        "strat-1",
		GroupID:           "group-1",
		RunID:             "run-golden",
		Ticker:            "GOLD",
		SequenceNumber:    42,
		Signal:            "BUY",
		Confidence:        0.5,
		SuggestedQuantity: 2,
		DataQuality:       "OK",
		Reason:            "golden fixture decision",
		Metadata: map[string]any{
			"candleTime":     "2026-12-01T10:00:00Z",
			"close":          float64(60),
			"deviation":      -0.307692,
			"entryThreshold": 0.2,
			"exitThreshold":  0.1,
			"position":       float64(0),
			"positionAfter":  float64(2),
			"rule":           "ENTRY_BUY",
			"strategy":       "vwap-reversion",
			"vwap":           86.666667,
			"windowFrom":     "2026-12-01T09:58:00Z",
			"windowSize":     float64(3),
		},
	}
}

func assertJSONBytesEqual(t *testing.T, got, want []byte) {
	t.Helper()

	var gotMap, wantMap map[string]any
	if err := json.Unmarshal(got, &gotMap); err != nil {
		t.Fatalf("unmarshal got: %v", err)
	}

	if err := json.Unmarshal(want, &wantMap); err != nil {
		t.Fatalf("unmarshal want: %v", err)
	}

	gotJSON, _ := json.Marshal(gotMap)

	wantJSON, _ := json.Marshal(wantMap)
	if !bytes.Equal(gotJSON, wantJSON) {
		t.Fatalf("JSON mismatch:\n got  %s\nwant %s", got, want)
	}
}

func TestDecodeRecommendationEnvelopeRoundTripsGoldenBytes(t *testing.T) {
	t.Parallel()

	var record ledger.RecommendationRecord
	if err := postgres.DecodeRecommendationDocumentEnvelope(readGoldenRecommendationEnvelope(t, "envelope-wire-sample.json"), &record); err != nil {
		t.Fatalf("decode recommendation envelope: %v", err)
	}

	want := goldenWireRecommendationRecord()
	if record.RecommendationID != want.RecommendationID || record.EventID != want.EventID ||
		record.SourceEventID != want.SourceEventID || record.CorrelationID != want.CorrelationID ||
		record.CausationID != want.CausationID || !record.OccurredAt.Equal(want.OccurredAt) ||
		record.ProcessingTime != want.ProcessingTime || record.Producer != want.Producer ||
		record.AccountID != want.AccountID || record.StrategyID != want.StrategyID ||
		record.GroupID != want.GroupID || record.RunID != want.RunID || record.Ticker != want.Ticker ||
		record.SequenceNumber != want.SequenceNumber || record.Signal != want.Signal ||
		record.Confidence != want.Confidence || record.SuggestedQuantity != want.SuggestedQuantity ||
		record.DataQuality != want.DataQuality || record.Reason != want.Reason {
		t.Fatalf("decoded record mismatch:\n got  %+v\n want %+v", record, want)
	}

	gotMetadata, _ := json.Marshal(record.Metadata)

	wantMetadata, _ := json.Marshal(want.Metadata)
	if !bytes.Equal(gotMetadata, wantMetadata) {
		t.Fatalf("decoded metadata mismatch:\n got  %s\n want %s", gotMetadata, wantMetadata)
	}
}

func TestEncodeRecommendationEnvelopeAlwaysEmptiesSecretKey(t *testing.T) {
	t.Parallel()

	record := goldenWireRecommendationRecord()

	encoded, err := postgres.EncodeRecommendationDocumentEnvelope(&record)
	if err != nil {
		t.Fatalf("encode recommendation envelope: %v", err)
	}

	var document postgres.RecommendationDocument
	if err := json.Unmarshal(encoded, &document); err != nil {
		t.Fatalf("unmarshal document: %v", err)
	}

	if document.Payload.SecretKey != "" {
		t.Fatalf("expected empty secretKey in stored envelope, got %q", document.Payload.SecretKey)
	}
}

func TestDecodeRecommendationEnvelopeRoundTripsLegacySecretlessGoldenBytes(t *testing.T) {
	t.Parallel()

	var record ledger.RecommendationRecord
	if err := postgres.DecodeRecommendationDocumentEnvelope(readGoldenRecommendationEnvelope(t, "legacy-envelope-secretless.json"), &record); err != nil {
		t.Fatalf("decode legacy recommendation envelope: %v", err)
	}

	if record.Signal != "HOLD" || record.SourceEventID != "candle-event-fixed" || record.RecommendationID != "1bd78942-6576-4de5-8108-fd1bdc514a2c" {
		t.Fatalf("unexpected decoded legacy record: %+v", record)
	}

	reencoded, err := postgres.EncodeRecommendationDocumentEnvelope(&record)
	if err != nil {
		t.Fatalf("re-encode legacy recommendation envelope: %v", err)
	}

	assertJSONBytesEqual(t, reencoded, readGoldenRecommendationEnvelope(t, "legacy-envelope-secretless.json"))
}
