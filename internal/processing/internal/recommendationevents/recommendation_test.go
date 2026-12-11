package recommendationevents_test

import (
	"encoding/json"
	"testing"

	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/recommendationevents"
)

func TestRecommendationCreatedPayloadFieldNames(t *testing.T) {
	t.Parallel()

	payload := recommendationevents.RecommendationCreatedPayload{
		RecommendationID:  "rec-1",
		SourceEventID:     "candle-1",
		RunID:             "run-1",
		SequenceNumber:    7,
		Instrument:        "SBER",
		SecretKey:         "secret",
		StrategyID:        "strat-1",
		AccountID:         "acc-1",
		GroupID:           "group-1",
		Signal:            "HOLD",
		Confidence:        0,
		SuggestedQuantity: 0,
		DataQuality:       "OK",
		Reason:            "no trading logic yet",
		ProcessingTimeMs:  0,
		Metadata:          map[string]any{},
	}

	raw, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}

	var asMap map[string]any
	if err := json.Unmarshal(raw, &asMap); err != nil {
		t.Fatalf("unmarshal to map: %v", err)
	}

	wantKeys := []string{
		"recommendationId", "sourceEventId", "runId", "sequenceNumber", "instrument",
		"secretKey", "strategyId", "accountId", "groupId", "signal", "confidence",
		"suggestedQuantity", "dataQuality", "reason", "processingTimeMs", "metadata",
	}
	for _, key := range wantKeys {
		if _, ok := asMap[key]; !ok {
			t.Fatalf("expected key %q in marshaled payload, got %v", key, asMap)
		}
	}

	if got := asMap["confidence"]; got != float64(0) {
		t.Fatalf("expected confidence present as 0, got %v", got)
	}

	if got := asMap["suggestedQuantity"]; got != float64(0) {
		t.Fatalf("expected suggestedQuantity present as 0, got %v", got)
	}

	metadata, ok := asMap["metadata"].(map[string]any)
	if !ok {
		t.Fatalf("expected metadata to decode as an object, got %T", asMap["metadata"])
	}

	if len(metadata) != 0 {
		t.Fatalf("expected empty metadata object, got %v", metadata)
	}
}

func TestRecommendationCreatedPayloadZeroValuesStayPresent(t *testing.T) {
	t.Parallel()

	var payload recommendationevents.RecommendationCreatedPayload

	payload.Metadata = map[string]any{}

	raw, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}

	if !json.Valid(raw) {
		t.Fatalf("expected valid JSON, got %s", raw)
	}

	var asMap map[string]any
	if err := json.Unmarshal(raw, &asMap); err != nil {
		t.Fatalf("unmarshal to map: %v", err)
	}

	if _, ok := asMap["confidence"]; !ok {
		t.Fatalf("expected confidence to stay present for zero value")
	}

	if _, ok := asMap["suggestedQuantity"]; !ok {
		t.Fatalf("expected suggestedQuantity to stay present for zero value")
	}

	if _, ok := asMap["metadata"]; !ok {
		t.Fatalf("expected metadata to stay present")
	}
}
