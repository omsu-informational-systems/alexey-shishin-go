package recommendationevents_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/events"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/fixtures"
	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/recommendationevents"
)

func readResultGolden(t *testing.T) events.Envelope {
	t.Helper()

	raw, err := os.ReadFile(filepath.Join(fixtures.WireTestdata(t), "recommendation-result.json"))
	if err != nil {
		t.Fatalf("read golden: %v", err)
	}

	var envelope events.Envelope
	if err := json.Unmarshal(raw, &envelope); err != nil {
		t.Fatalf("unmarshal golden envelope: %v", err)
	}

	return envelope
}

func TestRecommendationResultPayloadRemarshalsToGoldenPayload(t *testing.T) {
	t.Parallel()

	envelope := readResultGolden(t)

	var payload recommendationevents.RecommendationResultPayload
	if err := envelope.DecodePayload(&payload); err != nil {
		t.Fatalf("decode payload: %v", err)
	}

	remarshaled, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("marshal payload: %v", err)
	}

	var got, want map[string]any
	if err = json.Unmarshal(remarshaled, &got); err != nil {
		t.Fatalf("unmarshal remarshaled payload: %v", err)
	}

	original, err := json.Marshal(envelope.Payload)
	if err != nil {
		t.Fatalf("marshal golden payload: %v", err)
	}

	if err = json.Unmarshal(original, &want); err != nil {
		t.Fatalf("unmarshal golden payload: %v", err)
	}

	if !reflect.DeepEqual(got, want) {
		t.Fatalf("payload tags drifted from the platform example:\n got: %v\nwant: %v", got, want)
	}
}
