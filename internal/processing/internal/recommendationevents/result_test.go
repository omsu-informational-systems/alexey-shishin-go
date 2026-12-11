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

func TestRecommendationResultGoldenDecodes(t *testing.T) {
	t.Parallel()

	envelope := readResultGolden(t)

	if envelope.EventType != recommendationevents.EventTypeRecommendationResult {
		t.Fatalf("unexpected eventType %q", envelope.EventType)
	}

	var payload recommendationevents.RecommendationResultPayload
	if err := envelope.DecodePayload(&payload); err != nil {
		t.Fatalf("decode payload: %v", err)
	}

	if payload.RecommendationID != "recommendation-example-51" || payload.SourceEventID != "candle-example-51" ||
		payload.RunID != "run-example" || payload.Instrument != "SBER" || payload.SequenceNumber != 51 {
		t.Fatalf("identification fields not decoded: %+v", payload)
	}

	if payload.AccountID != "ivanov-ii" || payload.StrategyID != "hold-ivanov" || payload.PortfolioID != "ivanov-ii" ||
		payload.GroupID != "group-1" || payload.DecisionID != "decision-example" {
		t.Fatalf("addressee fields not decoded: %+v", payload)
	}

	if payload.RecommendationStatus != "ACCEPTED" || payload.AccountSignal != "BUY" || payload.StatusReason == "" {
		t.Fatalf("status fields not decoded: %+v", payload)
	}
}

func TestRecommendationResultGoldenKeepsMoneyAsStrings(t *testing.T) {
	t.Parallel()

	envelope := readResultGolden(t)

	var payload recommendationevents.RecommendationResultPayload
	if err := envelope.DecodePayload(&payload); err != nil {
		t.Fatalf("decode payload: %v", err)
	}

	execution := payload.AccountExecution
	if execution == nil {
		t.Fatal("expected accountExecution")
	}

	if execution.Price != "281.40" || execution.Commission != "2.814000" || execution.Quantity != 10 ||
		execution.Status != "EXECUTED" || execution.Side != "BUY" || execution.ExecutionID != "execution-example" {
		t.Fatalf("unexpected execution: %+v", execution)
	}

	portfolio := payload.AccountPortfolio
	if portfolio == nil || portfolio.Cash != "97183.186000" || portfolio.TotalValue != "99997.186000" ||
		portfolio.RealizedPnl != "0.00" || portfolio.UnrealizedPnl != "0.00" || portfolio.AveragePrice != "281.40" ||
		portfolio.PositionQuantity != 10 {
		t.Fatalf("unexpected portfolio: %+v", portfolio)
	}

	group := payload.GroupDecision
	if group == nil || group.Decision != "BUY" || group.Quantity != 1 ||
		group.AcceptedRecommendations != 2 || group.ReceivedRecommendations != 2 {
		t.Fatalf("unexpected group decision: %+v", group)
	}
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

func TestRecommendationResultWithoutExecutionDecodesNilExecution(t *testing.T) {
	t.Parallel()

	raw := []byte(`{"recommendationId":"r-1","accountId":"a","strategyId":"s","recommendationStatus":"ACCEPTED"}`)

	var payload recommendationevents.RecommendationResultPayload
	if err := json.Unmarshal(raw, &payload); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}

	if payload.AccountExecution != nil || payload.AccountPortfolio != nil || payload.GroupDecision != nil {
		t.Fatalf("absent objects must decode to nil: %+v", payload)
	}
}

func TestRecommendationResultKeepsUnknownStatusAsIs(t *testing.T) {
	t.Parallel()

	raw := []byte(`{"recommendationId":"r-1","recommendationStatus":"SOMETHING_NEW"}`)

	var payload recommendationevents.RecommendationResultPayload
	if err := json.Unmarshal(raw, &payload); err != nil {
		t.Fatalf("an unknown status must not be a decode error: %v", err)
	}

	if payload.RecommendationStatus != "SOMETHING_NEW" {
		t.Fatalf("unexpected status %q", payload.RecommendationStatus)
	}
}
