package messaging_test

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/broker"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/broker/brokertest"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/events/eventstest"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/fixtures"
	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/messaging"
	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/recommendationevents"
	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/recommendationresult"
)

const resultTopic = "strategy.recommendation.result"

func resultGoldenMessage(t *testing.T) broker.Message {
	t.Helper()

	raw, err := os.ReadFile(filepath.Join(fixtures.WireTestdata(t), "recommendation-result.json"))
	if err != nil {
		t.Fatalf("read golden: %v", err)
	}

	return broker.Message{Topic: resultTopic, Value: raw}
}

func validResultPayload() recommendationevents.RecommendationResultPayload {
	return recommendationevents.RecommendationResultPayload{
		RecommendationID:     "recommendation-1",
		SourceEventID:        "candle-1",
		RunID:                "run-1",
		StrategyID:           "strat-1",
		AccountID:            "acc-1",
		Instrument:           "SBER",
		SequenceNumber:       3,
		RecommendationStatus: "ACCEPTED",
		AccountSignal:        "HOLD",
	}
}

func resultMessageOf(t *testing.T, eventType string, causationID *string, payload any) broker.Message {
	t.Helper()

	env := eventstest.NewEnvelope(eventType, "corr-1", "platform", causationID, payload)

	return brokertest.EnvelopeMessage(t, resultTopic, &env)
}

func fetchResultDelivery(t *testing.T, reader *brokertest.Consumer) recommendationresult.Delivery {
	t.Helper()

	source, err := messaging.NewRecommendationResultSource(reader)
	if err != nil {
		t.Fatalf("new source: %v", err)
	}

	delivery, err := source.Fetch(context.Background())
	if err != nil {
		t.Fatalf("unexpected fetch error: %v", err)
	}

	return delivery
}

func assertSkippedAndCommitted(t *testing.T, delivery *recommendationresult.Delivery, reader *brokertest.Consumer) {
	t.Helper()

	if _, ok := delivery.Result(); ok {
		t.Fatal("expected the delivery to carry no result")
	}

	if err := delivery.Commit(context.Background()); err != nil {
		t.Fatalf("unexpected commit error: %v", err)
	}

	if len(reader.Commits()) != 1 {
		t.Fatalf("expected the skipped message to be committed once, got %d", len(reader.Commits()))
	}
}

func TestNewRecommendationResultSourceRejectsNilConsumer(t *testing.T) {
	t.Parallel()

	if _, err := messaging.NewRecommendationResultSource(nil); err == nil {
		t.Fatal("expected an error for a nil consumer")
	}
}

func TestRecommendationResultSourceDecodesPlatformExample(t *testing.T) {
	t.Parallel()

	message := resultGoldenMessage(t)
	reader := &brokertest.Consumer{Queue: []broker.Message{message}}
	delivery := fetchResultDelivery(t, reader)

	result, ok := delivery.Result()
	if !ok {
		t.Fatal("expected a result")
	}

	if result.EventID() != "recommendation-result-event-example" || result.CausationID() != "recommendation-event-example" ||
		result.RecommendationID() != "recommendation-example-51" || result.SourceEventID() != "candle-example-51" ||
		result.RunID() != "run-example" || result.Ticker() != "SBER" || result.SequenceNumber() != 51 ||
		result.Status() != recommendationresult.StatusAccepted || result.AccountSignal() != "BUY" {
		t.Fatalf("unexpected result: %+v", result)
	}

	execution, hasExecution := result.Execution()
	if !hasExecution || execution.Status() != "EXECUTED" || execution.Side() != "BUY" || execution.Quantity() != 10 {
		t.Fatalf("unexpected execution: %+v", execution)
	}

	if err := delivery.Commit(context.Background()); err != nil {
		t.Fatalf("unexpected commit error: %v", err)
	}

	if len(reader.Commits()) != 1 || !bytes.Equal(reader.Commits()[0].Value, message.Value) {
		t.Fatalf("expected the original message to be committed, got %v", reader.Commits())
	}
}

func TestRecommendationResultSourceTreatsMissingCausationAsEmpty(t *testing.T) {
	t.Parallel()

	message := resultMessageOf(t, recommendationevents.EventTypeRecommendationResult, nil, validResultPayload())
	delivery := fetchResultDelivery(t, &brokertest.Consumer{Queue: []broker.Message{message}})

	result, ok := delivery.Result()
	if !ok {
		t.Fatal("expected a result")
	}

	if result.CausationID() != "" {
		t.Fatalf("expected an empty causationId, got %q", result.CausationID())
	}

	if _, hasExecution := result.Execution(); hasExecution {
		t.Fatal("a result without accountExecution must carry no execution")
	}
}

func TestRecommendationResultSourceKeepsUnknownStatusAsResult(t *testing.T) {
	t.Parallel()

	payload := validResultPayload()
	payload.RecommendationStatus = "SOMETHING_NEW"

	message := resultMessageOf(t, recommendationevents.EventTypeRecommendationResult, nil, payload)
	delivery := fetchResultDelivery(t, &brokertest.Consumer{Queue: []broker.Message{message}})

	result, ok := delivery.Result()
	if !ok || result.Status() != "SOMETHING_NEW" || result.Accepted() {
		t.Fatalf("expected an open status to survive decoding: %+v ok=%v", result, ok)
	}
}

func TestRecommendationResultSourceSkipsAndCommitsBrokenEnvelopeJSON(t *testing.T) {
	t.Parallel()

	reader := &brokertest.Consumer{Queue: []broker.Message{{Topic: resultTopic, Value: []byte("{not json")}}}
	delivery := fetchResultDelivery(t, reader)

	assertSkippedAndCommitted(t, &delivery, reader)
}

func TestRecommendationResultSourceSkipsAndCommitsForeignEventType(t *testing.T) {
	t.Parallel()

	message := resultMessageOf(t, "strategy.recommendation.created", nil, validResultPayload())
	reader := &brokertest.Consumer{Queue: []broker.Message{message}}
	delivery := fetchResultDelivery(t, reader)

	assertSkippedAndCommitted(t, &delivery, reader)
}

func TestRecommendationResultSourceSkipsAndCommitsUndecodablePayload(t *testing.T) {
	t.Parallel()

	payload := map[string]any{"recommendationId": "recommendation-1", "sequenceNumber": "not-a-number"}
	message := resultMessageOf(t, recommendationevents.EventTypeRecommendationResult, nil, payload)
	reader := &brokertest.Consumer{Queue: []broker.Message{message}}
	delivery := fetchResultDelivery(t, reader)

	assertSkippedAndCommitted(t, &delivery, reader)
}

func TestRecommendationResultSourceSkipsAndCommitsResultBreakingInvariants(t *testing.T) {
	t.Parallel()

	payload := validResultPayload()
	payload.RecommendationID = ""

	message := resultMessageOf(t, recommendationevents.EventTypeRecommendationResult, nil, payload)
	reader := &brokertest.Consumer{Queue: []broker.Message{message}}
	delivery := fetchResultDelivery(t, reader)

	assertSkippedAndCommitted(t, &delivery, reader)
}

func TestRecommendationResultSourceDoesNotUseMessageKey(t *testing.T) {
	t.Parallel()

	message := resultMessageOf(t, recommendationevents.EventTypeRecommendationResult, nil, validResultPayload())
	message.Key = []byte("some-other-account")

	delivery := fetchResultDelivery(t, &brokertest.Consumer{Queue: []broker.Message{message}})
	if _, ok := delivery.Result(); !ok {
		t.Fatal("the Kafka key must not influence decoding")
	}
}

func TestRecommendationResultSourceFetchPropagatesUnderlyingError(t *testing.T) {
	t.Parallel()

	boom := errors.New("fetch boom")
	reader := &brokertest.Consumer{FetchErr: boom}

	source, err := messaging.NewRecommendationResultSource(reader)
	if err != nil {
		t.Fatalf("new source: %v", err)
	}

	if _, err := source.Fetch(context.Background()); !errors.Is(err, boom) {
		t.Fatalf("expected the fetch error, got %v", err)
	}

	if len(reader.Commits()) != 0 {
		t.Fatalf("expected no commit on a fetch error, got %d", len(reader.Commits()))
	}
}

func TestRecommendationResultSourceCommitPropagatesError(t *testing.T) {
	t.Parallel()

	boom := errors.New("commit boom")
	message := resultMessageOf(t, recommendationevents.EventTypeRecommendationResult, nil, validResultPayload())
	reader := &brokertest.Consumer{Queue: []broker.Message{message}, CommitErr: boom}
	delivery := fetchResultDelivery(t, reader)

	if err := delivery.Commit(context.Background()); !errors.Is(err, boom) {
		t.Fatalf("expected the commit error, got %v", err)
	}
}
