package messaging_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/broker"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/events"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/events/eventstest"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/fixtures"
	"github.com/omsu-informational-systems/alexey-shishin/internal/recommendationresult"
	"github.com/omsu-informational-systems/alexey-shishin/internal/transport/events/recommendationevents"
	"github.com/omsu-informational-systems/alexey-shishin/internal/transport/messaging"
)

const resultTopic = "strategy.recommendation.result"

type fakeRawResultReader struct {
	mu        sync.Mutex
	queue     []broker.Message
	fetchErr  error
	commits   []broker.Message
	commitErr error
}

func (c *fakeRawResultReader) Fetch(_ context.Context) (broker.Message, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.fetchErr != nil {
		return broker.Message{}, c.fetchErr
	}

	if len(c.queue) == 0 {
		return broker.Message{}, errors.New("no more fake messages queued")
	}

	msg := c.queue[0]
	c.queue = c.queue[1:]

	return msg, nil
}

func (c *fakeRawResultReader) Commit(_ context.Context, msg broker.Message) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.commits = append(c.commits, msg)

	return c.commitErr
}

func resultEnvelopeMessage(t *testing.T, env *events.Envelope) broker.Message {
	t.Helper()

	raw, err := json.Marshal(env)
	if err != nil {
		t.Fatalf("marshal fixture: %v", err)
	}

	return broker.Message{Topic: resultTopic, Value: raw}
}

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

	return resultEnvelopeMessage(t, &env)
}

func fetchResultDelivery(t *testing.T, reader *fakeRawResultReader) recommendationresult.Delivery {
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

func assertSkippedAndCommitted(t *testing.T, delivery *recommendationresult.Delivery, reader *fakeRawResultReader) {
	t.Helper()

	if _, ok := delivery.Result(); ok {
		t.Fatal("expected the delivery to carry no result")
	}

	if err := delivery.Commit(context.Background()); err != nil {
		t.Fatalf("unexpected commit error: %v", err)
	}

	if len(reader.commits) != 1 {
		t.Fatalf("expected the skipped message to be committed once, got %d", len(reader.commits))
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
	reader := &fakeRawResultReader{queue: []broker.Message{message}}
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

	if len(reader.commits) != 1 || !bytes.Equal(reader.commits[0].Value, message.Value) {
		t.Fatalf("expected the original message to be committed, got %v", reader.commits)
	}
}

func TestRecommendationResultSourceTreatsMissingCausationAsEmpty(t *testing.T) {
	t.Parallel()

	message := resultMessageOf(t, recommendationevents.EventTypeRecommendationResult, nil, validResultPayload())
	delivery := fetchResultDelivery(t, &fakeRawResultReader{queue: []broker.Message{message}})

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
	delivery := fetchResultDelivery(t, &fakeRawResultReader{queue: []broker.Message{message}})

	result, ok := delivery.Result()
	if !ok || result.Status() != "SOMETHING_NEW" || result.Accepted() {
		t.Fatalf("expected an open status to survive decoding: %+v ok=%v", result, ok)
	}
}

func TestRecommendationResultSourceSkipsAndCommitsBrokenEnvelopeJSON(t *testing.T) {
	t.Parallel()

	reader := &fakeRawResultReader{queue: []broker.Message{{Topic: resultTopic, Value: []byte("{not json")}}}
	delivery := fetchResultDelivery(t, reader)

	assertSkippedAndCommitted(t, &delivery, reader)
}

func TestRecommendationResultSourceSkipsAndCommitsForeignEventType(t *testing.T) {
	t.Parallel()

	message := resultMessageOf(t, "strategy.recommendation.created", nil, validResultPayload())
	reader := &fakeRawResultReader{queue: []broker.Message{message}}
	delivery := fetchResultDelivery(t, reader)

	assertSkippedAndCommitted(t, &delivery, reader)
}

func TestRecommendationResultSourceSkipsAndCommitsUndecodablePayload(t *testing.T) {
	t.Parallel()

	payload := map[string]any{"recommendationId": "recommendation-1", "sequenceNumber": "not-a-number"}
	message := resultMessageOf(t, recommendationevents.EventTypeRecommendationResult, nil, payload)
	reader := &fakeRawResultReader{queue: []broker.Message{message}}
	delivery := fetchResultDelivery(t, reader)

	assertSkippedAndCommitted(t, &delivery, reader)
}

func TestRecommendationResultSourceSkipsAndCommitsResultBreakingInvariants(t *testing.T) {
	t.Parallel()

	payload := validResultPayload()
	payload.RecommendationID = ""

	message := resultMessageOf(t, recommendationevents.EventTypeRecommendationResult, nil, payload)
	reader := &fakeRawResultReader{queue: []broker.Message{message}}
	delivery := fetchResultDelivery(t, reader)

	assertSkippedAndCommitted(t, &delivery, reader)
}

func TestRecommendationResultSourceDoesNotUseMessageKey(t *testing.T) {
	t.Parallel()

	message := resultMessageOf(t, recommendationevents.EventTypeRecommendationResult, nil, validResultPayload())
	message.Key = []byte("some-other-account")

	delivery := fetchResultDelivery(t, &fakeRawResultReader{queue: []broker.Message{message}})
	if _, ok := delivery.Result(); !ok {
		t.Fatal("the Kafka key must not influence decoding")
	}
}

func TestRecommendationResultSourceFetchPropagatesUnderlyingError(t *testing.T) {
	t.Parallel()

	boom := errors.New("fetch boom")
	reader := &fakeRawResultReader{fetchErr: boom}

	source, err := messaging.NewRecommendationResultSource(reader)
	if err != nil {
		t.Fatalf("new source: %v", err)
	}

	if _, err := source.Fetch(context.Background()); !errors.Is(err, boom) {
		t.Fatalf("expected the fetch error, got %v", err)
	}

	if len(reader.commits) != 0 {
		t.Fatalf("expected no commit on a fetch error, got %d", len(reader.commits))
	}
}

func TestRecommendationResultSourceCommitPropagatesError(t *testing.T) {
	t.Parallel()

	boom := errors.New("commit boom")
	message := resultMessageOf(t, recommendationevents.EventTypeRecommendationResult, nil, validResultPayload())
	reader := &fakeRawResultReader{queue: []broker.Message{message}, commitErr: boom}
	delivery := fetchResultDelivery(t, reader)

	if err := delivery.Commit(context.Background()); !errors.Is(err, boom) {
		t.Fatalf("expected the commit error, got %v", err)
	}
}
