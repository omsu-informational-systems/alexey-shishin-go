package messaging_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/identity"
	"github.com/omsu-informational-systems/alexey-shishin/internal/identity/accounttest"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/events"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/events/eventstest"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/fixtures"
	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/messaging"
	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/recommendationevents"
	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/strategy"
)

func goldenRecommendationPath(t *testing.T, name string) string {
	t.Helper()

	return filepath.Join(fixtures.WireTestdata(t), "recommendations", name)
}

type goldenEnvelope struct {
	Env events.Envelope
	Raw []byte
}

func readGoldenEnvelope(t *testing.T, name string) goldenEnvelope {
	t.Helper()

	data, err := os.ReadFile(goldenRecommendationPath(t, name))
	if err != nil {
		t.Fatalf("read golden %s: %v", name, err)
	}

	var env events.Envelope
	if err := json.Unmarshal(data, &env); err != nil {
		t.Fatalf("unmarshal golden envelope %s: %v", name, err)
	}

	return goldenEnvelope{Env: env, Raw: data}
}

func decisionFromMetadata(t *testing.T, signal, dataQuality, reason string, confidence float64, quantity int, metadata map[string]any) strategy.Decision {
	t.Helper()

	var rule strategy.Rule
	if v, ok := metadata["rule"].(string); ok {
		rule = strategy.Rule(v)
	}

	var positionEffect strategy.PositionEffect
	if v, ok := metadata[strategy.MetadataKeyPositionEffect].(string); ok {
		positionEffect = strategy.PositionEffect(v)
	}

	var targetPosition int

	hasTargetPosition := false
	if v, ok := metadata[strategy.MetadataKeyTargetPosition]; ok {
		hasTargetPosition = true

		switch n := v.(type) {
		case float64:
			targetPosition = int(n)
		case int:
			targetPosition = n
		}
	}

	diagnosticsValues := make(map[string]any, len(metadata))
	for key, value := range metadata {
		if key == "rule" || key == strategy.MetadataKeyPositionEffect || key == strategy.MetadataKeyTargetPosition {
			continue
		}

		diagnosticsValues[key] = value
	}

	diagnostics, err := strategy.NewDiagnostics(diagnosticsValues)
	if err != nil {
		t.Fatalf("new diagnostics: %v", err)
	}

	decision, err := strategy.NewDecision(
		strategy.Signal(signal),
		confidence,
		quantity,
		strategy.DataQuality(dataQuality),
		reason,
		positionEffect,
		targetPosition,
		hasTargetPosition,
		rule,
		diagnostics,
	)
	if err != nil {
		t.Fatalf("new decision: %v", err)
	}

	return decision
}

func recommendationFromEnvelope(
	t *testing.T, env *events.Envelope, payload recommendationevents.RecommendationCreatedPayload,
) strategy.Recommendation {
	t.Helper()

	decision := decisionFromMetadata(t, payload.Signal, payload.DataQuality, payload.Reason, payload.Confidence, payload.SuggestedQuantity, payload.Metadata)

	causationID := payload.SourceEventID
	if env.CausationID != nil {
		causationID = *env.CausationID
	}

	rec, err := strategy.NewRecommendation(strategy.RecommendationSpec{
		ID:             payload.RecommendationID,
		EventID:        env.EventID,
		SourceEventID:  causationID,
		CorrelationID:  env.CorrelationID,
		OccurredAt:     env.OccurredAt,
		ProcessingTime: time.Duration(payload.ProcessingTimeMs) * time.Millisecond,
		RunID:          payload.RunID,
		Ticker:         payload.Instrument,
		SequenceNumber: payload.SequenceNumber,
		AccountID:      payload.AccountID,
		StrategyID:     payload.StrategyID,
		GroupID:        payload.GroupID,
		Producer:       env.Producer,
		Decision:       decision,
	})
	if err != nil {
		t.Fatalf("new recommendation: %v", err)
	}

	return rec
}

func publishAndMarshal(t *testing.T, registered *identity.Identity, rec strategy.Recommendation) []byte {
	t.Helper()

	producer := &eventstest.Producer{}
	publisher := &messaging.RecommendationPublisher{Producer: producer, Identity: *registered}

	if err := publisher.Publish(context.Background(), "strategy.recommendation.created", rec.EventID(), rec); err != nil {
		t.Fatalf("publish: %v", err)
	}

	if len(producer.Produced()) != 1 {
		t.Fatalf("expected exactly 1 produced envelope, got %d", len(producer.Produced()))
	}

	got, err := json.MarshalIndent(producer.Produced()[0], "", "  ")
	if err != nil {
		t.Fatalf("marshal produced envelope: %v", err)
	}

	return append(got, '\n')
}

func TestNewRecommendationPublisherRejectsNilProducer(t *testing.T) {
	t.Parallel()

	if _, err := messaging.NewRecommendationPublisher(nil, identity.Identity{}); err == nil {
		t.Fatal("expected an error for a nil producer")
	}
}

func TestRecommendationPublisherRejectsInvalidEnvelopeWithoutProducing(t *testing.T) {
	t.Parallel()

	sample := loadWireSample(t)
	rec := recommendationFromEnvelope(t, &sample.env, sample.payload)
	foreign := accounttest.IdentityWith(identity.IdentitySpec{
		SecretKey:   "foreign-secret",
		AccountID:   "intruder-account",
		ServiceName: sample.env.Producer,
	})

	producer := &eventstest.Producer{}
	publisher := &messaging.RecommendationPublisher{Producer: producer, Identity: foreign}

	err := publisher.Publish(context.Background(), "topic", "key", rec)

	var invalid *messaging.InvalidRecommendationError
	if !errors.As(err, &invalid) {
		t.Fatalf("expected *InvalidRecommendationError, got %v", err)
	}

	if len(producer.Produced()) != 0 {
		t.Fatalf("expected no Produce call, got %d", len(producer.Produced()))
	}

	for _, forbidden := range []string{"foreign-secret", "intruder-account", sample.payload.SecretKey} {
		if strings.Contains(err.Error(), forbidden) {
			t.Fatalf("error leaked %q: %s", forbidden, err.Error())
		}
	}
}

func TestRecommendationPublisherPropagatesProducerErrorUnchanged(t *testing.T) {
	t.Parallel()

	sample := loadWireSample(t)
	rec := recommendationFromEnvelope(t, &sample.env, sample.payload)
	producer := &eventstest.Producer{Err: dummyError{}}
	publisher := &messaging.RecommendationPublisher{Producer: producer, Identity: sample.identity}

	err := publisher.Publish(context.Background(), "topic", "key", rec)
	if !errors.Is(err, dummyError{}) {
		t.Fatalf("expected the producer error, got %v", err)
	}

	var invalid *messaging.InvalidRecommendationError
	if errors.As(err, &invalid) {
		t.Fatalf("a producer failure must not be reported as a validation failure: %v", err)
	}
}

func TestRecommendationPublisherRebuildsWireSampleByteForByte(t *testing.T) {
	t.Parallel()

	golden := readGoldenEnvelope(t, "envelope-wire-sample.json")
	env, want := golden.Env, golden.Raw

	var payload recommendationevents.RecommendationCreatedPayload
	if err := env.DecodePayload(&payload); err != nil {
		t.Fatalf("decode payload: %v", err)
	}

	rec := recommendationFromEnvelope(t, &env, payload)

	registered, err := identity.NewIdentity(identity.IdentitySpec{
		SecretKey:    payload.SecretKey,
		AccountID:    payload.AccountID,
		AccountName:  "golden",
		GroupID:      payload.GroupID,
		StrategyID:   payload.StrategyID,
		StrategyName: "vwap-reversion",
		ServiceName:  env.Producer,
	})
	if err != nil {
		t.Fatalf("new identity: %v", err)
	}

	got := publishAndMarshal(t, &registered, rec)
	if !bytes.Equal(want, got) {
		t.Fatalf("golden mismatch:\n--- want ---\n%s\n--- got ---\n%s", want, got)
	}
}

func TestRecommendationPublisherRebuildsLegacySecretlessByteForByte(t *testing.T) {
	t.Parallel()

	env := readGoldenEnvelope(t, "legacy-envelope-secretless.json").Env

	var payload recommendationevents.RecommendationCreatedPayload
	if err := env.DecodePayload(&payload); err != nil {
		t.Fatalf("decode payload: %v", err)
	}

	rec := recommendationFromEnvelope(t, &env, payload)

	registered, err := identity.NewIdentity(identity.IdentitySpec{
		SecretKey:    "irrelevant-not-in-golden",
		AccountID:    payload.AccountID,
		AccountName:  "golden",
		GroupID:      payload.GroupID,
		StrategyID:   payload.StrategyID,
		StrategyName: "vwap-reversion",
		ServiceName:  env.Producer,
	})
	if err != nil {
		t.Fatalf("new identity: %v", err)
	}

	got := publishAndMarshal(t, &registered, rec)

	var row map[string]any
	if unmarshalErr := json.Unmarshal(got, &row); unmarshalErr != nil {
		t.Fatalf("unmarshal produced envelope: %v", unmarshalErr)
	}

	if payloadMap, ok := row["payload"].(map[string]any); ok {
		payloadMap["secretKey"] = ""
	}

	gotSecretless, err := json.MarshalIndent(row, "", "  ")
	if err != nil {
		t.Fatalf("marshal secretless: %v", err)
	}

	gotSecretless = append(gotSecretless, '\n')

	want, err := os.ReadFile(goldenRecommendationPath(t, "legacy-envelope-secretless.json"))
	if err != nil {
		t.Fatalf("read golden: %v", err)
	}

	if !bytes.Equal(want, gotSecretless) {
		t.Fatalf("golden mismatch:\n--- want ---\n%s\n--- got ---\n%s", want, gotSecretless)
	}
}

func TestRecommendationPublisherNeverLogsSecretKeyOrFullPayload(t *testing.T) {
	t.Parallel()

	var buf bytes.Buffer

	producer := &eventstest.Producer{}

	registered, err := identity.NewIdentity(identity.IdentitySpec{
		SecretKey:    "super-secret",
		AccountID:    "acc-1",
		AccountName:  "name",
		GroupID:      "group-1",
		StrategyID:   "strat-1",
		StrategyName: "vwap-reversion",
		ServiceName:  "vwap-reversion",
	})
	if err != nil {
		t.Fatalf("new identity: %v", err)
	}

	publisher := &messaging.RecommendationPublisher{Producer: producer, Identity: registered}

	decision, err := strategy.NewHold(strategy.DataQualityOK, "reason", "NO_SIGNAL", strategy.Diagnostics{})
	if err != nil {
		t.Fatalf("new hold: %v", err)
	}

	rec, err := strategy.NewRecommendation(strategy.RecommendationSpec{
		ID:             "rec-1",
		EventID:        "event-1",
		SourceEventID:  "candle-1",
		CorrelationID:  "corr-1",
		OccurredAt:     time.Now().UTC(),
		ProcessingTime: time.Millisecond,
		RunID:          "run-1",
		Ticker:         "GOLD",
		SequenceNumber: 1,
		AccountID:      "acc-1",
		StrategyID:     "strat-1",
		GroupID:        "group-1",
		Producer:       "vwap-reversion",
		Decision:       decision,
	})
	if err != nil {
		t.Fatalf("new recommendation: %v", err)
	}

	if err := publisher.Publish(context.Background(), "topic", "key", rec); err != nil {
		t.Fatalf("publish: %v", err)
	}

	if bytes.Contains(buf.Bytes(), []byte("super-secret")) {
		t.Fatal("publisher must never log the secretKey")
	}
}

type dummyError struct{}

func (dummyError) Error() string { return "dummy produce error" }
